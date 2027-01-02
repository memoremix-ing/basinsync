//! One number for a set of schemas and rows, whichever engine has them and in whatever order they came.
use super::{Collection, Row, Value};
use anyhow::{Context, Result, bail};
use sha2::{Digest as _, Sha384};

/// Values in FoundationDB's tuple encoding, whose bytes sort as the values do.
#[derive(Default)]
pub struct Tuple(Vec<u8>);
impl Tuple {
    fn terminated(&mut self, tag: u8, bytes: &[u8]) -> &mut Self {
        self.0.push(tag);
        for byte in bytes {
            self.0.push(*byte);
            if *byte == 0 {
                self.0.push(0xff);
            }
        }
        self.0.push(0);
        self
    }
    pub fn int(&mut self, n: i64) -> &mut Self {
        let size = 8 - n.unsigned_abs().leading_zeros() as usize / 8;
        if n >= 0 {
            self.0.push(0x14 + size as u8);
            self.0.extend(&n.to_be_bytes()[8 - size..]);
        } else {
            // As far below the greatest number of its size as it is below zero.
            self.0.push(0x14 - size as u8);
            self.0
                .extend(&(!n.unsigned_abs()).to_be_bytes()[8 - size..]);
        }
        self
    }
    pub fn text(&mut self, text: &str) -> &mut Self {
        self.terminated(2, text.as_bytes())
    }
    pub fn value(&mut self, value: &Value) -> &mut Self {
        match value {
            Value::Null => {
                self.0.push(0);
                self
            }
            Value::Bytes(bytes) => self.terminated(1, bytes),
            Value::Text(text) => self.text(text),
            Value::Int(n) => self.int(*n),
        }
    }
    /// A tuple within this one, with no nulls of its own.
    fn nested(&mut self, fill: impl FnOnce(&mut Self)) -> &mut Self {
        self.0.push(5);
        fill(self);
        self.0.push(0);
        self
    }
    pub fn bytes(&self) -> &[u8] {
        &self.0
    }
    /// One that goes on after these bytes.
    pub fn after(bytes: Vec<u8>) -> Self {
        Self(bytes)
    }
    pub fn into_bytes(self) -> Vec<u8> {
        self.0
    }
    /// The values of a tuple that has no other in it.
    pub fn read(mut bytes: &[u8]) -> Result<Vec<Value>> {
        let mut values = vec![];
        while let Some((tag, rest)) = bytes.split_first() {
            let value;
            (value, bytes) = match tag {
                0 => (Value::Null, rest),
                1 | 2 => {
                    let (found, rest) = unterminated(rest)?;
                    let value = match tag {
                        1 => Value::Bytes(found),
                        _ => Value::Text(String::from_utf8(found)?),
                    };
                    (value, rest)
                }
                0x0c..=0x1c => {
                    let size = usize::from(tag.abs_diff(0x14));
                    let (found, rest) = rest.split_at_checked(size).context("a short integer")?;
                    let mut all = [0; 8];
                    all[8 - size..].copy_from_slice(found);
                    let n = u64::from_be_bytes(all);
                    let value = match *tag >= 0x14 {
                        true => i64::try_from(n)?,
                        // As it was made.
                        false => {
                            let most = u64::MAX >> (64 - 8 * size);
                            0i64.checked_sub_unsigned(most - n)
                                .context("a low integer")?
                        }
                    };
                    (Value::Int(value), rest)
                }
                _ => bail!("no value begins with {tag}"),
            };
            values.push(value);
        }
        Ok(values)
    }
}
/// Bytes until a zero that isn't one of theirs, and what comes after it.
fn unterminated(bytes: &[u8]) -> Result<(Vec<u8>, &[u8])> {
    let mut found = vec![];
    let mut rest = bytes;
    loop {
        let end = rest.iter().position(|byte| *byte == 0);
        let end = end.context("a value without an end")?;
        found.extend(&rest[..end]);
        rest = &rest[end + 1..];
        match rest.split_first() {
            Some((0xff, after)) => {
                found.push(0);
                rest = after;
            }
            _ => return Ok((found, rest)),
        }
    }
}

fn schema(it: &Collection) -> Tuple {
    let mut out = Tuple::default();
    let flag = |yes| i64::from(yes);
    out.int(0)
        .int(it.id.into())
        .text(&it.name)
        .int(flag(it.dropped))
        .text(&it.group);
    out.nested(|out| {
        it.key.iter().for_each(|id| {
            out.int((*id).into());
        });
    });
    for field in &it.fields {
        // A null is one byte only at the top, so a field's values are all there.
        out.int(field.id.into())
            .text(&field.name)
            .text(&field.kind)
            .value(&field.default)
            .int(flag(field.dropped));
    }
    for index in &it.indexes {
        out.nested(|out| {
            out.int(index.id.into()).int(flag(index.unique));
            index.fields.iter().for_each(|id| {
                out.int((*id).into());
            });
        });
    }
    out
}
/// The collection, and each field that hasn't its initial default, by ids.
fn row(collection: u32, key: &[(u32, &Value)], row: &Row) -> Tuple {
    let mut out = Tuple::default();
    out.int(1).int(collection.into());
    let mut fields: Vec<_> = row
        .iter()
        .map(|(id, value)| (*id, value))
        .chain(key.iter().copied())
        .collect();
    fields.sort_by_key(|field| field.0);
    for (id, value) in fields {
        out.int(id.into()).value(value);
    }
    out
}

/// The sum of SHA-384 digests, modulo 2^384.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct Digest([u64; 6]);
impl Digest {
    fn add(&mut self, tuple: &Tuple) {
        let hash = Sha384::digest(tuple.bytes());
        let mut carry = false;
        for (limb, word) in self.0.iter_mut().zip(hash.rchunks(8)) {
            let word = u64::from_be_bytes(word.try_into().expect("eight bytes"));
            let (sum, over) = limb.overflowing_add(word);
            let (sum, again) = sum.overflowing_add(carry.into());
            (*limb, carry) = (sum, over | again);
        }
    }
    fn take(&mut self, tuple: &Tuple) {
        let hash = Sha384::digest(tuple.bytes());
        let mut borrow = false;
        for (limb, word) in self.0.iter_mut().zip(hash.rchunks(8)) {
            let word = u64::from_be_bytes(word.try_into().expect("eight bytes"));
            let (left, under) = limb.overflowing_sub(word);
            let (left, again) = left.overflowing_sub(borrow.into());
            (*limb, borrow) = (left, under | again);
        }
    }
    pub fn change_schema(&mut self, before: Option<&Collection>, after: Option<&Collection>) {
        before.into_iter().for_each(|it| self.take(&schema(it)));
        after.into_iter().for_each(|it| self.add(&schema(it)));
    }
    pub fn change_row(
        &mut self,
        collection: &Collection,
        key: &[Value],
        before: Option<&Row>,
        after: Option<&Row>,
    ) {
        let key: Vec<_> = collection.key.iter().copied().zip(key).collect();
        before
            .into_iter()
            .for_each(|it| self.take(&row(collection.id, &key, it)));
        after
            .into_iter()
            .for_each(|it| self.add(&row(collection.id, &key, it)));
    }
    pub fn hex(&self) -> String {
        self.0
            .iter()
            .rev()
            .map(|limb| format!("{limb:016x}"))
            .collect()
    }
}
