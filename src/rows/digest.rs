//! One number for a set of schemas and rows, whichever engine has them and in whatever order they came.
use super::{Collection, Row, Value};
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
