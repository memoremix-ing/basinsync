//! A FlexBuffers writer that has each key, each list of a map's keys, and each text or blob once.
//!
//! The `flexbuffers` crate shares only keys. Any reader takes what this writes.
use std::{
    borrow::Cow,
    collections::{BTreeMap, HashMap},
};

/// What a document has. Maps are sorted by key, as readers expect.
pub enum Value<'a> {
    Null,
    Bool(bool),
    Int(i64),
    Text(Cow<'a, str>),
    Blob(Cow<'a, [u8]>),
    /// A typed vector of unsigned integers, which only extensions are.
    Extension(Vec<u8>),
    Vector(Vec<Value<'a>>),
    Map(BTreeMap<&'a str, Value<'a>>),
}

const INT: u8 = 1;
const KEY: u8 = 4;
const STRING: u8 = 5;
const MAP: u8 = 9;
const VECTOR: u8 = 10;
const VECTOR_UINT: u8 = 12;
const VECTOR_KEY: u8 = 14;
const BLOB: u8 = 25;
const BOOL: u8 = 26;

/// A value as the vector that has it sees it.
#[derive(Clone, Copy)]
enum Slot {
    Null,
    Bool(bool),
    Int(i64),
    /// What is at this offset, of a kind, with elements of a width.
    At(usize, u8, usize),
}
impl Slot {
    /// The least width of a slot at `at`, if it were of that width.
    fn fits(self, at: impl Fn(usize) -> usize, width: usize) -> bool {
        match self {
            Slot::Null | Slot::Bool(_) => true,
            Slot::Int(n) => width == 8 || (n << (64 - 8 * width)) >> (64 - 8 * width) == n,
            Slot::At(target, ..) => fits(at(width) - target, width),
        }
    }
    fn packed(self, width: usize) -> u8 {
        let (kind, width) = match self {
            Slot::Null => (0, 1),
            Slot::Bool(_) => (BOOL, width),
            Slot::Int(_) => (INT, width),
            Slot::At(_, kind, width) => (kind, width),
        };
        kind << 2 | width.trailing_zeros() as u8
    }
}
fn fits(n: usize, width: usize) -> bool {
    width == 8 || (n as u64) < 1 << (8 * width)
}
const WIDTHS: [usize; 4] = [1, 2, 4, 8];

#[derive(Default)]
struct Writer {
    out: Vec<u8>,
    keys: HashMap<String, usize>,
    /// Where the vector of these keys is, and its width.
    key_vectors: HashMap<Vec<usize>, (usize, usize)>,
    texts: HashMap<(u8, Vec<u8>), Slot>,
}

/// The document of `value`.
pub fn encode(value: &Value) -> Vec<u8> {
    let mut writer = Writer::default();
    let slot = writer.value(value);
    let at = |width: usize| writer.out.len().next_multiple_of(width);
    let width =
        (WIDTHS.into_iter().find(|w| slot.fits(at, *w))).expect("eight bytes hold any offset");
    writer.align(width);
    writer.slot(slot, width);
    writer.out.extend([slot.packed(width), width as u8]);
    writer.out
}

impl Writer {
    fn align(&mut self, width: usize) {
        self.out.resize(self.out.len().next_multiple_of(width), 0);
    }
    fn uint(&mut self, n: usize, width: usize) {
        self.out.extend(&(n as u64).to_le_bytes()[..width]);
    }
    fn slot(&mut self, slot: Slot, width: usize) {
        match slot {
            Slot::Null => self.uint(0, width),
            Slot::Bool(yes) => self.uint(yes.into(), width),
            Slot::Int(n) => self.out.extend(&n.to_le_bytes()[..width]),
            Slot::At(target, ..) => self.uint(self.out.len() - target, width),
        }
    }
    fn key(&mut self, key: &str) -> usize {
        if let Some(at) = self.keys.get(key) {
            return *at;
        }
        debug_assert!(!key.contains('\0'));
        let at = self.out.len();
        self.out.extend(key.as_bytes());
        self.out.push(0);
        self.keys.insert(key.into(), at);
        at
    }
    fn bytes(&mut self, kind: u8, bytes: &[u8]) -> Slot {
        if let Some(slot) = self.texts.get(&(kind, bytes.to_vec())) {
            return *slot;
        }
        let width = (WIDTHS.into_iter().find(|w| fits(bytes.len(), *w))).expect("a length");
        self.align(width);
        self.uint(bytes.len(), width);
        let slot = Slot::At(self.out.len(), kind, width);
        self.out.extend(bytes);
        if kind == STRING {
            self.out.push(0);
        }
        self.texts.insert((kind, bytes.to_vec()), slot);
        slot
    }
    /// Slots after `head`, whose offsets and lengths are as wide, and then their types if they differ.
    fn vector(&mut self, head: &[Slot], len: usize, slots: &[Slot], kind: u8) -> Slot {
        let start = self.out.len();
        let width = WIDTHS
            .into_iter()
            .find(|width| {
                let at = |n: usize| move |w: usize| start.next_multiple_of(w) + n * w;
                fits(len, *width)
                    && head.iter().enumerate().all(|(n, s)| s.fits(at(n), *width))
                    && (slots.iter().enumerate())
                        .all(|(n, s)| s.fits(at(head.len() + 1 + n), *width))
            })
            .expect("eight bytes hold any offset");
        self.align(width);
        head.iter().for_each(|slot| self.slot(*slot, width));
        self.uint(len, width);
        let at = self.out.len();
        slots.iter().for_each(|slot| self.slot(*slot, width));
        if matches!(kind, MAP | VECTOR) {
            self.out.extend(slots.iter().map(|slot| slot.packed(width)));
        }
        Slot::At(at, kind, width)
    }
    fn value(&mut self, value: &Value) -> Slot {
        match value {
            Value::Null => Slot::Null,
            Value::Bool(yes) => Slot::Bool(*yes),
            Value::Int(n) => Slot::Int(*n),
            Value::Text(text) => self.bytes(STRING, text.as_bytes()),
            Value::Blob(blob) => self.bytes(BLOB, blob),
            Value::Extension(payload) => {
                let width =
                    (WIDTHS.into_iter().find(|w| fits(payload.len(), *w))).expect("a length");
                self.align(width);
                self.uint(payload.len(), width);
                let at = self.out.len();
                payload
                    .iter()
                    .for_each(|byte| self.uint(*byte as usize, width));
                Slot::At(at, VECTOR_UINT, width)
            }
            Value::Vector(values) => {
                let slots: Vec<_> = values.iter().map(|value| self.value(value)).collect();
                self.vector(&[], slots.len(), &slots, VECTOR)
            }
            Value::Map(fields) => {
                let slots: Vec<_> = fields.values().map(|value| self.value(value)).collect();
                let keys: Vec<_> = fields.keys().map(|key| self.key(key)).collect();
                let (at, width) = match self.key_vectors.get(&keys) {
                    Some(found) => *found,
                    None => {
                        let of: Vec<_> = keys.iter().map(|at| Slot::At(*at, KEY, 1)).collect();
                        let Slot::At(at, _, width) = self.vector(&[], of.len(), &of, VECTOR_KEY)
                        else {
                            unreachable!("a vector is somewhere")
                        };
                        self.key_vectors.insert(keys, (at, width));
                        (at, width)
                    }
                };
                let head = [Slot::At(at, VECTOR_KEY, width), Slot::Int(width as i64)];
                self.vector(&head, slots.len(), &slots, MAP)
            }
        }
    }
}
