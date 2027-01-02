//! Where the Basin's latest events have those of its Flows.
//!
//! The events are in a `Spool`; this indexes them. Every server writes it as it prepares
//! or replays them, so no event or backup has the files. A backup covers whole files at a
//! time, which is how they go away.
use crate::{
    database::Database,
    deltaflow::{Leases, Request, positive},
    engine::{Edits, Layers, Version},
    lexidecimal,
    rows::{Tuple, Value},
    spool::{Piece, Spool},
};
use anyhow::{Context, Result};
use num_bigint::BigUint;
use std::{
    collections::{BTreeMap, BTreeSet, VecDeque},
    ops::Range,
    sync::Arc,
};

/// Bytes of events at which to end a row. An event with more has one of its own.
const ROW: usize = if cfg!(test) { 100 } else { 256 << 10 };

/// Consecutive events of one delta.
#[derive(Clone, Debug, PartialEq, Eq)]
struct Part {
    count: u32,
    update: Vec<u8>,
    /// What the delta relies on.
    leases: Option<Leases>,
    /// What the delta leaves its Flow at, if it ends here.
    strength: Option<Vec<u8>>,
}

/// Consecutive events of one Flow, in one of the Basin's.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Entry {
    flow: String,
    /// The Milestone before their first.
    after: BigUint,
    /// Where the Basin's event is, and where in it these are.
    coordinate: BigUint,
    ranges: Vec<Range<usize>>,
    /// The Flow's before them.
    strength: Vec<u8>,
    parts: Vec<Part>,
}
impl Entry {
    /// Its last event.
    fn last(&self) -> BigUint {
        let counts = self.parts.iter().map(|part| part.count);
        &self.after + counts.sum::<u32>()
    }
    /// Take what it has, and leave one for what follows.
    fn split(&mut self) -> Self {
        let next = Self {
            flow: self.flow.clone(),
            after: self.last(),
            coordinate: self.coordinate.clone(),
            ranges: vec![],
            strength: (self.parts.iter().rev())
                .find_map(|part| part.strength.clone())
                .unwrap_or_else(|| self.strength.clone()),
            parts: vec![],
        };
        std::mem::replace(self, next)
    }
}

/// What these requests append, each of which is so far into the Basin's event at
/// `coordinate`. `strengths` has their Flows' before them, or none for the empty one.
pub(crate) fn entries<'a>(
    coordinate: &BigUint,
    requests: impl IntoIterator<Item = (usize, &'a Request)>,
    strengths: &BTreeMap<String, Vec<u8>>,
) -> Vec<Entry> {
    let mut entries = vec![];
    let mut last = BTreeMap::<&str, (usize, Entry)>::new();
    for (start, request) in requests {
        for (flow, at, events) in request.appends() {
            for event in events {
                if event.bytes.len() > ROW
                    && let Some((length, entry)) = last.get_mut(flow.as_str())
                    && !entry.parts.is_empty()
                {
                    *length = 0;
                    entries.push(entry.split());
                }
                let begun = last.entry(flow).or_insert_with(|| {
                    let entry = Entry {
                        flow: flow.clone(),
                        after: at.milestone.clone(),
                        coordinate: coordinate.clone(),
                        ranges: vec![],
                        strength: strengths.get(flow).cloned().unwrap_or_default(),
                        parts: vec![],
                    };
                    (0, entry)
                });
                let (length, entry) = begun;
                let range = start + event.start..start + event.start + event.bytes.len();
                match entry.ranges.last_mut() {
                    Some(before) if before.end == range.start => before.end = range.end,
                    _ => entry.ranges.push(range),
                }
                let strength = event.strength.map(<[u8]>::to_vec);
                match entry.parts.last_mut() {
                    Some(part) if part.strength.is_none() => {
                        part.count += 1;
                        part.strength = strength;
                    }
                    _ => entry.parts.push(Part {
                        count: 1,
                        update: event.update.to_vec(),
                        leases: event.leases.cloned(),
                        strength,
                    }),
                }
                *length += event.bytes.len();
                if *length >= ROW {
                    *length = 0;
                    entries.push(entry.split());
                }
            }
        }
    }
    let rest = last.into_values().map(|(_, entry)| entry);
    entries.extend(rest.filter(|entry| !entry.parts.is_empty()));
    entries
}

/// The length that stands for nothing at all.
const NONE: u8 = u8::MAX;
fn pack(parts: &[Part]) -> Vec<u8> {
    let mut packed = vec![];
    for part in parts {
        packed.extend(part.count.to_le_bytes());
        let leases = part.leases.as_ref();
        for bytes in [
            Some(&part.update),
            part.strength.as_ref(),
            leases.map(|leases| &leases.min),
            leases.map(|leases| &leases.max),
        ] {
            // None has more than 64 bytes.
            packed.push(bytes.map_or(NONE, |bytes| bytes.len() as u8));
            packed.extend(bytes.into_iter().flatten());
        }
    }
    packed
}
fn unpack(mut packed: &[u8]) -> Result<Vec<Part>> {
    let mut parts = vec![];
    while !packed.is_empty() {
        let mut take = |length: usize| {
            let (taken, rest) =
                (packed.split_at_checked(length)).context("a delta that is cut short")?;
            packed = rest;
            Ok::<_, anyhow::Error>(taken)
        };
        let count = u32::from_le_bytes(take(4)?.try_into()?);
        let mut bytes = || match take(1)?[0] {
            NONE => anyhow::Ok(None),
            length => Ok(Some(take(length.into())?.to_vec())),
        };
        let update = bytes()?.context("a delta without an update id")?;
        let strength = bytes()?;
        let leases = bytes()?.zip(bytes()?);
        parts.push(Part {
            count,
            update,
            leases: leases.map(|(min, max)| Leases { min, max }),
            strength,
        });
    }
    Ok(parts)
}

/// Where its entries are, in order, each by its last event.
fn of(flow: &str) -> Vec<u8> {
    let mut key = Tuple::default();
    key.text(flow);
    key.into_bytes()
}
/// What comes after all that begins so, as no value begins with this byte.
fn past(mut key: Vec<u8>) -> Vec<u8> {
    key.push(0xff);
    key
}
fn place(flow: &str, last: &BigUint) -> Vec<u8> {
    let mut key = Tuple::after(of(flow));
    key.text(&positive(last));
    key.into_bytes()
}
impl Entry {
    fn write(&self) -> (Vec<u8>, Vec<u8>) {
        let mut all = Tuple::default();
        all.text(&positive(&self.after))
            .text(&positive(&self.coordinate))
            .value(&Value::Bytes(self.strength.clone()))
            .value(&Value::Bytes(pack(&self.parts)));
        for range in &self.ranges {
            // No event is so long that these would not fit.
            all.int(range.start as i64).int(range.end as i64);
        }
        (place(&self.flow, &self.last()), all.into_bytes())
    }
    fn read(flow: &str, bytes: &[u8]) -> Result<Self> {
        let mut values = Tuple::read(bytes)?.into_iter();
        let (after, coordinate, strength, parts) =
            match [values.next(), values.next(), values.next(), values.next()] {
                [
                    Some(Value::Text(after)),
                    Some(Value::Text(coordinate)),
                    Some(Value::Bytes(strength)),
                    Some(Value::Bytes(parts)),
                ] => (after, coordinate, strength, parts),
                other => anyhow::bail!("an entry of the index with {other:?}"),
            };
        let mut ranges = vec![];
        while let Some(start) = values.next() {
            let (Value::Int(start), Some(Value::Int(end))) = (start, values.next()) else {
                anyhow::bail!("an entry of the index without a range's end");
            };
            ranges.push(start.try_into()?..end.try_into()?);
        }
        Ok(Self {
            flow: flow.to_owned(),
            after: milestone(&after)?,
            coordinate: milestone(&coordinate)?,
            ranges,
            strength,
            parts: unpack(&parts)?,
        })
    }
}
fn milestone(text: &str) -> Result<BigUint> {
    lexidecimal::decode(text)?
        .to_biguint()
        .context("a negative number in the index")
}
fn each(
    entries: &Layers,
    flow: &str,
    after: &BigUint,
    mut read: impl FnMut(Entry) -> Result<bool>,
) -> Result<()> {
    let start = place(flow, &(after + 1u8));
    entries.pass(&*start..&*past(of(flow)), |_, entry| {
        read(Entry::read(flow, &entry)?)
    })
}

/// One event of a Flow's, and where it is.
pub struct Found<'a> {
    pub milestone: &'a BigUint,
    /// Its delta's.
    pub update: &'a [u8],
    /// Its delta's.
    pub leases: Option<&'a Leases>,
    /// The Flow's after it.
    pub strength: &'a [u8],
    /// Whether it is its delta's last.
    pub ends: bool,
    pub piece: Piece,
    pub bytes: &'a [u8],
}

/// The index as it is after one of the Basin's events. The oldest file is the first.
#[derive(Clone, Default)]
pub struct Index(Vec<Layers>);
impl Index {
    /// Read the Flow's events after `after`, for as long as `take` returns `true` and
    /// the next is here. If the next has more than `most` bytes, and more than any that
    /// share a row, return its length instead of reading it.
    pub fn walk(
        &self,
        spool: &Spool,
        flow: &str,
        after: &BigUint,
        most: usize,
        mut take: impl FnMut(Found) -> Result<bool>,
    ) -> Result<Option<usize>> {
        let mut last = after.clone();
        let mut larger = None;
        let mut wanted = true;
        for file in &self.0 {
            if !wanted {
                break;
            }
            each(file, flow, &last.clone(), |entry| {
                let mut at = entry.after;
                if at > last {
                    wanted = false;
                    return Ok(false);
                }
                let mut strength = entry.strength.as_slice();
                let mut events = entry.parts.iter().flat_map(|part| {
                    let ends = |n| part.strength.as_deref().filter(|_| n == part.count);
                    (1..=part.count).map(move |n| (part, ends(n)))
                });
                for range in entry.ranges {
                    if range.len() > most.max(2 * ROW) {
                        larger = Some(range.len());
                        wanted = false;
                        return Ok(false);
                    }
                    let piece = spool.piece(&(&entry.coordinate + range.start), range.len())?;
                    let bytes = piece.read()?;
                    for event in crate::envbuf::all(&bytes)? {
                        at += 1u8;
                        let (part, raised) = events.next().context("an event without a delta")?;
                        strength = raised.unwrap_or(strength);
                        if at <= last {
                            continue;
                        }
                        last.clone_from(&at);
                        let found = Found {
                            milestone: &at,
                            update: &part.update,
                            leases: part.leases.as_ref(),
                            strength,
                            ends: raised.is_some(),
                            piece: piece.part(event.start..event.end),
                            bytes: &bytes[event.start..event.end],
                        };
                        wanted = take(found)?;
                        if !wanted {
                            return Ok(false);
                        }
                    }
                }
                Ok(true)
            })?;
        }
        Ok(larger)
    }
    /// Tell what the Flow's events after `after` and through `through` leave it at, and what
    /// they rely on, for those that it has. It reads none of them.
    pub(crate) fn describe(
        &self,
        flow: &str,
        after: &BigUint,
        through: &BigUint,
        mut take: impl FnMut(&[u8], Option<&Leases>),
    ) -> Result<()> {
        for file in &self.0 {
            each(file, flow, after, |entry| {
                let mut at = entry.after;
                let mut strength = entry.strength;
                for part in entry.parts {
                    let last = &at + part.count;
                    // All but the last leave it as it was.
                    if (&at).max(after) < (&(&last - 1u8)).min(through) {
                        take(&strength, part.leases.as_ref());
                    }
                    strength = part.strength.unwrap_or(strength);
                    if last > *after && last <= *through {
                        take(&strength, part.leases.as_ref());
                    }
                    at = last;
                }
                Ok(at < *through)
            })?;
        }
        Ok(())
    }
    /// Every Flow that it has any of, though BulkOrders may have those too.
    pub fn flows(&self) -> Result<BTreeSet<String>> {
        let mut flows = BTreeSet::new();
        for file in &self.0 {
            let mut start = vec![];
            while let Some((key, _)) = file.first(&*start..&[0xff], 1)?.pop() {
                let Some(Value::Text(flow)) = Tuple::read(&key)?.into_iter().next() else {
                    anyhow::bail!("an entry of the index without a Flow");
                };
                start = past(of(&flow));
                flows.insert(flow);
            }
        }
        Ok(flows)
    }
}

/// Entries at which to begin another file.
const FILE: usize = if cfg!(test) { 5 } else { 16384 };
#[derive(Default)]
struct File {
    database: Database,
    /// Where each of the Basin's events begins whose entries wait.
    waiting: VecDeque<BigUint>,
    count: usize,
    /// No event that it has any of begins here or after.
    end: BigUint,
}
/// The files that a server writes the index in.
#[derive(Default)]
pub struct Recent(Vec<File>);
impl Recent {
    pub(crate) fn index(&self) -> Index {
        Index(
            self.0
                .iter()
                .map(|file| file.database.layers().clone())
                .collect(),
        )
    }
    /// Whether all of its files can go on.
    pub(crate) fn usable(&self) -> bool {
        self.0.iter().all(|file| file.database.usable())
    }
    /// Add one of the Basin's events.
    pub(crate) fn add(&mut self, entries: &[Entry]) {
        let Some(first) = entries.first() else {
            return;
        };
        if self.0.last().is_none_or(|last| last.count >= FILE) {
            self.0.push(File::default());
        }
        let file = self.0.last_mut().expect("just added");
        file.end = &first.coordinate + 1u8;
        file.count += entries.len();
        file.waiting.push_back(first.coordinate.clone());
        let edits = entries.iter().map(Entry::write);
        let edits: Edits = edits.map(|(key, value)| (key, Some(value))).collect();
        file.database.push(Arc::new(edits));
    }
    /// Forget events from here on, which failed.
    pub(crate) fn undo(&mut self, coordinate: &BigUint) {
        for file in &mut self.0 {
            file.waiting.retain(|event| event < coordinate);
            file.database.forget(file.waiting.len());
            file.end = file.end.clone().min(coordinate.clone());
        }
    }
    /// Have files keep what is published, which is all before here.
    pub(crate) fn settle(&mut self, coordinate: &BigUint) -> Result<()> {
        for file in &mut self.0 {
            let left = (file.waiting.iter()).filter(|event| *event >= coordinate);
            file.database.settle(left.count())?;
            while file.waiting.len() > file.database.waiting() {
                file.waiting.pop_front();
            }
        }
        Ok(())
    }
    /// Forget files that have nothing from here on.
    pub(crate) fn covered(&mut self, coordinate: &BigUint) {
        self.0.retain(|file| file.end > *coordinate);
    }
}

/// How many of the latest events to remember the Flows of.
const REMEMBERED: usize = 64;
/// Which Flows the latest events append to.
#[derive(Clone, Default)]
pub struct Touched {
    events: VecDeque<Arc<BTreeSet<String>>>,
    last: BigUint,
}
impl Touched {
    /// Put an event here, in place of any here or after.
    pub(crate) fn put(&mut self, milestone: &BigUint, flows: BTreeSet<String>) {
        while self.last >= *milestone && self.events.pop_back().is_some() {
            self.last -= 1u8;
        }
        if &self.last + 1u8 != *milestone {
            self.events.clear();
        }
        self.last.clone_from(milestone);
        self.events.push_back(Arc::new(flows));
        if self.events.len() > REMEMBERED {
            self.events.pop_front();
        }
    }
    /// The Flows that events after `milestone` append to, if they are all remembered.
    pub fn since(&self, milestone: &BigUint) -> Option<BTreeSet<String>> {
        if *milestone >= self.last {
            return Some(BTreeSet::new());
        }
        let count = usize::try_from(&self.last - milestone).ok()?;
        let first = self.events.len().checked_sub(count)?;
        let flows = self.events.iter().skip(first);
        Some(flows.flat_map(|flows| flows.iter().cloned()).collect())
    }
}
