//! Where the Basin's latest events have those of its Flows.
//!
//! The events are in a `Spool`; this indexes them. Every server writes it as it prepares
//! or replays them, so no event or backup has the files. A backup covers whole files at a
//! time, which is how they go away.
use crate::{
    deltaflow::{Leases, Request, positive},
    lexidecimal,
    spool::{Piece, Spool},
    turso::{self, Branch, Rows, cow::View},
};
use anyhow::{Context, Result};
use num_bigint::BigUint;
use std::{
    collections::{BTreeMap, BTreeSet, VecDeque},
    ops::Range,
    sync::{Arc, OnceLock},
};
use turso_core::{Connection, Value};

pub(crate) const ID: &str = "recent.turso";
const SCHEMA: &str = "CREATE TABLE feeds (flow TEXT NOT NULL, lowest TEXT NOT NULL, highest TEXT NOT NULL, coordinate TEXT NOT NULL, ranges TEXT NOT NULL, strength BLOB NOT NULL, deltas BLOB NOT NULL, PRIMARY KEY (flow, highest));";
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
    fn highest(&self) -> BigUint {
        let counts = self.parts.iter().map(|part| part.count);
        &self.after + counts.sum::<u32>() + 1u8
    }
    /// Take what it has, and leave one for what follows.
    fn split(&mut self) -> Self {
        let next = Self {
            flow: self.flow.clone(),
            after: self.highest() - 1u8,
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

fn text(value: impl Into<String>) -> Value {
    Value::build_text(value.into())
}
fn run(conn: &Arc<Connection>, sql: &str, rows: impl Iterator<Item = Vec<Value>>) -> Result<()> {
    let mut statement = conn.prepare(sql)?;
    for row in rows {
        for (index, value) in row.into_iter().enumerate() {
            statement.bind_at((index + 1).try_into()?, value)?;
        }
        statement.run_ignore_rows()?;
        statement.reset()?;
    }
    Ok(())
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

fn insert(conn: &Arc<Connection>, entries: &[Entry]) -> Result<()> {
    let rows = entries.iter().map(|entry| {
        let ranges: Vec<_> = entry.ranges.iter().map(|r| (r.start, r.end)).collect();
        vec![
            text(&entry.flow),
            text(positive(&(&entry.after + 1u8))),
            text(positive(&entry.highest())),
            text(positive(&entry.coordinate)),
            text(serde_json::to_string(&ranges).expect("numbers")),
            Value::from_blob(entry.strength.clone()),
            Value::from_blob(pack(&entry.parts)),
        ]
    });
    let sql = "INSERT INTO feeds (flow, lowest, highest, coordinate, ranges, strength, deltas) VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7)";
    run(conn, sql, rows)
}
fn milestone(text: &str) -> Result<BigUint> {
    lexidecimal::decode(text)?
        .to_biguint()
        .context("a negative number in the index")
}
fn each(
    rows: &Rows,
    flow: &str,
    after: &BigUint,
    mut read: impl FnMut(Entry) -> Result<bool>,
) -> Result<()> {
    let sql = "SELECT lowest, coordinate, ranges, strength, deltas FROM feeds WHERE flow = ?1 AND highest > ?2 ORDER BY highest";
    let values = [text(flow), text(positive(&(after + 1u8)))];
    rows.each(sql, values, |row| {
        let (Value::Blob(strength), Value::Blob(parts)) = (row.get_value(3), row.get_value(4))
        else {
            anyhow::bail!("a strength and deltas must be blobs");
        };
        let ranges: Vec<(usize, usize)> = serde_json::from_str(row.get::<&str>(2)?)?;
        read(Entry {
            flow: flow.to_owned(),
            after: milestone(row.get::<&str>(0)?)? - 1u8,
            coordinate: milestone(row.get::<&str>(1)?)?,
            ranges: ranges.into_iter().map(|(a, b)| a..b).collect(),
            strength: strength.clone(),
            parts: unpack(parts)?,
        })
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

/// One version of a file.
struct Version {
    view: Arc<View>,
    rows: OnceLock<Rows>,
}
impl Version {
    fn of(view: Arc<View>) -> Arc<Self> {
        Arc::new(Self {
            view,
            rows: OnceLock::new(),
        })
    }
    fn rows(&self) -> Result<&Rows> {
        if self.rows.get().is_none() {
            let _ = self.rows.set(Rows::of(self.view.connect()?));
        }
        self.rows.get().context("just set")
    }
}

/// The index as it is after one of the Basin's events. The oldest file is the first.
#[derive(Clone, Default)]
pub struct Index(Vec<Arc<Version>>);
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
            each(file.rows()?, flow, &last.clone(), |entry| {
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
            each(file.rows()?, flow, after, |entry| {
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
            let sql = "SELECT DISTINCT flow FROM feeds";
            flows.extend(
                file.rows()?
                    .select(sql, [], |row| Ok(row.get::<String>(0)?))?,
            );
        }
        Ok(flows)
    }
}

/// Entries at which to begin another file.
const FILE: usize = if cfg!(test) { 5 } else { 16384 };
struct File {
    branch: Branch,
    version: Arc<Version>,
    count: usize,
    /// No event that it has any of begins here or after.
    end: BigUint,
}
impl File {
    fn new() -> Result<Self> {
        let genesis = turso::State::genesis_schema(ID, SCHEMA)?;
        let view = genesis.view()?.clone();
        Ok(Self {
            branch: Branch::of(view.clone(), ID)?,
            version: Version::of(view),
            count: 0,
            end: BigUint::ZERO,
        })
    }
    /// Make its next version, or go on from this one.
    fn change(&mut self, change: impl FnOnce(&Arc<Connection>) -> Result<()>) -> Result<()> {
        let changed = self.branch.transaction(change);
        match changed.and_then(|()| self.branch.snapshot()) {
            Ok(view) => {
                self.version = Version::of(view);
                Ok(())
            }
            Err(error) => {
                self.branch = Branch::of(self.version.view.clone(), ID)?;
                Err(error)
            }
        }
    }
}
/// The files that a server writes the index in.
#[derive(Default)]
pub struct Recent(Vec<File>);
impl Recent {
    pub(crate) fn index(&self) -> Index {
        Index(self.0.iter().map(|file| file.version.clone()).collect())
    }
    /// Add one of the Basin's events.
    pub(crate) fn add(&mut self, entries: &[Entry]) -> Result<()> {
        let Some(first) = entries.first() else {
            return Ok(());
        };
        if self.0.last().is_none_or(|last| last.count >= FILE) {
            self.0.push(File::new()?);
        }
        let file = self.0.last_mut().context("just added")?;
        file.end = &first.coordinate + 1u8;
        file.count += entries.len();
        file.change(|conn| insert(conn, entries))
    }
    /// Forget events from here on, which failed.
    pub(crate) fn undo(&mut self, coordinate: &BigUint) -> Result<()> {
        for file in self.0.iter_mut().filter(|file| file.end > *coordinate) {
            let sql = "DELETE FROM feeds WHERE coordinate >= ?1";
            let row = vec![text(positive(coordinate))];
            file.change(|conn| run(conn, sql, std::iter::once(row)))?;
            file.end.clone_from(coordinate);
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
