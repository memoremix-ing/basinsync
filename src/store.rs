//! How rules read rows and change them, whatever engine has them.
//!
//! A rule reads one version through `Read`, and makes its changes in a `Draft` of the next. It does no I/O
//! of its own, and what it decides is what the event has.
use crate::rows::{Changes, Collection, Key, Row, Value};
use anyhow::{Context, Result, ensure};
use std::{cmp::Ordering, collections::BTreeMap};

/// One version of the rows.
pub trait Read {
    fn get(&self, of: &str, key: &[Value]) -> Result<Option<Record>>;
    /// The first rows of a scan, in its order or, if it goes back, the reverse.
    fn first(&self, scan: &Scan, limit: usize) -> Result<Vec<Record>>;
    /// Pass the rows of a scan for as long as `more` says, a page at a time.
    fn pass(&self, scan: &Scan, mut more: impl FnMut(Record) -> Result<bool>) -> Result<()>
    where
        Self: Sized,
    {
        let mut next = scan.clone();
        loop {
            let page = self.first(&next, PAGE)?;
            let Some(last) = page.last() else {
                return Ok(());
            };
            next.start = last.place(&scan.by)?.split_off(scan.with.len());
            next.inclusive = false;
            for record in page {
                if !more(record)? {
                    return Ok(());
                }
            }
        }
    }
}
/// How many rows to read at once where there may be many.
const PAGE: usize = if cfg!(test) { 2 } else { 256 };

/// The values of a key or an index whose fields are all text.
pub fn texts<const N: usize>(values: [&str; N]) -> Key {
    values.map(|value| Value::Text(value.into())).into()
}

/// A row and its key.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Record {
    pub of: &'static Collection,
    pub key: Key,
    pub row: Row,
}
impl Record {
    /// A row that has only its key yet.
    pub fn new(of: &str, key: Key) -> Result<Self> {
        let (of, row) = (crate::turso::rows::collection(of)?, Row::new());
        Ok(Self { of, key, row })
    }
    fn value(&self, id: u32) -> Result<&Value> {
        if let Some(at) = self.of.key.iter().position(|key| *key == id) {
            return self.key.get(at).context("a short key");
        }
        let default = &self.of.field(id)?.default;
        Ok(self.row.get(&id).unwrap_or(default))
    }
    pub fn text(&self, field: &str) -> Result<&str> {
        match self.value(self.of.named(field)?.id)? {
            Value::Text(text) => Ok(text),
            other => anyhow::bail!("{}.{field} is {other:?}", self.of.name),
        }
    }
    /// None if it is null.
    pub fn optional(&self, field: &str) -> Result<Option<&str>> {
        match self.value(self.of.named(field)?.id)? {
            Value::Null => Ok(None),
            _ => self.text(field).map(Some),
        }
    }
    /// None if it is null.
    pub fn bytes(&self, field: &str) -> Result<Option<&[u8]>> {
        match self.value(self.of.named(field)?.id)? {
            Value::Null => Ok(None),
            Value::Bytes(bytes) => Ok(Some(bytes)),
            other => anyhow::bail!("{}.{field} is {other:?}", self.of.name),
        }
    }
    pub fn int(&self, field: &str) -> Result<i64> {
        match self.value(self.of.named(field)?.id)? {
            Value::Int(n) => Ok(*n),
            other => anyhow::bail!("{}.{field} is {other:?}", self.of.name),
        }
    }
    pub fn set(&mut self, field: &str, text: &str) -> Result<()> {
        self.fill(field, "text", Value::Text(text.into()))
    }
    pub fn set_int(&mut self, field: &str, n: i64) -> Result<()> {
        self.fill(field, "int", Value::Int(n))
    }
    pub fn set_bytes(&mut self, field: &str, bytes: &[u8]) -> Result<()> {
        self.fill(field, "bytes", Value::Bytes(bytes.into()))
    }
    fn fill(&mut self, field: &str, kind: &str, value: Value) -> Result<()> {
        let field = self.of.named(field)?;
        ensure!(
            field.kind == kind && !self.of.key.contains(&field.id),
            "{}.{} can't be set to a {kind}",
            self.of.name,
            field.name
        );
        // A row leaves out what is its default.
        if value == field.default {
            self.row.remove(&field.id);
        } else {
            self.row.insert(field.id, value);
        }
        Ok(())
    }
    fn place(&self, by: &[u32]) -> Result<Vec<Value>> {
        by.iter().map(|id| self.value(*id).cloned()).collect()
    }
}

/// Rows in the order of their key, or of an index and then their key.
#[derive(Clone, Debug)]
pub struct Scan {
    pub of: &'static Collection,
    /// The fields that it is ordered by.
    pub by: Vec<u32>,
    /// What the first of those are in every row of it.
    pub with: Vec<Value>,
    /// It begins at the rows whose next fields are these, or where those would be.
    pub start: Vec<Value>,
    /// Whether it has those rows too.
    pub inclusive: bool,
    /// Whether it goes back from there.
    pub back: bool,
    /// A field that its rows may lack although they have it, as it may be long.
    pub without: Option<u32>,
}
/// The fields of a collection's key, and of each of its indexes.
fn orders(of: &Collection) -> impl Iterator<Item = &Vec<u32>> {
    std::iter::once(&of.key).chain(of.indexes.iter().map(|index| &index.fields))
}
/// An order's fields and then the rest of the key, so that no two rows are at one place.
fn whole(of: &Collection, order: &[u32]) -> Vec<u32> {
    let rest = of.key.iter().filter(|id| !order.contains(id));
    order.iter().chain(rest).copied().collect()
}
impl Scan {
    /// Of a collection, by the fields of its key or of an index that it has.
    pub fn of(name: &str, by: &str) -> Result<Self> {
        let of = crate::turso::rows::collection(name)?;
        let fields = by.split(' ').map(|name| Ok(of.named(name)?.id));
        let fields: Vec<_> = fields.collect::<Result<_>>()?;
        ensure!(
            orders(of).any(|order| *order == fields),
            "{name} has no such index"
        );
        let by = whole(of, &fields);
        Ok(Self {
            of,
            by,
            with: vec![],
            start: vec![],
            inclusive: true,
            back: false,
            without: None,
        })
    }
    pub fn with(self, with: Vec<Value>) -> Self {
        Self { with, ..self }
    }
    /// Only what is after all rows whose next fields are these, if any are given.
    pub fn after(self, start: Vec<Value>) -> Self {
        Self {
            inclusive: start.is_empty(),
            start,
            ..self
        }
    }
    /// Only those rows and what is after them.
    pub fn from(self, start: Vec<Value>) -> Self {
        Self { start, ..self }
    }
    /// Only those rows and what is before them, from the last to the first.
    pub fn through(self, start: Vec<Value>) -> Self {
        Self {
            start,
            back: true,
            ..self
        }
    }
    /// Rows that may lack this field, which has no default and isn't part of the order.
    pub fn without(self, field: &str) -> Result<Self> {
        let without = Some(self.of.named(field)?.id);
        Ok(Self { without, ..self })
    }
    /// Whether it has the rows at a place that begins with its `with`.
    fn has(&self, place: &[Value]) -> bool {
        let next = &place[self.with.len()..][..self.start.len()];
        match next.cmp(&self.start) {
            Ordering::Equal => self.inclusive,
            Ordering::Less => self.back,
            Ordering::Greater => !self.back,
        }
    }
}

/// A version, and changes to it that nobody else sees yet.
pub struct Draft<'a, R> {
    base: &'a R,
    changes: Changes,
    /// Where each row that it changes was and is, in every order of its collection, and its key. So a scan
    /// passes only what is changed of its own rows.
    places: BTreeMap<(u32, Vec<u32>), BTreeMap<Vec<Value>, Key>>,
}
impl<'a, R: Read> Draft<'a, R> {
    pub fn over(base: &'a R) -> Self {
        Self {
            base,
            changes: Changes::default(),
            places: BTreeMap::new(),
        }
    }
    pub fn put(&mut self, record: Record) -> Result<()> {
        self.change(record.of, record.key, Some(record.row))
    }
    pub fn delete(&mut self, record: &Record) -> Result<()> {
        self.change(record.of, record.key.clone(), None)
    }
    fn change(&mut self, of: &'static Collection, key: Key, after: Option<Row>) -> Result<()> {
        let at = (of.id, key);
        let before = match self.changes.rows.remove(&at) {
            Some((before, was)) => {
                for row in [&before, &was] {
                    self.index(of, &at.1, row, false)?;
                }
                before
            }
            None => self.base.get(&of.name, &at.1)?.map(|found| found.row),
        };
        if before != after {
            for row in [&before, &after] {
                self.index(of, &at.1, row, true)?;
            }
            self.changes.rows.insert(at, (before, after));
        }
        Ok(())
    }
    fn index(
        &mut self,
        of: &'static Collection,
        key: &Key,
        row: &Option<Row>,
        add: bool,
    ) -> Result<()> {
        let Some(row) = row.clone() else {
            return Ok(());
        };
        let key = key.clone();
        let record = Record { of, key, row };
        for order in orders(of) {
            let by = whole(of, order);
            let place = record.place(&by)?;
            let places = self.places.entry((of.id, by)).or_default();
            match add {
                true => places.insert(place, record.key.clone()),
                false => places.remove(&place),
            };
        }
        Ok(())
    }
    /// All of its changes, net.
    pub fn finish(self) -> Changes {
        self.changes
    }
}
impl<R: Read> Read for Draft<'_, R> {
    fn get(&self, of: &str, key: &[Value]) -> Result<Option<Record>> {
        let of = crate::turso::rows::collection(of)?;
        let key = key.to_vec();
        let at = (of.id, key);
        match self.changes.rows.get(&at) {
            Some((_, after)) => Ok(after.clone().map(|row| Record { of, key: at.1, row })),
            None => self.base.get(&of.name, &at.1),
        }
    }
    fn first(&self, scan: &Scan, limit: usize) -> Result<Vec<Record>> {
        let of = scan.of;
        let places = self.places.get(&(of.id, scan.by.clone()));
        let start = match scan.back {
            true => scan.with.clone(),
            false => [scan.with.as_slice(), &scan.start].concat(),
        };
        let changed = (places.into_iter())
            .flat_map(|places| places.range(start.clone()..))
            .take_while(|(place, _)| {
                place.starts_with(&scan.with) && !(scan.back && !scan.has(place))
            })
            .filter(|(place, _)| scan.has(place));
        let mut changed: Vec<_> = changed.collect();
        if scan.back {
            changed.reverse();
        }
        let (mut gone, mut new) = (0, vec![]);
        for (place, key) in changed {
            // Nothing after these is wanted, and there may be many.
            if new.len() >= limit {
                break;
            }
            let (before, after) = &self.changes.rows[&(of.id, key.clone())];
            let here = |row: &Option<Row>| -> Result<Option<Record>> {
                let (key, row) = (key.clone(), row.clone());
                let Some(record) = row.map(|row| Record { of, key, row }) else {
                    return Ok(None);
                };
                Ok((record.place(&scan.by)? == *place).then_some(record))
            };
            gone += usize::from(here(before)?.is_some());
            new.extend(here(after)?.map(|record| (place.clone(), record)));
        }
        // As many more as may be gone before those.
        for record in self.base.first(scan, limit.saturating_add(gone))? {
            let at = (of.id, record.key);
            if !self.changes.rows.contains_key(&at) {
                let record = Record {
                    key: at.1,
                    ..record
                };
                new.push((record.place(&scan.by)?, record));
            }
        }
        new.sort_by(|a, b| a.0.cmp(&b.0));
        if scan.back {
            new.reverse();
        }
        new.truncate(limit);
        Ok(new.into_iter().map(|(_, record)| record).collect())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::turso::{self, writer::Writer};
    use proptest::{prelude::*, test_runner::TestRunner};

    /// Each has a key of two fields and an index: of a field that isn't in the key and then all that is, or of
    /// the key's last field.
    const ORDERS: [(&str, &str); 4] = [
        ("sweeping_tasks", "flow viewpoint"),
        ("sweeping_tasks", "prioritized flow viewpoint"),
        ("userspace_edges", "node retainer"),
        ("userspace_edges", "retainer node"),
    ];
    /// A few texts, one of which begins another, and one of which is empty.
    fn value() -> impl Strategy<Value = Value> {
        prop::sample::select(vec!["", "a", "a\u{1}", "ab", "b"])
            .prop_map(|text| Value::Text(text.into()))
    }
    /// A row to put or delete, by its collection, its key, and another field that only some have.
    fn step() -> impl Strategy<Value = (bool, [Value; 2], Option<Value>)> {
        let key = [value(), value()];
        (any::<bool>(), key, prop::option::weighted(0.7, value()))
    }
    /// A scan that has those of these rows for which it holds how the one place compares with the other.
    type Way = (fn(Scan, Vec<Value>) -> Scan, fn(Ordering) -> bool);
    const WAYS: [Way; 3] = [
        (Scan::after, Ordering::is_gt),
        (Scan::from, Ordering::is_ge),
        (Scan::through, Ordering::is_le),
    ];
    /// An order, the fields that are given, how many of those say where to begin and in which way, and a limit.
    type Asked = (usize, Vec<Value>, usize, usize, usize);
    fn scan() -> impl Strategy<Value = Asked> {
        let given = prop::collection::vec(value(), 0..4);
        let way = 0..WAYS.len();
        (0..ORDERS.len(), given, 0..4usize, way, 0..9usize)
    }
    type Rows = BTreeMap<(&'static str, Key), Record>;

    fn take(draft: &mut Draft<impl Read>, all: &mut Rows, steps: &[Step]) -> Result<()> {
        for (tasks, key, more) in steps {
            let name = if *tasks {
                "sweeping_tasks"
            } else {
                "userspace_edges"
            };
            // That an edge points onwards is a rule of its own.
            let key = match tasks {
                true => key.to_vec(),
                false => vec![Value::Text(format!("z{:?}", key[0])), key[1].clone()],
            };
            let of = turso::rows::collection(name)?;
            let at = (of.name.as_str(), key.clone());
            let mut record = Record {
                of,
                key,
                row: Row::new(),
            };
            match more {
                Some(Value::Text(more)) => {
                    if *tasks {
                        record.set("prioritized", more)?;
                    }
                    draft.put(record.clone())?;
                    all.insert(at, record);
                }
                _ => {
                    draft.delete(&record)?;
                    all.remove(&at);
                }
            }
        }
        Ok(())
    }
    type Step = (bool, [Value; 2], Option<Value>);

    /// That `rows` answers as a list of all rows does.
    fn agree(rows: &impl Read, all: &Rows, scans: &[Asked]) -> Result<()> {
        for ((name, key), record) in all {
            ensure!(
                rows.get(name, key)?.as_ref() == Some(record),
                "another {key:?}"
            );
        }
        for (order, given, start, way, limit) in scans {
            let (name, by) = ORDERS[*order];
            let mut scan = Scan::of(name, by)?;
            let given = &given[..given.len().min(scan.by.len())];
            let (with, start) = given.split_at(given.len() - given.len().min(*start));
            let (begin, is_in) = WAYS[*way];
            scan = begin(scan.with(with.into()), start.into());
            let key = scan.by.iter().map(|id| scan.of.field(*id));
            let key = key
                .map(|field| Ok(field?.name.as_str()))
                .collect::<Result<Vec<_>>>()?;
            let mut wanted = vec![];
            for record in all.values().filter(|record| record.of.name == name) {
                let place = key.iter().map(|field| record.text(field));
                let place = texts_of(place.collect::<Result<Vec<_>>>()?);
                let (first, rest) = place.split_at(with.len());
                let past = is_in(rest[..start.len()].cmp(start));
                if first == with && (past || start.is_empty()) {
                    wanted.push((place.clone(), record));
                }
            }
            wanted.sort_by(|a, b| a.0.cmp(&b.0));
            if scan.back {
                wanted.reverse();
            }
            let wanted = wanted.into_iter().map(|(_, record)| record).take(*limit);
            let found = rows.first(&scan, *limit)?;
            ensure!(
                found.iter().eq(wanted),
                "{name} by {by}: {scan:?} found {found:?}"
            );
        }
        Ok(())
    }
    fn texts_of(texts: Vec<&str>) -> Vec<Value> {
        texts
            .into_iter()
            .map(|text| Value::Text(text.into()))
            .collect()
    }

    /// Whatever a rule has changed in its draft, it reads the same as once that is in the database.
    #[test]
    fn drafts_read_as_what_they_become() {
        let cases = std::env::var("PROPTEST_CASES")
            .ok()
            .and_then(|c| c.parse().ok());
        let config = ProptestConfig::with_cases(cases.unwrap_or(64));
        // One database for all, as opening it takes longer than a case.
        let writer = Writer::genesis(turso::ID, turso::SCHEMA).unwrap();
        let conn = writer.connection();
        let rows = turso::Rows::of(conn.clone());
        let drafts = prop::collection::vec(prop::collection::vec(step(), 0..24), 1..4);
        let scans = prop::collection::vec(scan(), 12);
        let case = |(drafts, scans): (Vec<Vec<Step>>, Vec<_>)| {
            let mut all = Rows::new();
            for steps in drafts {
                let mut before = all.clone();
                turso::rows::decide(turso::ID, conn, |draft| {
                    take(draft, &mut all, &steps)?;
                    agree(draft, &all, &scans)
                })?;
                agree(&rows, &all, &scans)?;
                // One that fails changes nothing.
                let failed = turso::rows::decide(turso::ID, conn, |draft| {
                    take(draft, &mut before, &steps[..steps.len() / 2])?;
                    anyhow::bail!("after every change")
                });
                ensure!(failed.is_err());
                agree(&rows, &all, &[])?;
            }
            Ok(())
        };
        let mut runner = TestRunner::new(config);
        let done = runner.run(&(drafts, scans), |input| {
            conn.execute("BEGIN CONCURRENT").unwrap();
            let done: Result<()> = case(input);
            conn.execute("ROLLBACK").unwrap();
            done.map_err(|error| TestCaseError::fail(format!("{error:#}")))
        });
        done.unwrap();
    }
}
