//! Tests of what the rules do to the Basin's rows together, and replays of their specs.
use crate::{
    collections::{self, Rows},
    commits,
    database::Database,
    engine,
    lexidecimal::Viewpoint,
    rows::{Changes, Value},
    store::{Draft, Read, Record, Scan},
};
use anyhow::{Result, ensure};
use std::{
    collections::{BTreeMap, BTreeSet},
    sync::{Arc, Mutex},
};

mod cleanup;
mod compaction;
pub(crate) mod deep;
mod heap;
mod mbt;

/// Rows that a test has rules change, without events.
pub(crate) struct Table(Mutex<Database>);
impl Table {
    /// Those that the first events add, whatever else they do.
    pub(crate) fn new() -> Result<Self> {
        let it = Self(Mutex::default());
        for group in collections::groups(true) {
            it.make(&collections::genesis(group)?)?;
        }
        Ok(it)
    }
    /// Those that are somewhere else, in a file of its own.
    pub(crate) fn of(rows: &Rows) -> Result<Self> {
        let (image, _) = collections::copy(rows)?;
        let database = Database::over(engine::open(image)?)?;
        Ok(Self(Mutex::new(database)))
    }
    fn make(&self, changes: &Changes) -> Result<()> {
        let edits = collections::edits(&self.rows(), &1u8.into(), changes)?;
        let mut database = self.0.lock().unwrap();
        database.push(Arc::new(edits));
        database.settle(0)
    }
    /// Those that it has now.
    pub(crate) fn rows(&self) -> Rows {
        Rows::of(self.0.lock().unwrap().layers().clone())
    }
    /// Make what a rule changes, or if it fails nothing.
    pub(crate) fn decide(&self, rule: impl FnOnce(&mut Draft<Rows>) -> Result<()>) -> Result<()> {
        let rows = self.rows();
        let mut draft = Draft::over(&rows);
        rule(&mut draft)?;
        self.make(&draft.finish())
    }
    /// Change every row of a collection.
    pub(crate) fn each(&self, of: &str, change: impl Fn(&mut Record) -> Result<()>) -> Result<()> {
        self.decide(|draft| {
            for mut record in all(draft, of)? {
                change(&mut record)?;
                draft.put(record)?;
            }
            Ok(())
        })
    }
}
impl Read for Table {
    fn get(&self, of: &str, key: &[Value]) -> Result<Option<Record>> {
        self.rows().get(of, key)
    }
    fn first(&self, scan: &Scan, limit: usize) -> Result<Vec<Record>> {
        self.rows().first(scan, limit)
    }
}
/// Every row of a collection, in order.
pub(crate) fn all(rows: &impl Read, of: &str) -> Result<Vec<Record>> {
    let it = collections::collection(of)?;
    let key = it.key.iter().map(|id| Ok(it.field(*id)?.name.as_str()));
    let key = key.collect::<Result<Vec<_>>>()?.join(" ");
    rows.first(&Scan::of(of, &key)?, usize::MAX)
}
impl Rows {
    pub(crate) fn latest(&self, flow: &str) -> Result<Option<Viewpoint>> {
        commits::latest(self, flow)
    }
    pub(crate) fn flow_revision(&self, flow: &str) -> Result<Option<uuid::Uuid>> {
        commits::revision(self, flow)
    }
    pub(crate) fn floor(&self, flow: &str) -> Result<Option<Vec<u8>>> {
        crate::erasure::floor(self, flow)
    }
    pub(crate) fn location(
        &self,
        flow: &str,
        viewpoint: &Viewpoint,
    ) -> Result<Option<commits::Location>> {
        commits::location(self, flow, viewpoint)
    }
}
