//! A database that events change, one after another.
use super::*;
use crate::{batch::Draft, rows::Changes};
use num_bigint::BigUint;
use std::sync::atomic::{AtomicUsize, Ordering};

/// How many changed rows may not be in a database's file. The engine has all their versions in memory, and
/// looks through those of one row one by one.
const AHEAD: usize = if cfg!(test) { 16 } else { 256 };

pub(crate) struct Savepoint(Arc<cow::View>);
pub struct Writer {
    state: State,
    /// The Milestone of the last event that changed it, or zero if none has.
    cursor: BigUint,
    store: Arc<cow::Store>,
    /// How many rows it has changed that aren't in its file yet, at least one for each event.
    ahead: AtomicUsize,
}
impl std::ops::Deref for Writer {
    type Target = State;
    fn deref(&self) -> &State {
        &self.state
    }
}
impl Writer {
    /// One that no event has changed.
    pub(crate) fn genesis(name: &str, schema: &str) -> Result<Self> {
        Self::resume(State::genesis_schema(name, schema)?)
    }
    /// Go on from `state`, in the file that has it.
    pub fn resume(state: State) -> Result<Self> {
        let view = state.view()?.clone();
        // Its connection must not see the file change.
        drop(state);
        match view.latest() {
            Some(store) => Self::over(store),
            None => Self::over(cow::Store::fork(view)?),
        }
    }
    fn over(store: Arc<cow::Store>) -> Result<Self> {
        let native = Native::connect(&store)?;
        native.conn.pragma_update("cache_size", -2048)?;
        let state = State {
            rows: Rows::of(native.conn.clone()),
            view: None,
            native,
        };
        Ok(Self {
            cursor: state.milestone()?.parse()?,
            state,
            store,
            ahead: AtomicUsize::new(0),
        })
    }
    /// Its name.
    pub(crate) fn name(&self) -> &str {
        self.store.name()
    }
    pub fn cursor(&self) -> &BigUint {
        &self.cursor
    }
    /// Whether no event has changed it, so that its first has to say all that is there.
    pub(crate) fn is_new(&self) -> bool {
        self.cursor == BigUint::ZERO
    }
    /// Every row, as if it had none before.
    pub fn contents(&self) -> Result<Changes> {
        super::rows::all(self.name(), self.connection())
    }
    /// All of its bytes, to compare.
    pub fn image(&self) -> Result<Vec<u8>> {
        self.snapshot()?.image()
    }
    /// What it is now, whatever comes next.
    pub fn snapshot(&self) -> Result<Arc<cow::View>> {
        if self.ahead.load(Ordering::Relaxed) > 0 {
            self.checkpoint()?;
        }
        self.store.pin()
    }
    pub(super) fn checkpoint(&self) -> Result<()> {
        self.state.native.checkpoint()?;
        self.store.seal();
        self.ahead.store(0, Ordering::Relaxed);
        Ok(())
    }
    #[cfg(test)]
    pub(crate) fn fail_checkpoint_after(&self, writes: usize) {
        self.store.fail_after(writes);
    }
    pub(crate) fn savepoint(&self) -> Result<Savepoint> {
        Ok(Savepoint(self.snapshot()?))
    }
    pub(crate) fn restore(savepoint: Savepoint) -> Result<Self> {
        Self::over(cow::Store::fork(savepoint.0)?)
    }

    // What a leader does.

    /// Have a rule make the change that the event after `base` has, and return its rows.
    pub(crate) fn decide(
        &mut self,
        base: &BigUint,
        rule: impl FnOnce(&mut crate::store::Draft<Rows>) -> Result<()>,
    ) -> Result<Changes> {
        self.settled_at(base)?;
        self.decide_at(&(base + 1u8), rule)
    }
    /// As `decide`, for a database that not every event changes.
    pub(crate) fn decide_at(
        &mut self,
        milestone: &BigUint,
        rule: impl FnOnce(&mut crate::store::Draft<Rows>) -> Result<()>,
    ) -> Result<Changes> {
        let mut draft = crate::store::Draft::over(&self.state.rows);
        rule(&mut draft)?;
        let mut changes = draft.finish();
        if self.is_new() {
            let mut all = self.contents()?;
            for (at, (_, after)) in changes.rows {
                match after {
                    Some(_) => all.rows.insert(at, (None, after)),
                    None => all.rows.remove(&at),
                };
            }
            changes = all;
        }
        self.make(milestone, &changes)?;
        Ok(changes)
    }
    fn settled_at(&self, base: &BigUint) -> Result<()> {
        ensure!(self.cursor == *base, "unpublished database transaction");
        Ok(())
    }
    fn advance(&self, milestone: &BigUint) -> Result<()> {
        let milestone = Value::build_text(milestone.to_string());
        let sql = "UPDATE basin SET milestone=?1 WHERE id=1";
        self.state.rows.each(sql, [milestone], |_| Ok(true))
    }
    pub(crate) fn prepare_promotion(
        &mut self,
        base: &BigUint,
        command: &crate::promotion::Command,
    ) -> Result<Option<Changes>> {
        self.settled_at(base)?;
        let changes = crate::promotion::decide(&self.state.rows, command)?;
        if let Some(changes) = &changes {
            self.make(&(base + 1u8), changes)?;
        }
        Ok(changes)
    }
    pub(crate) fn prepare_heap(
        &mut self,
        base: &BigUint,
        request: &crate::heap::Request,
    ) -> Result<(
        Option<(crate::heap::Command, Changes)>,
        crate::heap::Outcome,
    )> {
        self.settled_at(base)?;
        let (command, outcome) = self.plan_heap(request)?;
        let Some(command) = command else {
            return Ok((None, outcome));
        };
        let changes = self.decide(base, |draft| crate::reservation::reserve(draft, &command))?;
        Ok((Some((command, changes)), outcome))
    }
    pub(crate) fn prepare_cleanup(
        &mut self,
        base: &BigUint,
        command: crate::cleanup::Command,
    ) -> Result<Option<Changes>> {
        self.settled_at(base)?;
        let changes = crate::cleanup::decide(&self.state.rows, &command)?;
        if let Some(changes) = &changes {
            self.make(&(base + 1u8), changes)?;
        }
        Ok(changes)
    }
    /// Make what a rule has decided as the event at `milestone`, as a server that replays it does.
    fn make(&mut self, milestone: &BigUint, changes: &Changes) -> Result<()> {
        ensure!(*milestone > self.cursor, "an event that came before");
        if let Err(error) = self.follow(milestone, changes) {
            self.undo();
            return Err(error);
        }
        self.keep(milestone, changes.rows.len())
    }
    /// Do what a draft of the next event has.
    pub(crate) fn prepare_batch(
        &mut self,
        base: &BigUint,
        draft: &Draft,
        ranges: &[crate::event::BlobRange],
    ) -> Result<Changes> {
        ensure!(!draft.commands().is_empty(), "empty command batch");
        let at = crate::cleanup::now()?;
        self.decide(base, |rows| draft.decide(rows, &(base + 1u8), ranges, &at))
    }
    // What a server that replays does.

    /// Begin to change the rows as the event at `milestone` did. It can be read here at once, and has to
    /// be kept or undone.
    pub(crate) fn follow(&self, milestone: &BigUint, changes: &Changes) -> Result<()> {
        let conn = self.connection();
        conn.execute("BEGIN CONCURRENT")?;
        if self.is_new() {
            super::rows::clear(self.name(), &self.state.rows)?;
        }
        super::rows::replay(changes, self.name(), &self.state.rows)?;
        self.advance(milestone)
    }
    pub(crate) fn undo(&self) {
        // There may be nothing to undo.
        let _ = self.connection().execute("ROLLBACK");
    }
    /// Keep the changes of an event of this many rows.
    pub(crate) fn keep(&mut self, milestone: &BigUint, rows: usize) -> Result<()> {
        self.connection().execute("COMMIT")?;
        self.cursor = milestone.clone();
        let ahead = self.ahead.get_mut();
        *ahead += rows.max(1);
        if *ahead >= AHEAD {
            self.checkpoint()?;
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{
        auth,
        store::{Read, Record, Scan, texts},
    };
    use proptest::prelude::*;

    /// What to do to a table with a unique index: give a key this verifier, which another may have, and a
    /// name of this length, or delete it, if it is there.
    #[derive(Clone, Debug)]
    enum Step {
        Put(u8, u8, usize),
        Delete(u8),
    }
    fn step() -> impl Strategy<Value = Step> {
        // Some rows are longer than a page.
        let length = prop_oneof![9 => 0usize..300, 1 => 0usize..40_000];
        prop_oneof![
            3 => (0..40u8, 0..40u8, length).prop_map(|(key, verifier, length)| Step::Put(key, verifier, length)),
            1 => (0..40u8).prop_map(Step::Delete),
        ]
    }
    fn make(draft: &mut crate::store::Draft<Rows>, steps: &[Step]) -> Result<()> {
        for step in steps {
            match step {
                Step::Put(key, verifier, length) => {
                    let verifier = verifier.to_string();
                    let keys = Scan::of("api_keys", "verifier")?.with(texts([&verifier]));
                    for other in draft.first(&keys, 1)? {
                        draft.delete(&other)?;
                    }
                    let mut row = Record::new("api_keys", texts([&key.to_string()]))?;
                    row.set("verifier", &verifier)?;
                    row.set("name", &"x".repeat(*length))?;
                    row.set("attributes", "{}")?;
                    row.set_int("disabled", 0)?;
                    draft.put(row)?;
                }
                Step::Delete(key) => {
                    draft.delete(&Record::new("api_keys", texts([&key.to_string()]))?)?;
                }
            }
        }
        Ok(())
    }
    /// A database that was loaded is as large as it is, so it isn't copied to be changed.
    #[test]
    fn a_loaded_database_goes_on_in_its_file() -> Result<()> {
        let image = Writer::genesis(auth::ID, auth::SCHEMA)?.image()?;
        let loaded = State::named(auth::ID, &image)?;
        let path = loaded.view()?.path().to_owned();
        let mut writer = Writer::resume(loaded)?;
        writer.decide_at(&1u8.into(), |draft| make(draft, &[Step::Put(1, 1, 1)]))?;
        assert_eq!(writer.snapshot()?.path(), path);
        Ok(())
    }
    proptest! {
        #![proptest_config(ProptestConfig::with_cases(std::env::var("PROPTEST_CASES").ok().and_then(|c| c.parse().ok()).unwrap_or(32)))]
        /// Whatever a leader does to its rows, one that follows has the same after each event, with sound
        /// files, and has what it had after one that it undoes. Its snapshots stay as they were.
        #[test]
        fn followers_have_the_rows_of_the_leader(
            events in prop::collection::vec((prop::collection::vec(step(), 0..12), 1..5u8, any::<bool>(), any::<bool>()), 1..12),
        ) {
            let genesis = || Writer::genesis(auth::ID, auth::SCHEMA).unwrap();
            let (mut leader, mut follower) = (genesis(), genesis());
            let mut milestone = BigUint::ZERO;
            let mut seen = vec![];
            for (steps, later, undone, read) in events {
                milestone += later;
                let failed = leader.decide_at(&milestone, |draft| {
                    make(draft, &steps)?;
                    anyhow::bail!("after every write")
                });
                prop_assert!(failed.is_err());
                let changes = leader.decide_at(&milestone, |draft| make(draft, &steps)).unwrap();
                if undone {
                    let before = follower.contents().unwrap();
                    follower.follow(&milestone, &changes).unwrap();
                    follower.undo();
                    prop_assert_eq!(follower.contents().unwrap(), before);
                }
                follower.follow(&milestone, &changes).unwrap();
                follower.keep(&milestone, changes.rows.len()).unwrap();
                prop_assert!(follower.ahead.load(Ordering::Relaxed) < AHEAD);
                let contents = leader.contents().unwrap();
                prop_assert_eq!(&follower.contents().unwrap(), &contents);
                if read {
                    seen.push((follower.snapshot().unwrap(), milestone.to_string(), contents));
                }
            }
            seen.push((follower.snapshot().unwrap(), milestone.to_string(), leader.contents().unwrap()));
            for (view, milestone, contents) in seen {
                let found = State::at(view).unwrap();
                prop_assert_eq!(found.milestone().unwrap(), milestone);
                prop_assert_eq!(super::super::rows::all(auth::ID, found.connection()).unwrap(), contents);
                let sound = found.connection().pragma_query("integrity_check").unwrap();
                prop_assert_eq!(sound, vec![vec![Value::build_text("ok")]]);
            }
        }
    }
}
