//! Entries in an engine, and those that wait to go into it.
//!
//! What is prepared may still be lost, and putting a few events into an engine at once takes less than each by
//! itself. So the edits of the latest wait in memory, and whoever reads finds them over what the engine has.
//! Nothing that fails before then is to be undone in a file.
use crate::engine::{Edits, Engine, Kind, Layers};
use anyhow::{Result, ensure};
use std::sync::Arc;

/// How much may wait once it is published: edits, of which one with a long value counts as several, and events
/// that have them.
const EDITS: usize = if cfg!(test) { 16 } else { 1024 };
const EVENTS: usize = if cfg!(test) { 3 } else { 16 };
fn weight(edits: &Edits) -> usize {
    let values = edits.values().flatten();
    edits.len() + values.map(|value| value.len() / 4096).sum::<usize>()
}

/// It has no file until something is published.
#[derive(Default)]
pub struct Database {
    engine: Option<Box<dyn Engine>>,
    layers: Layers,
}
impl Database {
    /// One that has what `engine` has.
    pub fn over(engine: Box<dyn Engine>) -> Result<Self> {
        let layers = Layers::of(engine.version()?);
        let engine = Some(engine);
        Ok(Self { engine, layers })
    }
    /// What it has now, whatever comes next.
    pub fn layers(&self) -> &Layers {
        &self.layers
    }
    /// Whether its engine can go on. If not, nothing more gets into its file.
    pub fn usable(&self) -> bool {
        self.engine.as_ref().is_none_or(|engine| engine.usable())
    }
    /// How many events' edits wait.
    pub fn waiting(&self) -> usize {
        self.layers.waiting().len()
    }
    /// Have another event's edits wait.
    pub fn push(&mut self, edits: Arc<Edits>) {
        self.layers = self.layers.with(edits);
    }
    /// Forget the edits of the last events, which failed, so that those of `left` wait.
    pub fn forget(&mut self, left: usize) {
        self.layers = self.layers.without(left);
    }
    /// All but the last `left` events that wait are published. Put those that are into the engine, if there is
    /// enough to do.
    pub fn settle(&mut self, left: usize) -> Result<()> {
        let waiting = self.layers.waiting();
        ensure!(left <= waiting.len(), "more events than wait");
        let published = &waiting[..waiting.len() - left];
        let edits: usize = published.iter().map(|edits| weight(edits)).sum();
        if edits < EDITS && published.len() < EVENTS {
            return Ok(());
        }
        let mut net = Edits::new();
        for edits in published {
            net.extend(
                edits
                    .iter()
                    .map(|(key, value)| (key.clone(), value.clone())),
            );
        }
        let engine = match &mut self.engine {
            Some(engine) => engine,
            none => none.insert(Kind::chosen()?.create()?),
        };
        // If this fails they wait still, and making them again does no harm, if that is possible.
        engine.apply(&net)?;
        let done = published.len();
        self.layers = self.layers.rebased(engine.version()?, done);
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::engine::{Image, Version};
    use proptest::{collection::vec, prelude::*};
    use std::{
        collections::BTreeMap,
        sync::atomic::{AtomicBool, Ordering},
    };

    /// An engine that, when told to, fails once it has done half of what it should.
    struct Faulty(Box<dyn Engine>, Arc<AtomicBool>);
    impl Engine for Faulty {
        fn version(&self) -> Result<Arc<dyn Version>> {
            self.0.version()
        }
        fn apply(&mut self, edits: &Edits) -> Result<()> {
            if !self.1.swap(false, Ordering::Relaxed) {
                return self.0.apply(edits);
            }
            let half = edits.iter().take(edits.len() / 2);
            self.0.apply(
                &half
                    .map(|(key, value)| (key.clone(), value.clone()))
                    .collect(),
            )?;
            anyhow::bail!("after half of it")
        }
        fn close(self: Box<Self>) -> Result<Image> {
            self.0.close()
        }
    }

    proptest! {
        #![proptest_config(ProptestConfig::with_cases(std::env::var("PROPTEST_CASES").ok().and_then(|c| c.parse().ok()).unwrap_or(32)))]
        /// However much is published by then, a database has all that was done and none that failed, little of what
        /// is published waits, and what was read stays as it was.
        #[test]
        fn what_fails_leaves_nothing(
            steps in vec((vec((0..9u8, prop::option::of(any::<u8>())), 0..9), 0..3usize, 0..4usize, any::<bool>()), 1..24),
        ) {
            let faulty = Arc::new(AtomicBool::new(false));
            let mut database = Database::over(Box::new(Faulty(Kind::chosen().unwrap().create().unwrap(), faulty.clone()))).unwrap();
            // What it has after each event, with the number of those that are published.
            let mut after = vec![BTreeMap::new()];
            let (mut published, mut held) = (0, vec![]);
            for (edits, failed, more, fails) in steps {
                let edits: BTreeMap<_, _> = edits.into_iter().map(|(key, value)| (vec![key], value)).collect();
                let mut all = after.last().unwrap().clone();
                for (key, value) in &edits {
                    match value {
                        Some(value) => all.insert(key.clone(), vec![*value]),
                        None => all.remove(key),
                    };
                }
                let edits = edits.into_iter().map(|(key, value)| (key, value.map(|value| vec![value])));
                database.push(Arc::new(edits.collect()));
                after.push(all);
                let failed = failed.min(after.len() - 1 - published);
                database.forget(database.waiting() - failed);
                after.truncate(after.len() - failed);
                published = after.len() - 1 - more.min(after.len() - 1 - published);
                let left = after.len() - 1 - published;
                faulty.store(fails, Ordering::Relaxed);
                let settled = database.settle(left);
                // Unless there was nothing to do, it was told to fail, and it can be done again.
                if settled.is_err() || faulty.swap(false, Ordering::Relaxed) {
                    prop_assert!(fails);
                    database.settle(left).unwrap();
                } else {
                    prop_assert!(!fails);
                }
                prop_assert!(database.waiting() < left + EVENTS);
                held.push((database.layers().clone(), after.last().unwrap().clone()));
                for (layers, all) in &held {
                    let found = layers.first(&[][..]..&[255][..], usize::MAX).unwrap();
                    prop_assert!(found.into_iter().eq(all.clone()));
                }
            }
        }
    }
}
