//! Branches of Flows: new ones that go on from a point in another's history.
use crate::{
    erasure, heap,
    lexidecimal::{Viewpoint, from_natural, natural},
    store::{Draft, Read, Record, Scan, texts},
};
use anyhow::{Result, ensure};
use num_bigint::BigUint;

/// Where a branch came from.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Origin {
    pub source: String,
    /// Of the last of the source's events that it includes.
    pub milestone: BigUint,
    /// The Viewpoint of the source's last marker that covers no more than that, or zero
    /// without one, for as long as what follows it is kept for the branch.
    pub base: Option<Viewpoint>,
}
/// A branch to be made.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Made {
    pub origin: Origin,
    /// How strong it is before its first event.
    pub strength: Vec<u8>,
}

/// A request to make a branch.
#[derive(Clone, Debug)]
pub struct Command {
    pub destination: String,
    pub source: String,
    /// `None` for the latest there is.
    pub milestone: Option<BigUint>,
    pub at: String,
}
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Refusal {
    Exists,
    NoSource,
    Compacted,
    /// The source has no event after this one.
    TooHigh(BigUint),
}

/// What a branch without a marker holds on to.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Lock {
    /// The branch.
    pub destination: String,
    pub milestone: BigUint,
    pub base: Viewpoint,
    pub created: String,
}
#[derive(Debug)]
pub struct Page<T> {
    pub found: Vec<T>,
    /// What to go on after, if there is more.
    pub next: Option<String>,
}
impl<T> Default for Page<T> {
    fn default() -> Self {
        Self {
            found: vec![],
            next: None,
        }
    }
}

/// The lock that a branch has, if it has one.
pub(crate) fn lock(rows: &impl Read, destination: &str) -> Result<Option<Record>> {
    rows.get("flow_locks", &texts([&heap::branch_holder(destination)]))
}
/// The lowest Milestone from `after` on, and before `until`, that is locked.
pub(crate) fn locked(
    rows: &impl Read,
    target: &str,
    (after, until): (&BigUint, &BigUint),
) -> Result<Option<BigUint>> {
    let locks = Scan::of("flow_locks", "target milestone holder")?.with(texts([target]));
    let first = rows.first(&locks.from(texts([&natural(after)])), 1)?;
    let first = first
        .first()
        .map(|lock| from_natural(lock.text("milestone")?));
    Ok(first.transpose()?.filter(|milestone| milestone < until))
}
/// Check a Flow's first marker, and end the lock that it stands in for.
pub(crate) fn first_marker(
    draft: &mut Draft<impl Read>,
    flow: &str,
    covers: &BigUint,
    at: &str,
) -> Result<()> {
    let Some(lock) = lock(draft, flow)? else {
        return Ok(());
    };
    ensure!(
        *covers == BigUint::ZERO,
        "a branch's first marker covers its own events"
    );
    draft.delete(&lock)?;
    let milestone = from_natural(lock.text("milestone")?)?;
    erasure::unlocked(draft, lock.text("target")?, &milestone, at)
}
