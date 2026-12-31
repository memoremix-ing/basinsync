//! Branches of Flows: new ones that go on from a point in another's history.
use crate::lexidecimal::Viewpoint;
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
