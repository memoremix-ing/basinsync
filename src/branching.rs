//! Branches of Flows: new ones that go on from a point in another's history.
use crate::{
    commits,
    deltaflow::{Leases, Row, above},
    erasure, feeds, flow_orders, heap,
    lexidecimal::{Viewpoint, from_natural, natural},
    rounds,
    rows::Value,
    store::{Draft, Read, Record, Scan, texts},
};
use anyhow::{Context, Result, ensure};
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

/// The source and Milestone that a Flow is a branch from, as its row has them, if it is one.
fn source(rows: &impl Read, flow: &str) -> Result<Option<[String; 2]>> {
    let Some(flow) = rows.get("flows", &texts([flow]))? else {
        return Ok(None);
    };
    let Some(source) = flow.optional("source")? else {
        return Ok(None);
    };
    Ok(Some(
        [source, flow.text("source_milestone")?].map(Into::into),
    ))
}
/// Where a Flow came from, if it is a branch.
pub(crate) fn origin(rows: &impl Read, flow: &str) -> Result<Option<Origin>> {
    let Some([source, milestone]) = source(rows, flow)? else {
        return Ok(None);
    };
    let milestone = from_natural(&milestone)?;
    let base = match lock(rows, flow)? {
        Some(_) => Some(locked_base(rows, &source, &milestone)?),
        None => None,
    };
    Ok(Some(Origin {
        source,
        milestone,
        base,
    }))
}
/// The last marker that covers no more than `through`, or zero without one, unless what
/// follows it is erased or going.
fn base(rows: &impl Read, flow: &str, through: &BigUint) -> Result<Option<Viewpoint>> {
    let covers = |viewpoint: &Viewpoint| rounds::covers(rows, flow, viewpoint);
    let mut last = commits::latest(rows, flow)?.unwrap_or_default();
    let mut found = rounds::progress(rows, flow)?.viewpoint;
    if !found.is_none() && *through < covers(&found)? {
        let kept = erasure::kept_with(rows, flow, through)?;
        return Ok(kept.map(|(viewpoint, _)| viewpoint));
    }
    // `found` covers no more than that, if it is one, and what is after `last` covers more.
    let mut first = found.next();
    while first <= last {
        let middle = first.between(&last);
        if covers(&middle)? <= *through {
            first = middle.next();
            found = middle;
        } else {
            last = middle.before();
        }
    }
    Ok(Some(found))
}
/// The same, of a Milestone that is locked.
pub(crate) fn locked_base(rows: &impl Read, flow: &str, milestone: &BigUint) -> Result<Viewpoint> {
    base(rows, flow, milestone)?.context("what a lock is on is gone")
}

/// Decide a request to make a branch, where BulkOrders or `recent` have the source's events.
pub(crate) fn decide(
    rows: &impl Read,
    recent: &feeds::Index,
    command: &Command,
) -> Result<std::result::Result<Made, Refusal>> {
    let source = command.source.as_str();
    let destination = texts([&command.destination]);
    if rows.get("flows", &destination)?.is_some() {
        return Ok(Err(Refusal::Exists));
    }
    let Some(tail) = Row::load(rows, source)? else {
        return Ok(Err(Refusal::NoSource));
    };
    let last = tail.at.milestone;
    let milestone = command.milestone.clone().unwrap_or_else(|| last.clone());
    if milestone > last {
        return Ok(Err(Refusal::TooHigh(last)));
    }
    let Some(base) = base(rows, source, &milestone)? else {
        return Ok(Err(Refusal::Compacted));
    };
    let strength = opening(rows, recent, (source, &base), &milestone)?;
    Ok(Ok(Made {
        origin: Origin {
            source: source.into(),
            milestone,
            base: Some(base),
        },
        strength,
    }))
}
/// How strong a branch begins: no less than its source there, and above every lease that a
/// reader of the source knows of by then. So a delta that relies on one is refused.
fn opening(
    rows: &impl Read,
    recent: &feeds::Index,
    (source, base): (&str, &Viewpoint),
    milestone: &BigUint,
) -> Result<Vec<u8>> {
    let strength = flow_orders::strength_since(rows, recent, source, milestone)?;
    let (after, left) = rounds::covered(rows, source, base)?;
    let since = flow_orders::band_since(rows, recent, source, (&after, milestone))?;
    let known = [left, since].into_iter().flatten().reduce(Leases::with);
    Ok(known.map_or(strength.clone(), |known| above(&known.max).max(strength)))
}
/// Make the branch that was decided on.
pub(crate) fn make(
    draft: &mut Draft<impl Read>,
    destination: &str,
    Made { origin, strength }: &Made,
    at: &str,
) -> Result<()> {
    let (source, milestone) = (origin.source.as_str(), natural(&origin.milestone));
    let holder = texts([&heap::branch_holder(destination)]);
    ensure!(
        draft.get("flows", &texts([destination]))?.is_none()
            && draft.get("flow_locks", &holder)?.is_none(),
        "a branch that exists"
    );
    let mut flow = commits::flow(destination, &Viewpoint::default())?;
    flow.set("source", source)?;
    flow.set("source_milestone", &milestone)?;
    flow.set_bytes("source_strength", strength)?;
    draft.put(flow)?;
    let mut lock = Record::new("flow_locks", holder)?;
    lock.set("target", source)?;
    lock.set("milestone", &milestone)?;
    lock.set("created", at)?;
    draft.put(lock)
}

/// The locks on a Flow, lowest first.
pub(crate) fn locks(
    rows: &impl Read,
    target: &str,
    after: Option<&str>,
    limit: usize,
) -> Result<Page<Lock>> {
    let after = after.map_or(vec![], |after| {
        let (milestone, destination) = after.split_once('/').unwrap_or((after, ""));
        texts([milestone, &heap::branch_holder(destination)])
    });
    let locks = Scan::of("flow_locks", "target milestone holder")?.with(texts([target]));
    let mut found = rows.first(&locks.after(after), limit + 1)?;
    let more = found.len() > limit;
    found.truncate(limit);
    let locks = found.iter().map(|lock| {
        let milestone = from_natural(lock.text("milestone")?)?;
        Ok(Lock {
            destination: heap::branch_of(lock.text("holder")?)?.into(),
            base: locked_base(rows, target, &milestone)?,
            milestone,
            created: lock.text("created")?.into(),
        })
    });
    let locks = locks.collect::<Result<Vec<_>>>()?;
    let next = locks.last().filter(|_| more);
    Ok(Page {
        next: next.map(|lock| format!("{}/{}", natural(&lock.milestone), lock.destination)),
        found: locks,
    })
}
/// Whether a Flow's first marker is there and stays.
fn has_first(rows: &impl Read, flow: &Record) -> Result<bool> {
    let (id, first) = (flow.text("id")?, Viewpoint::first());
    Ok(!Viewpoint::parse(flow.text("viewpoint")?)?.is_none()
        && (rounds::progress(rows, id)?.viewpoint <= first || rounds::keeps(rows, id, &first)?))
}
/// Up to `limit` other branches from the same point as a Flow, by id, whose first marker is
/// there and stays, and which are `wanted`.
pub(crate) fn peers(
    rows: &impl Read,
    flow: &str,
    after: Option<&str>,
    limit: usize,
    wanted: impl Fn(&str) -> bool,
) -> Result<Page<String>> {
    let mut page = Page::default();
    let Some(from) = source(rows, flow)? else {
        return Ok(page);
    };
    let peers = Scan::of("flows", "source source_milestone id")?
        .with(from.map(Value::Text).into())
        .after(after.map_or(vec![], |after| texts([after])));
    rows.pass(&peers, |peer| {
        let id = peer.text("id")?;
        // One is told only of those that it may read, so a page ends with one of them.
        if id != flow && wanted(id) && has_first(rows, &peer)? {
            if page.found.len() == limit {
                page.next = page.found.last().cloned();
                return Ok(false);
            }
            page.found.push(id.into());
        }
        Ok(true)
    })?;
    Ok(page)
}
