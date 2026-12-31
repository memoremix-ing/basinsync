//! What the Basin keeps of branches: where each came from, and the locks on their sources.
use super::cleanup::{execute, execute_values, strings};
use super::*;
use crate::{
    branching::{Command, Lock, Made, Origin, Page, Refusal},
    deltaflow::{Leases, Row, above},
    feeds, flow_orders, heap,
    lexidecimal::{from_natural, natural},
};
use anyhow::Context;
use num_bigint::BigUint;

pub(super) fn text(value: impl Into<String>) -> Value {
    Value::build_text(value.into())
}
/// Where a Flow came from, if it is a branch.
pub(crate) fn origin(conn: &Arc<Connection>, flow: &str) -> Result<Option<Origin>> {
    let sql = "SELECT source,source_milestone FROM flows WHERE id=?1 AND source IS NOT NULL";
    let found = Rows::of(conn.clone()).select(sql, [text(flow)], |row| {
        Ok((row.get::<String>(0)?, from_natural(row.get(1)?)?))
    })?;
    let Some((source, milestone)) = found.into_iter().next() else {
        return Ok(None);
    };
    let base = if lock(conn, flow)?.is_some() {
        let base = base(conn, &source, &milestone)?;
        Some(base.context("what a lock is on is gone")?)
    } else {
        None
    };
    Ok(Some(Origin {
        source,
        milestone,
        base,
    }))
}
/// The Flow that a branch has a lock on, and the Milestone it is on.
fn lock(conn: &Arc<Connection>, destination: &str) -> Result<Option<(String, BigUint)>> {
    let sql = "SELECT target,milestone FROM flow_locks WHERE holder=?1";
    let holder = text(heap::branch_holder(destination));
    let found = Rows::of(conn.clone()).select(sql, [holder], |row| {
        Ok((row.get(0)?, from_natural(row.get(1)?)?))
    })?;
    Ok(found.into_iter().next())
}
/// The lowest Milestone from `after` on, and before `until`, that is locked.
pub(super) fn locked(
    conn: &Arc<Connection>,
    target: &str,
    (after, until): (&BigUint, &BigUint),
) -> Result<Option<BigUint>> {
    let sql = "SELECT milestone FROM flow_locks WHERE target=?1 AND milestone>=?2 AND milestone<?3 ORDER BY milestone LIMIT 1";
    let found = strings(conn, sql, &[target, &natural(after), &natural(until)])?;
    found.first().map(|text| from_natural(text)).transpose()
}

/// The last marker that covers no more than `through`, or zero without one, unless what
/// follows it is erased or going.
pub(super) fn base(
    conn: &Arc<Connection>,
    flow: &str,
    through: &BigUint,
) -> Result<Option<Viewpoint>> {
    let covers = |viewpoint: &Viewpoint| compaction::covers(conn, flow, viewpoint);
    let latest = strings(conn, "SELECT viewpoint FROM flows WHERE id=?1", &[flow])?;
    let latest = latest.first().context("a base in no Flow")?;
    let mut found = compaction::progress(conn, flow)?.viewpoint;
    if !found.is_none() && *through < covers(&found)? {
        let kept = compaction::kept_with(conn, flow, through)?;
        return Ok(kept.map(|(viewpoint, _)| viewpoint));
    }
    // `found` covers no more than that, if it is one, and what is after `last` covers more.
    let (mut first, mut last) = (found.next(), Viewpoint::parse(latest)?);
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

/// Decide a request to make a branch, where BulkOrders or `recent` have the source's events.
pub(crate) fn decide(
    conn: &Arc<Connection>,
    recent: &feeds::Index,
    command: &Command,
) -> Result<std::result::Result<Made, Refusal>> {
    let source = command.source.as_str();
    if flow_revision(conn, &command.destination)?.is_some() {
        return Ok(Err(Refusal::Exists));
    }
    let Some(tail) = Row::load(conn, source)? else {
        return Ok(Err(Refusal::NoSource));
    };
    let last = tail.at.milestone;
    let milestone = command.milestone.clone().unwrap_or_else(|| last.clone());
    if milestone > last {
        return Ok(Err(Refusal::TooHigh(last)));
    }
    let Some(base) = base(conn, source, &milestone)? else {
        return Ok(Err(Refusal::Compacted));
    };
    let strength = opening(conn, recent, (source, &base), &milestone)?;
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
    conn: &Arc<Connection>,
    recent: &feeds::Index,
    (source, base): (&str, &Viewpoint),
    milestone: &BigUint,
) -> Result<Vec<u8>> {
    let strength = flow_orders::strength_since(conn, recent, source, milestone)?;
    let (after, left) = compaction::covered(conn, source, base)?;
    let since = flow_orders::band_since(conn, recent, source, (&after, milestone))?;
    let known = [left, since].into_iter().flatten().reduce(Leases::with);
    Ok(known.map_or(strength.clone(), |known| above(&known.max).max(strength)))
}
/// Make the branch that was decided on.
pub(crate) fn insert(
    conn: &Arc<Connection>,
    destination: &str,
    Made { origin, strength }: &Made,
    at: &str,
) -> Result<()> {
    let (source, milestone) = (origin.source.as_str(), natural(&origin.milestone));
    let values = [text(destination), text(source), text(milestone.clone())];
    let strength = Value::from_blob(strength.clone());
    execute_values(
        conn,
        "INSERT INTO flows(id,viewpoint,source,source_milestone,source_strength) VALUES(?1,'0',?2,?3,?4)",
        values.into_iter().chain([strength]),
    )?;
    execute(
        conn,
        "INSERT INTO flow_locks(holder,target,milestone,created) VALUES(?1,?2,?3,?4)",
        &[&heap::branch_holder(destination), source, &milestone, at],
    )
}

/// Check a Flow's first marker, and end the lock that it stands in for.
pub(super) fn first_marker(
    conn: &Arc<Connection>,
    flow: &str,
    covers: &BigUint,
    at: &str,
) -> Result<()> {
    if let Some((target, milestone)) = lock(conn, flow)? {
        ensure!(
            *covers == BigUint::ZERO,
            "a branch's first marker covers its own events"
        );
        let sql = "DELETE FROM flow_locks WHERE holder=?1";
        execute(conn, sql, &[&heap::branch_holder(flow)])?;
        compaction::unlocked(conn, &target, &milestone, at)?;
    }
    Ok(())
}

/// Up to `limit` locks on a Flow after one of them, by Milestone and holder.
fn locks_after(
    conn: &Arc<Connection>,
    target: &str,
    after: Option<&(String, String)>,
    limit: usize,
) -> Result<Vec<(String, String, String)>> {
    let (milestone, holder) = after.map_or(("", ""), |(m, h)| (m, h));
    let mut found = vec![];
    // Each is a range of the index.
    for (condition, values) in [
        (
            "milestone=?2 AND holder>?3",
            vec![target, milestone, holder],
        ),
        ("milestone>?2", vec![target, milestone]),
    ] {
        let left = limit - found.len();
        let sql = format!(
            "SELECT milestone,holder,created FROM flow_locks WHERE target=?1 AND {condition} ORDER BY milestone,holder LIMIT {left}"
        );
        let values = values.into_iter().map(text);
        found.extend(Rows::of(conn.clone()).select(&sql, values, |row| {
            Ok((row.get(0)?, row.get(1)?, row.get(2)?))
        })?);
        if found.len() == limit {
            break;
        }
    }
    Ok(found)
}
/// The locks on a Flow, lowest first.
pub(crate) fn locks(
    conn: &Arc<Connection>,
    target: &str,
    after: Option<&str>,
    limit: usize,
) -> Result<Page<Lock>> {
    let after = after.map(|after| {
        let (milestone, destination) = after.split_once('/').unwrap_or((after, ""));
        (milestone.to_owned(), heap::branch_holder(destination))
    });
    let mut found = locks_after(conn, target, after.as_ref(), limit + 1)?;
    let more = found.len() > limit;
    found.truncate(limit);
    let locks = found.iter().map(|(at, holder, created)| {
        let milestone = from_natural(at)?;
        let base = base(conn, target, &milestone)?;
        Ok(Lock {
            destination: heap::branch_of(holder)?.into(),
            base: base.context("what a lock is on is gone")?,
            milestone,
            created: created.clone(),
        })
    });
    let locks = locks.collect::<Result<Vec<_>>>()?;
    let next = found.last().zip(locks.last()).filter(|_| more);
    Ok(Page {
        next: next.map(|((at, ..), lock)| format!("{at}/{}", lock.destination)),
        found: locks,
    })
}
/// Up to `limit` other branches from the same point as a Flow, by id, whose first marker is
/// there and stays, and which are `wanted`.
pub(crate) fn peers(
    conn: &Arc<Connection>,
    flow: &str,
    after: Option<&str>,
    limit: usize,
    wanted: impl Fn(&str) -> bool,
) -> Result<Page<String>> {
    let sql = "SELECT source,source_milestone FROM flows WHERE id=?1 AND source IS NOT NULL";
    let origin = Rows::of(conn.clone()).select(sql, [text(flow)], |row| {
        Ok([row.get::<String>(0)?, row.get::<String>(1)?])
    })?;
    let Some([source, milestone]) = origin.into_iter().next() else {
        return Ok(Page::default());
    };
    let first = Viewpoint::first().natural();
    let sql = format!(
        "SELECT id,viewpoint FROM flows f WHERE source=?1 AND source_milestone=?2 AND id>?3 AND NOT EXISTS(SELECT 1 FROM flow_compactions c WHERE c.flow=f.id AND c.viewpoint>'{first}' AND NOT EXISTS(SELECT 1 FROM kept_ranges k WHERE k.flow=f.id AND k.viewpoint='{first}')) ORDER BY id"
    );
    let values = [source, milestone, after.unwrap_or_default().into()].map(text);
    let mut page = Page::default();
    Rows::of(conn.clone()).each(&sql, values, |row| {
        let (id, latest) = (row.get::<String>(0)?, row.get::<&str>(1)?);
        // One is told only of those that it may read, so a page ends with one of them.
        if id != flow && !Viewpoint::parse(latest)?.is_none() && wanted(&id) {
            if page.found.len() == limit {
                page.next = page.found.last().cloned();
                return Ok(false);
            }
            page.found.push(id);
        }
        Ok(true)
    })?;
    Ok(page)
}
