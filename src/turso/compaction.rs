//! What compacting Flows changes in the Basin.
use super::cleanup::{execute, strings};
use super::*;
use crate::{
    cleanup::{release_all, release_from},
    compaction::{Command, Erasure, Kept, Progress, Span, Step},
    deltaflow::Leases,
    flow_orders, heap,
    lexidecimal::{from_natural, natural},
};
use anyhow::Context;
use branching::text;
use num_bigint::BigUint;

#[cfg(test)]
mod mbt;
#[cfg(test)]
mod tests;

fn first<T>(found: Vec<T>) -> Option<T> {
    found.into_iter().next()
}
fn number(row: &turso_core::Row, column: usize) -> Result<BigUint> {
    from_natural(row.get(column)?)
}
fn viewpoint(row: &turso_core::Row, column: usize) -> Result<Viewpoint> {
    Viewpoint::from_natural(row.get(column)?)
}

/// The Viewpoint in a Flow's compaction task, and when that is due.
fn asked(conn: &Arc<Connection>, flow: &str) -> Result<Option<(Viewpoint, String)>> {
    let sql = "SELECT viewpoint,prioritized FROM compaction_tasks WHERE flow=?1";
    let found = Rows::of(conn.clone()).select(sql, [text(flow)], |row| {
        Ok((viewpoint(row, 0)?, row.get(1)?))
    })?;
    Ok(first(found))
}
pub(crate) fn progress(conn: &Arc<Connection>, flow: &str) -> Result<Progress> {
    let sql = "SELECT viewpoint,finished FROM flow_compactions WHERE flow=?1";
    let found = Rows::of(conn.clone()).select(sql, [text(flow)], |row| {
        Ok((viewpoint(row, 0)?, viewpoint(row, 1)?))
    })?;
    let (viewpoint, finished) = first(found).unwrap_or_default();
    let asked = asked(conn, flow)?.map(|(asked, _)| asked);
    let sql = "SELECT count(*) FROM kept_ranges WHERE flow=?1";
    let kept = Rows::of(conn.clone()).select(sql, [text(flow)], |row| Ok(row.get::<i64>(0)?))?;
    Ok(Progress {
        requested: asked.map_or_else(|| viewpoint.clone(), |asked| asked.max(viewpoint.clone())),
        viewpoint,
        finished,
        kept: usize::try_from(kept[0])?,
    })
}
/// Whether a Flow's marker is kept for a branch, though the Flow is compacted past it.
pub(crate) fn keeps(conn: &Arc<Connection>, flow: &str, marker: &Viewpoint) -> Result<bool> {
    let sql = "SELECT 1 FROM kept_ranges WHERE flow=?1 AND viewpoint=?2";
    let found =
        Rows::of(conn.clone()).select(sql, [text(flow), text(marker.lexidecimal())], |_| Ok(()))?;
    Ok(!found.is_empty())
}
/// Up to `limit` Flows with something due at `now`, those due first first, that are `wanted`.
pub(crate) fn due(
    conn: &Arc<Connection>,
    now: &str,
    limit: usize,
    wanted: impl Fn(&str) -> bool,
) -> Result<Vec<String>> {
    let mut due: Vec<String> = vec![];
    for table in ["erasure_tasks", "compaction_tasks"] {
        let most = due.len() + limit;
        let sql =
            format!("SELECT flow FROM {table} WHERE prioritized<=?1 ORDER BY prioritized,flow");
        Rows::of(conn.clone()).each(&sql, [text(now)], |row| {
            let flow: String = row.get(0)?;
            if due.len() < most && !due.contains(&flow) && wanted(&flow) {
                due.push(flow);
            }
            Ok(due.len() < most)
        })?;
    }
    due.truncate(limit);
    Ok(due)
}
/// The round that is asked for of a Flow, if one is that has not begun.
pub(crate) fn round(conn: &Arc<Connection>, flow: &str) -> Result<Option<Viewpoint>> {
    let progress = progress(conn, flow)?;
    Ok((progress.requested > progress.viewpoint).then_some(progress.requested))
}
/// When a Flow with no such round is to be looked at once more, if it is.
pub(crate) fn recheck(conn: &Arc<Connection>, flow: &str) -> Result<Option<String>> {
    let asked = asked(conn, flow)?;
    let viewpoint = progress(conn, flow)?.viewpoint;
    Ok(asked
        .filter(|(asked, _)| *asked <= viewpoint)
        .map(|(_, due)| due))
}

/// Whether something at or before a Viewpoint is still to be swept or marked.
pub(crate) fn unsettled(conn: &Arc<Connection>, flow: &str, viewpoint: &Viewpoint) -> Result<bool> {
    // These two tables have decimal.
    const THROUGH: &str =
        "(length(viewpoint)<length(?2) OR (length(viewpoint)=length(?2) AND viewpoint<=?2))";
    let values = [flow, &viewpoint.decimal()];
    for table in ["sweeping_tasks", "marking_tasks"] {
        let sql = format!("SELECT viewpoint FROM {table} WHERE flow=?1 AND {THROUGH} LIMIT 1");
        if !strings(conn, &sql, &values)?.is_empty() {
            return Ok(true);
        }
    }
    Ok(false)
}

/// What a Flow's marker covers, or zero for Viewpoint zero.
pub(crate) fn covers(conn: &Arc<Connection>, flow: &str, viewpoint: &Viewpoint) -> Result<BigUint> {
    Ok(covered(conn, flow, viewpoint)?.0)
}
/// The same, and the leases that the marker leaves some of its state's nodes to.
pub(crate) fn covered(
    conn: &Arc<Connection>,
    flow: &str,
    viewpoint: &Viewpoint,
) -> Result<(BigUint, Option<Leases>)> {
    if viewpoint.is_none() {
        return Ok((BigUint::ZERO, None));
    }
    let place = location(conn, flow, viewpoint)?;
    let place = place.with_context(|| format!("no marker {viewpoint:?} of Flow {flow:?}"))?;
    Ok((place.covers, place.leases))
}
/// The ranges that locks keep of a Flow's history from one Viewpoint until another, which no
/// round has begun for yet.
pub(crate) fn locked(
    conn: &Arc<Connection>,
    flow: &str,
    (from, until): (&Viewpoint, &Viewpoint),
) -> Result<Vec<(Viewpoint, Span)>> {
    let (mut after, end) = (covers(conn, flow, from)?, covers(conn, flow, until)?);
    let mut found = vec![];
    while let Some(milestone) = branching::locked(conn, flow, (&after, &end))? {
        let base = branching::base(conn, flow, &milestone)?;
        let base = base.context("what a lock is on is gone")?;
        let span = Span {
            after: covers(conn, flow, &base)?,
            through: covers(conn, flow, &base.next())?,
        };
        after = span.through.clone();
        found.push((base, span));
    }
    Ok(found)
}
/// The range kept of a Flow's history whose marker and events lead up to a Milestone.
pub(crate) fn kept_with(
    conn: &Arc<Connection>,
    flow: &str,
    milestone: &BigUint,
) -> Result<Option<(Viewpoint, Span)>> {
    let sql = "SELECT viewpoint,after,through FROM kept_ranges WHERE flow=?1 AND after<=?2 ORDER BY viewpoint DESC LIMIT 1";
    let values = [flow, &natural(milestone)].map(text);
    let found = Rows::of(conn.clone()).select(sql, values, |row| {
        let (after, through) = (number(row, 1)?, number(row, 2)?);
        Ok((viewpoint(row, 0)?, Span { after, through }))
    })?;
    Ok(first(found).filter(|(_, span)| *milestone < span.through))
}
/// Now that a lock on this Milestone is gone, have what it alone kept erased.
pub(super) fn unlocked(
    conn: &Arc<Connection>,
    flow: &str,
    milestone: &BigUint,
    at: &str,
) -> Result<()> {
    let Some((viewpoint, span)) = kept_with(conn, flow, milestone)? else {
        return Ok(());
    };
    if branching::locked(conn, flow, (&span.after, &span.through))?.is_some() {
        return Ok(());
    }
    let sql = "DELETE FROM kept_ranges WHERE flow=?1 AND viewpoint=?2";
    execute(conn, sql, &[flow, &viewpoint.natural()])?;
    let until = viewpoint.next();
    queue(
        conn,
        flow,
        &Erasure {
            viewpoint,
            until,
            span,
        },
        at,
    )
}
fn queue(conn: &Arc<Connection>, flow: &str, erasure: &Erasure, at: &str) -> Result<()> {
    let Erasure {
        viewpoint,
        until,
        span,
    } = erasure;
    let ends = [viewpoint.natural(), until.natural()];
    let events = [natural(&span.after), natural(&span.through)];
    execute(
        conn,
        "INSERT INTO erasure_tasks(flow,viewpoint,until,after,through,prioritized) VALUES(?1,?2,?3,?4,?5,?6)",
        &[flow, &ends[0], &ends[1], &events[0], &events[1], at],
    )
}
/// What is to be erased of a Flow, lowest first.
pub(crate) fn erasures(conn: &Arc<Connection>, flow: &str) -> Result<Vec<Erasure>> {
    let sql =
        "SELECT viewpoint,until,after,through FROM erasure_tasks WHERE flow=?1 ORDER BY viewpoint";
    Rows::of(conn.clone()).select(sql, [text(flow)], |row| {
        Ok(Erasure {
            viewpoint: viewpoint(row, 0)?,
            until: viewpoint(row, 1)?,
            span: Span {
                after: number(row, 2)?,
                through: number(row, 3)?,
            },
        })
    })
}
/// Whether a read can still find any of these events.
fn readable(conn: &Arc<Connection>, flow: &str, span: &Span) -> Result<bool> {
    flow_orders::has_any(conn, flow, (&span.after, &span.through))
}

/// Up to `limit` of a Flow's markers in what is to be erased, oldest first.
pub(crate) fn markers(
    conn: &Arc<Connection>,
    flow: &str,
    erasure: &Erasure,
    limit: usize,
) -> Result<Vec<Viewpoint>> {
    let sql = format!(
        "SELECT downstream FROM marker_ranges WHERE flow=?1 AND downstream>=?2 AND downstream<?3 ORDER BY downstream LIMIT {limit}"
    );
    let ends = [&erasure.viewpoint, &erasure.until].map(Viewpoint::lexidecimal);
    let found = strings(conn, &sql, &[flow, &ends[0], &ends[1]])?;
    let found = found.iter().map(|text| Viewpoint::from_lexidecimal(text));
    found.collect()
}
/// Up to `limit` of a Flow's leases that no event or marker relies on which a read can still
/// find, as nodes and retainers. None while any of those is still to be erased.
pub(crate) fn releasable(
    conn: &Arc<Connection>,
    flow: &str,
    limit: usize,
) -> Result<Vec<(String, String)>> {
    for erasure in erasures(conn, flow)? {
        if readable(conn, flow, &erasure.span)? || !markers(conn, flow, &erasure, 1)?.is_empty() {
            return Ok(vec![]);
        }
    }
    let sql = "SELECT weakest,strongest FROM kept_ranges WHERE flow=?1 AND weakest IS NOT NULL";
    let bands = Rows::of(conn.clone()).select(sql, [text(flow)], |row| band(row, 0))?;
    let bands = bands.into_iter().flatten().collect();
    let floor = floor(conn, flow)?.context("a compaction of no Flow")?;
    let mut found = vec![];
    for windows in heap::releasable(flow, &floor, bands) {
        let sql = format!(
            "SELECT node,retainer FROM userspace_edges WHERE retainer>=?1 AND retainer<?2 ORDER BY retainer,node LIMIT {}",
            limit - found.len()
        );
        let windows = [windows.start, windows.end].map(text);
        found.extend(
            Rows::of(conn.clone()).select(&sql, windows, |row| Ok((row.get(0)?, row.get(1)?)))?,
        );
        if found.len() == limit {
            break;
        }
    }
    Ok(found)
}

/// The erasure that a command is about, if there still is one.
fn erasure(conn: &Arc<Connection>, flow: &str, viewpoint: &Viewpoint) -> Result<Option<Erasure>> {
    let mut all = erasures(conn, flow)?.into_iter();
    Ok(all.find(|erasure| erasure.viewpoint == *viewpoint))
}
/// Whether a command has anything to do. Another may have come first.
pub(crate) fn applies(conn: &Arc<Connection>, command: &Command) -> Result<bool> {
    let flow = command.flow.as_str();
    let about = |viewpoint| erasure(conn, flow, viewpoint);
    Ok(match &command.step {
        Step::Ask { viewpoint, .. } => {
            let progress = progress(conn, flow)?;
            let wanted = viewpoint.max(&progress.viewpoint);
            *wanted != progress.requested
        }
        Step::Begin {
            viewpoint, kept, ..
        } => {
            round(conn, flow)?.as_ref() == Some(viewpoint)
                && !unsettled(conn, flow, viewpoint)?
                && {
                    // Others may be locked by now.
                    let from = progress(conn, flow)?.viewpoint;
                    let locked = locked(conn, flow, (&from, viewpoint))?;
                    let kept = kept.iter().map(|kept| (&kept.viewpoint, &kept.span));
                    locked.iter().map(|(base, span)| (base, span)).eq(kept)
                }
        }
        Step::Cut { erasure, trimmed } => match about(erasure)? {
            Some(erasure) => flow_orders::can_cut(conn, flow, erasure.span.ends(), trimmed)?,
            None => false,
        },
        Step::Leases => !releasable(conn, flow, 1)?.is_empty(),
        Step::Markers { erasure, through } => match about(erasure)? {
            Some(erasure) => {
                !readable(conn, flow, &erasure.span)?
                    && (markers(conn, flow, &erasure, 1)?.first())
                        .is_some_and(|first| first <= through)
            }
            None => false,
        },
        Step::Done { erasure, .. } => match about(erasure)? {
            Some(erasure) => {
                !readable(conn, flow, &erasure.span)?
                    && markers(conn, flow, &erasure, 1)?.is_empty()
                    && releasable(conn, flow, 1)?.is_empty()
            }
            None => false,
        },
        Step::Forget { prioritized } => {
            recheck(conn, flow)?.as_ref() == Some(prioritized) && erasures(conn, flow)?.is_empty()
        }
    })
}

/// Have a Flow's compaction task ask for a Viewpoint.
fn ask(conn: &Arc<Connection>, flow: &str, viewpoint: &Viewpoint, due: &str) -> Result<()> {
    execute(
        conn,
        "INSERT INTO compaction_tasks(flow,viewpoint,prioritized) VALUES(?1,?2,?3) ON CONFLICT(flow) DO UPDATE SET viewpoint=excluded.viewpoint,prioritized=excluded.prioritized",
        &[flow, &viewpoint.natural(), due],
    )
}
/// Have a Flow with no round to begin looked at once more, after the last of its erasures.
fn settle(conn: &Arc<Connection>, flow: &str, due: &str) -> Result<()> {
    let progress = progress(conn, flow)?;
    if progress.viewpoint.is_none() || !erasures(conn, flow)?.is_empty() {
        return execute(conn, "DELETE FROM compaction_tasks WHERE flow=?1", &[flow]);
    }
    let sql = "UPDATE flow_compactions SET finished=viewpoint WHERE flow=?1";
    execute(conn, sql, &[flow])?;
    ask(conn, flow, &progress.viewpoint, due)
}

/// Apply a command that has something to do.
pub(crate) fn apply(conn: &Arc<Connection>, command: &Command) -> Result<()> {
    let Command {
        flow,
        step,
        at,
        edge_limit,
    } = command;
    let about = |viewpoint| erasure(conn, flow, viewpoint)?.context("no such erasure");
    match step {
        Step::Ask { viewpoint, recheck } => {
            let latest = strings(conn, "SELECT viewpoint FROM flows WHERE id=?1", &[flow])?;
            let latest = first(latest).context("a compaction of no Flow")?;
            ensure!(
                !viewpoint.is_none() && *viewpoint <= Viewpoint::parse(&latest)?,
                "Flow {flow:?} has no Viewpoint {}",
                viewpoint.decimal()
            );
            // One that a round has begun for takes back what was asked since.
            match *viewpoint > progress(conn, flow)?.viewpoint {
                true => ask(conn, flow, viewpoint, at),
                false => settle(conn, flow, recheck),
            }
        }
        Step::Begin {
            viewpoint,
            floor,
            kept,
            recheck,
        } => begin(conn, flow, (viewpoint, floor), kept, (at, recheck)),
        Step::Cut { erasure, trimmed } => {
            flow_orders::cut(conn, flow, about(erasure)?.span.ends(), trimmed)
        }
        Step::Leases => {
            let edges = releasable(conn, flow, *edge_limit)?;
            rows::decide(ID, conn, |draft| release_all(draft, &edges, at))
        }
        Step::Markers { erasure, through } => {
            let mut budget = *edge_limit;
            let markers = markers(conn, flow, &about(erasure)?, budget)?;
            rows::decide(ID, conn, |draft| {
                for viewpoint in markers {
                    if viewpoint > *through || budget == 0 {
                        break;
                    }
                    let (owner, before) = (heap::marker_retainer(flow, &viewpoint), budget);
                    if release_from(draft, &owner, &mut budget, at)? {
                        let key = texts([flow, &viewpoint.lexidecimal()]);
                        let marker = draft.get("marker_ranges", &key)?;
                        draft.delete(&marker.context("no such marker")?)?;
                    }
                    // One without any edge takes something too.
                    budget = budget.min(before - 1);
                }
                Ok(())
            })
        }
        Step::Done { erasure, recheck } => {
            let sql = "DELETE FROM erasure_tasks WHERE flow=?1 AND viewpoint=?2";
            execute(conn, sql, &[flow, &erasure.natural()])?;
            if !erasures(conn, flow)?.is_empty() {
                return Ok(());
            }
            match round(conn, flow)? {
                // The round after it looks too, once it is done.
                Some(_) => {
                    let sql = "UPDATE flow_compactions SET finished=viewpoint WHERE flow=?1";
                    execute(conn, sql, &[flow])
                }
                None => settle(conn, flow, recheck),
            }
        }
        Step::Forget { .. } => execute(conn, "DELETE FROM compaction_tasks WHERE flow=?1", &[flow]),
    }
}
/// Begin a round: have all before its Viewpoint erased but what is kept.
fn begin(
    conn: &Arc<Connection>,
    flow: &str,
    (viewpoint, floor): (&Viewpoint, &[u8]),
    kept: &[Kept],
    (at, recheck): (&str, &str),
) -> Result<()> {
    let from = progress(conn, flow)?.viewpoint;
    let (start, end) = (covers(conn, flow, &from)?, covers(conn, flow, viewpoint)?);
    let mut raise = conn.prepare(
        "INSERT INTO flow_compactions(flow,viewpoint,finished,floor) VALUES(?1,?2,'0',?3) ON CONFLICT(flow) DO UPDATE SET viewpoint=excluded.viewpoint,floor=max(floor,excluded.floor)",
    )?;
    let values = [
        text(flow),
        text(viewpoint.natural()),
        Value::from_blob(floor.to_vec()),
    ];
    for (at, value) in values.into_iter().enumerate() {
        raise.bind_at(NonZeroUsize::new(at + 1).unwrap(), value)?;
    }
    raise.run_ignore_rows()?;
    let mut next = (from, start);
    for kept in kept {
        keep(conn, flow, kept)?;
        let before = (kept.viewpoint.clone(), kept.span.after.clone());
        between(conn, flow, next, before, at)?;
        next = (kept.viewpoint.next(), kept.span.through.clone());
    }
    between(conn, flow, next, (viewpoint.clone(), end), at)?;
    settle(conn, flow, recheck)
}
/// Have what is between two markers erased, if there is anything.
fn between(
    conn: &Arc<Connection>,
    flow: &str,
    (viewpoint, after): (Viewpoint, BigUint),
    (until, through): (Viewpoint, BigUint),
    at: &str,
) -> Result<()> {
    if viewpoint == until {
        return Ok(());
    }
    let span = Span { after, through };
    queue(
        conn,
        flow,
        &Erasure {
            viewpoint,
            until,
            span,
        },
        at,
    )
}
fn keep(conn: &Arc<Connection>, flow: &str, kept: &Kept) -> Result<()> {
    let [weakest, strongest] = ends(kept.band.as_ref());
    let values = [
        text(flow),
        text(kept.viewpoint.natural()),
        text(natural(&kept.span.after)),
        text(natural(&kept.span.through)),
        weakest,
        strongest,
    ];
    let mut insert = conn.prepare(
        "INSERT INTO kept_ranges(flow,viewpoint,after,through,weakest,strongest) VALUES(?1,?2,?3,?4,?5,?6)",
    )?;
    for (at, value) in values.into_iter().enumerate() {
        insert.bind_at(NonZeroUsize::new(at + 1).unwrap(), value)?;
    }
    insert.run_ignore_rows()?;
    Ok(())
}
