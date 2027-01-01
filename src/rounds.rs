//! Rounds of a Flow's compaction: what is asked for, when one may begin, what it keeps for branches, and
//! when it is over.
use crate::{
    branching, commits,
    compaction::{Command, Erasure, Kept, Progress, Span, Step},
    deltaflow::Leases,
    erasure::{self, queue},
    flow_orders,
    lexidecimal::{Viewpoint, natural},
    store::{Draft, Read, Record, Scan, texts},
};
use anyhow::{Context, Result, ensure};
use num_bigint::BigUint;

fn viewpoint(row: &Record, field: &str) -> Result<Viewpoint> {
    Viewpoint::from_natural(row.text(field)?)
}
/// The Viewpoint in a Flow's compaction task, and when that is due.
fn asked(rows: &impl Read, flow: &str) -> Result<Option<(Viewpoint, String)>> {
    let task = rows.get("compaction_tasks", &texts([flow]))?;
    task.map(|task| {
        Ok((
            viewpoint(&task, "viewpoint")?,
            task.text("prioritized")?.into(),
        ))
    })
    .transpose()
}
pub(crate) fn progress(rows: &impl Read, flow: &str) -> Result<Progress> {
    let round = rows.get("flow_compactions", &texts([flow]))?;
    let (begun, finished) = match &round {
        Some(round) => (
            viewpoint(round, "viewpoint")?,
            viewpoint(round, "finished")?,
        ),
        None => Default::default(),
    };
    let asked = asked(rows, flow)?.map(|(asked, _)| asked);
    let kept = Scan::of("kept_ranges", "flow viewpoint")?.with(texts([flow]));
    Ok(Progress {
        requested: asked.map_or_else(|| begun.clone(), |asked| asked.max(begun.clone())),
        viewpoint: begun,
        finished,
        kept: rows.first(&kept, usize::MAX)?.len(),
    })
}
/// Whether a Flow's marker is kept for a branch, though the Flow is compacted past it.
pub(crate) fn keeps(rows: &impl Read, flow: &str, marker: &Viewpoint) -> Result<bool> {
    let kept = rows.get("kept_ranges", &texts([flow, &marker.natural()]))?;
    Ok(kept.is_some())
}
/// Up to `limit` Flows with something due at `now`, those due first first, that are `wanted`.
pub(crate) fn due(
    rows: &impl Read,
    now: &str,
    limit: usize,
    wanted: impl Fn(&str) -> bool,
) -> Result<Vec<String>> {
    let mut due: Vec<String> = vec![];
    for (tasks, by) in [
        ("erasure_tasks", "prioritized flow viewpoint"),
        ("compaction_tasks", "prioritized flow"),
    ] {
        let most = due.len() + limit;
        rows.pass(&Scan::of(tasks, by)?, |task| {
            if task.text("prioritized")? > now {
                return Ok(false);
            }
            let flow = task.text("flow")?;
            if due.len() < most && !due.iter().any(|one| one == flow) && wanted(flow) {
                due.push(flow.into());
            }
            Ok(due.len() < most)
        })?;
    }
    due.truncate(limit);
    Ok(due)
}
/// The round that is asked for of a Flow, if one is that has not begun.
pub(crate) fn round(rows: &impl Read, flow: &str) -> Result<Option<Viewpoint>> {
    let progress = progress(rows, flow)?;
    Ok((progress.requested > progress.viewpoint).then_some(progress.requested))
}
/// When a Flow with no such round is to be looked at once more, if it is.
pub(crate) fn recheck(rows: &impl Read, flow: &str) -> Result<Option<String>> {
    let asked = asked(rows, flow)?;
    let viewpoint = progress(rows, flow)?.viewpoint;
    Ok(asked
        .filter(|(asked, _)| *asked <= viewpoint)
        .map(|(_, due)| due))
}

/// Whether something at or before a Viewpoint is still to be swept or marked.
pub(crate) fn unsettled(rows: &impl Read, flow: &str, through: &Viewpoint) -> Result<bool> {
    for tasks in ["sweeping_tasks", "marking_tasks"] {
        let tasks = Scan::of(tasks, "flow viewpoint")?.with(texts([flow]));
        if let [first, ..] = &rows.first(&tasks, 1)?[..]
            && Viewpoint::from_lexidecimal(first.text("viewpoint")?)? <= *through
        {
            return Ok(true);
        }
    }
    Ok(false)
}

/// What a Flow's marker covers, or zero for Viewpoint zero.
pub(crate) fn covers(rows: &impl Read, flow: &str, viewpoint: &Viewpoint) -> Result<BigUint> {
    Ok(covered(rows, flow, viewpoint)?.0)
}
/// The same, and the leases that the marker leaves some of its state's nodes to.
pub(crate) fn covered(
    rows: &impl Read,
    flow: &str,
    viewpoint: &Viewpoint,
) -> Result<(BigUint, Option<Leases>)> {
    if viewpoint.is_none() {
        return Ok((BigUint::ZERO, None));
    }
    let place = commits::location(rows, flow, viewpoint)?;
    let place = place.with_context(|| format!("no marker {viewpoint:?} of Flow {flow:?}"))?;
    Ok((place.covers, place.leases))
}
/// The ranges that locks keep of a Flow's history from one Viewpoint until another, which no
/// round has begun for yet.
pub(crate) fn locked(
    rows: &impl Read,
    flow: &str,
    (from, until): (&Viewpoint, &Viewpoint),
) -> Result<Vec<(Viewpoint, Span)>> {
    let (mut after, end) = (covers(rows, flow, from)?, covers(rows, flow, until)?);
    let mut found = vec![];
    while let Some(milestone) = branching::locked(rows, flow, (&after, &end))? {
        let base = branching::locked_base(rows, flow, &milestone)?;
        let span = Span {
            after: covers(rows, flow, &base)?,
            through: covers(rows, flow, &base.next())?,
        };
        after = span.through.clone();
        found.push((base, span));
    }
    Ok(found)
}
/// Whether a command has anything to do. Another may have come first.
pub(crate) fn applies(rows: &impl Read, command: &Command) -> Result<bool> {
    let flow = command.flow.as_str();
    let about = |viewpoint| erasure::beginning(rows, flow, viewpoint);
    Ok(match &command.step {
        Step::Ask { viewpoint, .. } => {
            let progress = progress(rows, flow)?;
            let wanted = viewpoint.max(&progress.viewpoint);
            *wanted != progress.requested
        }
        Step::Begin {
            viewpoint, kept, ..
        } => {
            round(rows, flow)?.as_ref() == Some(viewpoint)
                && !unsettled(rows, flow, viewpoint)?
                && {
                    // Others may be locked by now.
                    let from = progress(rows, flow)?.viewpoint;
                    let locked = locked(rows, flow, (&from, viewpoint))?;
                    let kept = kept.iter().map(|kept| (&kept.viewpoint, &kept.span));
                    locked.iter().map(|(base, span)| (base, span)).eq(kept)
                }
        }
        Step::Cut { erasure, trimmed } => match about(erasure)? {
            Some(erasure) => flow_orders::can_cut(rows, flow, erasure.span.ends(), trimmed)?,
            None => false,
        },
        Step::Leases => !erasure::releasable(rows, flow, 1)?.is_empty(),
        Step::Markers { erasure, through } => match about(erasure)? {
            Some(erasure) => erasure::has_markers(rows, flow, (&erasure, through))?,
            None => false,
        },
        Step::Done { erasure, .. } => match about(erasure)? {
            Some(erasure) => erasure::is_over(rows, flow, &erasure)?,
            None => false,
        },
        Step::Forget { prioritized } => {
            recheck(rows, flow)?.as_ref() == Some(prioritized)
                && erasure::erasures(rows, flow)?.is_empty()
        }
    })
}

/// Have a Flow's compaction task ask for a Viewpoint.
fn ask(draft: &mut Draft<impl Read>, flow: &str, viewpoint: &Viewpoint, due: &str) -> Result<()> {
    let mut task = Record::new("compaction_tasks", texts([flow]))?;
    task.set("viewpoint", &viewpoint.natural())?;
    task.set("prioritized", due)?;
    draft.put(task)
}
/// Have nothing more asked of a Flow.
fn forget(draft: &mut Draft<impl Read>, flow: &str) -> Result<()> {
    draft.delete(&Record::new("compaction_tasks", texts([flow]))?)
}
/// The last round that began is over, if one did.
fn finish(draft: &mut Draft<impl Read>, flow: &str) -> Result<()> {
    let Some(mut round) = draft.get("flow_compactions", &texts([flow]))? else {
        return Ok(());
    };
    let begun = round.text("viewpoint")?.to_owned();
    round.set("finished", &begun)?;
    draft.put(round)
}
/// Have a Flow with no round to begin looked at once more, after the last of its erasures.
fn settle(draft: &mut Draft<impl Read>, flow: &str, due: &str) -> Result<()> {
    let begun = progress(draft, flow)?.viewpoint;
    if begun.is_none() || !erasure::erasures(draft, flow)?.is_empty() {
        return forget(draft, flow);
    }
    finish(draft, flow)?;
    ask(draft, flow, &begun, due)
}

/// Apply a command that has something to do.
pub(crate) fn decide(draft: &mut Draft<impl Read>, command: &Command) -> Result<()> {
    let Command {
        flow,
        step,
        at,
        edge_limit,
    } = command;
    let about = |draft: &Draft<_>, viewpoint| {
        erasure::beginning(draft, flow, viewpoint)?.context("no such erasure")
    };
    match step {
        Step::Ask { viewpoint, recheck } => {
            let latest = commits::latest(draft, flow)?.unwrap_or_default();
            ensure!(
                !viewpoint.is_none() && *viewpoint <= latest,
                "Flow {flow:?} has no Viewpoint {}",
                viewpoint.decimal()
            );
            // One that a round has begun for takes back what was asked since.
            match *viewpoint > progress(draft, flow)?.viewpoint {
                true => ask(draft, flow, viewpoint, at),
                false => settle(draft, flow, recheck),
            }
        }
        Step::Begin {
            viewpoint,
            floor,
            kept,
            recheck,
        } => begin(draft, flow, (viewpoint, floor), kept, (at, recheck)),
        Step::Cut { erasure, trimmed } => {
            let erasure = about(draft, erasure)?;
            flow_orders::cut(draft, flow, erasure.span.ends(), trimmed)
        }
        Step::Leases => erasure::release_leases(draft, flow, *edge_limit, at),
        Step::Markers { erasure, through } => {
            let erasure = about(draft, erasure)?;
            erasure::release_markers(draft, flow, (&erasure, through), *edge_limit, at)
        }
        Step::Done { erasure, recheck } => {
            let key = texts([flow, &erasure.natural()]);
            draft.delete(&Record::new("erasure_tasks", key)?)?;
            if !erasure::erasures(draft, flow)?.is_empty() {
                return Ok(());
            }
            match round(draft, flow)? {
                // The round after it looks too, once it is done.
                Some(_) => finish(draft, flow),
                None => settle(draft, flow, recheck),
            }
        }
        Step::Forget { .. } => forget(draft, flow),
    }
}
/// Begin a round: have all before its Viewpoint erased but what is kept.
fn begin(
    draft: &mut Draft<impl Read>,
    flow: &str,
    (until, floor): (&Viewpoint, &[u8]),
    kept: &[Kept],
    (at, recheck): (&str, &str),
) -> Result<()> {
    let from = progress(draft, flow)?.viewpoint;
    let (start, end) = (covers(draft, flow, &from)?, covers(draft, flow, until)?);
    let key = texts([flow]);
    let mut round = match draft.get("flow_compactions", &key)? {
        Some(round) => round,
        None => {
            let mut round = Record::new("flow_compactions", key)?;
            round.set("finished", &Viewpoint::default().natural())?;
            round
        }
    };
    let last = round.bytes("floor")?.unwrap_or_default();
    let floor = floor.max(last).to_vec();
    round.set("viewpoint", &until.natural())?;
    round.set_bytes("floor", &floor)?;
    draft.put(round)?;
    let mut next = (from, start);
    for kept in kept {
        keep(draft, flow, kept)?;
        let before = (kept.viewpoint.clone(), kept.span.after.clone());
        between(draft, flow, next, before, at)?;
        next = (kept.viewpoint.next(), kept.span.through.clone());
    }
    between(draft, flow, next, (until.clone(), end), at)?;
    settle(draft, flow, recheck)
}
/// Have what is between two markers erased, if there is anything.
fn between(
    draft: &mut Draft<impl Read>,
    flow: &str,
    (viewpoint, after): (Viewpoint, BigUint),
    (until, through): (Viewpoint, BigUint),
    at: &str,
) -> Result<()> {
    if viewpoint == until {
        return Ok(());
    }
    let erasure = Erasure {
        viewpoint,
        until,
        span: Span { after, through },
    };
    queue(draft, flow, &erasure, at)
}
fn keep(draft: &mut Draft<impl Read>, flow: &str, kept: &Kept) -> Result<()> {
    let key = texts([flow, &kept.viewpoint.natural()]);
    ensure!(
        draft.get("kept_ranges", &key)?.is_none(),
        "a range that is kept twice"
    );
    let mut range = Record::new("kept_ranges", key)?;
    range.set("after", &natural(&kept.span.after))?;
    range.set("through", &natural(&kept.span.through))?;
    if let Some(band) = &kept.band {
        band.store(&mut range)?;
    }
    draft.put(range)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::turso;

    /// Its tasks are in the order of their Viewpoints, where the tenth is after the second.
    #[test]
    fn a_flow_is_settled_before_its_first_task() -> Result<()> {
        let state = turso::State::genesis()?.writable()?;
        let at = |n: u32| Viewpoint::parse(&n.to_string()).unwrap();
        for tasks in ["sweeping_tasks", "marking_tasks"] {
            turso::rows::decide(turso::ID, state.connection(), |draft| {
                for (flow, n) in [("f", 10), ("f", 2), ("e", 1)] {
                    let mut task = Record::new(tasks, texts([flow, &at(n).lexidecimal()]))?;
                    for field in &task.of.fields[2..] {
                        task.set(&field.name, "0")?;
                    }
                    draft.put(task)?;
                }
                let found = [1, 2, 9, 10].map(|n| unsettled(draft, "f", &at(n)).unwrap());
                assert_eq!(found, [false, true, true, true], "{tasks}");
                anyhow::bail!("for the next")
            })
            .unwrap_err();
        }
        Ok(())
    }
}
