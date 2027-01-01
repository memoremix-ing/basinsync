//! What a compaction may erase of a Flow, and which leases it may release: only what no read can still
//! find, nor anything rely on that one can.
use crate::{
    branching,
    cleanup::{release_all, release_from},
    compaction::{Erasure, Span},
    deltaflow::{Leases, positive},
    heap,
    lexidecimal::{self, Viewpoint, from_natural, natural},
    store::{Draft, Read, Record, Scan, texts},
};
use anyhow::{Context, Result, ensure};
use num_bigint::BigUint;

/// An edge, as its node and its retainer.
type Edge = (String, String);

/// The events of a range or an erasure.
pub(crate) fn span(row: &Record) -> Result<Span> {
    Ok(Span {
        after: from_natural(row.text("after")?)?,
        through: from_natural(row.text("through")?)?,
    })
}
/// What is to be erased of a Flow, lowest first.
pub(crate) fn erasures(rows: &impl Read, flow: &str) -> Result<Vec<Erasure>> {
    let tasks = Scan::of("erasure_tasks", "flow viewpoint")?.with(texts([flow]));
    let tasks = rows.first(&tasks, usize::MAX)?;
    let erasure = |task: &Record| {
        Ok(Erasure {
            viewpoint: Viewpoint::from_natural(task.text("viewpoint")?)?,
            until: Viewpoint::from_natural(task.text("until")?)?,
            span: span(task)?,
        })
    };
    tasks.iter().map(erasure).collect()
}
/// What is to be erased from this Viewpoint on, if there still is.
pub(crate) fn beginning(
    rows: &impl Read,
    flow: &str,
    viewpoint: &Viewpoint,
) -> Result<Option<Erasure>> {
    let mut all = erasures(rows, flow)?.into_iter();
    Ok(all.find(|erasure| erasure.viewpoint == *viewpoint))
}
/// Have something of a Flow erased.
pub(crate) fn queue(
    draft: &mut Draft<impl Read>,
    flow: &str,
    erasure: &Erasure,
    at: &str,
) -> Result<()> {
    let key = texts([flow, &erasure.viewpoint.natural()]);
    ensure!(
        draft.get("erasure_tasks", &key)?.is_none(),
        "two erasures from one Viewpoint"
    );
    let mut task = Record::new("erasure_tasks", key)?;
    task.set("until", &erasure.until.natural())?;
    task.set("after", &natural(&erasure.span.after))?;
    task.set("through", &natural(&erasure.span.through))?;
    task.set("prioritized", at)?;
    draft.put(task)
}
/// The range kept of a Flow's history whose marker and events lead up to a Milestone.
pub(crate) fn kept_with(
    rows: &impl Read,
    flow: &str,
    milestone: &BigUint,
) -> Result<Option<(Viewpoint, Span)>> {
    let kept = Scan::of("kept_ranges", "flow viewpoint")?.with(texts([flow]));
    let mut found = None;
    // Later ones come after more.
    rows.pass(&kept.through(vec![]), |kept| {
        let viewpoint = Viewpoint::from_natural(kept.text("viewpoint")?)?;
        let span = span(&kept)?;
        let later = span.after > *milestone;
        found = (!later && *milestone < span.through).then_some((viewpoint, span));
        Ok(later)
    })?;
    Ok(found)
}
/// Now that a lock on this Milestone is gone, have what it alone kept erased.
pub(crate) fn unlocked(
    draft: &mut Draft<impl Read>,
    flow: &str,
    milestone: &BigUint,
    at: &str,
) -> Result<()> {
    let Some((viewpoint, span)) = kept_with(draft, flow, milestone)? else {
        return Ok(());
    };
    if branching::locked(draft, flow, (&span.after, &span.through))?.is_some() {
        return Ok(());
    }
    draft.delete(&Record::new(
        "kept_ranges",
        texts([flow, &viewpoint.natural()]),
    )?)?;
    let until = viewpoint.next();
    let erasure = Erasure {
        viewpoint,
        until,
        span,
    };
    queue(draft, flow, &erasure, at)
}
/// Whether a read can still find any of these events of a Flow.
fn readable(rows: &impl Read, flow: &str, span: &Span) -> Result<bool> {
    if span.after >= span.through {
        return Ok(false);
    }
    // A Flow's BulkOrders don't overlap, so the last that begins by then also ends last.
    let orders = Scan::of("bulk_orders", "flow lowest")?.with(texts([flow]));
    let orders = orders.through(texts([&positive(&span.through)]));
    let last = rows.first(&orders, 1)?;
    last.first().map_or(Ok(false), |last| {
        let end = lexidecimal::decode(last.text("highest")?)?.to_biguint();
        Ok(end.context("a negative Milestone")? > &span.after + 1u8)
    })
}
/// Up to `limit` of a Flow's markers in what is to be erased, oldest first.
pub(crate) fn markers(
    rows: &impl Read,
    flow: &str,
    erasure: &Erasure,
    limit: usize,
) -> Result<Vec<Viewpoint>> {
    let markers = Scan::of("marker_ranges", "flow downstream")?.with(texts([flow]));
    let markers = markers.from(texts([&erasure.viewpoint.lexidecimal()]));
    let mut found = vec![];
    for marker in rows.first(&markers, limit)? {
        let viewpoint = Viewpoint::from_lexidecimal(marker.text("downstream")?)?;
        if viewpoint >= erasure.until {
            break;
        }
        found.push(viewpoint);
    }
    Ok(found)
}
/// Whether an erasure has nothing left that a read can find.
fn is_erased(rows: &impl Read, flow: &str, erasure: &Erasure) -> Result<bool> {
    Ok(!readable(rows, flow, &erasure.span)? && markers(rows, flow, erasure, 1)?.is_empty())
}
/// Whether nothing is left to do for an erasure.
pub(crate) fn is_over(rows: &impl Read, flow: &str, erasure: &Erasure) -> Result<bool> {
    Ok(is_erased(rows, flow, erasure)? && releasable(rows, flow, 1)?.is_empty())
}
/// Whether an erasure has markers through this one to forget, now that no read can find its events.
pub(crate) fn has_markers(
    rows: &impl Read,
    flow: &str,
    (erasure, through): (&Erasure, &Viewpoint),
) -> Result<bool> {
    let first = markers(rows, flow, erasure, 1)?;
    Ok(
        !readable(rows, flow, &erasure.span)?
            && first.first().is_some_and(|first| first <= through),
    )
}
/// How strong a lease of a Flow's must be, or none if there is no such Flow.
pub(crate) fn floor(rows: &impl Read, flow: &str) -> Result<Option<Vec<u8>>> {
    if rows.get("flows", &texts([flow]))?.is_none() {
        return Ok(None);
    }
    let round = rows.get("flow_compactions", &texts([flow]))?;
    let floor = round
        .as_ref()
        .map(|round| round.bytes("floor"))
        .transpose()?;
    Ok(Some(floor.flatten().unwrap_or_default().to_vec()))
}
/// Up to `limit` of a Flow's leases that no event or marker relies on which a read can still find. None while
/// any of those is still to be erased.
pub(crate) fn releasable(rows: &impl Read, flow: &str, limit: usize) -> Result<Vec<Edge>> {
    for erasure in erasures(rows, flow)? {
        if !is_erased(rows, flow, &erasure)? {
            return Ok(vec![]);
        }
    }
    let kept = Scan::of("kept_ranges", "flow viewpoint")?.with(texts([flow]));
    let mut bands = vec![];
    for kept in rows.first(&kept, usize::MAX)? {
        bands.extend(Leases::of(&kept)?);
    }
    let floor = floor(rows, flow)?.context("a compaction of no Flow")?;
    let mut found = vec![];
    for windows in heap::releasable(flow, &floor, bands) {
        if found.len() == limit {
            break;
        }
        let edges = Scan::of("userspace_edges", "retainer node")?.from(texts([&windows.start]));
        for edge in rows.first(&edges, limit - found.len())? {
            let (node, retainer) = (edge.text("node")?, edge.text("retainer")?);
            if retainer >= windows.end.as_str() {
                break;
            }
            found.push((node.into(), retainer.into()));
        }
    }
    Ok(found)
}

/// Release up to `limit` of the leases that nothing relies on any more.
pub(crate) fn release_leases(
    draft: &mut Draft<impl Read>,
    flow: &str,
    limit: usize,
    at: &str,
) -> Result<()> {
    let edges = releasable(draft, flow, limit)?;
    release_all(draft, &edges, at)
}
/// Forget an erasure's markers through this one, once all is released that they retain. Each takes some of
/// `limit`.
pub(crate) fn release_markers(
    draft: &mut Draft<impl Read>,
    flow: &str,
    (erasure, through): (&Erasure, &Viewpoint),
    limit: usize,
    at: &str,
) -> Result<()> {
    let mut budget = limit;
    for viewpoint in markers(draft, flow, erasure, limit)? {
        if viewpoint > *through || budget == 0 {
            break;
        }
        let (owner, before) = (heap::marker_retainer(flow, &viewpoint), budget);
        if release_from(draft, &owner, &mut budget, at)? {
            let marker = draft.get("marker_ranges", &texts([flow, &viewpoint.lexidecimal()]))?;
            draft.delete(&marker.context("no such marker")?)?;
        }
        // One without any edge takes something too.
        budget = budget.min(before - 1);
    }
    Ok(())
}
