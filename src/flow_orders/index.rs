//! What `default.turso` knows of Flows' BulkOrders, and how that changes.
use super::{Order, prefix};
use crate::{
    analogue::{End, Index, Sealed},
    checksum::{self, Run},
    commits,
    deltaflow::{Leases, Row, positive},
    erasure, feeds, lexidecimal,
    store::{Draft, Read, Record, Scan, texts},
};
use anyhow::{Context, Result, ensure};
use num_bigint::BigUint;
use std::ops::Range;
use uuid::Uuid;

/// A row of `bulk_orders`, with that of `bulk_manifests`, which may be long.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Planned {
    pub flow: String,
    /// What its object ends with.
    pub manifest: Index,
    pub run: Run,
    /// The update id of its last event, or empty for one that ends within a delta.
    pub update: Vec<u8>,
    /// Empty until its object is known to be there.
    pub etag: String,
}
impl Planned {
    fn read(rows: &impl Read, row: &Record) -> Result<Self> {
        let manifest = rows
            .get("bulk_manifests", &row.key)?
            .context("no manifest")?;
        Ok(Self {
            flow: row.text("flow")?.into(),
            manifest: Index::decode(manifest.bytes("manifest")?.context("no manifest")?)?,
            run: Run {
                before: checksum::parse(row.text("base_crc32c")?)?,
                after: checksum::parse(row.text("crc32c")?)?,
            },
            update: row.bytes("update_id")?.context("no update id")?.into(),
            etag: row.text("etag")?.into(),
        })
    }
    fn put(&self, draft: &mut Draft<impl Read>) -> Result<()> {
        let (flow, manifest) = (&self.flow, &self.manifest);
        let key = texts([flow, &positive(&manifest.lowest)]);
        let mut long = Record::new("bulk_manifests", key.clone())?;
        long.set_bytes("manifest", &manifest.encode()?)?;
        draft.put(long)?;
        let mut row = Record::new("bulk_orders", key)?;
        row.set("highest", &positive(&manifest.order().highest))?;
        row.set("coordinate", &manifest.coordinate.to_string())?;
        row.set_int("bulkmanifest_start", manifest.length().try_into()?)?;
        row.set("base_crc32c", &checksum::format(self.run.before))?;
        row.set("crc32c", &checksum::format(self.run.after))?;
        row.set_bytes("update_id", &self.update)?;
        row.set("etag", &self.etag)?;
        draft.put(row)
    }
    /// Of one that is ready to upload.
    pub(crate) fn of(flow: &str, sealed: &Sealed) -> Self {
        Self {
            flow: flow.into(),
            manifest: sealed.index.clone(),
            run: sealed.body.run,
            update: sealed.update.clone().unwrap_or_default(),
            etag: String::new(),
        }
    }
    pub(super) fn start(&self) -> End {
        End {
            milestone: &self.manifest.lowest - 1u8,
            coordinate: self.manifest.coordinate.clone(),
            crc32c: self.run.before,
        }
    }
    pub(super) fn end(&self) -> End {
        End {
            milestone: self.manifest.order().highest - 1u8,
            coordinate: &self.manifest.coordinate + self.manifest.length(),
            crc32c: self.run.after,
        }
    }
}

fn milestone(row: &Record, field: &str) -> Result<BigUint> {
    lexidecimal::decode(row.text(field)?)?
        .to_biguint()
        .with_context(|| format!("a negative {field}"))
}
fn order(row: &Record) -> Result<Order> {
    Ok(Order {
        lowest: milestone(row, "lowest")?,
        highest: milestone(row, "highest")?,
    })
}
/// A Flow's rows from the last that has this event or begins
/// before it, or from the last of all, to the first.
fn briefs(flow: &str, event: Option<&BigUint>) -> Result<Scan> {
    let rows = Scan::of("bulk_orders", "flow lowest")?.with(texts([flow]));
    Ok(rows.through(event.map_or(vec![], |event| texts([&positive(event)]))))
}

/// Where a Flow's next BulkOrder starts.
pub(crate) fn end(rows: &impl Read, flow: &str) -> Result<End> {
    let last = rows.first(&briefs(flow, None)?, 1)?;
    let last = last.first().map(|last| {
        anyhow::Ok(End {
            milestone: milestone(last, "highest")? - 1u8,
            coordinate: last.text("coordinate")?.parse::<BigUint>()?
                + usize::try_from(last.int("bulkmanifest_start")?)?,
            crc32c: checksum::parse(last.text("crc32c")?)?,
        })
    });
    let last = last.transpose()?.unwrap_or_default();
    // All that is left of it may be what branches need.
    let erased = compacted(rows, flow)?;
    Ok(if erased.milestone > last.milestone {
        erased
    } else {
        last
    })
}
/// Where the last of a Flow's erased events ends.
pub(crate) fn compacted(rows: &impl Read, flow: &str) -> Result<End> {
    let Some(tail) = rows.get("flow_tails", &texts([flow]))? else {
        return Ok(End::default());
    };
    Ok(End {
        milestone: milestone(&tail, "compacted")?,
        coordinate: tail.text("compacted_coordinate")?.parse()?,
        crc32c: checksum::parse(tail.text("compacted_crc32c")?)?,
    })
}
/// Every BulkOrder.
pub(crate) fn all(rows: &impl Read) -> Result<Vec<Planned>> {
    let all = rows.first(&Scan::of("bulk_orders", "flow lowest")?, usize::MAX)?;
    all.iter().map(|row| Planned::read(rows, row)).collect()
}
/// Those whose objects are not known to be there, of every Flow.
fn waiting() -> Result<Scan> {
    Ok(Scan::of("bulk_orders", "etag flow lowest")?.with(texts([""])))
}
/// Every BulkOrder whose object is not known to be there.
pub(crate) fn unfinished(rows: &impl Read) -> Result<Vec<Planned>> {
    let all = rows.first(&waiting()?, usize::MAX)?;
    all.iter().map(|row| Planned::read(rows, row)).collect()
}
/// Whether there is no such BulkOrder.
pub(crate) fn is_finished(rows: &impl Read) -> Result<bool> {
    Ok(rows.first(&waiting()?, 1)?.is_empty())
}

/// What one is, without its manifest.
pub(super) struct Brief {
    pub order: Order,
    pub etag: String,
}
/// Rows that have any of a Flow's events after `after` and through `through`, the last first.
pub(super) fn meeting(
    rows: &impl Read,
    flow: &str,
    after: &BigUint,
    through: &BigUint,
) -> Result<Vec<Brief>> {
    let mut found = vec![];
    if after >= through {
        return Ok(found);
    }
    rows.pass(&briefs(flow, Some(through))?, |row| {
        let order = order(&row)?;
        let meets = order.highest > after + 1u8;
        if meets {
            let etag = row.text("etag")?.into();
            found.push(Brief { order, etag });
        }
        Ok(meets)
    })?;
    Ok(found)
}
pub(super) fn row(rows: &impl Read, flow: &str, order: &Order) -> Result<Planned> {
    let found = rows.get("bulk_orders", &texts([flow, &positive(&order.lowest)]))?;
    let found = found.map(|row| Planned::read(rows, &row)).transpose()?;
    found
        .filter(|row| row.manifest.order() == *order)
        .with_context(|| format!("no such BulkOrder of Flow {flow:?}"))
}
/// Whether a BulkOrder has an event that is erased: one before the last of those which no row
/// has. That stays so, so an index that is behind says so of none that a later one needs.
pub(crate) fn has_erased(rows: &impl Read, flow: &str, order: &Order) -> Result<bool> {
    let after = &order.lowest - 1u8;
    let through = (&order.highest - 1u8).min(compacted(rows, flow)?.milestone);
    if after >= through {
        return Ok(false);
    }
    let met = meeting(rows, flow, &after, &through)?;
    let kept = met.iter().map(|Brief { order, .. }| {
        let last = (&order.highest - 1u8).min(through.clone());
        last - (&order.lowest - 1u8).max(after.clone())
    });
    Ok(kept.sum::<BigUint>() < through - after)
}

// What compaction has to know of a Flow's events. Whoever has its BulkOrders can answer.

/// Whether every event through `through` that is not erased has a BulkOrder that is there.
pub(crate) fn archived(rows: &impl Read, flow: &str, through: &BigUint) -> Result<bool> {
    if end(rows, flow)?.milestone < *through {
        return Ok(false);
    }
    let missing = Scan::of("bulk_orders", "etag flow lowest")?.with(texts(["", flow]));
    let missing = rows.first(&missing, 1)?;
    (missing.first()).map_or(Ok(true), |first| Ok(milestone(first, "lowest")? > *through))
}
/// Whether any BulkOrder has a Flow's events after the first of these and through the other.
pub(crate) fn has_any(
    rows: &impl Read,
    flow: &str,
    (after, through): (&BigUint, &BigUint),
) -> Result<bool> {
    Ok(!meeting(rows, flow, after, through)?.is_empty())
}
/// What an event left its Flow at.
pub(crate) fn strength_at(rows: &impl Read, flow: &str, event: &BigUint) -> Result<Vec<u8>> {
    let found = meeting(rows, flow, &(event - 1u8), event)?;
    let found = found.first().context("no BulkOrder has an event")?;
    let found = row(rows, flow, &found.order)?;
    let strength = found.manifest.strength_at(event);
    Ok(strength.context("a manifest without strengths")?.to_vec())
}
/// What an event left its Flow at, whether a BulkOrder or only `recent` has it, or what the
/// Flow began with, for zero. No event before what the latest marker covers is looked for.
pub(crate) fn strength_since(
    rows: &impl Read,
    recent: &feeds::Index,
    flow: &str,
    event: &BigUint,
) -> Result<Vec<u8>> {
    if *event == BigUint::ZERO {
        return Ok(commits::opening(rows, flow)?.unwrap_or_default());
    }
    if has_any(rows, flow, (&(event - 1u8), event))? {
        return strength_at(rows, flow, event);
    }
    // It is erased if the Flow was compacted to a marker that covers it.
    if *event <= compacted(rows, flow)?.milestone {
        return Ok(erasure::floor(rows, flow)?.unwrap_or_default());
    }
    let mut strength = None;
    recent.describe(flow, &(event - 1u8), event, |after, _| {
        strength = Some(after.to_vec());
    })?;
    strength.with_context(|| format!("no event {event} of Flow {flow:?} to be found"))
}
/// The band of events of which a BulkOrder or only `recent` has each.
pub(crate) fn band_since(
    rows: &impl Read,
    recent: &feeds::Index,
    flow: &str,
    (after, through): (&BigUint, &BigUint),
) -> Result<Option<Leases>> {
    let mut found = band(rows, flow, after, through)?;
    let after = end(rows, flow)?.milestone.max(after.clone());
    recent.describe(flow, &after, through, |_, leases| {
        let both = [found.take(), leases.cloned()];
        found = both.into_iter().flatten().reduce(Leases::with);
    })?;
    Ok(found)
}
/// The weakest and the strongest lease that a Flow's events after `after` and through
/// `through` rely on.
pub(crate) fn band(
    rows: &impl Read,
    flow: &str,
    after: &BigUint,
    through: &BigUint,
) -> Result<Option<Leases>> {
    let mut band = None;
    for found in meeting(rows, flow, after, through)? {
        let leases = row(rows, flow, &found.order)?.manifest.band(after, through);
        band = [band, leases].into_iter().flatten().reduce(Leases::with);
    }
    Ok(band)
}

/// Part of a BulkOrder that is there.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Part {
    pub key: String,
    pub etag: String,
    pub range: Range<usize>,
    /// Its last event.
    pub through: BigUint,
}
/// Where the Flow's events after `after` and up to `through` are, as far as the
/// BulkOrder that has the first of them goes.
pub(crate) fn find(
    rows: &impl Read,
    (flow, revision): (&str, &Uuid),
    after: &BigUint,
    through: Option<&BigUint>,
) -> Result<Option<Part>> {
    let next = after + 1u8;
    let found = rows.first(&briefs(flow, Some(&next))?, 1)?;
    let Some(found) = found.first() else {
        return Ok(None);
    };
    let (order, etag) = (order(found)?, found.text("etag")?);
    if !order.covers(&next) || etag.is_empty() {
        return Ok(None);
    }
    let manifest = row(rows, flow, &order)?.manifest;
    let end = match through {
        Some(through) if *through < order.highest => through + 1u8,
        _ => order.highest.clone(),
    };
    Ok(Some(Part {
        key: order.key(
            &prefix(flow, revision),
            manifest.length(),
            &manifest.coordinate,
        )?,
        etag: etag.into(),
        range: manifest.range(&next, &end)?,
        through: end - 1u8,
    }))
}

/// Index one where the Flow's last ends, within its published events.
pub(crate) fn insert(draft: &mut Draft<impl Read>, planned: &Planned) -> Result<()> {
    let (flow, manifest) = (&planned.flow, &planned.manifest);
    ensure!(
        planned.start() == end(draft, flow)?
            && !manifest.ends.is_empty()
            && manifest.describes_all()
            && planned.etag.is_empty(),
        "a BulkOrder of Flow {flow:?} does not follow its last"
    );
    let (last, tail) = (planned.end().milestone, Row::load(draft, flow)?);
    let at = tail.with_context(|| format!("no Flow {flow:?}"))?.at;
    ensure!(
        last <= at.milestone,
        "a BulkOrder of Flow {flow:?} passes its last event"
    );
    ensure!(
        !planned.update.is_empty() && (last < at.milestone || planned.update == at.update),
        "a BulkOrder of Flow {flow:?} ends with another delta than it has"
    );
    planned.put(draft)
}
/// Record that the object of a Flow's BulkOrder is there.
pub(crate) fn complete(
    draft: &mut Draft<impl Read>,
    (flow, lowest, etag): &(String, BigUint, String),
) -> Result<()> {
    ensure!(!etag.is_empty(), "a BulkOrder without an ETag");
    let row = draft.get("bulk_orders", &texts([flow, &positive(lowest)]))?;
    let mut row = row.context("no BulkOrder to complete")?;
    row.set("etag", etag)?;
    draft.put(row)
}

/// What is left of these rows without a Flow's events after `after` and through `through`, and of which each is.
pub(super) fn left(met: &[Brief], after: &BigUint, through: &BigUint) -> Vec<(Order, Order)> {
    let (Some(last), Some(first)) = (met.first(), met.last()) else {
        return vec![];
    };
    let mut left = vec![];
    if first.order.lowest <= *after {
        let highest = after + 1u8;
        let lowest = first.order.lowest.clone();
        left.push((Order { lowest, highest }, first.order.clone()));
    }
    if last.order.highest > through + 1u8 {
        let lowest = through + 1u8;
        let highest = last.order.highest.clone();
        left.push((Order { lowest, highest }, last.order.clone()));
    }
    left
}
/// Whether the index still is what these were made from, and has something to let go of.
pub(crate) fn can_cut(
    rows: &impl Read,
    flow: &str,
    (after, through): (&BigUint, &BigUint),
    trimmed: &[Planned],
) -> Result<bool> {
    let met = meeting(rows, flow, after, through)?;
    let expected = left(&met, after, through);
    let expected = expected.iter().map(|(order, _)| order);
    let made = trimmed.iter().map(|trimmed| trimmed.manifest.order());
    Ok(!met.is_empty() && met.iter().all(|row| !row.etag.is_empty()) && made.eq(expected.cloned()))
}
/// Have the index let go of a Flow's events after `after` and through `through`, with these
/// in place of the BulkOrders that have others too.
pub(crate) fn cut(
    draft: &mut Draft<impl Read>,
    flow: &str,
    (after, through): (&BigUint, &BigUint),
    trimmed: &[Planned],
) -> Result<()> {
    ensure!(
        can_cut(draft, flow, (after, through), trimmed)?
            && trimmed
                .iter()
                .all(|new| new.flow == flow && !new.etag.is_empty()),
        "Flow {flow:?} cannot let go of events through {through}"
    );
    let met = meeting(draft, flow, after, through)?;
    let last = row(draft, flow, &met[0].order)?.end();
    let rest = trimmed.last().filter(|new| new.manifest.lowest > *through);
    let at = rest.map_or(last, Planned::start);
    ensure!(at.milestone == *through, "a BulkOrder that ends elsewhere");
    for Brief { order, .. } in &met {
        let key = texts([flow, &positive(&order.lowest)]);
        draft.delete(&Record::new("bulk_manifests", key.clone())?)?;
        draft.delete(&Record::new("bulk_orders", key)?)?;
    }
    for new in trimmed {
        new.put(draft)?;
    }
    if compacted(draft, flow)?.milestone < *through {
        let tail = draft.get("flow_tails", &texts([flow]))?;
        let mut tail = tail.with_context(|| format!("no events of Flow {flow:?}"))?;
        tail.set("compacted", &positive(through))?;
        tail.set("compacted_coordinate", &at.coordinate.to_string())?;
        tail.set("compacted_crc32c", &checksum::format(at.crc32c))?;
        draft.put(tail)?;
    }
    Ok(())
}
