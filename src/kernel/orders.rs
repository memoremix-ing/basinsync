//! The Basin's own BulkOrders, as its `kernel.turso` indexes them.
use super::*;
use crate::{
    analogue::{Builder, End, Order, Sealed},
    checksum::{self, Run},
    deltaflow::positive,
    epilogue::Checkpoint,
    lexidecimal,
    spool::Spool,
};

pub(super) const SCHEMA: &str = "CREATE TABLE bulk_orders (lowest TEXT PRIMARY KEY NOT NULL, highest TEXT NOT NULL, coordinate TEXT NOT NULL, bulkmanifest_start INTEGER NOT NULL CHECK (bulkmanifest_start > 0), base_crc32c TEXT NOT NULL, crc32c TEXT NOT NULL, etag TEXT NOT NULL DEFAULT '');";

/// A row of `bulk_orders`.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Planned {
    pub order: Order,
    pub coordinate: BigUint,
    /// Of its events, which its manifest follows.
    pub length: usize,
    pub run: Run,
    /// Empty until its object is known to be there.
    pub etag: String,
}
impl Planned {
    fn read(record: &Record) -> Result<Self> {
        Ok(Self {
            order: Order {
                lowest: milestone(record.text("lowest")?)?,
                highest: milestone(record.text("highest")?)?,
            },
            coordinate: record.text("coordinate")?.parse()?,
            length: record.int("bulkmanifest_start")?.try_into()?,
            run: Run {
                before: checksum::parse(record.text("base_crc32c")?)?,
                after: checksum::parse(record.text("crc32c")?)?,
            },
            etag: record.text("etag")?.into(),
        })
    }
    fn record(&self) -> Result<Record> {
        let mut record = Record::new("kernel_bulk_orders", texts([&positive(&self.order.lowest)]))?;
        record.set("highest", &positive(&self.order.highest))?;
        record.set("coordinate", &self.coordinate.to_string())?;
        record.set_int("bulkmanifest_start", self.length.try_into()?)?;
        record.set("base_crc32c", &checksum::format(self.run.before))?;
        record.set("crc32c", &checksum::format(self.run.after))?;
        record.set("etag", &self.etag)?;
        Ok(record)
    }
    pub(crate) fn of(sealed: &Sealed) -> Self {
        Self {
            order: sealed.index.order(),
            coordinate: sealed.index.coordinate.clone(),
            length: sealed.index.length(),
            run: sealed.body.run,
            etag: String::new(),
        }
    }
    fn start(&self) -> End {
        End {
            milestone: &self.order.lowest - 1u8,
            coordinate: self.coordinate.clone(),
            crc32c: self.run.before,
        }
    }
    pub(crate) fn end(&self) -> End {
        End {
            milestone: &self.order.highest - 1u8,
            coordinate: &self.coordinate + self.length,
            crc32c: self.run.after,
        }
    }
}

fn milestone(text: &str) -> Result<BigUint> {
    lexidecimal::decode(text)?
        .to_biguint()
        .context("negative Milestone in a BulkOrder's row")
}
fn in_order() -> Result<Scan> {
    Scan::of("kernel_bulk_orders", "lowest")
}
/// Those that have any event after this one, in order.
pub(crate) fn after(rows: &impl Read, event: &BigUint) -> Result<Vec<Planned>> {
    let mut found = vec![];
    // Each ends where the next one starts, or before.
    rows.pass(&in_order()?.through(vec![]), |order| {
        let planned = Planned::read(&order)?;
        let more = planned.order.highest > event + 1u8;
        if more {
            found.push(planned);
        }
        Ok(more)
    })?;
    found.reverse();
    Ok(found)
}
/// Those whose objects are not known to be there.
pub(crate) fn unfinished(rows: &impl Read) -> Result<Vec<Planned>> {
    let mut found = vec![];
    rows.pass(&in_order()?, |order| {
        if order.text("etag")?.is_empty() {
            found.push(Planned::read(&order)?);
        }
        Ok(true)
    })?;
    Ok(found)
}
/// Where the last one ends.
fn end(rows: &impl Read) -> Result<End> {
    let last = rows.first(&in_order()?.through(vec![]), 1)?;
    let last = last.first().map(Planned::read).transpose()?;
    Ok(last.as_ref().map(Planned::end).unwrap_or_default())
}
/// Where the next one starts, if this is the latest backup.
pub(crate) fn start(rows: &impl Read, latest: Option<&Checkpoint>) -> Result<End> {
    let last = end(rows)?;
    let backup = latest.filter(|latest| latest.milestone > last.milestone);
    Ok(backup.map_or(last, |backup| End {
        milestone: backup.milestone.clone(),
        coordinate: backup.coordinate.clone(),
        crc32c: backup.crc32c,
    }))
}

/// Index one where the last ends, or after what the latest backup covers.
fn insert(draft: &mut Draft<impl Read>, planned: &Planned) -> Result<()> {
    let last = end(draft)?;
    let start = planned.start();
    ensure!(
        start == last
            || start.milestone > last.milestone && Some(start.milestone) == covered(draft)?,
        "a BulkOrder of the Basin does not follow the last"
    );
    ensure!(
        planned.order.highest > planned.order.lowest && planned.etag.is_empty(),
        "invalid BulkOrder of the Basin"
    );
    draft.put(planned.record()?)
}
/// Apply a change that event `upstream` journals.
pub(crate) fn decide(
    draft: &mut Draft<impl Read>,
    change: &crate::archive::Change,
    upstream: &BigUint,
) -> Result<()> {
    use crate::archive::Change;
    match change {
        Change::Plan { basin, .. } => {
            for planned in basin {
                ensure!(
                    planned.order.highest <= *upstream,
                    "a BulkOrder of what is not published"
                );
                insert(draft, planned)?;
            }
        }
        Change::Complete { basin, .. } => {
            for (lowest, etag) in basin {
                ensure!(!etag.is_empty(), "a BulkOrder without an ETag");
                let order = draft.get("kernel_bulk_orders", &texts([&positive(lowest)]))?;
                let mut order = order.context("no BulkOrder to complete")?;
                order.set("etag", etag)?;
                draft.put(order)?;
            }
        }
    }
    Ok(())
}
/// Whether a backup may cover `milestone`: all are there, and none goes past it.
pub(super) fn settled(rows: &impl Read, milestone: &BigUint) -> Result<()> {
    ensure!(
        unfinished(rows)?.is_empty() && end(rows)?.milestone <= *milestone,
        "a backup before its BulkOrders"
    );
    Ok(())
}
/// Forget those that a round deletes.
pub(super) fn forget(draft: &mut Draft<impl Read>, through: &BigUint) -> Result<()> {
    let old = in_order()?.through(texts([&positive(through)]));
    for order in draft.first(&old, usize::MAX)? {
        draft.delete(&order)?;
    }
    Ok(())
}

/// Make BulkOrders of all that follows `start`, up to a published prefix.
pub(crate) fn plan(
    spool: &Spool,
    start: End,
    through: &timeline::Prefix,
    target: usize,
) -> Result<Vec<Sealed>> {
    let mut made = vec![];
    let mut at = start;
    while at.milestone < *through.milestone() {
        let sealed = gather(spool, &at, |event, length| {
            length < target && event < through.milestone()
        })?;
        at = Planned::of(&sealed).end();
        made.push(sealed);
    }
    ensure!(
        at.milestone > *through.milestone()
            || (&at.coordinate, at.crc32c) == (through.coordinate(), through.crc32c()),
        "events on disk are not what was published"
    );
    Ok(made)
}
/// Make a planned one again.
pub(crate) fn again(spool: &Spool, planned: &Planned) -> Result<Sealed> {
    let sealed = gather(spool, &planned.start(), |event, _| {
        event + 1u8 < planned.order.highest
    })?;
    ensure!(
        Planned::of(&sealed) == *planned,
        "events on disk are not what a BulkOrder was planned from"
    );
    Ok(sealed)
}
/// One of the events after `start`, for as long as there is to be `more` after its last,
/// or after so many bytes.
fn gather(spool: &Spool, start: &End, more: impl Fn(&BigUint, usize) -> bool) -> Result<Sealed> {
    let mut milestone = &start.milestone + 1u8;
    let mut builder = Builder::new(start.clone());
    loop {
        let (piece, bytes) = spool.event(&(&start.coordinate + builder.len()))?;
        builder.add(&milestone, &bytes, piece)?;
        if !more(&milestone, builder.len()) {
            return builder.finish();
        }
        milestone += 1u8;
    }
}
