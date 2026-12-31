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
use std::sync::Arc;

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
fn select(conn: &Arc<Connection>, which: &str) -> Result<Vec<Planned>> {
    let sql = format!(
        "SELECT lowest,highest,coordinate,bulkmanifest_start,base_crc32c,crc32c,etag FROM bulk_orders {which}"
    );
    turso::Rows::of(conn.clone()).select(&sql, [], |row| {
        Ok(Planned {
            order: Order {
                lowest: milestone(row.get(0)?)?,
                highest: milestone(row.get(1)?)?,
            },
            coordinate: row.get::<&str>(2)?.parse()?,
            length: row.get::<i64>(3)?.try_into()?,
            run: Run {
                before: checksum::parse(row.get(4)?)?,
                after: checksum::parse(row.get(5)?)?,
            },
            etag: row.get(6)?,
        })
    })
}
/// Those that have any event after this one, in order.
pub(crate) fn after(conn: &Arc<Connection>, event: &BigUint) -> Result<Vec<Planned>> {
    let next = positive(&(event + 1u8));
    select(conn, &format!("WHERE highest>{} ORDER BY lowest", q(&next)))
}
/// Those whose objects are not known to be there.
pub(crate) fn unfinished(conn: &Arc<Connection>) -> Result<Vec<Planned>> {
    select(conn, "WHERE etag='' ORDER BY lowest")
}
/// Where the last one ends.
fn end(conn: &Arc<Connection>) -> Result<End> {
    let last = select(conn, "ORDER BY lowest DESC LIMIT 1")?;
    Ok(last.first().map(Planned::end).unwrap_or_default())
}
/// Where the next one starts, if this is the latest backup.
pub(crate) fn start(conn: &Arc<Connection>, latest: Option<&Checkpoint>) -> Result<End> {
    let last = end(conn)?;
    let backup = latest.filter(|latest| latest.milestone > last.milestone);
    Ok(backup.map_or(last, |backup| End {
        milestone: backup.milestone.clone(),
        coordinate: backup.coordinate.clone(),
        crc32c: backup.crc32c,
    }))
}

/// Index one where the last ends, or after what the latest backup covers.
fn insert(conn: &Arc<Connection>, planned: &Planned) -> Result<()> {
    let last = end(conn)?;
    let start = planned.start();
    ensure!(
        start == last
            || start.milestone > last.milestone && Some(start.milestone) == covered(conn)?,
        "a BulkOrder of the Basin does not follow the last"
    );
    ensure!(
        planned.order.highest > planned.order.lowest && planned.etag.is_empty(),
        "invalid BulkOrder of the Basin"
    );
    conn.execute(format!(
        "INSERT INTO bulk_orders(lowest,highest,coordinate,bulkmanifest_start,base_crc32c,crc32c) VALUES({},{},'{}',{},'{}','{}')",
        q(&positive(&planned.order.lowest)),
        q(&positive(&planned.order.highest)),
        planned.coordinate,
        planned.length,
        checksum::format(planned.run.before),
        checksum::format(planned.run.after),
    ))?;
    Ok(())
}
/// Apply a change that event `upstream` journals.
pub(crate) fn apply(
    conn: &Arc<Connection>,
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
                insert(conn, planned)?;
            }
        }
        Change::Complete { basin, .. } => {
            for (lowest, etag) in basin {
                ensure!(!etag.is_empty(), "a BulkOrder without an ETag");
                let mut query = conn.prepare(format!(
                    "UPDATE bulk_orders SET etag={} WHERE lowest={}",
                    q(etag),
                    q(&positive(lowest))
                ))?;
                query.run_ignore_rows()?;
                ensure!(query.n_change() == 1, "no BulkOrder to complete");
            }
        }
    }
    Ok(())
}
/// Whether a backup may cover `milestone`: all are there, and none goes past it.
pub(super) fn settled(conn: &Arc<Connection>, milestone: &BigUint) -> Result<()> {
    ensure!(
        unfinished(conn)?.is_empty() && end(conn)?.milestone <= *milestone,
        "a backup before its BulkOrders"
    );
    Ok(())
}
/// Forget those that a round deletes.
pub(super) fn forget(conn: &Arc<Connection>, through: &BigUint) -> Result<()> {
    conn.execute(format!(
        "DELETE FROM bulk_orders WHERE lowest<={}",
        q(&positive(through))
    ))?;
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
