//! The BulkOrders of a Flow's Analogue: the archive clients recover a Flow from.
//!
//! `default.turso` indexes them, one gapless run per Flow but for what is erased. A row is
//! published before its object is uploaded, and names the object's ETag after.
use crate::{
    analogue::{self, End, Index, Order, Sealed},
    checksum::{self, Run},
    deltaflow::{Leases, Request, Row, positive},
    event,
    feeds::{self, Found},
    lexidecimal,
    object_read::Retrying,
    spool::{Body, Piece, Spool},
    timeline::Snapshot,
    turso::{self, Rows},
};
use anyhow::{Context, Result, ensure};
use num_bigint::BigUint;
use s3::Bucket;
use std::{collections::BTreeSet, num::NonZeroUsize, ops::Range, sync::Arc};
use turso_core::{Connection, Value};
use uuid::Uuid;

/// Events at which to end a BulkOrder with their delta, so that its row stays small.
const EVENTS: usize = 8192;

pub fn prefix(flow: &str, revision: &Uuid) -> String {
    format!("userspace/flows/{flow}/{revision}/analogue/")
}

/// Whether S3 has room for the key of any BulkOrder of what a request appends.
pub fn check_keys(request: &Request) -> Result<()> {
    for (flow, at, events) in request.appends() {
        event::valid_flow(flow)?;
        let lowest = &at.milestone + 1u8;
        let order = Order {
            highest: &lowest + events.count() + 1u8,
            lowest,
        };
        order.key(&prefix(flow, &Uuid::nil()), 16, &BigUint::ZERO)?;
    }
    Ok(())
}

/// A row of `bulk_orders`.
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

fn load<const N: usize>(
    conn: &Arc<Connection>,
    condition: &str,
    values: [Value; N],
) -> Result<Vec<Planned>> {
    let sql = format!(
        "SELECT flow, manifest, base_crc32c, crc32c, update_id, etag FROM bulk_orders {condition}"
    );
    Rows::of(conn.clone()).select(&sql, values, |row| {
        Ok(Planned {
            flow: row.get(0)?,
            manifest: manifest(row.get_value(1))?,
            run: Run {
                before: checksum::parse(row.get::<&str>(2)?)?,
                after: checksum::parse(row.get::<&str>(3)?)?,
            },
            update: match row.get_value(4) {
                Value::Blob(update) => update.clone(),
                _ => anyhow::bail!("an update id must be a blob"),
            },
            etag: row.get(5)?,
        })
    })
}
fn manifest(value: &Value) -> Result<Index> {
    let Value::Blob(message) = value else {
        anyhow::bail!("a manifest must be a blob");
    };
    Index::decode(message)
}

fn milestone(text: &str) -> Result<BigUint> {
    lexidecimal::decode(text)?
        .to_biguint()
        .context("negative Milestone in a BulkOrder's row")
}

fn text(value: impl Into<String>) -> Value {
    Value::build_text(value.into())
}
fn change(conn: &Arc<Connection>, sql: &str, values: &[Value]) -> Result<i64> {
    let mut query = conn.prepare(sql)?;
    for (index, value) in values.iter().enumerate() {
        query.bind_at(NonZeroUsize::new(index + 1).unwrap(), value.clone())?;
    }
    query.run_ignore_rows()?;
    Ok(query.n_change())
}

/// Where a Flow's next BulkOrder starts.
fn end(conn: &Arc<Connection>, flow: &str) -> Result<End> {
    // Its manifest may be long, and nothing here needs it.
    let sql = "SELECT highest, coordinate, bulkmanifest_start, crc32c FROM bulk_orders WHERE flow = ?1 ORDER BY lowest DESC LIMIT 1";
    let last = Rows::of(conn.clone()).select(sql, [text(flow)], |row| {
        Ok(End {
            milestone: milestone(row.get(0)?)? - 1u8,
            coordinate: row.get::<&str>(1)?.parse::<BigUint>()?
                + usize::try_from(row.get::<i64>(2)?)?,
            crc32c: checksum::parse(row.get(3)?)?,
        })
    })?;
    let last = last.into_iter().next().unwrap_or_default();
    // All that is left of it may be what branches need.
    let erased = compacted(conn, flow)?;
    Ok(if erased.milestone > last.milestone {
        erased
    } else {
        last
    })
}

/// Where the last of a Flow's erased events ends.
pub(crate) fn compacted(conn: &Arc<Connection>, flow: &str) -> Result<End> {
    let sql =
        "SELECT compacted, compacted_coordinate, compacted_crc32c FROM flow_tails WHERE flow = ?1";
    let found = Rows::of(conn.clone()).select(sql, [text(flow)], |row| {
        Ok(End {
            milestone: milestone(row.get(0)?)?,
            coordinate: row.get::<&str>(1)?.parse()?,
            crc32c: checksum::parse(row.get(2)?)?,
        })
    })?;
    Ok(found.into_iter().next().unwrap_or_default())
}

pub(crate) fn all(conn: &Arc<Connection>) -> Result<Vec<Planned>> {
    load(conn, "ORDER BY flow, lowest", [])
}
/// Every BulkOrder whose object is not known to be there.
pub fn unfinished(conn: &Arc<Connection>) -> Result<Vec<Planned>> {
    load(conn, "WHERE etag = '' ORDER BY flow, lowest", [])
}

/// A row without its manifest, which may be long.
struct Brief {
    order: Order,
    etag: String,
}
/// Rows that have any of a Flow's events after `after` and through `through`, the last first.
fn meeting(
    conn: &Arc<Connection>,
    flow: &str,
    after: &BigUint,
    through: &BigUint,
) -> Result<Vec<Brief>> {
    let mut found = vec![];
    if after >= through {
        return Ok(found);
    }
    let sql = "SELECT lowest, highest, etag FROM bulk_orders WHERE flow = ?1 AND lowest <= ?2 ORDER BY lowest DESC";
    let values = [text(flow), text(positive(through))];
    Rows::of(conn.clone()).each(sql, values, |row| {
        let order = Order {
            lowest: milestone(row.get(0)?)?,
            highest: milestone(row.get(1)?)?,
        };
        let meets = order.highest > after + 1u8;
        if meets {
            let etag = row.get(2)?;
            found.push(Brief { order, etag });
        }
        Ok(meets)
    })?;
    Ok(found)
}
fn row(conn: &Arc<Connection>, flow: &str, order: &Order) -> Result<Planned> {
    let found = load(
        conn,
        "WHERE flow = ?1 AND lowest = ?2",
        [text(flow), text(positive(&order.lowest))],
    )?;
    let found = (found.into_iter().next()).filter(|row| row.manifest.order() == *order);
    found.with_context(|| format!("no such BulkOrder of Flow {flow:?}"))
}
/// Whether a BulkOrder has an event that is erased: one before the last of those which no row
/// has. That stays so, so an index that is behind says so of none that a later one needs.
pub(crate) fn has_erased(conn: &Arc<Connection>, flow: &str, order: &Order) -> Result<bool> {
    let after = &order.lowest - 1u8;
    let through = (&order.highest - 1u8).min(compacted(conn, flow)?.milestone);
    if after >= through {
        return Ok(false);
    }
    let met = meeting(conn, flow, &after, &through)?;
    let kept = met.iter().map(|Brief { order, .. }| {
        let last = (&order.highest - 1u8).min(through.clone());
        last - (&order.lowest - 1u8).max(after.clone())
    });
    Ok(kept.sum::<BigUint>() < through - after)
}

// What compaction has to know of a Flow's events. Whoever has its BulkOrders can answer.

/// Whether every event through `through` that is not erased has a BulkOrder that is there.
pub(crate) fn archived(conn: &Arc<Connection>, flow: &str, through: &BigUint) -> Result<bool> {
    if end(conn, flow)?.milestone < *through {
        return Ok(false);
    }
    let sql =
        "SELECT lowest FROM bulk_orders WHERE etag = '' AND flow = ?1 AND lowest <= ?2 LIMIT 1";
    let values = [text(flow), text(positive(through))];
    let missing = Rows::of(conn.clone()).select(sql, values, |_| Ok(()))?;
    Ok(missing.is_empty())
}
/// Whether any BulkOrder has a Flow's events after the first of these and through the other.
pub(crate) fn has_any(
    conn: &Arc<Connection>,
    flow: &str,
    (after, through): (&BigUint, &BigUint),
) -> Result<bool> {
    Ok(!meeting(conn, flow, after, through)?.is_empty())
}
/// What an event left its Flow at.
pub(crate) fn strength_at(conn: &Arc<Connection>, flow: &str, event: &BigUint) -> Result<Vec<u8>> {
    let found = meeting(conn, flow, &(event - 1u8), event)?;
    let found = found.first().context("no BulkOrder has an event")?;
    let found = row(conn, flow, &found.order)?;
    let strength = found.manifest.strength_at(event);
    Ok(strength.context("a manifest without strengths")?.to_vec())
}
/// What an event left its Flow at, whether a BulkOrder or only `recent` has it, or what the
/// Flow began with, for zero. No event before what the latest marker covers is looked for.
pub(crate) fn strength_since(
    conn: &Arc<Connection>,
    recent: &feeds::Index,
    flow: &str,
    event: &BigUint,
) -> Result<Vec<u8>> {
    if *event == BigUint::ZERO {
        return Ok(turso::opening(conn, flow)?.unwrap_or_default());
    }
    if has_any(conn, flow, (&(event - 1u8), event))? {
        return strength_at(conn, flow, event);
    }
    // It is erased if the Flow was compacted to a marker that covers it.
    if *event <= compacted(conn, flow)?.milestone {
        return Ok(turso::floor(conn, flow)?.unwrap_or_default());
    }
    let mut strength = None;
    recent.describe(flow, &(event - 1u8), event, |after, _| {
        strength = Some(after.to_vec());
    })?;
    strength.with_context(|| format!("no event {event} of Flow {flow:?} to be found"))
}
/// The band of events of which a BulkOrder or only `recent` has each.
pub(crate) fn band_since(
    conn: &Arc<Connection>,
    recent: &feeds::Index,
    flow: &str,
    (after, through): (&BigUint, &BigUint),
) -> Result<Option<Leases>> {
    let mut found = band(conn, flow, after, through)?;
    let after = end(conn, flow)?.milestone.max(after.clone());
    recent.describe(flow, &after, through, |_, leases| {
        let both = [found.take(), leases.cloned()];
        found = both.into_iter().flatten().reduce(Leases::with);
    })?;
    Ok(found)
}
/// The weakest and the strongest lease that a Flow's events after `after` and through
/// `through` rely on.
pub(crate) fn band(
    conn: &Arc<Connection>,
    flow: &str,
    after: &BigUint,
    through: &BigUint,
) -> Result<Option<Leases>> {
    let mut band = None;
    for found in meeting(conn, flow, after, through)? {
        let leases = row(conn, flow, &found.order)?.manifest.band(after, through);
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
    rows: &Rows,
    (flow, revision): (&str, &Uuid),
    after: &BigUint,
    through: Option<&BigUint>,
) -> Result<Option<Part>> {
    let next = after + 1u8;
    let sql = "SELECT lowest, highest, etag FROM bulk_orders WHERE flow = ?1 AND lowest <= ?2 ORDER BY lowest DESC LIMIT 1";
    let found = rows.select(sql, [text(flow), text(positive(&next))], |row| {
        Ok((
            row.get::<String>(0)?,
            row.get::<String>(1)?,
            row.get::<String>(2)?,
        ))
    })?;
    let Some((lowest, highest, etag)) = found.into_iter().next() else {
        return Ok(None);
    };
    let order = Order {
        lowest: milestone(&lowest)?,
        highest: milestone(&highest)?,
    };
    if !order.covers(&next) || etag.is_empty() {
        return Ok(None);
    }
    let sql = "SELECT manifest FROM bulk_orders WHERE flow = ?1 AND lowest = ?2";
    let manifests = rows.select(sql, [text(flow), text(lowest)], |row| {
        manifest(row.get_value(0))
    })?;
    let manifest = manifests.into_iter().next().context("no BulkOrder")?;
    ensure!(
        manifest.order() == order,
        "a BulkOrder of Flow {flow:?} has another's manifest"
    );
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
        etag,
        range: manifest.range(&next, &end)?,
        through: end - 1u8,
    }))
}

impl Planned {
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
    fn start(&self) -> End {
        End {
            milestone: &self.manifest.lowest - 1u8,
            coordinate: self.manifest.coordinate.clone(),
            crc32c: self.run.before,
        }
    }
    fn end(&self) -> End {
        End {
            milestone: self.manifest.order().highest - 1u8,
            coordinate: &self.manifest.coordinate + self.manifest.length(),
            crc32c: self.run.after,
        }
    }

    /// Index it where the Flow's last one ends, within its published events.
    pub(crate) fn insert(&self, conn: &Arc<Connection>) -> Result<()> {
        let (flow, manifest) = (&self.flow, &self.manifest);
        ensure!(
            self.start() == end(conn, flow)?
                && !manifest.ends.is_empty()
                && manifest.describes_all()
                && self.etag.is_empty(),
            "a BulkOrder of Flow {flow:?} does not follow its last"
        );
        let row = Row::load(conn, flow)?.with_context(|| format!("no Flow {flow:?}"))?;
        ensure!(
            self.end().milestone <= row.at.milestone,
            "a BulkOrder of Flow {flow:?} passes its last event"
        );
        ensure!(
            !self.update.is_empty()
                && (self.end().milestone < row.at.milestone || self.update == row.at.update),
            "a BulkOrder of Flow {flow:?} ends with another delta than it has"
        );
        self.store(conn)
    }
    fn store(&self, conn: &Arc<Connection>) -> Result<()> {
        let (flow, manifest) = (&self.flow, &self.manifest);
        let sql = "INSERT INTO bulk_orders (flow, lowest, highest, coordinate, bulkmanifest_start, base_crc32c, crc32c, update_id, manifest, etag) VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10)";
        let values = [
            text(flow),
            text(positive(&manifest.lowest)),
            text(positive(&manifest.order().highest)),
            text(manifest.coordinate.to_string()),
            Value::from_i64(manifest.length().try_into()?),
            text(checksum::format(self.run.before)),
            text(checksum::format(self.run.after)),
            Value::from_blob(self.update.clone()),
            Value::from_blob(manifest.encode()?),
            text(self.etag.clone()),
        ];
        change(conn, sql, &values).map(drop)
    }
}
/// Record that the object of a Flow's BulkOrder is there.
pub(crate) fn complete(
    conn: &Arc<Connection>,
    (flow, lowest, etag): &(String, BigUint, String),
) -> Result<()> {
    ensure!(!etag.is_empty(), "a BulkOrder without an ETag");
    let sql = "UPDATE bulk_orders SET etag = ?1 WHERE flow = ?2 AND lowest = ?3";
    let changed = change(conn, sql, &[text(etag), text(flow), text(positive(lowest))])?;
    ensure!(changed == 1, "no BulkOrder to complete");
    Ok(())
}

/// What is left of these rows without a Flow's events after `after` and through `through`.
fn left(met: &[Brief], after: &BigUint, through: &BigUint) -> Vec<(Order, Order)> {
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
/// Upload what is to be left of a Flow's BulkOrders without its events after `after` and
/// through `through`, or return `None` if the index has none of those.
pub async fn trim(
    bucket: &Bucket,
    snapshot: &Snapshot,
    (flow, revision): (&str, &Uuid),
    (after, through): (&BigUint, &BigUint),
) -> Result<Option<Vec<Planned>>> {
    let conn = snapshot.view.connect()?;
    let met = meeting(&conn, flow, after, through)?;
    if met.is_empty() {
        return Ok(None);
    }
    let mut trimmed = vec![];
    for (order, from) in left(&met, after, through) {
        let whole = row(&conn, flow, &from)?;
        let sealed = part(bucket, &whole, revision, &order).await?;
        let etag = analogue::create(bucket, &prefix(flow, revision), &sealed).await?;
        trimmed.push(Planned {
            etag,
            ..Planned::of(flow, &sealed)
        });
    }
    Ok(Some(trimmed))
}
/// A BulkOrder of only some of the events that another has.
async fn part(bucket: &Bucket, whole: &Planned, revision: &Uuid, order: &Order) -> Result<Sealed> {
    let Planned { flow, manifest, .. } = whole;
    let length = manifest.length();
    let key = manifest
        .order()
        .key(&prefix(flow, revision), length, &manifest.coordinate)?;
    let mut headers = bucket.extra_headers().clone();
    headers.insert(axum::http::header::IF_MATCH, whole.etag.parse()?);
    let range = format!("bytes=0-{}", length - 1);
    headers.insert(axum::http::header::RANGE, range.parse()?);
    let response = bucket
        .with_extra_headers(headers)?
        .get_retrying(&key)
        .await?;
    ensure!(
        response.status_code() == 206 && response.as_slice().len() == length,
        "a BulkOrder to be shortened returned HTTP {}",
        response.status_code()
    );
    let events = response.to_vec();
    whole.run.verify(&events)?;
    let range = manifest.range(&order.lowest, &order.highest)?;
    let before = checksum::append(whole.run.before, &events[..range.start]);
    let mut body = Body::new(before);
    let piece = Piece::from(events.clone()).part(range.clone());
    body.push(piece, &events[range]);
    let part = manifest.part(&(&order.lowest - 1u8), &(&order.highest - 1u8))?;
    let ends = order.highest == manifest.order().highest;
    let update = Some(whole.update.clone()).filter(|update| ends && !update.is_empty());
    analogue::seal(part, body, update)
}

/// Whether the index still is what these were made from, and has something to let go of.
pub(crate) fn can_cut(
    conn: &Arc<Connection>,
    flow: &str,
    (after, through): (&BigUint, &BigUint),
    trimmed: &[Planned],
) -> Result<bool> {
    let met = meeting(conn, flow, after, through)?;
    let expected = left(&met, after, through);
    let expected = expected.iter().map(|(order, _)| order);
    let made = trimmed.iter().map(|trimmed| trimmed.manifest.order());
    Ok(!met.is_empty() && met.iter().all(|row| !row.etag.is_empty()) && made.eq(expected.cloned()))
}
/// Have the index let go of a Flow's events after `after` and through `through`, with these
/// in place of the BulkOrders that have others too.
pub(crate) fn cut(
    conn: &Arc<Connection>,
    flow: &str,
    (after, through): (&BigUint, &BigUint),
    trimmed: &[Planned],
) -> Result<()> {
    ensure!(
        can_cut(conn, flow, (after, through), trimmed)?
            && trimmed
                .iter()
                .all(|new| new.flow == flow && !new.etag.is_empty()),
        "Flow {flow:?} cannot let go of events through {through}"
    );
    let met = meeting(conn, flow, after, through)?;
    let last = row(conn, flow, &met[0].order)?.end();
    let rest = trimmed.last().filter(|new| new.manifest.lowest > *through);
    let at = rest.map_or(last, Planned::start);
    ensure!(at.milestone == *through, "a BulkOrder that ends elsewhere");
    for Brief { order, .. } in &met {
        let sql = "DELETE FROM bulk_orders WHERE flow = ?1 AND lowest = ?2";
        change(conn, sql, &[text(flow), text(positive(&order.lowest))])?;
    }
    trimmed.iter().try_for_each(|new| new.store(conn))?;
    if compacted(conn, flow)?.milestone < *through {
        let sql = "UPDATE flow_tails SET compacted = ?2, compacted_coordinate = ?3, compacted_crc32c = ?4 WHERE flow = ?1";
        let values = [
            text(flow),
            text(positive(through)),
            text(at.coordinate.to_string()),
            text(checksum::format(at.crc32c)),
        ];
        change(conn, sql, &values)?;
    }
    Ok(())
}

/// A BulkOrder in the making.
struct Draft {
    manifest: Index,
    body: Body,
    update: Vec<u8>,
}
impl Draft {
    fn new(start: End) -> Self {
        Self {
            body: Body::new(start.crc32c),
            manifest: Index::begin(start),
            update: vec![],
        }
    }
    fn push(&mut self, event: Found) {
        self.body.push(event.piece, event.bytes);
        self.manifest.ends.push(self.body.len());
        self.manifest.describe(event.strength, event.leases);
        self.update = event.update.to_vec();
    }
    fn close(self) -> Result<Sealed> {
        analogue::seal(self.manifest, self.body, Some(self.update))
    }
}

/// What a snapshot has for its Flows' BulkOrders.
pub(crate) struct Source {
    pub index: Arc<Connection>,
    pub feeds: feeds::Index,
    pub spool: Spool,
}
impl Source {
    pub fn of(snapshot: &Snapshot) -> Result<Self> {
        Ok(Self {
            index: snapshot.view.connect()?,
            feeds: snapshot.feeds.clone(),
            spool: snapshot.spool.clone(),
        })
    }
    pub fn revision(&self, flow: &str) -> Result<Uuid> {
        turso::flow_revision(&self.index, flow)?.with_context(|| format!("no Flow {flow:?}"))
    }
    /// Read again what a planned BulkOrder was planned from.
    pub fn again(&self, planned: &Planned) -> Result<Sealed> {
        let (start, last) = (planned.start(), planned.end().milestone);
        let after = start.milestone.clone();
        let mut draft = Draft::new(start);
        (self.feeds).walk(&self.spool, &planned.flow, &after, usize::MAX, |event| {
            let more = *event.milestone < last;
            draft.push(event);
            Ok(more)
        })?;
        let sealed = draft.close()?;
        ensure!(
            Planned::of(&planned.flow, &sealed) == *planned,
            "events on disk are not what a BulkOrder of Flow {:?} was planned from",
            planned.flow
        );
        Ok(sealed)
    }
    /// Plan BulkOrders of all that the Flow has and the index does not.
    pub fn plan(&self, flow: &str, target: usize) -> Result<Vec<Sealed>> {
        let row = Row::load(&self.index, flow)?.with_context(|| format!("no Flow {flow:?}"))?;
        let mut end = end(&self.index, flow)?;
        let mut made = vec![];
        let mut draft = None;
        if end.milestone < row.at.milestone {
            let after = end.milestone.clone();
            (self.feeds).walk(&self.spool, flow, &after, usize::MAX, |event| {
                let more = *event.milestone < row.at.milestone;
                let ends = event.ends;
                let drafted = draft.get_or_insert_with(|| Draft::new(end.clone()));
                drafted.push(event);
                let full = drafted.body.len() >= target || drafted.manifest.ends.len() >= EVENTS;
                // Whoever has only the BulkOrders can name the last event of any.
                if ends
                    && (full || !more)
                    && let Some(full) = draft.take()
                {
                    let full = full.close()?;
                    end = Planned::of(flow, &full).end();
                    made.push(full);
                }
                Ok(more)
            })?;
        }
        let last = End {
            milestone: row.at.milestone,
            coordinate: row.coordinate,
            crc32c: row.crc32c,
        };
        ensure!(
            end == last,
            "BulkOrders of Flow {flow:?} would end elsewhere than its events"
        );
        Ok(made)
    }
}

/// Looks for Flows with many events that no BulkOrder has.
#[derive(Default)]
pub(crate) struct Waiting {
    /// The Basin's last event whose Flows it has looked at, if it has at those of all before.
    seen: Option<BigUint>,
}
impl Waiting {
    /// Look at everything again.
    pub fn again(&mut self) {
        self.seen = None;
    }
    /// Look at what a snapshot adds, and return Flows with `target` bytes of such events.
    pub fn due(&mut self, snapshot: &Snapshot, target: usize) -> Result<BTreeSet<String>> {
        let new = (self.seen.as_ref()).and_then(|seen| snapshot.touched.since(seen));
        let flows = new.map_or_else(|| snapshot.feeds.flows(), Ok)?;
        let mut due = BTreeSet::new();
        if !flows.is_empty() {
            let conn = snapshot.view.connect()?;
            for flow in flows {
                let row = Row::load(&conn, &flow)?.with_context(|| format!("no Flow {flow:?}"))?;
                if row.coordinate >= end(&conn, &flow)?.coordinate + target {
                    due.insert(flow);
                }
            }
        }
        self.seen = Some(snapshot.prefix.milestone().clone());
        Ok(due)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{
        archive::Change,
        batch,
        deltaflow::{Append, MAX_STRENGTH, Position, encode},
        envbuf,
        kernel::{self, Commit, Graph, Node, Operation},
        timeline::{Prepared, Stager, State},
        turso,
    };
    use proptest::prelude::*;
    use std::collections::{BTreeMap, VecDeque};

    fn plan(flows: Vec<Planned>) -> Operation {
        let basin = vec![];
        Operation::Orders(Change::Plan { flows, basin })
    }
    fn complete(flow: &str, lowest: &BigUint, etag: &str) -> Operation {
        let flows = vec![(flow.into(), lowest.clone(), etag.into())];
        let basin = vec![];
        Operation::Orders(Change::Complete { flows, basin })
    }

    /// Append a delta of `events` equal events to an empty Flow.
    fn append(stager: &mut Stager, events: usize) -> Result<(Vec<u8>, Prepared)> {
        let event = envbuf::nest(&envbuf::wrap(b"event")?)?;
        let append = Append {
            update: b"id".to_vec(),
            events: vec![event.clone(); events],
            ..Default::default()
        };
        let request = encode(&BTreeMap::from([("a".into(), append)]))?;
        let mut draft = batch::Draft::default();
        draft.append(Request::decode(request)?, stager)?;
        Ok((event, stager.prepare_batch(&draft)?))
    }

    /// A backup of this, with what it needs to be accepted.
    fn graph(snapshot: &Snapshot) -> Result<Graph> {
        let nodes = [turso::ID, kernel::ID].map(|id| {
            let node = Node::new(turso::PAGE_SIZE as u64, event::digest(id.as_bytes()));
            (id.into(), node)
        });
        Graph::new(&snapshot.prefix, nodes.into())
    }
    fn commit(viewpoint: String, graph: Graph) -> Result<Operation> {
        let etags = graph.databases.values();
        let etags = etags.map(|n| (n.id.clone(), "verified".into())).collect();
        let command = Commit::new(viewpoint, graph)?;
        Ok(Operation::Commit { command, etags })
    }

    /// The index refuses gaps, overlaps, events that do not exist, and a backup while
    /// an object it names may be missing.
    #[test]
    fn the_index_only_grows_from_its_end() -> Result<()> {
        let mut stager = State::default().into_stager();
        let created = batch::tests::create(&mut stager, &["a"])?;
        let (event, appended) = append(&mut stager, 4)?;
        let snapshot = appended.snapshot().context("no snapshot")?;
        let mut journal = vec![created, appended];
        let planned = |start: &End, events: usize| {
            let mut draft = Draft::new(start.clone());
            for _ in 0..events {
                draft.push(Found {
                    milestone: &BigUint::ZERO,
                    update: b"id",
                    strength: b"",
                    leases: None,
                    ends: true,
                    piece: event.clone().into(),
                    bytes: &event,
                });
            }
            let planned = Planned::of("a", &draft.close().unwrap());
            let end = planned.end();
            (planned, end)
        };
        let (first, end) = planned(&End::default(), 2);
        let (second, last) = planned(&end, 2);
        let (beyond, _) = planned(&last, 1);
        let (long, _) = planned(&End::default(), 5);
        let mut mislabeled = second.clone();
        mislabeled.update.pop();
        let mut unmeasured = second.clone();
        unmeasured.manifest.strengths.clear();
        let mut misplaced = second.clone();
        misplaced.manifest.coordinate += 8u8;
        let plan = |orders: &[&Planned]| plan(orders.iter().copied().cloned().collect());
        let complete = |order: &Planned| complete("a", &order.manifest.lowest, "\"e\"");
        let graph = graph(&snapshot)?;
        let (reserved, viewpoint) = stager.prepare_kernel(Operation::Reserve(graph.clone()))?;
        journal.push(reserved);
        let backup = commit(viewpoint.decimal(), graph)?;

        let steps = [
            (plan(&[&second]), false),
            (plan(&[&long]), false),
            (complete(&first), false),
            (plan(&[&first]), true),
            (plan(&[&first]), false),
            (plan(&[&misplaced]), false),
            (plan(&[&mislabeled]), false),
            (plan(&[&unmeasured]), false),
            (complete(&first), true),
            // All of a change, or none of it.
            (plan(&[&second, &beyond]), false),
            (plan(&[&second]), true),
        ];
        for (n, (change, valid)) in steps.into_iter().enumerate() {
            let result = stager.prepare_kernel(change);
            assert_eq!(result.is_ok(), valid, "step {n}: {:?}", result.err());
            journal.extend(result.ok().map(|(prepared, _)| prepared));
        }
        assert!(stager.prepare_kernel(backup.clone()).is_err());
        for operation in [complete(&second), backup] {
            journal.push(stager.prepare_kernel(operation)?.0);
        }

        let mut replayed = State::default();
        let mut shown = vec![];
        for prepared in &journal {
            replayed.apply_entry(prepared.milestone().clone(), prepared.bytes())?;
            // A reader is shown an object once it is known to be there.
            let rows = Rows::of(prepared.snapshot().context("no snapshot")?.view.connect()?);
            let found = find(&rows, ("a", &uuid::Uuid::nil()), &1u8.into(), None)?;
            shown.push(found.map(|part| part.range));
            let known = replayed
                .bulk_orders()?
                .first()
                .map(|order| order.etag.len());
            assert_eq!(shown.last().unwrap().is_some(), known > Some(0));
        }
        assert_eq!(shown.last().unwrap(), &Some(event.len()..2 * event.len()));
        let done = |order: Planned| Planned {
            etag: "\"e\"".into(),
            ..order
        };
        assert_eq!(replayed.bulk_orders()?, [done(first), done(second)]);
        // Archiving calls for no backup of its own.
        let last = replayed.snapshot()?.context("no snapshot")?;
        assert_eq!(last.activity, snapshot.activity);
        Ok(())
    }

    #[derive(Clone, Debug)]
    enum Step {
        /// Requests in one event, each with how many events it appends to which Flow.
        Append(Vec<(usize, usize)>),
        /// The same, but it fails.
        Fail(Vec<(usize, usize)>),
        /// Plan BulkOrders of all that a Flow has.
        Plan(usize),
        /// Upload one of those that were not.
        Complete(usize),
        /// Back up all that there is, appending this before the backup commits.
        Backup(Vec<(usize, usize)>),
        /// Its parts: plan and upload everything, then commit.
        Archive,
        Commit,
        /// Let go of a range of a Flow's events, or of all, if the BulkOrders of all through
        /// its last are there.
        Compact(usize, Option<(usize, usize)>),
    }
    const FLOWS: [&str; 2] = ["a", "b"];
    /// An event with its delta's id and leases, whether it is that's last, and the Flow's
    /// strength after it.
    #[derive(Clone, Debug, PartialEq)]
    struct Event {
        update: Vec<u8>,
        ends: bool,
        strength: Vec<u8>,
        leases: Option<Leases>,
        bytes: Vec<u8>,
    }
    #[derive(Clone, Default)]
    struct Flow {
        events: Vec<Event>,
        orders: Vec<Planned>,
        compacted: usize,
        erased: BTreeSet<usize>,
    }
    impl Flow {
        /// Events before the first that is in no BulkOrder known to be there.
        fn archived(&self) -> usize {
            let first = self.orders.iter().find(|order| order.etag.is_empty());
            let end = match first {
                Some(order) => order.start(),
                None => self.orders.last().map(Planned::end).unwrap_or_default(),
            };
            let end = usize::try_from(end.milestone).unwrap();
            if first.is_some() {
                end
            } else {
                end.max(self.compacted)
            }
        }
        /// Where its events through `last` end.
        fn end(&self, last: usize) -> End {
            let events = self.events[..last].iter();
            events.fold(End::default(), |end, event| End {
                milestone: end.milestone + 1u8,
                coordinate: end.coordinate + event.bytes.len(),
                crc32c: checksum::append(end.crc32c, &event.bytes),
            })
        }
        /// A BulkOrder of its events after one and through another, some of those of `whole`.
        fn part(&self, whole: &Planned, after: usize, through: usize) -> Planned {
            let mut draft = Draft::new(self.end(after));
            for (n, event) in (after + 1..).zip(&self.events[after..through]) {
                draft.push(Found {
                    milestone: &n.into(),
                    update: &event.update,
                    strength: &event.strength,
                    leases: event.leases.as_ref(),
                    ends: event.ends,
                    piece: event.bytes.clone().into(),
                    bytes: &event.bytes,
                });
            }
            let mut part = Planned::of(&whole.flow, &draft.close().unwrap());
            let made = whole.manifest.part(&after.into(), &through.into());
            assert_eq!(part.manifest, made.unwrap());
            part.update = match whole.end().milestone == through.into() {
                true => whole.update.clone(),
                false => vec![],
            };
            part.etag = "\"part\"".into();
            part
        }
        /// Let go of its events after one and through another, and give what is left of the
        /// BulkOrders that have others too. `None` if some of those are not there.
        fn cut(&mut self, after: usize, through: usize) -> Option<Vec<Planned>> {
            let ends = |order: &Planned| {
                let [first, last] = [order.start(), order.end()];
                [first, last].map(|end| usize::try_from(end.milestone).unwrap())
            };
            let mut left = vec![];
            let mut met = vec![];
            for order in std::mem::take(&mut self.orders) {
                let [first, last] = ends(&order);
                match first < through && last > after {
                    true => met.push(order),
                    false => left.push(order),
                }
            }
            let ([first, _], [_, last]) = (ends(met.first()?), ends(met.last()?));
            if last < through || met.iter().any(|order| order.etag.is_empty()) {
                return None;
            }
            let mut trimmed = vec![];
            if first < after {
                trimmed.push(self.part(&met[0], first, after));
            }
            if last > through {
                trimmed.push(self.part(met.last()?, through, last));
            }
            self.compacted = self.compacted.max(through);
            self.erased.extend(after + 1..=through);
            left.extend(trimmed.iter().cloned());
            left.sort_by(|a, b| a.manifest.lowest.cmp(&b.manifest.lowest));
            self.orders = left;
            Some(trimmed)
        }
    }
    type Model = [Flow; 2];

    fn source(snapshot: &Snapshot) -> Result<Source> {
        Ok(Source {
            index: snapshot.view.connect()?,
            feeds: snapshot.feeds.clone(),
            spool: snapshot.spool.clone(),
        })
    }
    /// A snapshot finds every event that no BulkOrder has, from any on, and can read again
    /// what those to be uploaded were planned from.
    fn check(snapshot: &Snapshot, model: &Model) -> Result<()> {
        let source = source(snapshot)?;
        let edition = crate::flow_reads::Edition::of(snapshot);
        for (name, flow) in FLOWS.iter().zip(model) {
            let count = flow.events.len();
            let orders = load(&source.index, "WHERE flow = ?1", [text(*name)])?;
            assert!(orders == flow.orders, "{name}");
            let compacted = compacted(&source.index, name)?;
            assert_eq!(compacted, flow.end(flow.compacted));
            // Nobody is told that a Flow has nothing where it has let go of something.
            for after in 0..count {
                let request = crate::flow_reads::Request {
                    flow: name.to_string(),
                    after: after.into(),
                    through: None,
                    tail: false,
                };
                let look = edition.find(&request, &request.after, usize::MAX >> 1)?;
                let refused = matches!(look, crate::flow_reads::Look::Compacted(_));
                assert_eq!(
                    refused,
                    flow.erased.contains(&(after + 1)),
                    "{name} after {after}"
                );
            }
            // What is deleted for having erased events has some, whatever else has no row yet.
            for (first, last) in
                (1..=count).flat_map(|first| (first..=count).map(move |n| (first, n)))
            {
                let order = Order {
                    lowest: first.into(),
                    highest: (last + 1).into(),
                };
                let erased = (first..=last).any(|event| flow.erased.contains(&event));
                let found = has_erased(&source.index, name, &order)?;
                assert_eq!(found, erased, "{name} {first} to {last}");
            }
            for after in flow.archived()..=count {
                let mut found = vec![];
                (source.feeds).walk(&source.spool, name, &after.into(), usize::MAX, |event| {
                    assert_eq!(*event.milestone, (after + found.len() + 1).into());
                    assert_eq!(event.piece.read()?, event.bytes);
                    found.push(Event {
                        update: event.update.to_vec(),
                        ends: event.ends,
                        strength: event.strength.to_vec(),
                        leases: event.leases.cloned(),
                        bytes: event.bytes.to_vec(),
                    });
                    Ok(after + found.len() < count)
                })?;
                assert!(found == flow.events[after..], "{name} after {after}");
            }
            for planned in &flow.orders {
                let first = usize::try_from(&planned.manifest.lowest - 1u8)?;
                let events = &flow.events[first..first + planned.manifest.ends.len()];
                // It says what each event left the Flow at, and what each relies on.
                for (n, event) in (first..).zip(events) {
                    let manifest = &planned.manifest;
                    let strength = manifest.strength_at(&(n + 1).into());
                    assert_eq!(strength, Some(event.strength.as_slice()));
                    let band = manifest.band(&n.into(), &(n + 1).into());
                    assert_eq!(band, event.leases);
                }
                // Only one that is left of another may end within a delta, and says so.
                let last = events.last().context("an empty BulkOrder")?;
                assert!(
                    planned.update.is_empty() && !planned.etag.is_empty()
                        || last.ends && last.update == planned.update
                );
                if planned.etag.is_empty() {
                    let sealed = source.again(planned)?;
                    let mut bytes = sealed.body.read()?;
                    bytes.truncate(sealed.footer.start);
                    let events: Vec<_> = events
                        .iter()
                        .flat_map(|event| event.bytes.clone())
                        .collect();
                    assert_eq!(bytes, events);
                }
            }
        }
        // Those are to be archived. Others may be named until a backup covers their file.
        let left = FLOWS.iter().zip(model);
        let left = left.filter(|(_, flow)| flow.archived() < flow.events.len());
        let left: BTreeSet<_> = left.map(|(name, _)| name.to_string()).collect();
        assert!(source.feeds.flows()?.is_superset(&left));
        Ok(())
    }
    fn append_all(
        stager: &mut Stager,
        model: &mut Model,
        n: usize,
        sent: &[(usize, usize)],
    ) -> Result<Prepared> {
        let mut draft = batch::Draft::default();
        for &(flow, count) in sent {
            let had = &mut model[flow].events;
            let at = Position {
                milestone: had.len().into(),
                update: (had.last().map(|last| last.update.clone())).unwrap_or_default(),
            };
            let events: Vec<_> = (0..count)
                .map(|i| envbuf::nest(&envbuf::wrap(&vec![n as u8; 8 * (had.len() + i) % 90])?))
                .collect::<Result<_>>()?;
            let update = format!("{n} {}", had.len()).into_bytes();
            let before = (had.last().map(|last| last.strength.clone())).unwrap_or_default();
            // Every third event of the Basin's makes its Flows stronger.
            let most = |length: usize| vec![0; length.min(MAX_STRENGTH)];
            let strength = most(n / 3);
            // Some deltas rely on no lease, and others on as weak a one as they may.
            let leases = (!n.is_multiple_of(4)).then(|| Leases {
                min: before.clone(),
                max: most(n),
            });
            for (i, bytes) in events.iter().enumerate() {
                let ends = i + 1 == count;
                had.push(Event {
                    update: update.clone(),
                    ends,
                    strength: if ends { &strength } else { &before }.clone(),
                    leases: leases.clone(),
                    bytes: bytes.clone(),
                });
            }
            let append = Append {
                at,
                update,
                events,
                leases,
                strength,
            };
            let request = encode(&BTreeMap::from([(FLOWS[flow].into(), append)]))?;
            let verdict = draft.append(Request::decode(request)?, stager)?;
            assert_eq!(verdict, batch::Verdict::Accepted);
        }
        stager.prepare_batch(&draft)
    }
    fn play(steps: Vec<Step>) -> Result<()> {
        let mut stager = State::default().into_stager();
        let mut model = Model::default();
        let created = batch::tests::create(&mut stager, &FLOWS)?;
        let mut journal: Vec<(Prepared, Model)> = vec![(created, model.clone())];
        let mut archived: Option<(Snapshot, usize)> = None;
        let mut steps: VecDeque<_> = steps.into();
        steps.push_back(Step::Backup(vec![])); // of everything
        let count = |model: &Model| model.iter().map(|flow| flow.events.len()).sum::<usize>();
        let mut n = 0;
        while let Some(step) = steps.pop_front() {
            n += 1;
            let prepared = match step {
                Step::Append(sent) => append_all(&mut stager, &mut model, n, &sent)?,
                Step::Fail(sent) => {
                    let failed = stager
                        .fail(|stager| append_all(stager, &mut model.clone(), n, &sent).map(drop));
                    assert!(failed.is_err());
                    continue;
                }
                Step::Plan(flow) => {
                    let Some((last, _)) = journal.last() else {
                        continue;
                    };
                    if model[flow].events.is_empty() {
                        continue;
                    }
                    let snapshot = last.snapshot().context("no snapshot")?;
                    let ready = source(&snapshot)?.plan(FLOWS[flow], 200)?;
                    let ready = ready.iter().map(|ready| Planned::of(FLOWS[flow], ready));
                    let planned: Vec<_> = ready.collect();
                    if planned.is_empty() {
                        continue;
                    }
                    model[flow].orders.extend(planned.iter().cloned());
                    stager.prepare_kernel(plan(planned))?.0
                }
                Step::Complete(which) => {
                    let orders = model.iter_mut().flat_map(|flow| &mut flow.orders);
                    let mut left: Vec<_> = orders.filter(|order| order.etag.is_empty()).collect();
                    if left.is_empty() {
                        continue;
                    }
                    let which = which % left.len();
                    let order = &mut left[which];
                    order.etag = "\"e\"".into();
                    let done = complete(&order.flow, &order.manifest.lowest, &order.etag);
                    stager.prepare_kernel(done)?.0
                }
                Step::Backup(sent) => {
                    steps.push_front(Step::Commit);
                    if !sent.is_empty() {
                        steps.push_front(Step::Append(sent));
                    }
                    steps.push_front(Step::Archive);
                    continue;
                }
                Step::Compact(flow, range) => {
                    let count = model[flow].events.len();
                    if count == 0 {
                        continue;
                    }
                    let (from, last) = range.unwrap_or((0, count - 1));
                    let (name, through) = (FLOWS[flow], 1 + last % count);
                    let from = from % through;
                    let mut after = model[flow].clone();
                    let trimmed = after.cut(from, through);
                    // Compaction waits for the BulkOrders before these events too.
                    if trimmed.is_some() && through > model[flow].archived() {
                        continue;
                    }
                    let mut ready = false;
                    let change = |conn: &Arc<Connection>| {
                        let trimmed = trimmed.as_deref().unwrap_or_default();
                        let ends = (&from.into(), &through.into());
                        ready = can_cut(conn, name, ends, trimmed)?;
                        cut(conn, name, ends, trimmed)
                    };
                    let prepared = stager.change(change);
                    if trimmed.is_none() {
                        let uploading = model[flow].orders.iter().any(|order| {
                            order.etag.is_empty()
                                && order.start().milestone < through.into()
                                && order.end().milestone > from.into()
                        });
                        assert!(prepared.is_err() && !(ready && uploading));
                        continue;
                    }
                    model[flow] = after;
                    prepared?
                }
                Step::Archive => {
                    let orders = model.iter().flat_map(|flow| &flow.orders);
                    let left = orders.filter(|order| order.etag.is_empty()).count();
                    if left > 0 {
                        steps.push_front(Step::Archive);
                        steps.push_front(Step::Complete(0));
                    } else if let Some(flow) = (0..2).find(|&n| {
                        let flow = &model[n];
                        flow.archived() < flow.events.len()
                    }) {
                        steps.push_front(Step::Archive);
                        steps.push_front(Step::Plan(flow));
                    } else if let Some((last, _)) = journal.last() {
                        archived = last.snapshot().map(|last| (last, count(&model)));
                    }
                    continue;
                }
                Step::Commit => {
                    let mut orders = model.iter().flat_map(|flow| &flow.orders);
                    if orders.any(|order| order.etag.is_empty()) {
                        continue;
                    }
                    let Some((snapshot, events)) = archived.take() else {
                        continue;
                    };
                    let graph = graph(&snapshot)?;
                    let reserve = Operation::Reserve(graph.clone());
                    let (reserved, viewpoint) = stager.prepare_kernel(reserve)?;
                    journal.push((reserved, model.clone()));
                    let backup = commit(viewpoint.decimal(), graph)?;
                    let committed = stager.prepare_kernel(backup)?.0;
                    // If it has every event, nothing is kept for longer.
                    if events == count(&model) {
                        let after = committed.snapshot().context("no snapshot")?;
                        assert!(after.feeds.flows()?.is_empty());
                    }
                    committed
                }
            };
            journal.push((prepared, model.clone()));
        }
        let mut follower = State::default();
        for (prepared, model) in &journal {
            // Later events have not changed what an earlier snapshot has.
            check(&prepared.snapshot().context("no snapshot")?, model)?;
            follower.apply_entry(prepared.milestone().clone(), prepared.bytes())?;
            check(&follower.snapshot()?.context("no snapshot")?, model)?;
        }
        Ok(())
    }
    fn steps() -> impl Strategy<Value = Vec<Step>> {
        let requests = |least| prop::collection::vec((0..2usize, 1..6usize), least..4);
        let step = prop_oneof![
            4 => requests(1).prop_map(Step::Append),
            1 => requests(1).prop_map(Step::Fail),
            2 => (0..2usize).prop_map(Step::Plan),
            4 => any::<usize>().prop_map(Step::Complete),
            3 => requests(0).prop_map(Step::Backup),
            4 => (0..2usize, any::<Option<(usize, usize)>>())
                .prop_map(|(flow, range)| Step::Compact(flow, range)),
        ];
        prop::collection::vec(step, 1..16)
    }
    proptest! {
        #![proptest_config(ProptestConfig::with_cases(
            std::env::var("PROPTEST_CASES").ok().and_then(|n| n.parse().ok()).unwrap_or(24)
        ))]
        #[test]
        fn every_event_is_in_a_bulk_order_or_on_disk(steps in steps()) {
            play(steps).unwrap();
        }
    }
    /// Events stay while their BulkOrder may still be uploading.
    #[test]
    fn what_may_be_uploading_is_not_let_go_of() {
        let events = Step::Append(vec![(0, 2)]);
        play(vec![events, Step::Plan(0), Step::Compact(0, None)]).unwrap();
    }
    /// With none of its BulkOrders left, a Flow's next one starts after what was erased.
    #[test]
    fn a_flow_goes_on_from_what_was_erased() {
        let one = |count| Step::Append(vec![(0, count)]);
        play(vec![
            one(2),
            Step::Backup(vec![]),
            Step::Compact(0, None),
            one(1),
        ])
        .unwrap();
    }
}
