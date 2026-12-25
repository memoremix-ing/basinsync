//! The BulkOrders of a Flow's Analogue: the archive clients recover a Flow from.
//!
//! A Jet's `default.turso` indexes them, one gapless run per Flow. A row is
//! published before its object is uploaded, and names the object's ETag after.
use crate::{
    analogue::{self, Index},
    checksum::{self, Run},
    deltaflow::{Request, Row, positive},
    event,
    feeds::{self, Found},
    kernel, lexidecimal, object_read,
    recovery::{Candidate, get_manifest},
    reservoir::Site,
    spool::{Body, Spool},
    timeline::Snapshot,
    turso::Rows,
};
use anyhow::{Context, Result, ensure};
use num_bigint::BigUint;
use s3::Bucket;
use std::{
    collections::{BTreeMap, BTreeSet, VecDeque},
    num::NonZeroUsize,
    ops::Range,
    sync::Arc,
    time::{Duration, Instant},
};
use tokio::{sync::mpsc, task::JoinSet};
use turso_core::{Connection, Value};
use uuid::Uuid;

/// BulkOrders that one event of the Jet's plans or completes, and events in those that
/// it plans.
const CHANGES: usize = 1024;
const PLANNED: usize = 65536;
const UPLOADS: usize = 16;
/// Events at which to end a BulkOrder with their delta, so that its row stays small.
const EVENTS: usize = 8192;

pub const SCHEMA: &str = "CREATE TABLE bulk_orders (flow TEXT NOT NULL, lowest TEXT NOT NULL, highest TEXT NOT NULL, coordinate TEXT NOT NULL, bulkmanifest_start INTEGER NOT NULL CHECK (bulkmanifest_start > 0), base_crc32c TEXT NOT NULL, crc32c TEXT NOT NULL, update_id BLOB NOT NULL, manifest BLOB NOT NULL, etag TEXT NOT NULL DEFAULT '', PRIMARY KEY (flow, lowest)); CREATE INDEX bulk_orders_etag ON bulk_orders (etag, flow, lowest);";

pub fn prefix(flow: &str, revision: &Uuid) -> String {
    format!("userspace/flows/{flow}/{revision}/analogue/")
}

/// A BulkManifest may have this much, whatever the deltas in it.
const MANIFEST: usize = 64 << 20;

/// What an event left its Flow at, as the BulkOrder that holds it says. None if there is
/// none yet.
pub async fn strength_at(
    bucket: &Bucket,
    flow: &str,
    revision: &Uuid,
    milestone: &BigUint,
) -> Result<Option<Vec<u8>>> {
    let prefix = prefix(flow, revision);
    let after = analogue::seek(&prefix, milestone);
    let (page, status) = object_read::list(bucket, &prefix, Some(after), 1).await?;
    ensure!(status == 200, "Analogue LIST returned HTTP {status}");
    let Some(object) = page.contents.into_iter().next() else {
        return Ok(None);
    };
    let order = analogue::Order::from_key(&prefix, &object.key)?;
    if !order.covers(milestone) {
        return Ok(None);
    }
    let candidate = Candidate {
        key: object.key,
        order,
        size: object.size,
    };
    let index = get_manifest(bucket, &candidate, MANIFEST).await?;
    let strength = index.strength_at(milestone);
    Ok(Some(
        strength.context("BulkManifest without strengths")?.to_vec(),
    ))
}

/// Whether S3 has room for the key of any BulkOrder of what a request appends.
pub fn check_keys(request: &Request) -> Result<()> {
    for (flow, at, events) in request.appends() {
        event::valid_flow(flow)?;
        let lowest = &at.milestone + 1u8;
        let order = analogue::Order {
            highest: &lowest + events.count() + 1u8,
            lowest,
        };
        order.key(&prefix(flow, &Uuid::nil()), 16, &BigUint::ZERO)?;
    }
    Ok(())
}

/// Where a Flow's archived events end: zero before the first.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
struct End {
    milestone: BigUint,
    coordinate: BigUint,
    crc32c: u32,
}

/// A row of `bulk_orders`.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Planned {
    pub flow: String,
    /// What its object ends with.
    pub manifest: Index,
    pub run: Run,
    /// The update id of its last event.
    pub update: Vec<u8>,
    /// Empty until its object is known to be there.
    pub etag: String,
}

/// What one event changes in the index.
#[derive(Clone, Debug)]
pub enum Change {
    Plan(Vec<Planned>),
    /// Each BulkOrder's Flow, lowest Milestone, and ETag.
    Complete(Vec<(String, BigUint, String)>),
}

fn load(conn: &Arc<Connection>, condition: &str) -> Result<Vec<Planned>> {
    let sql = format!(
        "SELECT flow, manifest, base_crc32c, crc32c, update_id, etag FROM bulk_orders {condition} ORDER BY flow, lowest"
    );
    Rows::of(conn.clone()).select(&sql, [], |row| {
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

fn end(conn: &Arc<Connection>, flow: &str) -> Result<End> {
    // Its manifest may be long, and nothing here needs it.
    let mut query = conn.prepare("SELECT highest, coordinate, bulkmanifest_start, crc32c FROM bulk_orders WHERE flow = ?1 ORDER BY lowest DESC LIMIT 1")?;
    query.bind_at(NonZeroUsize::MIN, text(flow))?;
    let mut last = None;
    query.run_with_row_callback(|row| {
        let text = |n| row.get::<String>(n);
        last = Some((text(0)?, text(1)?, row.get::<i64>(2)?, text(3)?));
        Ok(())
    })?;
    let Some((highest, coordinate, length, crc32c)) = last else {
        return Ok(End::default());
    };
    Ok(End {
        milestone: milestone(&highest)? - 1u8,
        coordinate: coordinate.parse::<BigUint>()? + usize::try_from(length)?,
        crc32c: checksum::parse(&crc32c)?,
    })
}

pub(crate) fn all(conn: &Arc<Connection>) -> Result<Vec<Planned>> {
    load(conn, "")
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
    let order = analogue::Order {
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

/// Every BulkOrder whose object is not known to be there.
pub fn unfinished(conn: &Arc<Connection>) -> Result<Vec<Planned>> {
    load(conn, "WHERE etag = ''")
}

impl Planned {
    fn end(&self) -> End {
        End {
            milestone: self.manifest.order().highest - 1u8,
            coordinate: &self.manifest.coordinate + self.manifest.length(),
            crc32c: self.run.after,
        }
    }

    /// Index it where the Flow's last one ends, within its published events.
    fn insert(&self, conn: &Arc<Connection>) -> Result<()> {
        let (flow, manifest) = (&self.flow, &self.manifest);
        let last = end(conn, flow)?;
        ensure!(
            manifest.lowest == &last.milestone + 1u8
                && !manifest.ends.is_empty()
                && manifest.coordinate == last.coordinate
                && self.run.before == last.crc32c
                && manifest.has_strengths()
                && self.etag.is_empty(),
            "a BulkOrder of Flow {flow:?} does not follow its last"
        );
        let row = Row::load(conn, flow)?.with_context(|| format!("no Flow {flow:?}"))?;
        ensure!(
            self.end().milestone <= row.at.milestone,
            "a BulkOrder of Flow {flow:?} passes its last event"
        );
        ensure!(
            self.end().milestone < row.at.milestone || self.update == row.at.update,
            "a BulkOrder of Flow {flow:?} ends with another delta than it has"
        );
        let mut query = conn.prepare("INSERT INTO bulk_orders (flow, lowest, highest, coordinate, bulkmanifest_start, base_crc32c, crc32c, update_id, manifest) VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9)")?;
        for (index, value) in [
            text(flow),
            text(positive(&manifest.lowest)),
            text(positive(&manifest.order().highest)),
            text(manifest.coordinate.to_string()),
            Value::from_i64(manifest.length().try_into()?),
            text(checksum::format(self.run.before)),
            text(checksum::format(self.run.after)),
            Value::from_blob(self.update.clone()),
            Value::from_blob(manifest.encode()?),
        ]
        .into_iter()
        .enumerate()
        {
            query.bind_at(NonZeroUsize::new(index + 1).unwrap(), value)?;
        }
        query.run_ignore_rows()?;
        Ok(())
    }
}

/// Apply a change that the event under preparation journals.
pub(crate) fn apply(conn: &Arc<Connection>, change: &Change) -> Result<()> {
    match change {
        Change::Plan(orders) => orders.iter().try_for_each(|order| order.insert(conn)),
        Change::Complete(orders) => {
            for (flow, lowest, etag) in orders {
                ensure!(!etag.is_empty(), "a BulkOrder without an ETag");
                let mut query = conn
                    .prepare("UPDATE bulk_orders SET etag = ?1 WHERE flow = ?2 AND lowest = ?3")?;
                for (index, value) in [text(etag), text(flow), text(positive(lowest))]
                    .into_iter()
                    .enumerate()
                {
                    query.bind_at(NonZeroUsize::new(index + 1).unwrap(), value)?;
                }
                query.run_ignore_rows()?;
                ensure!(query.n_change() == 1, "no BulkOrder to complete");
            }
            Ok(())
        }
    }
}

/// Has a Jet index changes, and waits until they are published.
async fn publish(queue: &mpsc::Sender<kernel::Request>, change: Change) -> Result<()> {
    crate::backup::internal(queue, kernel::Operation::Orders(change)).await?;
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
            manifest: Index {
                lowest: start.milestone + 1u8,
                coordinate: start.coordinate,
                ends: vec![],
                strengths: vec![],
            },
            body: Body::new(start.crc32c),
            update: vec![],
        }
    }
    fn push(&mut self, event: Found) {
        self.body.push(event.piece, event.bytes);
        self.manifest.ends.push(self.body.len());
        self.manifest.strengthen(event.strength);
        self.update = event.update.to_vec();
    }
    fn close(self, flow: &str, revision: Uuid) -> Ready {
        let planned = Planned {
            flow: flow.into(),
            manifest: self.manifest,
            run: self.body.run,
            update: self.update,
            etag: String::new(),
        };
        Ready {
            revision,
            planned,
            body: self.body,
        }
    }
}

/// A BulkOrder that may be uploaded once the index has it.
struct Ready {
    revision: Uuid,
    planned: Planned,
    body: Body,
}
impl Ready {
    /// Create it, or find it there, and return its ETag.
    async fn upload(self, bucket: Bucket) -> Result<(String, BigUint, String)> {
        let Planned {
            flow,
            manifest,
            update,
            ..
        } = self.planned;
        let lowest = manifest.lowest.clone();
        let sealed = analogue::seal(manifest, self.body, Some(update))?;
        let etag = analogue::create(&bucket, &prefix(&flow, &self.revision), &sealed).await?;
        Ok((flow, lowest, etag))
    }
}

/// What a snapshot has for its Flows' BulkOrders.
struct Source {
    index: Arc<Connection>,
    feeds: feeds::Index,
    spool: Spool,
}
impl Source {
    fn row(&self, flow: &str) -> Result<Row> {
        Row::load(&self.index, flow)?.with_context(|| format!("the Jet has not recorded {flow:?}"))
    }
    /// Read again what a planned BulkOrder was planned from.
    fn again(&self, planned: Planned) -> Result<Ready> {
        let after = &planned.manifest.lowest - 1u8;
        let last = planned.end().milestone;
        let mut draft = Draft::new(End {
            milestone: after.clone(),
            coordinate: planned.manifest.coordinate.clone(),
            crc32c: planned.run.before,
        });
        (self.feeds).walk(&self.spool, &planned.flow, &after, usize::MAX, |event| {
            let more = *event.milestone < last;
            draft.push(event);
            Ok(more)
        })?;
        let ready = draft.close(&planned.flow, self.row(&planned.flow)?.revision);
        ensure!(
            ready.planned == planned,
            "the Jet's events are not what a BulkOrder of Flow {:?} was planned from",
            planned.flow
        );
        Ok(ready)
    }
    /// Plan BulkOrders of all that the Flow has and the index does not.
    fn plan(&self, flow: &str, target: usize) -> Result<Vec<Ready>> {
        let row = self.row(flow)?;
        let mut end = end(&self.index, flow)?;
        let mut ready = vec![];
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
                    let full = full.close(flow, row.revision);
                    end = full.planned.end();
                    ready.push(full);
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
        Ok(ready)
    }
}

/// Upload BulkOrders that the published index has, and record their ETags.
async fn upload(
    bucket: &Site,
    queue: &mpsc::Sender<kernel::Request>,
    ready: Vec<Ready>,
) -> Result<()> {
    let mut uploads = JoinSet::new();
    let mut done = vec![];
    for ready in ready {
        if uploads.len() >= UPLOADS {
            done.push(uploads.join_next().await.context("missing upload")???);
        }
        uploads.spawn(ready.upload(Bucket::clone(bucket)));
    }
    while let Some(uploaded) = uploads.join_next().await {
        done.push(uploaded??);
    }
    for done in done.chunks(CHANGES) {
        publish(queue, Change::Complete(done.to_vec())).await?;
    }
    Ok(())
}

/// Make the Analogues of these Flows cover a snapshot, or those of all, before it is
/// backed up. Finish BulkOrders of any that were left. They end at `target` bytes. No other
/// server's or task's changes to the index may be under way.
pub async fn archive(
    bucket: &Site,
    snapshot: &Snapshot,
    queue: &mpsc::Sender<kernel::Request>,
    target: usize,
    flows: Option<BTreeSet<String>>,
) -> Result<()> {
    let source = Arc::new(Source {
        index: snapshot.view.connect()?,
        feeds: snapshot.feeds.clone(),
        spool: snapshot.spool.clone(),
    });
    let from = source.clone();
    let (mut old, flows) = tokio::task::spawn_blocking(move || {
        let old = VecDeque::from(unfinished(&from.index)?);
        let flows = flows.map_or_else(|| from.feeds.flows(), Ok)?;
        Ok::<_, anyhow::Error>((old, flows))
    })
    .await??;
    while !old.is_empty() {
        let count = old.len().min(CHANGES);
        let some: Vec<_> = old.drain(..count).collect();
        let from = source.clone();
        let again = move || {
            let again = some.into_iter().map(|planned| from.again(planned));
            again.collect::<Result<Vec<_>>>()
        };
        let ready = tokio::task::spawn_blocking(again).await??;
        upload(bucket, queue, ready).await?;
    }
    let mut flows = flows.into_iter();
    let mut planned = VecDeque::<Ready>::new();
    loop {
        // Read enough for the next change.
        let from = source.clone();
        let read = tokio::task::spawn_blocking(move || {
            let mut events: usize = planned.iter().map(|r| r.planned.manifest.ends.len()).sum();
            while planned.len() < CHANGES
                && events < PLANNED
                && let Some(flow) = flows.next()
            {
                for ready in from.plan(&flow, target)? {
                    events += ready.planned.manifest.ends.len();
                    planned.push_back(ready);
                }
            }
            Ok::<_, anyhow::Error>((flows, planned))
        });
        (flows, planned) = read.await??;
        let (mut ready, mut events) = (vec![], 0);
        while ready.len() < CHANGES
            && events < PLANNED
            && let Some(next) = planned.pop_front()
        {
            events += next.planned.manifest.ends.len();
            ready.push(next);
        }
        if ready.is_empty() {
            return Ok(());
        }
        let rows = ready.iter().map(|ready| ready.planned.clone()).collect();
        publish(queue, Change::Plan(rows)).await?;
        upload(bucket, queue, ready).await?;
    }
}

/// How often to look for Flows that are due, unless events may wait for less than that.
const LOOK: Duration = Duration::from_secs(1);

/// Flows with events that no BulkOrder has.
#[derive(Default)]
struct Waiting {
    /// The Jet's last event whose Flows are among these, if none is missing.
    seen: Option<BigUint>,
    /// Where each Flow's BulkOrders end, and since when that has not been all.
    flows: BTreeMap<String, (BigUint, Instant)>,
}
impl Waiting {
    /// Take note of a snapshot's, and return those with `target` bytes of such events,
    /// or with one that is `age` old.
    fn due(
        &mut self,
        snapshot: &Snapshot,
        now: Instant,
        (target, age): (usize, Duration),
    ) -> Result<BTreeSet<String>> {
        let new = (self.seen.as_ref()).and_then(|seen| snapshot.touched.since(seen));
        let mut flows = new.map_or_else(|| snapshot.feeds.flows(), Ok)?;
        let old = |since: &Instant| now.duration_since(*since) >= age;
        let aged = self.flows.iter().filter(|(_, (_, since))| old(since));
        flows.extend(aged.map(|(flow, _)| flow.clone()));
        if flows.is_empty() {
            self.seen = Some(snapshot.prefix.milestone().clone());
            return Ok(flows);
        }
        let conn = snapshot.view.connect()?;
        let mut due = BTreeSet::new();
        for flow in flows {
            let row = Row::load(&conn, &flow)?.with_context(|| format!("no Flow {flow:?}"))?;
            let end = end(&conn, &flow)?;
            if end.milestone == row.at.milestone {
                self.flows.remove(&flow);
                continue;
            }
            let known = self.flows.entry(flow.clone());
            let (milestone, since) = known.or_insert_with(|| (end.milestone.clone(), now));
            if *milestone != end.milestone {
                // What it had then has a BulkOrder now.
                (*milestone, *since) = (end.milestone, now);
            }
            if row.coordinate >= end.coordinate + target || old(since) {
                due.insert(flow);
            }
        }
        self.seen = Some(snapshot.prefix.milestone().clone());
        Ok(due)
    }
}

/// Gives events BulkOrders between backups, however few there are.
pub struct Upkeep {
    pub target: usize,
    /// How long an event may go without one, since this server learned of it.
    age: Duration,
    waiting: Waiting,
    /// Whether BulkOrders may have been planned and not finished.
    unfinished: bool,
}
impl Upkeep {
    pub fn new(target: usize, age: Duration) -> Self {
        Self {
            target,
            age,
            waiting: Waiting::default(),
            unfinished: true,
        }
    }
    pub fn period(&self) -> Duration {
        (self.age / 4).clamp(Duration::from_millis(10), LOOK)
    }
    /// Look at everything again, as whoever archived last may have left some of it.
    pub fn again(&mut self) {
        self.waiting.seen = None;
        self.unfinished = true;
    }
    /// The same as for `archive`.
    pub async fn run(
        &mut self,
        bucket: &Site,
        snapshot: &Snapshot,
        queue: &mpsc::Sender<kernel::Request>,
    ) -> Result<()> {
        let limits = (self.target, self.age);
        let (mut waiting, from) = (std::mem::take(&mut self.waiting), snapshot.clone());
        let (waiting, due) = tokio::task::spawn_blocking(move || {
            let due = waiting.due(&from, Instant::now(), limits);
            (waiting, due)
        })
        .await?;
        self.waiting = waiting;
        let due = due?;
        if due.is_empty() && !self.unfinished {
            return Ok(());
        }
        self.again();
        archive(bucket, snapshot, queue, self.target, Some(due)).await?;
        self.waiting.seen = Some(snapshot.prefix.milestone().clone());
        self.unfinished = false;
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{
        deltaflow::{Append, Position, encode},
        envbuf,
        kernel::{Commit, Graph, Node, Operation},
        reservoir::Reservoir,
        timeline::{Prepared, Stager, State},
        turso,
    };
    use proptest::prelude::*;

    const REVISION: Uuid = uuid::uuid!("00000000-0000-4000-8000-000000000007");

    /// Append a delta of `events` equal events to an empty Flow.
    fn append(stager: &mut Stager, events: usize) -> Result<(Vec<u8>, Prepared)> {
        let event = envbuf::nest(&envbuf::wrap(b"event")?)?;
        let append = Append {
            update: b"id".to_vec(),
            events: vec![event.clone(); events],
            ..Default::default()
        };
        let request = encode(&BTreeMap::from([("a".into(), append)]))?;
        let mut draft = crate::deltaflow::Draft::default();
        draft.decide(Request::decode(request)?, |_| Ok(Some(Row::new(REVISION))))?;
        Ok((event, stager.prepare_deltaflow(&draft)?))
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
        let jet = || State {
            reservoir: Reservoir::Jet,
            ..Default::default()
        };
        let mut stager = jet().into_stager();
        let (event, appended) = append(&mut stager, 4)?;
        let snapshot = appended.snapshot().context("no snapshot")?;
        let mut journal = vec![appended];
        let planned = |start: &End, events: usize| {
            let mut draft = Draft::new(start.clone());
            for _ in 0..events {
                draft.push(Found {
                    milestone: &BigUint::ZERO,
                    update: b"id",
                    strength: b"",
                    ends: true,
                    piece: event.clone().into(),
                    bytes: &event,
                });
            }
            let planned = draft.close("a", Uuid::nil()).planned;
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
        let plan = |orders: &[&Planned]| Change::Plan(orders.iter().copied().cloned().collect());
        let complete = |order: &Planned| {
            Change::Complete(vec![(
                "a".into(),
                order.manifest.lowest.clone(),
                "\"e\"".into(),
            )])
        };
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
            let result = stager.prepare_kernel(Operation::Orders(change));
            assert_eq!(result.is_ok(), valid, "step {n}: {:?}", result.err());
            journal.extend(result.ok().map(|(prepared, _)| prepared));
        }
        assert!(stager.prepare_kernel(backup.clone()).is_err());
        for operation in [Operation::Orders(complete(&second)), backup] {
            journal.push(stager.prepare_kernel(operation)?.0);
        }

        let mut replayed = jet();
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
    }
    const FLOWS: [&str; 2] = ["a", "b"];
    /// An event with its delta's id, whether it is that's last, and the Flow's strength
    /// after it.
    #[derive(Clone, Debug, PartialEq)]
    struct Event {
        update: Vec<u8>,
        ends: bool,
        strength: Vec<u8>,
        bytes: Vec<u8>,
    }
    #[derive(Clone, Default)]
    struct Flow {
        events: Vec<Event>,
        orders: Vec<Planned>,
    }
    impl Flow {
        /// Events before the first that is in no BulkOrder known to be there.
        fn archived(&self) -> usize {
            let first = self.orders.iter().find(|order| order.etag.is_empty());
            let end = match first {
                Some(order) => order.manifest.lowest.clone(),
                None => match self.orders.last() {
                    Some(last) => last.manifest.order().highest,
                    None => return 0,
                },
            };
            usize::try_from(end - 1u8).unwrap()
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
        for (name, flow) in FLOWS.iter().zip(model) {
            let count = flow.events.len();
            for after in flow.archived()..=count {
                let mut found = vec![];
                (source.feeds).walk(&source.spool, name, &after.into(), usize::MAX, |event| {
                    assert_eq!(*event.milestone, (after + found.len() + 1).into());
                    assert_eq!(event.piece.read()?, event.bytes);
                    found.push(Event {
                        update: event.update.to_vec(),
                        ends: event.ends,
                        strength: event.strength.to_vec(),
                        bytes: event.bytes.to_vec(),
                    });
                    Ok(after + found.len() < count)
                })?;
                assert!(found == flow.events[after..], "{name} after {after}");
            }
            for planned in &flow.orders {
                let first = usize::try_from(&planned.manifest.lowest - 1u8)?;
                let events = &flow.events[first..first + planned.manifest.ends.len()];
                // It says what each event left the Flow at, and splits no delta.
                for (n, event) in events.iter().enumerate() {
                    let strength = planned.manifest.strength_at(&(first + n + 1).into());
                    assert_eq!(strength, Some(event.strength.as_slice()));
                }
                let last = events.last().context("an empty BulkOrder")?;
                assert!(last.ends && last.update == planned.update);
                if planned.etag.is_empty() {
                    let bytes = source.again(planned.clone())?.body.read()?;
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
        let mut draft = crate::deltaflow::Draft::default();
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
            // Every third event of the Jet's makes its Flows stronger.
            let strength = vec![0; n / 3];
            for (i, bytes) in events.iter().enumerate() {
                let ends = i + 1 == count;
                had.push(Event {
                    update: update.clone(),
                    ends,
                    strength: if ends { &strength } else { &before }.clone(),
                    bytes: bytes.clone(),
                });
            }
            let append = Append {
                at,
                update,
                events,
                weakness: before,
                strength,
            };
            let request = encode(&BTreeMap::from([(FLOWS[flow].into(), append)]))?;
            draft.decide(Request::decode(request)?, |flow| {
                let row = stager.flow(flow)?;
                Ok(Some(row.unwrap_or_else(|| Row::new(REVISION))))
            })?;
        }
        stager.prepare_deltaflow(&draft)
    }
    fn play(steps: Vec<Step>) -> Result<()> {
        let jet = || State {
            reservoir: Reservoir::Jet,
            ..Default::default()
        };
        let mut stager = jet().into_stager();
        let mut model = Model::default();
        let mut journal: Vec<(Prepared, Model)> = vec![];
        let mut archived: Option<(Snapshot, usize)> = None;
        let mut steps: VecDeque<_> = steps.into();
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
                    let planned: Vec<_> = ready.into_iter().map(|ready| ready.planned).collect();
                    if planned.is_empty() {
                        continue;
                    }
                    model[flow].orders.extend(planned.iter().cloned());
                    let change = Operation::Orders(Change::Plan(planned));
                    stager.prepare_kernel(change)?.0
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
                    let (flow, lowest) = (order.flow.clone(), order.manifest.lowest.clone());
                    let done = Change::Complete(vec![(flow, lowest, order.etag.clone())]);
                    stager.prepare_kernel(Operation::Orders(done))?.0
                }
                Step::Backup(sent) => {
                    steps.push_front(Step::Commit);
                    if !sent.is_empty() {
                        steps.push_front(Step::Append(sent));
                    }
                    steps.push_front(Step::Archive);
                    continue;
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
        let mut follower = jet();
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
}
