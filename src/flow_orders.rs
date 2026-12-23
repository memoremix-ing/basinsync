//! The BulkOrders of a Flow's Analogue: the archive clients recover a Flow from.
//!
//! A Jet's `default.turso` indexes them, one gapless run per Flow. A row is
//! published before its object is uploaded, and names the object's ETag after.
use crate::{
    analogue::{self, Index},
    checksum::{self, Run},
    deltaflow::{Event, Request, Row, positive},
    event, kernel, lexidecimal,
    object_read::Retrying,
    reservoir::Site,
    sequence,
    timeline::Snapshot,
};
use anyhow::{Context, Result, bail, ensure};
use num_bigint::BigUint;
use s3::Bucket;
use std::{
    collections::{BTreeMap, VecDeque},
    num::NonZeroUsize,
    sync::Arc,
};
use tokio::{sync::mpsc, task::JoinSet};
use turso_core::{Connection, Value};
use uuid::Uuid;

/// Bytes of the Jet's events to read before archiving them.
const WINDOW: usize = 32 << 20;
/// BulkOrders that one event of the Jet's plans or completes.
const CHANGES: usize = 1024;
const UPLOADS: usize = 16;

pub const SCHEMA: &str = "CREATE TABLE bulk_orders (flow TEXT NOT NULL, lowest TEXT NOT NULL, highest TEXT NOT NULL, coordinate TEXT NOT NULL, bulkmanifest_start INTEGER NOT NULL CHECK (bulkmanifest_start > 0), base_crc32c TEXT NOT NULL, crc32c TEXT NOT NULL, etag TEXT NOT NULL DEFAULT '', PRIMARY KEY (flow, lowest)); CREATE INDEX bulk_orders_etag ON bulk_orders (etag, flow, lowest);";
const COLUMNS: &str =
    "flow, lowest, highest, coordinate, bulkmanifest_start, base_crc32c, crc32c, etag";

pub fn prefix(flow: &str, revision: &Uuid) -> String {
    format!("userspace/flows/{flow}/{revision}/analogue/")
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
    pub order: analogue::Order,
    pub coordinate: BigUint,
    /// The length of its events, where its BulkManifest starts.
    pub length: usize,
    pub run: Run,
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

fn bound(conn: &Arc<Connection>, sql: &str, values: Vec<Value>) -> Result<Vec<Planned>> {
    let mut query = conn.prepare(sql)?;
    for (index, value) in values.into_iter().enumerate() {
        query.bind_at(NonZeroUsize::new(index + 1).unwrap(), value)?;
    }
    let mut rows = vec![];
    query.run_with_row_callback(|row| {
        let text = |n| row.get::<String>(n);
        rows.push((
            [text(0)?, text(1)?, text(2)?, text(3)?],
            row.get::<i64>(4)?,
            [text(5)?, text(6)?, text(7)?],
        ));
        Ok(())
    })?;
    let milestone = |text: &str| {
        lexidecimal::decode(text)?
            .to_biguint()
            .context("negative Milestone in a BulkOrder's row")
    };
    rows.into_iter()
        .map(
            |([flow, lowest, highest, coordinate], length, [before, after, etag])| {
                Ok(Planned {
                    flow,
                    order: analogue::Order {
                        lowest: milestone(&lowest)?,
                        highest: milestone(&highest)?,
                    },
                    coordinate: coordinate.parse()?,
                    length: length.try_into()?,
                    run: Run {
                        before: checksum::parse(&before)?,
                        after: checksum::parse(&after)?,
                    },
                    etag,
                })
            },
        )
        .collect()
}

fn text(value: impl Into<String>) -> Value {
    Value::build_text(value.into())
}

fn end(conn: &Arc<Connection>, flow: &str) -> Result<End> {
    let sql =
        format!("SELECT {COLUMNS} FROM bulk_orders WHERE flow = ?1 ORDER BY lowest DESC LIMIT 1");
    let last = bound(conn, &sql, vec![text(flow)])?.pop();
    Ok(last.map(|last| last.end()).unwrap_or_default())
}

pub(crate) fn all(conn: &Arc<Connection>) -> Result<Vec<Planned>> {
    let sql = format!("SELECT {COLUMNS} FROM bulk_orders ORDER BY flow, lowest");
    bound(conn, &sql, vec![])
}

/// Every BulkOrder whose object is not known to be there.
pub fn unfinished(conn: &Arc<Connection>) -> Result<Vec<Planned>> {
    let sql = format!("SELECT {COLUMNS} FROM bulk_orders WHERE etag = '' ORDER BY flow, lowest");
    bound(conn, &sql, vec![])
}

impl Planned {
    fn end(&self) -> End {
        End {
            milestone: &self.order.highest - 1u8,
            coordinate: &self.coordinate + self.length,
            crc32c: self.run.after,
        }
    }

    /// Index it where the Flow's last one ends, within its published events.
    fn insert(&self, conn: &Arc<Connection>) -> Result<()> {
        let flow = &self.flow;
        let last = end(conn, flow)?;
        ensure!(
            self.order.lowest == &last.milestone + 1u8
                && self.order.highest > self.order.lowest
                && self.coordinate == last.coordinate
                && self.run.before == last.crc32c
                && self.etag.is_empty(),
            "a BulkOrder of Flow {flow:?} does not follow its last"
        );
        let row = Row::load(conn, flow)?.with_context(|| format!("no Flow {flow:?}"))?;
        ensure!(
            self.order.highest <= &row.at.milestone + 1u8,
            "a BulkOrder of Flow {flow:?} passes its last event"
        );
        let sql =
            format!("INSERT INTO bulk_orders ({COLUMNS}) VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, '')");
        let mut query = conn.prepare(&sql)?;
        for (index, value) in [
            text(flow),
            text(positive(&self.order.lowest)),
            text(positive(&self.order.highest)),
            text(self.coordinate.to_string()),
            Value::from_i64(self.length.try_into()?),
            text(checksum::format(self.run.before)),
            text(checksum::format(self.run.after)),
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

/// A BulkOrder's events, gathered from the Jet's.
#[derive(Default)]
struct Body {
    bytes: Vec<u8>,
    ends: Vec<usize>,
    updates: Vec<Vec<u8>>,
}
impl Body {
    fn push(&mut self, event: &Event) {
        self.bytes.extend_from_slice(event.bytes);
        self.ends.push(self.bytes.len());
        self.updates.push(event.update.to_vec());
    }
}

/// Create a planned BulkOrder, or find it there, and return its ETag.
async fn upload(bucket: Bucket, revision: Uuid, planned: Planned, body: Body) -> Result<String> {
    ensure!(
        body.bytes.len() == planned.length
            && checksum::append(planned.run.before, &body.bytes) == planned.run.after,
        "the Jet's events are not what the BulkOrder was planned from"
    );
    let index = Index {
        lowest: planned.order.lowest.clone(),
        coordinate: planned.coordinate.clone(),
        ends: body.ends,
        updates: body.updates,
    };
    let (order, bytes, footer) = analogue::seal(index.clone(), body.bytes)?;
    ensure!(order == planned.order, "BulkOrder events missing");
    let key = order.key(
        &prefix(&planned.flow, &revision),
        footer.start,
        &planned.coordinate,
    )?;
    let headers = analogue::headers(&footer, &planned.coordinate, planned.run)?;
    let etag = |headers: &std::collections::HashMap<String, String>| {
        let found = headers.iter().find(|(k, _)| k.eq_ignore_ascii_case("etag"));
        found
            .map(|(_, etag)| etag.clone())
            .filter(|e| !e.is_empty())
    };
    let result = sequence::put_feed(&bucket, &key, &bytes, headers).await;
    if let Ok(response) = &result
        && (200..300).contains(&response.status_code())
        && let Some(etag) = etag(&response.headers())
    {
        return Ok(etag);
    }
    // An earlier attempt, or an earlier leader, may have written it.
    ensure!(
        sequence::present(&bucket, &key).await?,
        "BulkOrder not uploaded: {result:?}"
    );
    let existing = crate::object_read::if_present(&bucket)?
        .get_retrying(&key)
        .await?;
    ensure!(
        existing.status_code() == 200,
        "existing BulkOrder GET returned HTTP {}",
        existing.status_code()
    );
    let (found, range) = analogue::footer(existing.as_slice())?;
    ensure!(
        found == index
            && existing.as_slice()[..range.start] == bytes[..footer.start]
            && Run::from_headers(&existing.headers())? == Some(planned.run),
        "conflicting BulkOrder at {key}"
    );
    etag(&existing.headers()).context("BulkOrder has no ETag")
}

/// Has a Jet index changes, and waits until they are published.
async fn publish(queue: &mpsc::Sender<kernel::Request>, change: Change) -> Result<()> {
    crate::backup::internal(queue, kernel::Operation::Orders(change)).await?;
    Ok(())
}

struct Flow {
    revision: Uuid,
    /// The last event pushed so far.
    at: BigUint,
    /// Where its indexed BulkOrders end.
    end: End,
    /// Indexed BulkOrders to upload, and what is gathered of the first.
    unfinished: VecDeque<Planned>,
    body: Body,
}

/// Makes the Flows' Analogues cover a snapshot, before it is backed up.
pub struct Archive<'a> {
    bucket: &'a Site,
    index: Arc<Connection>,
    queue: &'a mpsc::Sender<kernel::Request>,
    /// Bytes at which to end a BulkOrder.
    target: usize,
    flows: BTreeMap<String, Flow>,
    unfinished: BTreeMap<String, VecDeque<Planned>>,
    waiting: Vec<Request>,
    waiting_bytes: usize,
}

impl<'a> Archive<'a> {
    /// No other server's or task's changes to the index may be under way.
    pub fn new(
        bucket: &'a Site,
        snapshot: &Snapshot,
        queue: &'a mpsc::Sender<kernel::Request>,
        target: usize,
    ) -> Result<Self> {
        let index = snapshot.view.connect()?;
        let mut unfinished = BTreeMap::<String, VecDeque<Planned>>::new();
        for planned in self::unfinished(&index)? {
            unfinished
                .entry(planned.flow.clone())
                .or_default()
                .push_back(planned);
        }
        Ok(Self {
            bucket,
            index,
            queue,
            target,
            flows: BTreeMap::new(),
            unfinished,
            waiting: vec![],
            waiting_bytes: 0,
        })
    }

    /// Archive the events of these requests, now or by `finish`. The first pushed
    /// follow the last backup, whose events are all archived.
    pub async fn push(&mut self, requests: Vec<Request>) -> Result<()> {
        for request in requests {
            self.waiting_bytes += request.bytes().len();
            self.waiting.push(request);
        }
        if self.waiting_bytes >= WINDOW {
            self.settle().await?;
        }
        Ok(())
    }

    fn row(&self, flow: &str) -> Result<Row> {
        Row::load(&self.index, flow)?.with_context(|| format!("the Jet has not recorded {flow:?}"))
    }

    async fn settle(&mut self) -> Result<()> {
        self.waiting_bytes = 0;
        let mut planned = vec![];
        let mut ready = vec![];
        let mut drafts = BTreeMap::<String, (End, Body)>::new();
        for request in std::mem::take(&mut self.waiting) {
            for (name, before, events) in request.appends() {
                let mut events = events.peekable();
                // A null feed may name a Flow that has no row.
                if events.peek().is_none() {
                    continue;
                }
                if !self.flows.contains_key(name) {
                    let flow = Flow {
                        revision: self.row(name)?.revision,
                        at: before.milestone.clone(),
                        end: end(&self.index, name)?,
                        unfinished: self.unfinished.remove(name).unwrap_or_default(),
                        body: Body::default(),
                    };
                    ensure!(
                        flow.at <= flow.end.milestone,
                        "events of Flow {name:?} before its deltaflow are not archived"
                    );
                    self.flows.insert(name.clone(), flow);
                }
                let flow = self.flows.get_mut(name).expect("just inserted");
                ensure!(
                    flow.at == before.milestone,
                    "Flow {name:?} is not where its deltaflow was"
                );
                for event in events {
                    flow.at += 1u8;
                    if flow.at > flow.end.milestone {
                        let (_, body) = drafts
                            .entry(name.clone())
                            .or_insert_with(|| (flow.end.clone(), Body::default()));
                        body.push(&event);
                        if body.bytes.len() >= self.target
                            && let Some((start, body)) = drafts.remove(name)
                        {
                            let (order, end) = close(name, start, &body);
                            flow.end = end;
                            planned.push((flow.revision, order, body));
                        }
                        continue;
                    }
                    let Some(first) = flow.unfinished.front() else {
                        continue;
                    };
                    if first.order.covers(&flow.at) {
                        flow.body.push(&event);
                        if &flow.at + 1u8 == first.order.highest
                            && let Some(order) = flow.unfinished.pop_front()
                        {
                            ready.push((flow.revision, order, std::mem::take(&mut flow.body)));
                        }
                    }
                }
            }
        }
        for (name, (start, body)) in drafts {
            let flow = self.flows.get_mut(&name).expect("drafted above");
            let (order, end) = close(&name, start, &body);
            flow.end = end;
            planned.push((flow.revision, order, body));
        }
        self.upload(ready).await?;
        let mut planned = planned.into_iter();
        loop {
            let orders: Vec<_> = planned.by_ref().take(CHANGES).collect();
            if orders.is_empty() {
                return Ok(());
            }
            let rows = orders.iter().map(|(_, order, _)| order.clone()).collect();
            publish(self.queue, Change::Plan(rows)).await?;
            self.upload(orders).await?;
        }
    }

    /// Upload BulkOrders that the published index has, and record their ETags.
    async fn upload(&self, orders: Vec<(Uuid, Planned, Body)>) -> Result<()> {
        let mut uploads = JoinSet::new();
        let mut done = vec![];
        for (revision, planned, body) in orders {
            if uploads.len() >= UPLOADS {
                done.push(uploads.join_next().await.context("missing upload")???);
            }
            let bucket = Bucket::clone(self.bucket);
            uploads.spawn(async move {
                let (flow, lowest) = (planned.flow.clone(), planned.order.lowest.clone());
                let etag = upload(bucket, revision, planned, body).await?;
                Ok::<_, anyhow::Error>((flow, lowest, etag))
            });
        }
        while let Some(uploaded) = uploads.join_next().await {
            done.push(uploaded??);
        }
        for done in done.chunks(CHANGES) {
            publish(self.queue, Change::Complete(done.to_vec())).await?;
        }
        Ok(())
    }

    /// Finish, and check that every Flow's BulkOrders end where the snapshot has it.
    pub async fn finish(mut self) -> Result<()> {
        self.settle().await?;
        if let Some(flow) = self.unfinished.keys().next() {
            bail!("events of Flow {flow:?}'s planned BulkOrders are gone");
        }
        for (name, flow) in &self.flows {
            let row = self.row(name)?;
            let end = End {
                milestone: row.at.milestone,
                coordinate: row.coordinate,
                crc32c: row.crc32c,
            };
            ensure!(
                flow.unfinished.is_empty() && flow.end == end,
                "BulkOrders of Flow {name:?} end elsewhere than its events"
            );
        }
        Ok(())
    }
}

/// The BulkOrder that `body` makes from `start`, and where it ends.
fn close(flow: &str, start: End, body: &Body) -> (Planned, End) {
    let lowest = start.milestone + 1u8;
    let planned = Planned {
        flow: flow.into(),
        order: analogue::Order {
            highest: &lowest + body.ends.len(),
            lowest,
        },
        coordinate: start.coordinate,
        length: body.bytes.len(),
        run: Run {
            before: start.crc32c,
            after: checksum::append(start.crc32c, &body.bytes),
        },
        etag: String::new(),
    };
    let end = planned.end();
    (planned, end)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{
        deltaflow::{Append, Draft, Position, encode},
        envbuf,
        kernel::{Commit, Graph, Node, Operation},
        reservoir::Reservoir,
        timeline::{Prepared, Stager, State},
        turso,
    };

    /// Append `events` equal events to an empty Flow.
    fn append(stager: &mut Stager, events: usize) -> Result<(Vec<u8>, Prepared)> {
        let event = envbuf::nest(&envbuf::wrap(b"event")?)?;
        let events = vec![(b"id".to_vec(), event.clone()); events];
        let at = Position::default();
        let request = encode(&BTreeMap::from([("a".into(), Append { at, events })]))?;
        let revision = uuid::uuid!("00000000-0000-4000-8000-000000000007");
        let mut draft = Draft::default();
        draft.decide(Request::decode(request)?, |_| Ok(Some(Row::new(revision))))?;
        Ok((event, stager.prepare_deltaflow(&draft)?))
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
            let body = Body {
                bytes: event.repeat(events),
                ends: vec![0; events],
                updates: vec![],
            };
            close("a", start.clone(), &body)
        };
        let (first, end) = planned(&End::default(), 2);
        let (second, last) = planned(&end, 2);
        let (beyond, _) = planned(&last, 1);
        let (long, _) = planned(&End::default(), 5);
        let misplaced = Planned {
            coordinate: &second.coordinate + 8u8,
            ..second.clone()
        };
        let plan = |orders: &[&Planned]| Change::Plan(orders.iter().copied().cloned().collect());
        let complete = |order: &Planned| {
            Change::Complete(vec![(
                "a".into(),
                order.order.lowest.clone(),
                "\"e\"".into(),
            )])
        };
        let graph = Graph::new(
            &snapshot.prefix,
            [turso::ID, kernel::ID]
                .map(|id| {
                    let node = Node::new(turso::PAGE_SIZE as u64, event::digest(id.as_bytes()));
                    (id.into(), node)
                })
                .into(),
        )?;
        let etags = graph.databases.values();
        let etags = etags.map(|n| (n.id.clone(), "verified".into())).collect();
        let (reserved, viewpoint) = stager.prepare_kernel(Operation::Reserve(graph.clone()))?;
        journal.push(reserved);
        let backup = Operation::Commit {
            command: Commit::new(viewpoint.decimal(), graph)?,
            etags,
        };

        let steps = [
            (plan(&[&second]), false),
            (plan(&[&long]), false),
            (complete(&first), false),
            (plan(&[&first]), true),
            (plan(&[&first]), false),
            (plan(&[&misplaced]), false),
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
        for prepared in &journal {
            replayed.apply_entry(prepared.milestone().clone(), prepared.bytes())?;
        }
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
}
