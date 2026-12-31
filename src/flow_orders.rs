//! The BulkOrders of a Flow's Analogue: the archive clients recover a Flow from.
//!
//! `default.turso` indexes them, one gapless run per Flow. A row is published before its
//! object is uploaded, and names the object's ETag after.
use crate::{
    analogue::{self, End, Index, Order, Sealed},
    checksum::{self, Run},
    deltaflow::{Request, Row, positive},
    event,
    feeds::{self, Found},
    lexidecimal,
    spool::{Body, Spool},
    timeline::Snapshot,
    turso::{self, Rows},
};
use anyhow::{Context, Result, ensure};
use num_bigint::BigUint;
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
    Ok(last.into_iter().next().unwrap_or_default())
}

pub(crate) fn all(conn: &Arc<Connection>) -> Result<Vec<Planned>> {
    load(conn, "ORDER BY flow, lowest", [])
}
/// Every BulkOrder whose object is not known to be there.
pub fn unfinished(conn: &Arc<Connection>) -> Result<Vec<Planned>> {
    load(conn, "WHERE etag = '' ORDER BY flow, lowest", [])
}

/// What an event left its Flow at, whether a BulkOrder or only `recent` has it, or what the
/// Flow began with, for zero.
pub(crate) fn strength_at(
    conn: &Arc<Connection>,
    recent: &feeds::Index,
    flow: &str,
    event: &BigUint,
) -> Result<Vec<u8>> {
    if *event == BigUint::ZERO {
        return Ok(vec![]);
    }
    let nearest = "WHERE flow = ?1 AND lowest <= ?2 ORDER BY lowest DESC LIMIT 1";
    let order = load(conn, nearest, [text(flow), text(positive(event))])?;
    let order = order.first().map(|order| &order.manifest);
    if let Some(order) = order.filter(|order| *event < order.order().highest) {
        let strength = order.strength_at(event);
        return Ok(strength.context("a manifest without strengths")?.to_vec());
    }
    let mut strength = None;
    recent.describe(flow, &(event - 1u8), event, |after, _| {
        strength = Some(after.to_vec());
    })?;
    strength.with_context(|| format!("no event {event} of Flow {flow:?} to be found"))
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
        deltaflow::{Append, Leases, MAX_STRENGTH, Position, encode},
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
    }
    impl Flow {
        /// Events before the first that is in no BulkOrder known to be there.
        fn archived(&self) -> usize {
            let first = self.orders.iter().find(|order| order.etag.is_empty());
            let end = match first {
                Some(order) => order.start(),
                None => self.orders.last().map(Planned::end).unwrap_or_default(),
            };
            usize::try_from(end.milestone).unwrap()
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
            let orders = load(&source.index, "WHERE flow = ?1", [text(*name)])?;
            assert!(orders == flow.orders, "{name}");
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
                let last = events.last().context("an empty BulkOrder")?;
                assert!(last.ends && last.update == planned.update);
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
