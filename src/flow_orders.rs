//! The BulkOrders of a Flow's Analogue: the archive clients recover a Flow from.
//!
//! `default.turso` indexes them, one gapless run per Flow but for what is erased. A row is
//! published before its object is uploaded, and names the object's ETag after.
mod index;
pub(crate) use index::*;
pub use index::{Part, Planned};

use crate::{
    analogue::{self, End, Index, Order, Sealed},
    checksum, commits,
    deltaflow::{Request, Row},
    event,
    feeds::{self, Found},
    object_read::Retrying,
    spool::{Body, Piece, Spool},
    timeline::Snapshot,
    turso::Rows,
};
use anyhow::{Context, Result, ensure};
use num_bigint::BigUint;
use s3::Bucket;
use std::collections::BTreeSet;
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

/// Upload what is to be left of a Flow's BulkOrders without its events after `after` and
/// through `through`, or return `None` if the index has none of those.
pub async fn trim(
    bucket: &Bucket,
    snapshot: &Snapshot,
    (flow, revision): (&str, &Uuid),
    (after, through): (&BigUint, &BigUint),
) -> Result<Option<Vec<Planned>>> {
    let rows = Rows::of(snapshot.view.connect()?);
    let met = meeting(&rows, flow, after, through)?;
    if met.is_empty() {
        return Ok(None);
    }
    let mut trimmed = vec![];
    for (order, from) in left(&met, after, through) {
        let whole = row(&rows, flow, &from)?;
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
    pub index: Rows,
    pub feeds: feeds::Index,
    pub spool: Spool,
}
impl Source {
    pub fn of(snapshot: &Snapshot) -> Result<Self> {
        Ok(Self {
            index: Rows::of(snapshot.view.connect()?),
            feeds: snapshot.feeds.clone(),
            spool: snapshot.spool.clone(),
        })
    }
    pub fn revision(&self, flow: &str) -> Result<Uuid> {
        commits::revision(&self.index, flow)?.with_context(|| format!("no Flow {flow:?}"))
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
            let rows = Rows::of(snapshot.view.connect()?);
            for flow in flows {
                let row = Row::load(&rows, &flow)?.with_context(|| format!("no Flow {flow:?}"))?;
                if row.coordinate >= end(&rows, &flow)?.coordinate + target {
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
        store::{Read, Scan},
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
        let snapshot = appended.snapshot();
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
            let rows = Rows::of(prepared.snapshot().view.connect()?);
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
            index: Rows::of(snapshot.view.connect()?),
            feeds: snapshot.feeds.clone(),
            spool: snapshot.spool.clone(),
        })
    }
    /// A snapshot finds every event that no BulkOrder has, from any on, and can read again
    /// what those to be uploaded were planned from.
    fn check(snapshot: &Snapshot, model: &Model) -> Result<()> {
        let source = source(snapshot)?;
        let edition = crate::flow_reads::Edition::of(snapshot);
        let [orders, manifests] = ["bulk_orders", "bulk_manifests"].map(|of| {
            let all = source
                .index
                .first(&Scan::of(of, "flow lowest")?, usize::MAX)?;
            anyhow::Ok(all.into_iter().map(|row| row.key).collect::<Vec<_>>())
        });
        assert_eq!(manifests?, orders?, "one manifest for each");
        for (name, flow) in FLOWS.iter().zip(model) {
            let count = flow.events.len();
            let mut orders = all(&source.index)?;
            orders.retain(|order| order.flow == *name);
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
            for through in 0..=count {
                let all = archived(&source.index, name, &through.into())?;
                assert_eq!(all, through <= flow.archived(), "{name} through {through}");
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
                    let snapshot = last.snapshot();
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
                    let prepared = stager.change(|draft| {
                        let trimmed = trimmed.as_deref().unwrap_or_default();
                        let ends = (&from.into(), &through.into());
                        ready = can_cut(draft, name, ends, trimmed)?;
                        cut(draft, name, ends, trimmed)
                    });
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
                        archived = Some((last.snapshot(), count(&model)));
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
                        let after = committed.snapshot();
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
            check(&prepared.snapshot(), model)?;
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
