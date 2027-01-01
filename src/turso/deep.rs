use super::*;
use crate::{
    analogue::Sealed,
    archive::Change,
    batch, cleanup,
    deltaflow::{Append, Leases, Request, encode},
    envbuf, event,
    flow_orders::{self, Planned},
    heap, kernel, timeline,
};
use anyhow::Context;
use num_bigint::BigUint;
use std::collections::BTreeSet;

/// One server's S3.
pub(crate) struct Store {
    pub(crate) runtime: tokio::runtime::Runtime,
    pub(crate) fake: crate::fake_s3::Fake,
    pub(crate) bucket: s3::Bucket,
}
impl Store {
    pub(crate) fn new() -> Self {
        let runtime = tokio::runtime::Runtime::new().unwrap();
        let (fake, gates) = crate::fake_s3::Fake::start(&runtime, &[], &["s"]);
        let bucket = fake.bucket(&gates["s"].0);
        Self {
            runtime,
            fake,
            bucket,
        }
    }
    /// Returns the ETag of a Flow's BulkOrder.
    pub(super) fn upload(
        &self,
        flow: &str,
        revision: uuid::Uuid,
        sealed: &Sealed,
    ) -> Result<String> {
        let prefix = flow_orders::prefix(flow, &revision);
        let create = crate::analogue::create(&self.bucket, &prefix, sealed);
        self.runtime.block_on(create)
    }
}

pub(super) struct World {
    pub(super) writer: timeline::Stager,
    pub(super) replay: timeline::State,
    pub(super) snapshot: Option<timeline::Snapshot>,
    /// Where events and BulkOrders go, if anything is to read them.
    pub(super) store: Option<Store>,
    /// Every event so far.
    log: Vec<Vec<u8>>,
}
impl World {
    pub(super) fn new() -> Self {
        Self {
            writer: timeline::State::default().into_stager(),
            replay: timeline::State::default(),
            snapshot: None,
            store: None,
            log: vec![],
        }
    }
    /// Go on as a server that recovers from every event.
    pub(super) fn restart(&mut self) -> Result<()> {
        let mut state = timeline::State::default();
        for (n, bytes) in self.log.iter().enumerate() {
            state.apply_entry((n + 1).into(), bytes)?;
        }
        self.writer = state.into_stager();
        Ok(())
    }
    pub(super) fn apply(&mut self, prepared: timeline::Prepared) -> Result<()> {
        self.snapshot = Some(prepared.snapshot());
        self.log.push(prepared.bytes().to_vec());
        if let Some(store) = &self.store {
            let key = timeline::key(prepared.milestone())?;
            store.fake.store().place(key, prepared.bytes().to_vec());
        }
        self.replay
            .apply_entry(prepared.milestone().clone(), prepared.bytes())
    }
    pub(super) fn db(&self) -> &writer::Writer {
        self.replay.database.as_ref().unwrap()
    }
    /// Make a Flow with no marker.
    pub(super) fn open(&mut self, flow: &str) -> Result<()> {
        let stage = heap::tests::stage(flow, Viewpoint::first());
        let request = heap::tests::held(stage, vec![node(0, 0, &[])]);
        let (prepared, outcome) = self.writer.prepare_heap(&request)?;
        assert!(outcome.errors.is_empty() && outcome.retainers.is_empty());
        self.apply(prepared.context("nothing to do")?)
    }
    /// Append deltas of an event each to a Flow, each with its leases and the strength it leaves
    /// the Flow at, and give each a BulkOrder of its own.
    pub(super) fn feed(
        &mut self,
        flow: &str,
        deltas: Vec<(Option<Leases>, Vec<u8>)>,
    ) -> Result<()> {
        let event = Self::event()?;
        let deltas = deltas.into_iter().map(|(leases, strength)| Append {
            events: vec![event.clone()],
            leases,
            strength,
            ..Default::default()
        });
        let accepted = self.deliver(flow, deltas.collect())?;
        assert!(accepted);
        Ok(())
    }
    pub(super) fn event() -> Result<Vec<u8>> {
        envbuf::nest(&envbuf::wrap(b"event")?)
    }
    /// Append deltas that begin where the Flow ends, and give each a BulkOrder of its own.
    /// Returns whether they were accepted.
    pub(super) fn deliver(&mut self, flow: &str, deltas: Vec<Append>) -> Result<bool> {
        if !self.append(flow, deltas)? {
            return Ok(false);
        }
        for sealed in self.order(flow, 1)? {
            let etag = match &self.store {
                Some(store) => store.upload(flow, self.revision(flow)?, &sealed)?,
                None => "\"order\"".into(),
            };
            self.complete(flow, &sealed.index.lowest, etag)?;
        }
        Ok(true)
    }
    pub(super) fn revision(&self, flow: &str) -> Result<uuid::Uuid> {
        self.db().flow_revision(flow)?.context("no such Flow")
    }
    /// The same, without BulkOrders.
    pub(super) fn append(&mut self, flow: &str, deltas: Vec<Append>) -> Result<bool> {
        let mut draft = batch::Draft::default();
        for delta in deltas {
            let at = draft.tail(flow, &self.writer)?.context("no such Flow")?.at;
            let append = Append {
                update: (&at.milestone + 1u8).to_bytes_be(),
                at,
                ..delta
            };
            let request = Request::decode(encode(&BTreeMap::from([(flow.into(), append)]))?)?;
            if draft.append(request, &self.writer)? != batch::Verdict::Accepted {
                return Ok(false);
            }
        }
        let prepared = self.writer.prepare_batch(&draft)?;
        self.apply(prepared)?;
        Ok(true)
    }
    /// Index BulkOrders of all that a Flow has and the index does not, none of more than
    /// `target` bytes that could have less.
    pub(super) fn order(&mut self, flow: &str, target: usize) -> Result<Vec<Sealed>> {
        let source = flow_orders::Source::of(self.snapshot.as_ref().unwrap())?;
        let sealed = source.plan(flow, target)?;
        let flows = sealed.iter().map(|sealed| Planned::of(flow, sealed));
        self.orders(Change::Plan {
            flows: flows.collect(),
            basin: vec![],
        })?;
        Ok(sealed)
    }
    /// Record that the object of a BulkOrder is there.
    pub(super) fn complete(&mut self, flow: &str, lowest: &BigUint, etag: String) -> Result<()> {
        self.orders(Change::Complete {
            flows: vec![(flow.into(), lowest.clone(), etag)],
            basin: vec![],
        })
    }
    fn orders(&mut self, change: Change) -> Result<()> {
        let change = kernel::Operation::Orders(change);
        let (prepared, _) = self.writer.prepare_kernel(change)?;
        self.apply(prepared)
    }
    fn request(flow: &str, nodes: Vec<heap::Node>) -> heap::Request {
        heap::tests::held(heap::tests::stage(flow, Viewpoint::first().next()), nodes)
    }
    fn inspect(&mut self, request: &mut heap::Request) -> Result<()> {
        self.writer.inspect_heap(request)?;
        for child in request.proofs.values_mut().flatten() {
            if child.etag.is_empty() {
                child.etag = "\"verified\"".into();
            }
        }
        Ok(())
    }
    fn reserve(&mut self, flow: &str, nodes: Vec<heap::Node>) -> Result<heap::Outcome> {
        let mut request = Self::request(flow, nodes);
        self.inspect(&mut request)?;
        let (prepared, outcome) = self.writer.prepare_heap(&request)?;
        if let Some(prepared) = prepared {
            self.apply(prepared)?;
        }
        Ok(outcome)
    }
    fn commit(&mut self, flow: &str) -> Result<()> {
        let prepared = self.writer.prepare(vec![event::FlowCommand {
            markers: BTreeMap::from([(
                flow.into(),
                event::Marker {
                    leases: None,
                    covers: "0".into(),
                    context: Default::default(),
                    edges: Default::default(),
                    verified: Default::default(),
                    viewpoint: self.writer.expected(flow)?.decimal(),
                    sha384: event::digest(&[]),
                    blob: vec![],
                },
            )]),
        }])?;
        self.apply(prepared)
    }
    fn maintenance(
        &mut self,
        tasks: Vec<cleanup::Task>,
        detaching: Vec<cleanup::Freed>,
        erased: Vec<cleanup::Freed>,
    ) -> Result<bool> {
        let command = cleanup::Command {
            tasks,
            detaching,
            erased,
            freed_at: cleanup::now()?,
            edge_limit: 1,
        };
        self.clean(command)
    }
    fn clean(&mut self, command: cleanup::Command) -> Result<bool> {
        let before = State::from_image(&self.db().image()?)?;
        let prepared = self.writer.prepare_cleanup(command.clone())?;
        if let Some(prepared) = prepared {
            self.apply(prepared)?;
            self.db().verify_cleanup(Some(&before), &command)?;
            return Ok(true);
        }
        Ok(false)
    }
    /// Sweep once, as a server does, and tell whether anything was queued. `limit` bounds
    /// the tasks and the edges.
    pub(super) fn sweep(&mut self, limit: usize) -> Result<bool> {
        let Some(snapshot) = &self.snapshot else {
            return Ok(false);
        };
        let command = cleanup::Command {
            tasks: cleanup::scan(snapshot, limit, 1)?.tasks,
            detaching: vec![],
            erased: vec![],
            freed_at: cleanup::now()?,
            edge_limit: limit,
        };
        if command.tasks.is_empty() {
            return Ok(false);
        }
        self.clean(command)
    }
    /// Mark and sign all there is, as a server does.
    pub(super) fn mark(&mut self) -> Result<()> {
        loop {
            let Some(snapshot) = &self.snapshot else {
                return Ok(());
            };
            let work = crate::promotion::scan(snapshot, 8, 32)?;
            let signed = work.ready.into_iter();
            let promoted = crate::promotion::Command {
                promoted: work.promote,
                at: cleanup::now()?,
                ..Default::default()
            };
            let signed = crate::promotion::Command {
                signed: signed
                    .map(crate::promotion::ConfirmedSign::simulated)
                    .collect(),
                at: cleanup::now()?,
                ..Default::default()
            };
            let mut changed = false;
            for command in [work.marking, promoted, signed] {
                if let Some(prepared) = self.writer.prepare_promotion(command)? {
                    self.apply(prepared)?;
                    changed = true;
                }
            }
            if !changed {
                return Ok(());
            }
        }
    }
    /// Leave nothing to sweep or mark.
    pub(super) fn settle(&mut self) -> Result<()> {
        self.mark()?;
        while self.sweep(8)? {}
        Ok(())
    }
    fn work(&self) -> Result<cleanup::Work> {
        cleanup::scan(self.snapshot.as_ref().unwrap(), 32, 32)
    }
}
pub(super) fn node(height: u64, token: u8, edges: &[&heap::Node]) -> heap::Node {
    heap::Node {
        context: Default::default(),
        id: heap::node_id(height, 0, &[token], 1),
        length: 1,
        edges: edges.iter().map(|n| n.id.clone()).collect(),
    }
}
#[test]
fn deep_graphs_retain_shared_children_and_reclaim_in_bounded_transactions() -> Result<()> {
    let mut world = World::new();
    for flow in ["leaves", "graph", "again", "reuse"] {
        world.commit(flow)?;
    }
    let leaves = [node(0, 1, &[]), node(0, 2, &[]), node(0, 3, &[])];
    let left = node(1, 4, &[&leaves[0], &leaves[1]]);
    let right = node(1, 5, &[&leaves[1], &leaves[2]]);
    let root = node(2, 6, &[&left, &right]);
    assert!(world.reserve("leaves", leaves.to_vec())?.errors.is_empty());
    assert!(
        world
            .reserve("graph", vec![left.clone(), right.clone()])?
            .errors
            .is_empty()
    );
    assert!(
        world
            .reserve("graph", vec![root.clone()])?
            .errors
            .is_empty()
    );
    let revision = world.db().heap_node(&root.id)?.unwrap().revision;
    assert!(
        world
            .reserve("again", vec![left.clone()])?
            .errors
            .is_empty(),
        "matching referenced parent is reusable"
    );
    let mut changed = left.clone();
    changed.edges.remove(&leaves[1].id);
    assert_eq!(
        world.reserve("graph", vec![changed])?.errors[&0].code,
        "edges_collision"
    );
    assert!(
        !world
            .db()
            .heap_node(&leaves[0].id)?
            .unwrap()
            .etag
            .is_empty()
    );
    for flow in ["leaves", "graph", "again"] {
        world.commit(flow)?;
    }
    let mut old_root = None;
    let mut detached = 0;
    let mut erased = BTreeSet::new();
    for _ in 0..60 {
        let work = world.work()?;
        for parent in &work.detaching {
            if parent.id == root.id {
                old_root = Some(parent.clone());
            }
            assert!(!world.db().heap_children(&parent.id)?.is_empty());
        }
        for ready in &work.freed {
            assert!(
                world.db().heap_children(&ready.id)?.is_empty(),
                "no S3 deletion before outgoing edges are durably gone"
            );
            erased.insert(ready.id.clone());
        }
        if work.tasks.is_empty() && work.detaching.is_empty() && work.freed.is_empty() {
            break;
        }
        if !work.tasks.is_empty() {
            world.maintenance(work.tasks, vec![], vec![])?;
        }
        if !work.detaching.is_empty() {
            let parents = work.detaching.clone();
            assert!(
                !world.maintenance(vec![], vec![], parents)?,
                "no row goes before its outgoing edges"
            );
            detached += 1;
            world.maintenance(vec![], work.detaching, vec![])?;
        }
        if !work.freed.is_empty() {
            world.maintenance(vec![], vec![], work.freed)?;
        }
    }
    assert_eq!(erased.len(), 6);
    assert!(detached >= 6, "one edge per transaction");
    for id in erased {
        assert!(world.db().heap_node(&id)?.is_none());
    }
    let replacement = node(2, 6, &[&leaves[0]]);
    world.reserve("reuse", vec![leaves[0].clone()])?;
    assert!(
        world
            .reserve("reuse", vec![replacement.clone()])?
            .errors
            .is_empty()
    );
    assert_ne!(revision, world.db().heap_node(&root.id)?.unwrap().revision);
    assert!(!world.maintenance(vec![], vec![old_root.unwrap()], vec![])?);
    assert_eq!(world.db().heap_children(&root.id)?, replacement.edges);
    Ok(())
}
#[test]
fn child_verification_is_bound_to_the_current_live_revision() -> Result<()> {
    let mut world = World::new();
    for flow in ["old", "parent", "replacement"] {
        world.commit(flow)?;
    }
    let leaf = node(0, 10, &[]);
    let parent = node(1, 11, &[&leaf]);
    world.reserve("old", vec![leaf.clone()])?;
    let mut request = World::request("parent", vec![parent.clone()]);
    world.inspect(&mut request)?;
    world.commit("old")?;
    let work = world.work()?;
    world.maintenance(work.tasks, vec![], vec![])?;
    let (prepared, outcome) = world.writer.prepare_heap(&request)?;
    assert!(prepared.is_none());
    assert_eq!(outcome.errors[&0].code, "child_changed");
    let work = world.work()?;
    world.maintenance(vec![], vec![], work.freed)?;
    world.reserve("replacement", vec![leaf.clone()])?;
    let (prepared, outcome) = world.writer.prepare_heap(&request)?;
    assert!(prepared.is_none());
    assert_eq!(outcome.errors[&0].code, "child_changed");
    assert!(world.db().heap_node(&parent.id)?.is_none());
    Ok(())
}

/// A parent waits for its children's objects, and retains the children once it is reserved.
#[test]
fn a_parent_retains_children_that_have_their_objects() -> Result<()> {
    let mut world = World::new();
    world.commit("f")?;
    let leaf = node(0, 10, &[]);
    let parent = node(1, 11, &[&leaf]);
    world.reserve("f", vec![leaf.clone()])?;
    let mut request = World::request("f", vec![parent.clone()]);
    world.inspect(&mut request)?;
    let verified = request.proofs.clone();
    let child = request.proofs.get_mut(&leaf.id).unwrap();
    child.as_mut().unwrap().etag.clear();
    let (prepared, outcome) = world.writer.prepare_heap(&request)?;
    assert!(prepared.is_none() && outcome.errors.contains_key(&0));
    request.proofs = verified;
    let (prepared, outcome) = world.writer.prepare_heap(&request)?;
    assert!(outcome.errors.is_empty());
    world.apply(prepared.context("nothing to reserve")?)?;
    assert!(world.db().heap_edge(&leaf.id, &parent.id)?);
    Ok(())
}

/// However a client names a node to hold it, by its pointer or by an edge, that holds the
/// allocation that it was given or none, though the node's id has another one by now.
#[test]
fn a_pointer_names_one_allocation_of_its_node() -> Result<()> {
    let mut world = World::new();
    for flow in ["first", "second", "third", "parents"] {
        world.commit(flow)?;
    }
    let leaf = node(0, 10, &[]);
    let held = node(1, 12, &[&leaf]);
    let revision =
        |world: &World| -> Result<String> { Ok(world.db().heap_node(&leaf.id)?.unwrap().revision) };
    // What each way of naming the leaf by `revision` comes to.
    let ask = |world: &mut World, revision: &str| -> Result<[Option<&'static str>; 4]> {
        let stated = heap::Stated::from([(leaf.id.clone(), revision.to_owned())]);
        let mut found = vec![];
        // Held again, and an edge of a new node and of one that may be there.
        for (named, known) in [
            (&leaf, true),
            (&node(1, 11, &[&leaf]), false),
            (&held, false),
        ] {
            let mut request = World::request("parents", vec![named.clone()]);
            let rooted = request.nodes[0].as_mut().unwrap();
            (rooted.known, rooted.stated) = (known, stated.clone());
            world.inspect(&mut request)?;
            let (prepared, outcome) = world.writer.prepare_heap(&request)?;
            if prepared.is_some() {
                world.restart()?;
            }
            found.push(outcome.errors.get(&0).map(|error| error.code));
        }
        // An edge of a marker.
        let (edges, mut proofs) = (BTreeSet::from([leaf.id.clone()]), heap::Proofs::new());
        world.writer.inspect_children(&edges, &mut proofs)?;
        for child in proofs.values_mut().flatten() {
            child.etag = "\"verified\"".into();
        }
        let error = world.writer.check_children(&edges, &stated, &proofs)?;
        found.push(error.map(|error| error.code));
        Ok(found.try_into().unwrap())
    };
    let all = |code: Option<&'static str>, child| [code, child, child, child];
    let other = uuid::Uuid::new_v4().to_string();
    let replaced = all(Some("node_replaced"), Some("child_replaced"));

    assert_eq!(
        ask(&mut world, &other)?,
        all(Some("node_unknown"), Some("child_unknown"))
    );
    world.reserve("first", vec![leaf.clone()])?;
    world.reserve("second", vec![held.clone()])?;
    let first = revision(&world)?;
    assert_eq!(ask(&mut world, &first)?, all(None, None));
    assert_eq!(ask(&mut world, &other)?, replaced);
    // Two revisions can't both be right.
    let mut request = World::request("parents", vec![node(1, 11, &[&leaf])]);
    let both = [&first, &other].map(|revision| (leaf.id.clone(), revision.clone()));
    request.nodes[0].as_mut().unwrap().stated = both.into();
    world.inspect(&mut request)?;
    let (prepared, outcome) = world.writer.prepare_heap(&request)?;
    assert!(prepared.is_none() && outcome.errors[&0].code == "child_replaced");

    for flow in ["first", "second"] {
        world.commit(flow)?;
    }
    while world.db().heap_node(&held.id)?.is_some() {
        let mut work = world.work()?;
        work.freed.retain(|freed| freed.id != leaf.id);
        world.maintenance(work.tasks, work.detaching, work.freed)?;
    }
    assert_eq!(
        ask(&mut world, &first)?,
        all(Some("node_freed"), Some("child_freed"))
    );
    assert_eq!(ask(&mut world, &other)?, replaced);
    while world.db().heap_node(&leaf.id)?.is_some() {
        let work = world.work()?;
        world.maintenance(work.tasks, work.detaching, work.freed)?;
    }
    assert_eq!(
        ask(&mut world, &first)?,
        all(Some("node_unknown"), Some("child_unknown"))
    );
    world.reserve("third", vec![leaf.clone()])?;
    let second = revision(&world)?;
    assert_eq!(ask(&mut world, &first)?, replaced);
    assert_eq!(ask(&mut world, &second)?, all(None, None));
    Ok(())
}

/// Whether a marking task still waits.
fn waits(world: &World, task: &crate::promotion::Task) -> Result<bool> {
    let rows = Rows::of(world.db().connection().clone());
    Ok(crate::promotion::queued(&rows, task)?.is_some())
}
#[test]
fn marker_graphs_mark_in_bounded_postorder_and_survive_staging_sweeps() -> Result<()> {
    let mut w = World::new();
    w.commit("graph")?;
    let initial = crate::promotion::scan(w.snapshot.as_ref().unwrap(), 1, 1)?;
    let signed = w
        .writer
        .prepare_promotion(crate::promotion::Command {
            signed: initial
                .ready
                .into_iter()
                .map(crate::promotion::ConfirmedSign::simulated)
                .collect(),
            at: cleanup::now()?,
            ..Default::default()
        })?
        .unwrap();
    w.apply(signed)?;
    let leaf = |name: &str| heap::Node {
        context: Default::default(),
        id: heap::node_id(0, 0, name.as_bytes(), 1),
        length: 1,
        edges: BTreeSet::new(),
    };
    let a = leaf("marked-a");
    let b = leaf("marked-b");
    let c = leaf("marked-c");
    let unused = leaf("marked-unused");
    assert!(
        w.reserve(
            "graph",
            vec![a.clone(), b.clone(), c.clone(), unused.clone()]
        )?
        .errors
        .is_empty()
    );
    let parent = heap::Node {
        context: Default::default(),
        id: heap::node_id(1, 0, b"marked-parent", 1),
        length: 1,
        edges: BTreeSet::from([a.id.clone(), b.id.clone()]),
    };
    w.reserve("graph", vec![parent.clone()])?;
    let middle = parent;
    let parent = heap::Node {
        context: Default::default(),
        id: heap::node_id(2, 0, b"marked-root", 1),
        length: 1,
        edges: BTreeSet::from([middle.id.clone(), b.id.clone(), c.id.clone()]),
    };
    w.reserve("graph", vec![parent.clone()])?;
    let edges = BTreeSet::from([parent.id.clone()]);
    let mut proofs = heap::Proofs::new();
    w.writer.inspect_children(&edges, &mut proofs)?;
    for child in proofs.values_mut().flatten() {
        child.etag = "\"verified\"".into();
    }
    assert!(
        w.writer
            .check_children(&edges, &Default::default(), &proofs)?
            .is_none()
    );
    let prepared = w.writer.prepare(vec![event::FlowCommand {
        markers: BTreeMap::from([(
            "graph".into(),
            event::Marker {
                leases: None,
                covers: "0".into(),
                context: Default::default(),
                viewpoint: "2".into(),
                sha384: event::digest(&[]),
                blob: vec![],
                edges,
                verified: proofs.into_iter().map(|(id, p)| (id, p.unwrap())).collect(),
            },
        )]),
    }])?;
    w.apply(prepared)?;
    let owner = heap::marker_retainer("graph", &Viewpoint::first().next());
    assert!(w.db().heap_edge(&parent.id, &owner)?);
    assert_eq!(w.db().heap_node(&parent.id)?.unwrap().etag, "\"verified\"");
    // An out-of-order proposal cannot mark a parent before its children, nor remove its task.
    let row = w.db().heap_node(&parent.id)?.unwrap();
    let task = crate::promotion::Task {
        revision: w.db().flow_revision("graph")?.unwrap(),
        upstream: w.writer.prefix().milestone().clone(),
        flow: "graph".into(),
        viewpoint: Viewpoint::first().next(),
    };
    let mut wrong_upstream = task.clone();
    wrong_upstream.upstream += 1u8;
    assert!(!waits(&w, &wrong_upstream)?);
    let root = crate::promotion::Node {
        id: parent.id.clone(),
        revision: row.revision,
        etag: row.etag,
        length: 1,
    };
    let bad = crate::promotion::Command {
        tasks: vec![task.clone()],
        marked: vec![root.clone()],
        at: cleanup::now()?,
        ..Default::default()
    };
    assert!(w.writer.prepare_promotion(bad)?.is_none());
    let refused = |w: &mut World, promoted: &crate::promotion::Node| -> Result<bool> {
        let command = crate::promotion::Command {
            promoted: vec![promoted.clone()],
            at: cleanup::now()?,
            ..Default::default()
        };
        Ok(w.writer.prepare_promotion(command)?.is_none())
    };
    // Nor can one be promoted unmarked, though it retains none.
    let row = w.db().heap_node(&a.id)?.unwrap();
    let unmarked = crate::promotion::Node {
        id: a.id.clone(),
        revision: row.revision,
        etag: row.etag,
        length: 1,
    };
    assert!(refused(&mut w, &unmarked)?);
    let mut seen = Vec::new();
    loop {
        let work = crate::promotion::scan(w.snapshot.as_ref().unwrap(), 1, 1)?;
        assert!(waits(&w, &task)?);
        if work.marking.marked.is_empty() {
            assert!(
                work.ready.is_empty(),
                "marking alone does not complete promotion"
            );
            break;
        }
        assert_eq!(work.marking.marked.len(), 1);
        seen.push(work.marking.marked[0].id.clone());
        let p = w.writer.prepare_promotion(work.marking)?.unwrap();
        w.apply(p)?;
    }
    assert_eq!(seen.len(), 5);
    assert_eq!(seen[2], middle.id);
    assert_eq!(seen.last(), Some(&parent.id));
    assert!([&a, &b, &c].iter().all(|leaf| seen.contains(&leaf.id)));
    // Release every staging edge a transaction at a time. The marker graph remains retained.
    loop {
        let work = cleanup::scan(w.snapshot.as_ref().unwrap(), 1, 32)?;
        if work.tasks.is_empty() {
            break;
        }
        w.maintenance(work.tasks, vec![], vec![])?;
    }
    assert!(!w.db().heap_node(&unused.id)?.unwrap().freed.is_empty());
    for n in [&a, &b, &c, &middle, &parent] {
        assert!(w.db().heap_node(&n.id)?.unwrap().freed.is_empty());
    }
    let work = crate::promotion::scan(w.snapshot.as_ref().unwrap(), 1, 32)?;
    assert_eq!(work.promote.len(), 3);
    // Marked, the root still waits for what it retains, and so does the end of its task.
    assert!(refused(&mut w, &root)?);
    let signed = crate::promotion::Command {
        signed: vec![crate::promotion::ConfirmedSign::simulated(task.clone())],
        at: cleanup::now()?,
        ..Default::default()
    };
    assert!(w.writer.prepare_promotion(signed)?.is_none());
    // A copy of another allocation, or of other bytes, promotes nothing.
    let mut stale = work.promote[0].clone();
    stale.revision = uuid::Uuid::new_v4().to_string();
    assert!(refused(&mut w, &stale)?);
    let mut stale = work.promote[0].clone();
    stale.etag = "\"other\"".into();
    assert!(refused(&mut w, &stale)?);
    let mut promoted = Vec::new();
    loop {
        let work = crate::promotion::scan(w.snapshot.as_ref().unwrap(), 1, 32)?;
        assert!(waits(&w, &task)?);
        if work.promote.is_empty() {
            assert_eq!(work.ready, vec![task.clone()]);
            break;
        }
        promoted.extend(work.promote.iter().map(|n| n.id.clone()));
        let p = w
            .writer
            .prepare_promotion(crate::promotion::Command {
                promoted: work.promote,
                at: cleanup::now()?,
                ..Default::default()
            })?
            .unwrap();
        w.apply(p)?;
    }
    assert_eq!(promoted.len(), 5);
    assert_eq!(promoted[3], middle.id);
    assert_eq!(promoted[4], parent.id);
    let p = w
        .writer
        .prepare_promotion(crate::promotion::Command {
            signed: vec![crate::promotion::ConfirmedSign::simulated(task.clone())],
            at: cleanup::now()?,
            ..Default::default()
        })?
        .unwrap();
    w.apply(p)?;
    assert!(!waits(&w, &task)?);
    for n in [&a, &b, &c, &middle, &parent] {
        assert!(w.db().heap_node(&n.id)?.unwrap().is_promoted());
    }
    // A second marker can retain an already marked/promoted graph; only its task needs clearing.
    let edges = BTreeSet::from([parent.id.clone()]);
    let mut proofs = heap::Proofs::new();
    w.writer.inspect_children(&edges, &mut proofs)?;
    assert!(
        proofs
            .values()
            .all(|p| !p.as_ref().unwrap().etag.is_empty())
    );
    let p = w.writer.prepare(vec![event::FlowCommand {
        markers: BTreeMap::from([(
            "other".into(),
            event::Marker {
                leases: None,
                covers: "0".into(),
                context: Default::default(),
                viewpoint: "1".into(),
                sha384: event::digest(&[]),
                blob: vec![],
                edges,
                verified: proofs.into_iter().map(|(id, p)| (id, p.unwrap())).collect(),
            },
        )]),
    }])?;
    w.apply(p)?;
    let work = crate::promotion::scan(w.snapshot.as_ref().unwrap(), 1, 1)?;
    assert_eq!(work.marking.tasks.len(), 1);
    assert!(work.marking.marked.is_empty());
    assert!(w.writer.prepare_promotion(work.marking)?.is_none());
    assert_eq!(work.ready.len(), 1);
    let p = w
        .writer
        .prepare_promotion(crate::promotion::Command {
            signed: work
                .ready
                .into_iter()
                .map(crate::promotion::ConfirmedSign::simulated)
                .collect(),
            at: cleanup::now()?,
            ..Default::default()
        })?
        .unwrap();
    w.apply(p)?;
    assert!(
        crate::promotion::scan(w.snapshot.as_ref().unwrap(), 1, 1)?
            .marking
            .tasks
            .is_empty()
    );
    w.commit("empty")?;
    let empty = crate::promotion::Task {
        revision: w.db().flow_revision("empty")?.unwrap(),
        upstream: w.writer.prefix().milestone().clone(),
        flow: "empty".into(),
        viewpoint: Viewpoint::first(),
    };
    let work = crate::promotion::scan(w.snapshot.as_ref().unwrap(), 1, 1)?;
    assert_eq!(work.ready, vec![empty.clone()]);
    assert!(work.marking.marked.is_empty());
    assert!(waits(&w, &empty)?);
    Ok(())
}
