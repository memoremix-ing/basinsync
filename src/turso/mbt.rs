//! Model-based tests: replay traces of `specs/heap_server.qnt` against the
//! Heap's Turso transactions and compare state after every step.
//!
//! Database steps run the server's own planning and transactions through a
//! `Stager`, and each published event is replayed into a second state, whose
//! state is compared with the spec's. S3 is the driver's model: young and old
//! objects, PromotionSigns, and the DELETEs it issued. A HEAD of a child or root
//! without a cached ETag succeeds when the model stores that revision.
//!
//! `BASINSYNC_MBT_TRACES` (default 40) deepens a run; `QUINT_SEED` reproduces one.
use super::*;
use crate::{
    cleanup, compaction, event, heap, promotion,
    store::{Read, Record, Scan, texts},
    timeline,
};
use anyhow::Context;
use quint_connect::{Driver, Result, State as SpecState, Step, switch};
use serde::Deserialize;
use std::collections::BTreeSet;

const FLOW: &str = "mbt";
const NAMES: [&str; 4] = ["a", "b", "c", "d"];

fn height(name: &str) -> u64 {
    match name {
        "c" => 1,
        "d" => 2,
        _ => 0,
    }
}

fn children(name: &str) -> &'static [&'static str] {
    match name {
        "c" => &["a", "b"],
        "d" => &["b", "c"],
        _ => &[],
    }
}

#[derive(Debug, PartialEq, Eq, Deserialize)]
struct Row {
    rev: i64,
    verified: bool,
    freed: bool,
    marked: bool,
    promoted: bool,
}

/// The spec's observable variables.
#[derive(Debug, PartialEq, Eq, Deserialize)]
struct HeapState {
    rows: BTreeMap<String, Row>,
    edges: BTreeSet<(String, String)>,
    young: BTreeSet<(String, i64)>,
    old: BTreeSet<(String, i64)>,
    viewpoint: i64,
    sweeping: BTreeSet<i64>,
    marking: BTreeSet<i64>,
    signs: BTreeSet<i64>,
    oldest: i64,
    kept: i64,
}

struct HeapDriver {
    writer: timeline::Stager,
    replay: timeline::State,
    ids: BTreeMap<&'static str, String>,
    /// Allocation revisions, numbered in order as the spec numbers them.
    revs: BTreeMap<String, i64>,
    young: BTreeSet<(String, i64)>,
    old: BTreeSet<(String, i64)>,
    signs: BTreeSet<i64>,
    /// DELETEs issued, with the freed allocation each one names.
    erasing: BTreeMap<(String, i64), cleanup::Freed>,
}

impl HeapDriver {
    fn new() -> Self {
        // Server ids sort complemented heights first (d, c, then a and b); pick
        // leaf tokens that keep a before b, as heap_server.qnt's ORDER assumes.
        let mut tokens = [b"a".to_vec(), b"b".to_vec()];
        if heap::node_id(0, 0, &tokens[0], 1) > heap::node_id(0, 0, &tokens[1], 1) {
            tokens.swap(0, 1);
        }
        let ids = NAMES
            .into_iter()
            .map(|name| {
                let token = match name {
                    "a" => tokens[0].clone(),
                    "b" => tokens[1].clone(),
                    other => other.as_bytes().to_vec(),
                };
                (name, heap::node_id(height(name), 0, &token, 1))
            })
            .collect::<BTreeMap<_, _>>();
        let order: Vec<_> = ["d", "c", "a", "b"].iter().map(|n| &ids[n]).collect();
        assert!(order.is_sorted(), "node ids must sort as d, c, a, b");
        Self {
            writer: timeline::State::default().into_stager(),
            replay: timeline::State::default(),
            ids,
            revs: BTreeMap::new(),
            young: BTreeSet::new(),
            old: BTreeSet::new(),
            signs: BTreeSet::new(),
            erasing: BTreeMap::new(),
        }
    }

    fn id(&self, name: &str) -> String {
        self.ids[name].clone()
    }
    fn name(&self, id: &str) -> Result<String> {
        self.ids
            .iter()
            .find(|(_, v)| v.as_str() == id)
            .map(|(k, _)| k.to_string())
            .ok_or_else(|| anyhow::anyhow!("unknown node id {id}"))
    }
    fn db(&self) -> Option<&State> {
        self.replay.database.as_deref()
    }
    fn row(&self, name: &str) -> Result<crate::reservation::HeapNode> {
        self.db()
            .and_then(|db| db.heap_node(&self.ids[name]).transpose())
            .ok_or_else(|| anyhow::anyhow!("no row for {name}"))?
    }
    fn rev(&self, revision: &str) -> Result<i64> {
        self.revs
            .get(revision)
            .copied()
            .ok_or_else(|| anyhow::anyhow!("unnumbered revision {revision}"))
    }
    fn next_viewpoint(&self) -> Result<Viewpoint> {
        Ok(
            match self.db().map(|db| db.latest(FLOW)).transpose()?.flatten() {
                Some(v) => v.next(),
                None => Viewpoint::first(),
            },
        )
    }
    /// A HEAD of `name`'s current allocation, young generation first.
    fn head(&self, name: &str, revision: &str) -> Result<Option<String>> {
        let key = (name.to_string(), self.rev(revision)?);
        Ok((self.young.contains(&key) || self.old.contains(&key))
            .then(|| format!("\"{name}-{}\"", key.1)))
    }
    fn apply(&mut self, prepared: Option<timeline::Prepared>) -> Result<()> {
        if let Some(prepared) = prepared {
            self.replay
                .apply_entry(prepared.milestone().clone(), prepared.bytes())?;
        }
        Ok(())
    }
    fn tasks(&self, table: &str) -> Result<BTreeSet<i64>> {
        let Some(db) = self.db() else {
            return Ok(BTreeSet::new());
        };
        let tasks = Scan::of(table, "flow viewpoint")?.with(texts([FLOW]));
        let tasks = db.rows().first(&tasks, usize::MAX)?;
        let viewpoint = |task: &Record| Viewpoint::from_lexidecimal(task.text("viewpoint")?);
        let viewpoints = tasks.iter().map(viewpoint);
        viewpoints.map(|at| Ok(at?.decimal().parse()?)).collect()
    }

    fn reserve(&mut self, n: &str) -> Result {
        let node = heap::Node {
            context: Default::default(),
            id: self.id(n),
            length: 1,
            edges: children(n).iter().map(|c| self.id(c)).collect(),
        };
        let stage = heap::tests::stage(FLOW, self.next_viewpoint()?);
        let mut request = heap::tests::held(stage, vec![node]);
        self.writer.inspect_heap(&mut request)?;
        let mut proofs = std::mem::take(&mut request.proofs);
        for (id, proof) in proofs.iter_mut() {
            if let Ok(child) = proof
                && child.etag.is_empty()
                && let Some(etag) = self.head(&self.name(id)?, &child.revision)?
            {
                child.etag = etag;
            }
        }
        request.proofs = proofs;
        let (prepared, outcome) = self.writer.prepare_heap(&request)?;
        ensure!(
            outcome.errors.is_empty(),
            "server refused reserve({n}): {:?}",
            outcome.errors
        );
        self.apply(prepared)?;
        let revision = outcome.results[&0].revision.clone();
        if !self.revs.contains_key(&revision) {
            let next = self.revs.len() as i64 + 1;
            self.revs.insert(revision, next);
        }
        Ok(())
    }

    fn commit(&mut self, roots: BTreeSet<String>) -> Result {
        let mut verified = BTreeMap::new();
        for root in &roots {
            let row = self.row(root)?;
            let etag = if row.etag.is_empty() {
                self.head(root, &row.revision)?
                    .ok_or_else(|| anyhow::anyhow!("root {root} is not stored"))?
            } else {
                row.etag.clone()
            };
            verified.insert(
                self.id(root),
                heap::Child {
                    revision: row.revision,
                    length: row.length,
                    etag,
                },
            );
        }
        let marker = event::Marker {
            leases: None,
            covers: "0".into(),
            context: Default::default(),
            edges: roots.iter().map(|r| self.id(r)).collect(),
            verified,
            viewpoint: self.next_viewpoint()?.decimal(),
            sha384: event::digest(&[]),
            blob: vec![],
        };
        let prepared = self.writer.prepare(vec![event::FlowCommand {
            markers: BTreeMap::from([(FLOW.into(), marker)]),
        }])?;
        self.apply(Some(prepared))
    }

    fn cleanup(&mut self, command: cleanup::Command) -> Result {
        let prepared = self.writer.prepare_cleanup(command)?;
        self.apply(prepared)
    }
    fn cleanup_command() -> Result<cleanup::Command> {
        Ok(cleanup::Command {
            tasks: vec![],
            erased: vec![],
            detaching: vec![],
            freed_at: cleanup::now()?,
            edge_limit: 1,
        })
    }
    fn freed(&self, name: &str) -> Result<cleanup::Freed> {
        let row = self.row(name)?;
        Ok(cleanup::Freed {
            id: self.id(name),
            revision: row.revision,
            freed: row.freed,
            promoted: !row.promoted.is_empty(),
        })
    }
    fn sweep(&mut self, vp: i64) -> Result {
        let mut command = Self::cleanup_command()?;
        let task = cleanup::Task {
            flow: FLOW.into(),
            viewpoint: Viewpoint::parse(&vp.to_string())?,
        };
        command.tasks.push(task);
        self.cleanup(command)
    }
    fn release(&mut self, p: &str) -> Result {
        let mut command = Self::cleanup_command()?;
        command.detaching.push(self.freed(p)?);
        self.cleanup(command)
    }
    fn issue_erase(&mut self, n: &str) -> Result {
        let freed = self.freed(n)?;
        let rev = self.rev(&freed.revision)?;
        self.erasing.insert((n.into(), rev), freed);
        Ok(())
    }
    fn refuse_erase(&mut self, n: &str) -> Result {
        let mut command = Self::cleanup_command()?;
        command.erased.push(self.freed(n)?);
        let prepared = self.writer.prepare_cleanup(command)?;
        ensure!(prepared.is_none(), "{n} is gone while it retains others");
        Ok(())
    }
    /// Erase `c`, and then have it in use and freed again.
    fn reuse(&mut self) -> Result {
        *self = Self::new();
        for (leaf, rev) in [("a", 1), ("b", 2)] {
            self.reserve(leaf)?;
            self.young.insert((leaf.into(), rev));
        }
        for vp in [1, 2] {
            self.reserve("c")?;
            self.commit(BTreeSet::new())?;
            for _ in NAMES {
                self.sweep(vp)?;
            }
            if vp == 1 {
                self.reserve("a")?;
                self.reserve("b")?;
                self.release("c")?;
                self.release("c")?;
                self.issue_erase("c")?;
                self.ack_erase("c".into(), 3)?;
            }
        }
        Ok(())
    }
    /// Commit `c`, and sweep what was staged for that.
    fn commit_parent(&mut self) -> Result {
        *self = Self::new();
        for (name, rev) in [("a", 1), ("b", 2), ("c", 3)] {
            self.reserve(name)?;
            self.young.insert((name.into(), rev));
        }
        self.commit(BTreeSet::from(["c".into()]))?;
        for _ in 0..3 {
            self.sweep(1)?;
        }
        Ok(())
    }
    fn ack_erase(&mut self, n: String, rev: i64) -> Result {
        let freed = self.erasing[&(n, rev)].clone();
        let mut command = Self::cleanup_command()?;
        command.erased.push(freed);
        self.cleanup(command)
    }

    fn compaction(&mut self, step: compaction::Step) -> Result {
        let prepared = self.writer.prepare_compaction(&compaction::Command {
            flow: FLOW.into(),
            step,
            at: cleanup::now()?,
            edge_limit: 1,
        })?;
        ensure!(prepared.is_some(), "a step without effect");
        self.apply(prepared)
    }
    /// How far compaction has come, and the first marker that is left.
    fn compacted(&self) -> Result<(compaction::Progress, i64)> {
        let Some(db) = self.db() else {
            return Ok((Default::default(), 1));
        };
        let conn = &db.native.conn;
        let all = compaction::Erasure {
            viewpoint: Viewpoint::default(),
            until: self.next_viewpoint()?,
            span: compaction::Span {
                after: 0u8.into(),
                through: 0u8.into(),
            },
        };
        let left = crate::erasure::markers(&Rows::of(conn.clone()), FLOW, &all, 1)?;
        let kept = left.first().map_or(Ok(1), |kept| kept.decimal().parse())?;
        Ok((
            crate::rounds::progress(&Rows::of(conn.clone()), FLOW)?,
            kept,
        ))
    }
    fn compact(&mut self, vp: i64) -> Result {
        let viewpoint = Viewpoint::parse(&vp.to_string())?;
        self.compaction(compaction::Step::Ask {
            viewpoint: viewpoint.clone(),
            recheck: cleanup::now()?,
        })?;
        self.compaction(compaction::Step::Begin {
            viewpoint,
            floor: vec![],
            kept: vec![],
            recheck: cleanup::now()?,
        })?;
        self.finish()
    }
    /// Release what the first marker holds, a node at a time.
    fn forget(&mut self) -> Result {
        let (_, kept) = self.compacted()?;
        let through = Viewpoint::parse(&kept.to_string())?;
        let erasures = self.erasures()?.into_iter();
        let mut erasures = erasures.filter(|erasure| through < erasure.until);
        let erasure = erasures.next().context("nothing is to be erased")?;
        let erasure = erasure.viewpoint;
        self.compaction(compaction::Step::Markers { erasure, through })?;
        self.finish()
    }
    fn erasures(&self) -> Result<Vec<compaction::Erasure>> {
        let db = self.db().context("no database")?;
        crate::erasure::erasures(&Rows::of(db.native.conn.clone()), FLOW)
    }
    /// End what has nothing left to erase.
    fn finish(&mut self) -> Result {
        for erasure in self.erasures()? {
            let conn = &self.db().context("no database")?.native.conn;
            if crate::erasure::markers(&Rows::of(conn.clone()), FLOW, &erasure, 1)?.is_empty() {
                let (erasure, recheck) = (erasure.viewpoint, cleanup::now()?);
                self.compaction(compaction::Step::Done { erasure, recheck })?;
            }
        }
        Ok(())
    }

    fn promotion(&mut self, command: promotion::Command) -> Result {
        let prepared = self.writer.prepare_promotion(command)?;
        self.apply(prepared)
    }
    fn promotion_node(&self, name: &str) -> Result<promotion::Node> {
        let row = self.row(name)?;
        Ok(promotion::Node {
            id: self.id(name),
            revision: row.revision,
            etag: row.etag,
            length: row.length,
        })
    }
    fn promotion_command() -> Result<promotion::Command> {
        Ok(promotion::Command {
            at: cleanup::now()?,
            ..Default::default()
        })
    }
    fn mark(&self, vp: i64, n: &str) -> Result<promotion::Command> {
        let mut command = Self::promotion_command()?;
        command.tasks.push(self.marking_task(vp)?);
        command.marked.push(self.promotion_node(n)?);
        Ok(command)
    }
    fn record_promoted(&self, n: &str) -> Result<promotion::Command> {
        let mut command = Self::promotion_command()?;
        command.promoted.push(self.promotion_node(n)?);
        Ok(command)
    }
    fn complete(&self, vp: i64) -> Result<promotion::Command> {
        let task = self.marking_task(vp)?;
        let mut command = Self::promotion_command()?;
        command
            .signed
            .push(promotion::ConfirmedSign::simulated(task));
        Ok(command)
    }
    /// Ask for a step of promotion before what it waits for.
    fn refuse(&mut self, command: promotion::Command) -> Result {
        let prepared = self.writer.prepare_promotion(command.clone())?;
        ensure!(prepared.is_none(), "{command:?} came too early");
        Ok(())
    }
    /// The marking task queued for the commit at `vp`.
    fn marking_task(&self, vp: i64) -> Result<promotion::Task> {
        let db = self.db().ok_or_else(|| anyhow::anyhow!("no database"))?;
        let viewpoint = Viewpoint::parse(&vp.to_string())?;
        let key = texts([FLOW, &viewpoint.lexidecimal()]);
        let task = db.rows().get("marking_tasks", &key)?;
        let task = task.ok_or_else(|| anyhow::anyhow!("no marking task at {vp}"))?;
        Ok(promotion::Task {
            flow: FLOW.into(),
            revision: db
                .flow_revision(FLOW)?
                .ok_or_else(|| anyhow::anyhow!("Flow has no revision"))?,
            viewpoint,
            upstream: crate::lexidecimal::decode(task.text("upstream")?)?
                .to_biguint()
                .ok_or_else(|| anyhow::anyhow!("negative upstream"))?,
        })
    }
    /// The young or old key of `name`'s current allocation.
    fn key(&self, name: &str) -> Result<(String, i64)> {
        Ok((name.into(), self.rev(&self.row(name)?.revision)?))
    }
}

impl Driver for HeapDriver {
    type State = HeapState;

    fn step(&mut self, step: &Step) -> Result {
        switch!(step {
            init => *self = Self::new(),
            start_reused => self.reuse()?,
            start_committed => self.commit_parent()?,
            reserve(n: String) => self.reserve(&n)?,
            upload(n: String, rev: i64) => {
                self.young.insert((n, rev));
            },
            commit(roots: BTreeSet<String>) => self.commit(roots)?,
            serverSweep(vp: i64) => self.sweep(vp)?,
            serverRelease(p: String) => self.release(&p)?,
            issueErase(n: String) => self.issue_erase(&n)?,
            refuseErase(n: String) => self.refuse_erase(&n)?,
            landErase(n: String, rev: i64) => {
                self.young.remove(&(n, rev));
            },
            ackErase(n: String, rev: i64) => self.ack_erase(n, rev)?,
            markNode(vp: i64, n: String) => self.promotion(self.mark(vp, &n)?)?,
            refuseMark(vp: i64, n: String) => self.refuse(self.mark(vp, &n)?)?,
            copyToOld(n: String) => {
                let key = self.key(&n)?;
                self.old.insert(key);
            },
            deleteYoung(n: String) => {
                let key = self.key(&n)?;
                self.young.remove(&key);
            },
            recordPromoted(n: String) => self.promotion(self.record_promoted(&n)?)?,
            refusePromoted(n: String) => self.refuse(self.record_promoted(&n)?)?,
            publishSign(vp: i64) => {
                self.signs.insert(vp);
            },
            completeTask(vp: i64) => self.promotion(self.complete(vp)?)?,
            refuseComplete(vp: i64) => self.refuse(self.complete(vp)?)?,
            landOldErase(n: String, rev: i64) => {
                // Only what the server knows to be there is deleted.
                let freed = &self.erasing[&(n.clone(), rev)];
                ensure!(freed.promoted, "no DELETE of an old object");
                self.old.remove(&(n, rev));
            },
            serverCompact(vp: i64) => self.compact(vp)?,
            unsign(vp: i64) => {
                self.signs.remove(&vp);
            },
            serverForget => self.forget()?,
        })
    }
}

impl SpecState<HeapDriver> for HeapState {
    fn from_driver(driver: &HeapDriver) -> Result<Self> {
        let mut rows = BTreeMap::new();
        let mut edges = BTreeSet::new();
        if let Some(db) = driver.db() {
            for name in NAMES {
                if let Some(row) = db.heap_node(&driver.ids[name])? {
                    rows.insert(
                        name.to_string(),
                        Row {
                            rev: driver.rev(&row.revision)?,
                            verified: !row.etag.is_empty(),
                            freed: !row.freed.is_empty(),
                            marked: !row.marked.is_empty(),
                            promoted: !row.promoted.is_empty(),
                        },
                    );
                }
            }
            let mut retainers: Vec<(String, String)> = NAMES
                .iter()
                .map(|n| (driver.id(n), n.to_string()))
                .collect();
            for vp in 1..=3u8 {
                let viewpoint = Viewpoint::parse(&vp.to_string())?;
                retainers.push((heap::retainer(FLOW, &viewpoint), format!("_a_{vp}")));
                retainers.push((heap::marker_retainer(FLOW, &viewpoint), format!("_m_{vp}")));
            }
            for (retainer, label) in retainers {
                for child in db.heap_children(&retainer)? {
                    edges.insert((driver.name(&child)?, label.clone()));
                }
            }
            let next = driver.next_viewpoint()?;
            let staged = !db.heap_children(&heap::retainer(FLOW, &next))?.is_empty();
            let area = db.staging_area(FLOW)?.map(|area| area.viewpoint);
            ensure!(
                area == staged.then(|| next.decimal()),
                "the staging area is for {area:?}, not {next:?}"
            );
            let total = db.heap_counts()?["userspace_edges"];
            ensure!(
                total == edges.len() as u64,
                "{total} edges, {} with known retainers",
                edges.len()
            );
        }
        let viewpoint = driver.next_viewpoint()?.decimal().parse()?;
        Ok(Self {
            rows,
            edges,
            young: driver.young.clone(),
            old: driver.old.clone(),
            viewpoint,
            sweeping: driver.tasks("sweeping_tasks")?,
            marking: driver.tasks("marking_tasks")?,
            signs: driver.signs.clone(),
            oldest: driver.compacted()?.0.viewpoint.decimal().parse()?,
            kept: driver.compacted()?.1,
        })
    }
}

#[test]
fn heap_traces() {
    crate::mbt::replay(HeapDriver::new(), "heap_traces", (SPEC, None), (40, 60));
}
#[test]
fn reused_heap_traces() {
    let start = Some("start_reused");
    crate::mbt::replay(
        HeapDriver::new(),
        "reused_heap_traces",
        (SPEC, start),
        (20, 30),
    );
}
#[test]
fn committed_heap_traces() {
    let start = Some("start_committed");
    crate::mbt::replay(
        HeapDriver::new(),
        "committed_heap_traces",
        (SPEC, start),
        (20, 30),
    );
}
const SPEC: &str = "heap_server";
