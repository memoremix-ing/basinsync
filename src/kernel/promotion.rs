//! Bounded promotion of the shallow Basin backup graphs.
use super::*;
use crate::object_read::Retrying;
use crate::{
    cleanup::KERNELSPACE,
    store::{Draft, Read, Record, Scan, texts},
};
use std::{collections::BTreeSet, sync::Arc};
use tracing::Instrument;

#[derive(Clone, Debug)]
pub struct Task {
    commit: Commit,
    blob: Vec<u8>,
    upstream: BigUint,
    index: roots::Index,
}
#[derive(Clone, Debug)]
pub struct Proof {
    node: Node,
    etag: String,
}
#[derive(Clone)]
pub struct ConfirmedSign {
    task: Task,
}
#[derive(Clone)]
pub enum Change {
    Mark {
        task: Task,
        nodes: Vec<Proof>,
        at: String,
    },
    Promoted {
        task: Task,
        nodes: Vec<Proof>,
        at: String,
    },
    Signed(ConfirmedSign),
}
#[derive(Clone, Copy)]
pub struct Limits {
    pub tasks: usize,
    pub nodes: usize,
    pub concurrency: usize,
}
struct Candidate {
    proof: Proof,
    marked: bool,
    promoted: bool,
}
struct Work {
    task: Task,
    nodes: Vec<Candidate>,
}
fn pending(view: &Arc<turso::cow::View>, limits: Limits) -> Result<Vec<roots::Index>> {
    ensure!(
        (1..=4096).contains(&limits.tasks)
            && (1..=4096).contains(&limits.nodes)
            && (1..=4096).contains(&limits.concurrency),
        "invalid KernelSpace promotion limits"
    );
    waiting(&turso::Rows::of(view.connect()?), limits.tasks)
}
/// The roots whose tasks wait, those due first first.
fn waiting(rows: &impl Read, limit: usize) -> Result<Vec<roots::Index>> {
    let queue = Scan::of("kernel_marking_tasks", "prioritized flow viewpoint")?;
    let mut found = vec![];
    for task in rows.first(&queue, limit)? {
        let root = rows.get("kernel_commits", &texts([task.text("viewpoint")?]))?;
        let root = roots::Index::of(&root.context("a marking task of no root")?)?;
        ensure!(
            crate::promotion::upstream_key(&root.upstream) == task.text("upstream")?,
            "a marking task of another root"
        );
        found.push(root);
    }
    Ok(found)
}
fn inspect(view: &Arc<turso::cow::View>, task: Task) -> Result<Work> {
    let rows = turso::Rows::of(view.connect()?);
    queued(&rows, &task)?;
    let candidate = |node: &Node| {
        let found = named(&rows, &task, node)?;
        Ok(Candidate {
            proof: Proof {
                node: node.clone(),
                etag: found.text("etag")?.into(),
            },
            marked: !found.text("marked")?.is_empty(),
            promoted: !found.text("promoted")?.is_empty(),
        })
    };
    let nodes = task.commit.graph.databases.values().map(candidate);
    let nodes = nodes.collect::<Result<_>>()?;
    Ok(Work { task, nodes })
}
/// The row of a task, which still has to wait, and be of the root that it was made from.
fn queued(rows: &impl Read, task: &Task) -> Result<Record> {
    let viewpoint = task.index.viewpoint.lexidecimal();
    let queued = rows.get("kernel_marking_tasks", &texts(["basin", &viewpoint]))?;
    let queued = queued.context("stale KernelSpace marking task")?;
    let root = rows.get("kernel_commits", &texts([&viewpoint]))?;
    let root = root.as_ref().map(roots::Index::of).transpose()?;
    ensure!(
        queued.text("upstream")? == crate::promotion::upstream_key(&task.upstream)
            && root.as_ref() == Some(&task.index),
        "stale KernelSpace marking task"
    );
    ensure!(
        task.index.graph(&task.blob)? == task.commit.graph,
        "kernel promotion graph changed"
    );
    Ok(queued)
}
/// The row of a node that a task's backup names and retains, which retains none itself.
fn named(rows: &impl Read, task: &Task, node: &Node) -> Result<Record> {
    let owner = retainer("m", &Viewpoint::parse(&task.commit.viewpoint)?);
    let found = rows.get("kernelspace_nodes", &texts([&node.id]))?;
    let found = found.context("missing retained kernel promotion node")?;
    ensure!(
        found.text("freed")?.is_empty()
            && (rows.get("kernelspace_edges", &texts([&node.id, &owner]))?).is_some()
            && KERNELSPACE.held(rows, &node.id, 1)?.is_empty(),
        "missing retained kernel promotion node"
    );
    ensure!(
        found.text("revision")? == node.revision
            && found.int("content_length")? == i64::try_from(node.length)?
            && found.text("sha384")? == node.sha384,
        "kernel promotion descriptor changed"
    );
    ensure!(
        !found.text("etag")?.is_empty(),
        "kernel node has no verified ETag"
    );
    Ok(found)
}
/// Make a change, or fail if anything that it was made from is no longer so.
pub(crate) fn decide(draft: &mut Draft<impl Read>, change: &Change) -> Result<()> {
    let task = match change {
        Change::Mark { task, .. } | Change::Promoted { task, .. } => task,
        Change::Signed(sign) => &sign.task,
    };
    let queued = queued(draft, task)?;
    let graph = &task.commit.graph.databases;
    match change {
        Change::Mark { nodes, at, .. } | Change::Promoted { nodes, at, .. } => {
            ensure!(
                !nodes.is_empty() && nodes.len() <= 4096,
                "invalid kernel promotion batch"
            );
            time::OffsetDateTime::parse(at, &time::format_description::well_known::Rfc3339)?;
            let promoted = matches!(change, Change::Promoted { .. });
            for proof in nodes {
                ensure!(
                    graph.values().any(|node| *node == proof.node),
                    "node outside kernel graph"
                );
                let mut node = named(draft, task, &proof.node)?;
                ensure!(
                    node.text("etag")? == proof.etag,
                    "kernel promotion ETag changed"
                );
                if promoted {
                    ensure!(
                        !node.text("marked")?.is_empty(),
                        "unmarked kernel promotion"
                    );
                }
                let field = if promoted { "promoted" } else { "marked" };
                if node.text(field)?.is_empty() {
                    node.set(field, at)?;
                    draft.put(node)?;
                }
            }
        }
        Change::Signed(_) => {
            for node in graph.values() {
                ensure!(
                    !named(draft, task, node)?.text("promoted")?.is_empty(),
                    "kernel graph not completely promoted"
                );
            }
            draft.delete(&queued)?;
        }
    }
    Ok(())
}
async fn old_exists(bucket: &Bucket, proof: &Proof) -> Result<bool> {
    // Presence is enough; restore verifies image lengths and checksums.
    let (_, status) = crate::object_read::if_present(bucket)?
        .head_retrying(proof.node.key(Old)?)
        .await?;
    match status {
        200 => Ok(true),
        404 | 412 => Ok(false),
        _ => anyhow::bail!("kernel destination HEAD returned HTTP {status}"),
    }
}
async fn promote_one(bucket: &Bucket, proof: &Proof) -> Result<()> {
    if !old_exists(bucket, proof).await? {
        let mut reader = s3::Bucket::clone(bucket);
        reader.add_header("if-match", &proof.etag);
        let (_, status) = reader.head_retrying(proof.node.key(Young)?).await?;
        ensure!(status == 200, "young KernelSpace object changed");
        let metadata = BTreeMap::from([("x-amz-meta-sha384".into(), proof.node.sha384.clone())]);
        if let Err(error) = crate::promotion::conditional_copy(
            bucket,
            &proof.node.key(Young)?,
            &proof.node.key(Old)?,
            &proof.etag,
            &metadata,
        )
        .await
        {
            tracing::debug!(%error,"kernel COPY completion uncertain");
        }
        ensure!(
            old_exists(bucket, proof).await?,
            "kernel promotion has no verified destination"
        );
    }
    let response = bucket.delete_object(proof.node.key(Young)?).await?;
    ensure!(
        matches!(response.status_code(), 200..=299 | 404),
        "young KernelSpace DELETE failed"
    );
    Ok(())
}
async fn confirm(bucket: &Bucket, task: Task) -> Result<ConfirmedSign> {
    let vp = Viewpoint::parse(&task.commit.viewpoint)?;
    let cp = task.commit.graph.checkpoint(vp.clone(), &task.blob)?;
    let reader = crate::object_read::if_present(bucket)?;
    let prefix = crate::epilogue::BASIN_PREFIX;
    let key = vp.key(prefix)?;
    let (head, status) = reader.head_retrying(&key).await?;
    if status == 200 && head.content_length == Some(0) {
        return Err(crate::sequence::invalid_entry(bucket, &key));
    }
    ensure!(
        status == 200 && head.content_length.is_some_and(|n| n >= 16),
        "kernel marker is not stored"
    );
    let headers = head
        .metadata
        .context("kernel marker metadata missing")?
        .into_iter()
        .map(|(k, v)| (format!("x-amz-meta-{k}"), v))
        .collect();
    cp.verify_headers(&headers)?;
    crate::epilogue::confirm_promotion_sign(
        bucket,
        &crate::epilogue::promotion_key(prefix, &vp)?,
        &task.upstream,
    )
    .await?;
    Ok(ConfirmedSign { task })
}
async fn work(
    bucket: &Bucket,
    targets: &tokio::sync::watch::Receiver<Option<timeline::Snapshot>>,
    limits: Limits,
    cache: &mut roots::Cache,
) -> Result<Vec<Work>> {
    let view = targets
        .borrow()
        .as_ref()
        .map(|s| s.kernel_view.clone())
        .context("missing kernel promotion snapshot")?;
    let pinned = view.clone();
    let indices = tokio::task::spawn_blocking(move || pending(&pinned, limits)).await??;
    let mut tasks = vec![];
    for index in indices {
        let (commit, blob) = cache.load(bucket, &index).await?;
        tasks.push(Task {
            commit,
            blob,
            upstream: index.upstream.clone(),
            index,
        });
    }
    tokio::task::spawn_blocking(move || {
        tasks.into_iter().map(|task| inspect(&view, task)).collect()
    })
    .await?
}
/// All object I/O stays outside preparation; each phase is acknowledged through the Timeline.
pub(crate) async fn cycle(
    bucket: &Bucket,
    targets: &tokio::sync::watch::Receiver<Option<timeline::Snapshot>>,
    queue: &tokio::sync::mpsc::Sender<Request>,
    limits: Limits,
    cache: &mut roots::Cache,
) -> Result<()> {
    let mut remaining = limits.nodes;
    let mut seen = BTreeSet::new();
    for row in work(bucket, targets, limits, cache).await? {
        let nodes = row
            .nodes
            .into_iter()
            .filter(|n| !n.marked && seen.insert(n.proof.node.id.clone()))
            .take(remaining)
            .map(|n| n.proof)
            .collect::<Vec<_>>();
        remaining -= nodes.len();
        if !nodes.is_empty() {
            crate::backup::internal(
                queue,
                Operation::Promote(Change::Mark {
                    task: row.task,
                    nodes,
                    at: crate::cleanup::now()?,
                }),
            )
            .await?;
        }
        if remaining == 0 {
            break;
        }
    }
    let view = targets
        .borrow()
        .as_ref()
        .map(|s| s.kernel_view.clone())
        .context("missing kernel promotion snapshot")?;
    let eligible = tokio::task::spawn_blocking(move || {
        let queue = Scan::of("kernelspace_nodes", "promoted marked")?.with(texts([""]));
        let rows = turso::Rows::of(view.connect()?);
        let nodes = rows.first(&queue.after(texts([""])), limits.nodes)?;
        let ids = nodes.iter().map(|node| Ok(node.text("id")?.to_owned()));
        ids.collect::<Result<BTreeSet<_>>>()
    })
    .await??;
    let mut remaining = limits.nodes;
    let mut seen = BTreeSet::new();
    for row in work(bucket, targets, limits, cache).await? {
        let pending = row
            .nodes
            .into_iter()
            .filter(|n| {
                n.marked
                    && !n.promoted
                    && eligible.contains(&n.proof.node.id)
                    && seen.insert(n.proof.node.id.clone())
            })
            .take(remaining)
            .map(|n| n.proof)
            .collect::<Vec<_>>();
        remaining -= pending.len();
        let mut pending = pending.into_iter();
        let mut running = tokio::task::JoinSet::new();
        let mut promoted = vec![];
        loop {
            while running.len() < limits.concurrency {
                let Some(proof) = pending.next() else { break };
                let bucket = bucket.clone();
                running.spawn(
                    async move {
                        match promote_one(&bucket, &proof).await {
                            Ok(()) => Some(proof),
                            Err(error) => {
                                tracing::warn!(%error,"KernelSpace promotion deferred");
                                None
                            }
                        }
                    }
                    .in_current_span(),
                );
            }
            let Some(result) = running.join_next().await else {
                break;
            };
            if let Some(proof) = result.context("kernel promotion task panicked")? {
                promoted.push(proof);
            }
        }
        // Failed attempts also consume the cycle's node budget.
        if !promoted.is_empty() {
            crate::backup::internal(
                queue,
                Operation::Promote(Change::Promoted {
                    task: row.task,
                    nodes: promoted,
                    at: crate::cleanup::now()?,
                }),
            )
            .await?;
        }
        if remaining == 0 {
            break;
        }
    }
    for row in work(bucket, targets, limits, cache).await? {
        if row.nodes.iter().all(|n| n.promoted) {
            match confirm(bucket, row.task).await {
                Ok(sign) => {
                    crate::backup::internal(queue, Operation::Promote(Change::Signed(sign)))
                        .await?;
                }
                Err(error) => tracing::warn!(%error,"KernelSpace PromotionSign deferred"),
            }
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::event;
    fn limits() -> Limits {
        Limits {
            tasks: 1,
            nodes: 1,
            concurrency: 1,
        }
    }
    fn scan(view: &Arc<turso::cow::View>, limits: Limits, task: &Task) -> Result<Vec<Work>> {
        pending(view, limits)?
            .into_iter()
            .map(|index| {
                ensure!(index == task.index, "unexpected root index");
                inspect(view, task.clone())
            })
            .collect()
    }
    fn initial() -> Result<(timeline::Stager, Vec<timeline::Prepared>, Task)> {
        let mut stager = timeline::State::default().into_stager();
        let first = stager.prepare(vec![event::FlowCommand {
            markers: BTreeMap::from([(
                "kernel-test".into(),
                event::Marker {
                    leases: None,
                    covers: "0".into(),
                    viewpoint: "1".into(),
                    context: Default::default(),
                    edges: Default::default(),
                    verified: Default::default(),
                    blob: vec![],
                    sha384: event::digest(&[]),
                },
            )]),
        }])?;
        let snapshot = first.snapshot();
        let graph = Graph::new(
            &snapshot.prefix,
            BTreeMap::from([
                (
                    turso::ID.into(),
                    Node::new(
                        snapshot.view.image()?.len() as u64,
                        event::digest(&snapshot.view.image()?),
                    ),
                ),
                (
                    ID.into(),
                    Node::new(
                        snapshot.kernel_view.image()?.len() as u64,
                        event::digest(&snapshot.kernel_view.image()?),
                    ),
                ),
            ]),
        )?;
        let (reserved, vp) = stager.prepare_kernel(Operation::Reserve(graph.clone()))?;
        let command = Commit::new(vp.decimal(), graph)?;
        let etags = command
            .graph
            .databases
            .values()
            .map(|n| (n.id.clone(), "verified".into()))
            .collect();
        let index = roots::Index::from_command(&command, &(stager.prefix().milestone() + 1u8))?;
        let task = Task {
            blob: command.blob.clone(),
            commit: command.clone(),
            upstream: index.upstream.clone(),
            index,
        };
        let (committed, _) = stager.prepare_kernel(Operation::Commit { command, etags })?;
        queued(
            &turso::Rows::of(committed.snapshot().kernel_view.connect()?),
            &task,
        )?;
        Ok((stager, vec![first, reserved, committed], task))
    }
    #[test]
    fn task_identity_is_bound_to_index_and_source_checksum() -> Result<()> {
        let (_, events, mut task) = initial()?;
        let state =
            turso::State::from_image(&events.last().unwrap().snapshot().kernel_view.image()?)?;
        let state = turso::writer::Writer::resume(state)?;
        let conn = state.connection();
        let rows = turso::Rows::of(conn.clone());
        queued(&rows, &task)?;
        task.blob.insert(0, 0);
        assert!(queued(&rows, &task).is_err());
        task.blob.remove(0);
        conn.execute("UPDATE kernel_commits SET covered='0zg2'")?;
        assert!(queued(&rows, &task).is_err());
        Ok(())
    }
    #[test]
    fn bounded_phases_recheck_proofs_and_replay_both_databases() -> Result<()> {
        let (mut stager, mut events, task) = initial()?;
        let initial_activity = events.last().unwrap().snapshot().activity;
        let signed = Change::Signed(ConfirmedSign { task: task.clone() });
        let prefix = stager.prefix();
        assert!(
            stager
                .prepare_kernel(Operation::Promote(signed.clone()))
                .is_err()
        );
        assert_eq!(stager.prefix(), prefix);
        let row = scan(
            &events.last().unwrap().snapshot().kernel_view,
            limits(),
            &task,
        )?
        .remove(0);
        let proofs: Vec<_> = row.nodes.into_iter().map(|n| n.proof).collect();
        let at = crate::cleanup::now()?;
        assert!(
            stager
                .prepare_kernel(Operation::Promote(Change::Promoted {
                    task: task.clone(),
                    nodes: vec![proofs[0].clone()],
                    at: at.clone()
                }))
                .is_err()
        );
        let mut stale = proofs[0].clone();
        stale.etag = "changed".into();
        assert!(
            stager
                .prepare_kernel(Operation::Promote(Change::Mark {
                    task: task.clone(),
                    nodes: vec![stale],
                    at: at.clone()
                }))
                .is_err()
        );
        for proof in &proofs {
            events.push(
                stager
                    .prepare_kernel(Operation::Promote(Change::Mark {
                        task: task.clone(),
                        nodes: vec![proof.clone()],
                        at: at.clone(),
                    }))?
                    .0,
            );
        }
        let marked = scan(
            &events.last().unwrap().snapshot().kernel_view,
            limits(),
            &task,
        )?
        .remove(0);
        assert!(marked.nodes.iter().all(|n| n.marked && !n.promoted));
        for (i, proof) in proofs.into_iter().enumerate() {
            events.push(
                stager
                    .prepare_kernel(Operation::Promote(Change::Promoted {
                        task: task.clone(),
                        nodes: vec![proof],
                        at: at.clone(),
                    }))?
                    .0,
            );
            if i == 0 {
                assert!(
                    stager
                        .prepare_kernel(Operation::Promote(signed.clone()))
                        .is_err()
                );
            }
        }
        events.push(stager.prepare_kernel(Operation::Promote(signed.clone()))?.0);
        let last = events.last().unwrap().snapshot();
        assert!(scan(&last.kernel_view, limits(), &task)?.is_empty());
        assert_eq!(
            last.activity, initial_activity,
            "promotion bookkeeping must not recursively trigger backups"
        );
        let prefix = stager.prefix();
        assert!(stager.prepare_kernel(Operation::Promote(signed)).is_err());
        assert_eq!(stager.prefix(), prefix);
        let mut replay = timeline::State::default();
        for (i, event) in events.iter().enumerate() {
            replay.apply_entry((i as u64 + 1).into(), event.bytes())?;
        }
        assert_eq!(replay.prefix(), stager.prefix());
        Ok(())
    }
}
