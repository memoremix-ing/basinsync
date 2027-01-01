use crate::{
    heap,
    lexidecimal::Viewpoint,
    rows::Changes,
    store::{Draft, Read, Record, Scan, texts},
};
use anyhow::{Result, ensure};
use tracing::Instrument;

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Task {
    pub flow: String,
    pub viewpoint: String,
}
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Freed {
    pub id: String,
    pub revision: String,
    pub freed: String,
    /// Whether it has an object of the old generation.
    pub promoted: bool,
}
#[derive(Clone, Debug)]
pub struct Command {
    pub tasks: Vec<Task>,
    pub erased: Vec<Freed>,
    pub detaching: Vec<Freed>,
    pub freed_at: String,
    pub edge_limit: usize,
}
impl Command {
    pub fn validate(&self) -> Result<()> {
        ensure!(
            (1..=4096).contains(&self.edge_limit),
            "invalid cleanup edge limit"
        );
        ensure!(
            [
                !self.tasks.is_empty(),
                !self.erased.is_empty(),
                !self.detaching.is_empty()
            ]
            .into_iter()
            .filter(|phase| *phase)
            .count()
                == 1,
            "expected one cleanup phase"
        );
        ensure!(
            self.tasks.len() <= 4096 && self.erased.len() <= 4096 && self.detaching.len() <= 4096,
            "cleanup batch too large"
        );
        time::OffsetDateTime::parse(
            &self.freed_at,
            &time::format_description::well_known::Rfc3339,
        )?;
        let mut ids = std::collections::BTreeSet::new();
        for task in &self.tasks {
            crate::event::valid_flow(&task.flow)?;
            crate::lexidecimal::Viewpoint::parse(&task.viewpoint)?;
            ensure!(
                ids.insert((&task.flow, &task.viewpoint)),
                "duplicate sweeping task"
            );
        }
        let mut ids = std::collections::BTreeSet::new();
        for node in self.erased.iter().chain(&self.detaching) {
            crate::heap::node_length(&node.id)?;
            crate::heap::valid_revision(&node.revision)?;
            time::OffsetDateTime::parse(
                &node.freed,
                &time::format_description::well_known::Rfc3339,
            )?;
            ensure!(ids.insert(&node.id), "duplicate erased node");
        }
        Ok(())
    }
}
#[derive(Debug, Default, PartialEq, Eq)]
pub struct Work {
    pub tasks: Vec<Task>,
    pub freed: Vec<Freed>,
    pub detaching: Vec<Freed>,
}
/// Up to this many tasks, those due first first, and up to this many nodes of either kind, those freed first first.
pub fn scan(snapshot: &crate::timeline::Snapshot, tasks: usize, nodes: usize) -> Result<Work> {
    look(
        &crate::turso::Rows::of(snapshot.view.connect()?),
        tasks,
        nodes,
    )
}

/// Nodes and the edges that retain them: those of clients, or the Basin's own.
pub(crate) struct Heap {
    nodes: &'static str,
    edges: &'static str,
}
pub(crate) const USERSPACE: Heap = Heap {
    nodes: "userspace_nodes",
    edges: "userspace_edges",
};
pub(crate) const KERNELSPACE: Heap = Heap {
    nodes: "kernelspace_nodes",
    edges: "kernelspace_edges",
};
impl Heap {
    /// Whether anything retains a node.
    fn retains(&self, rows: &impl Read, node: &str) -> Result<bool> {
        let edges = Scan::of(self.edges, "node retainer")?.with(texts([node]));
        Ok(!rows.first(&edges, 1)?.is_empty())
    }
    /// The first edges from a retainer.
    pub(crate) fn held(
        &self,
        rows: &impl Read,
        retainer: &str,
        limit: usize,
    ) -> Result<Vec<Record>> {
        let edges = Scan::of(self.edges, "retainer node")?.with(texts([retainer]));
        rows.first(&edges, limit)
    }
    /// Whether a node has no edge, to it or from it.
    fn is_idle(&self, rows: &impl Read, node: &str) -> Result<bool> {
        Ok(!self.retains(rows, node)? && self.held(rows, node, 1)?.is_empty())
    }
    /// Whether this field is set of every node that a retainer has an edge to. So what is set of a node only
    /// once it is ready is set of all that lie below it.
    pub(crate) fn is_ready(&self, rows: &impl Read, retainer: &str, field: &str) -> Result<bool> {
        for edge in self.held(rows, retainer, usize::MAX)? {
            let node = rows.get(self.nodes, &texts([edge.text("node")?]))?;
            let Some(node) = node else { return Ok(false) };
            if node.text(field)?.is_empty() {
                return Ok(false);
            }
        }
        Ok(true)
    }
    /// Nodes with no edge, after one in order.
    pub(crate) fn idle(&self, rows: &impl Read, after: &str, limit: usize) -> Result<Vec<Record>> {
        let (mut found, mut after) = (vec![], after.to_owned());
        loop {
            let nodes = Scan::of(self.nodes, "id")?.after(texts([&after]));
            let page = rows.first(&nodes, limit)?;
            let Some(last) = page.last() else {
                return Ok(found);
            };
            after = last.text("id")?.to_owned();
            for node in page {
                if self.is_idle(rows, node.text("id")?)? {
                    found.push(node);
                    if found.len() == limit {
                        return Ok(found);
                    }
                }
            }
        }
    }
    /// Forget those of these nodes that have no edge.
    pub(crate) fn forget(&self, draft: &mut Draft<impl Read>, nodes: &[String]) -> Result<()> {
        for id in nodes {
            if let Some(node) = draft.get(self.nodes, &texts([id]))?
                && self.is_idle(draft, id)?
            {
                draft.delete(&node)?;
            }
        }
        Ok(())
    }
}
/// Delete an edge, and free its node if nothing else retains it.
fn release(draft: &mut Draft<impl Read>, edge: &Record, at: &str) -> Result<()> {
    draft.delete(edge)?;
    let id = edge.text("node")?;
    if USERSPACE.retains(draft, id)? {
        return Ok(());
    }
    if let Some(mut node) = draft.get(USERSPACE.nodes, &texts([id]))?
        && node.text("freed")?.is_empty()
    {
        node.set("freed", at)?;
        draft.put(node)?;
    }
    Ok(())
}
/// Release edges, each a node and its retainer.
pub(crate) fn release_all(
    draft: &mut Draft<impl Read>,
    edges: &[(String, String)],
    at: &str,
) -> Result<()> {
    for (node, retainer) in edges {
        if let Some(edge) = draft.get(USERSPACE.edges, &texts([node, retainer]))? {
            release(draft, &edge, at)?;
        }
    }
    Ok(())
}
/// Release the first edges from a retainer, as many as `budget` has left. Whether that was all.
pub(crate) fn release_from(
    draft: &mut Draft<impl Read>,
    retainer: &str,
    budget: &mut usize,
    at: &str,
) -> Result<bool> {
    let edges = USERSPACE.held(draft, retainer, *budget + 1)?;
    for edge in edges.iter().take(*budget) {
        release(draft, edge, at)?;
    }
    let all = edges.len() <= *budget;
    *budget -= edges.len().min(*budget);
    Ok(all)
}
/// A node that was freed, if it still is that allocation.
fn still(rows: &impl Read, freed: &Freed) -> Result<Option<Record>> {
    let node = rows.get(USERSPACE.nodes, &texts([&freed.id]))?;
    let Some(node) = node else { return Ok(None) };
    let same = node.text("revision")? == freed.revision && node.text("freed")? == freed.freed;
    Ok((same && !freed.freed.is_empty()).then_some(node))
}
/// What a cleanup changes, if anything. Another may have come first.
pub(crate) fn decide(rows: &impl Read, command: &Command) -> Result<Option<Changes>> {
    command.validate()?;
    let at = command.freed_at.as_str();
    let mut draft = Draft::over(rows);
    let mut budget = command.edge_limit;
    for task in &command.tasks {
        if budget == 0 {
            break;
        }
        let key = texts([&task.flow, &task.viewpoint]);
        let Some(mut queued) = draft.get("sweeping_tasks", &key)? else {
            continue;
        };
        let stage = heap::retainer(&task.flow, &Viewpoint::parse(&task.viewpoint)?);
        if release_from(&mut draft, &stage, &mut budget, at)? {
            draft.delete(&queued)?;
        } else {
            queued.set("prioritized", at)?;
            draft.put(queued)?;
        }
    }
    for parent in &command.detaching {
        if budget == 0 {
            break;
        }
        if still(&draft, parent)?.is_some() {
            release_from(&mut draft, &parent.id, &mut budget, at)?;
        }
    }
    for freed in &command.erased {
        if let Some(node) = still(&draft, freed)?
            && USERSPACE.is_idle(&draft, &freed.id)?
        {
            draft.delete(&node)?;
        }
    }
    let changes = draft.finish();
    Ok((!changes.rows.is_empty()).then_some(changes))
}
fn look(rows: &impl Read, tasks: usize, nodes: usize) -> Result<Work> {
    ensure!(
        (1..=4096).contains(&tasks) && (1..=4096).contains(&nodes),
        "invalid cleanup batch limits"
    );
    let mut work = Work::default();
    let queue = Scan::of("sweeping_tasks", "prioritized flow viewpoint")?;
    for task in rows.first(&queue, tasks)? {
        work.tasks.push(Task {
            flow: task.text("flow")?.into(),
            viewpoint: task.text("viewpoint")?.into(),
        });
    }
    let mut after = texts([""]);
    while work.freed.len() < nodes || work.detaching.len() < nodes {
        let queue = Scan::of(USERSPACE.nodes, "freed id")?.after(after);
        let page = rows.first(&queue, PAGE)?;
        let Some(last) = page.last() else { break };
        after = texts([last.text("freed")?, last.text("id")?]);
        for node in page {
            let id = node.text("id")?;
            if USERSPACE.retains(rows, id)? {
                continue;
            }
            let alone = USERSPACE.held(rows, id, 1)?.is_empty();
            let found = if alone {
                &mut work.freed
            } else {
                &mut work.detaching
            };
            if found.len() < nodes {
                found.push(Freed {
                    id: id.into(),
                    revision: node.text("revision")?.into(),
                    freed: node.text("freed")?.into(),
                    promoted: !node.text("promoted")?.is_empty(),
                });
            }
        }
    }
    Ok(work)
}
/// Rows to read at once of a queue.
pub(crate) const PAGE: usize = if cfg!(test) { 2 } else { 256 };

pub fn now() -> Result<String> {
    Ok(time::OffsetDateTime::now_utc().format(&time::format_description::well_known::Rfc3339)?)
}
pub async fn erase(bucket: &s3::Bucket, nodes: Vec<Freed>, concurrency: usize) -> Vec<Freed> {
    let mut pending = nodes.into_iter();
    let mut running = tokio::task::JoinSet::new();
    let mut erased = Vec::new();
    loop {
        while running.len() < concurrency.max(1) {
            let Some(node) = pending.next() else {
                break;
            };
            let bucket = bucket.clone();
            running.spawn(
                async move {
                    let mut generations = vec![crate::heap::YOUNG];
                    if node.promoted {
                        generations.push(crate::heap::OLD);
                    }
                    for generation in generations {
                        let key = crate::heap::key(generation, &node.id, &node.revision);
                        let deleted = crate::object_read::delete(&bucket, &key);
                        let deleted =
                            crate::observability::measured("delete", "userspace", deleted);
                        if let Err(error) = deleted.await {
                            tracing::warn!(%error, "heap deletion deferred");
                            return None;
                        }
                    }
                    Some(node)
                }
                .in_current_span(),
            );
        }
        let Some(result) = running.join_next().await else {
            break;
        };
        if let Ok(Some(node)) = result {
            erased.push(node);
        }
    }
    erased
}
