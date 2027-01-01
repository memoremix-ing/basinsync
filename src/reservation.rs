//! What a reservation of nodes changes: which it may have, and what then retains them.
use crate::{
    commits::{self, flow},
    erasure,
    heap::{
        Allocation, Child, Command, NodeError, Outcome, Position, Proofs, Refusal, Request,
        Reserved, Retainer, Stated, invalid_root, of_itself,
    },
    lexidecimal::Viewpoint,
    store::{Draft, Read, Record, Scan, texts},
};
use anyhow::{Context, Result, ensure};
use std::collections::{BTreeMap, BTreeSet};

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct HeapNode {
    pub context: BTreeMap<String, String>,
    pub revision: String,
    pub freed: String,
    pub length: u64,
    pub reserved: String,
    pub etag: String,
    pub promoted: String,
    pub marked: String,
}
impl HeapNode {
    fn of(node: &Record) -> Result<Self> {
        Ok(Self {
            context: serde_json::from_str(node.text("context")?)?,
            revision: node.text("revision")?.into(),
            freed: node.text("freed")?.into(),
            length: node.int("content_length")?.try_into()?,
            reserved: node.text("reserved")?.into(),
            etag: node.text("etag")?.into(),
            promoted: node.text("promoted")?.into(),
            marked: node.text("marked")?.into(),
        })
    }
    /// One that nobody had, as it is once reserved.
    pub(crate) fn new(
        context: &BTreeMap<String, String>,
        length: u64,
        revision: &str,
        at: &str,
    ) -> Self {
        Self {
            context: context.clone(),
            revision: revision.into(),
            freed: String::new(),
            length,
            reserved: at.into(),
            etag: String::new(),
            promoted: String::new(),
            marked: String::new(),
        }
    }
    fn record(&self, id: &str) -> Result<Record> {
        let mut node = Record::new("userspace_nodes", texts([id]))?;
        node.set("context", &serde_json::to_string(&self.context)?)?;
        node.set_int("content_length", self.length.try_into()?)?;
        for (field, text) in [
            ("revision", &self.revision),
            ("freed", &self.freed),
            ("reserved", &self.reserved),
            ("etag", &self.etag),
            ("promoted", &self.promoted),
            ("marked", &self.marked),
        ] {
            node.set(field, text)?;
        }
        Ok(node)
    }
    /// Whether the old generation has its object.
    pub fn is_promoted(&self) -> bool {
        date(&self.promoted).is_ok()
    }
    /// Whether it is still what was found of it, and its object is the one that was.
    fn is_still(&self, found: &Child) -> bool {
        self.freed.is_empty()
            && self.revision == found.revision
            && self.length == found.length
            && !found.etag.is_empty()
            && (self.etag.is_empty() || self.etag == found.etag)
    }
}

/// How long a repeated reservation may go unrecorded.
const QUIET: time::Duration = time::Duration::HOUR;

/// What is reserved for a Flow's next Viewpoint.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct StagingArea {
    pub viewpoint: String,
    pub opened: String,
    /// When its latest reservation was published.
    pub heartbeat: String,
}

fn date(text: &str) -> Result<time::OffsetDateTime> {
    let format = &time::format_description::well_known::Rfc3339;
    Ok(time::OffsetDateTime::parse(text, format)?)
}

pub(crate) fn node(rows: &impl Read, id: &str) -> Result<Option<HeapNode>> {
    let found = rows.get("userspace_nodes", &texts([id]))?;
    found.as_ref().map(HeapNode::of).transpose()
}
/// Whether a retainer retains a node.
pub(crate) fn retains(rows: &impl Read, node: &str, retainer: &str) -> Result<bool> {
    let edge = rows.get("userspace_edges", &texts([node, retainer]))?;
    Ok(edge.is_some())
}
/// What a retainer retains.
pub(crate) fn children(rows: &impl Read, retainer: &str) -> Result<BTreeSet<String>> {
    let edges = Scan::of("userspace_edges", "retainer node")?.with(texts([retainer]));
    let edges = rows.first(&edges, usize::MAX)?;
    let node = |edge: &Record| Ok(edge.text("node")?.to_owned());
    edges.iter().map(node).collect()
}
/// Have a retainer retain a node.
pub(crate) fn retain(draft: &mut Draft<impl Read>, node: &str, retainer: &str) -> Result<()> {
    ensure!(retainer < node, "an edge that points back");
    draft.put(Record::new("userspace_edges", texts([node, retainer]))?)
}
/// Have a node that is still what was found of it know its object, if it didn't yet.
pub(crate) fn verified(draft: &mut Draft<impl Read>, id: &str, found: &Child) -> Result<()> {
    let record = draft.get("userspace_nodes", &texts([id]))?;
    let mut record = record.with_context(|| format!("no node {id:?}"))?;
    ensure!(
        HeapNode::of(&record)?.is_still(found),
        "node {id:?} isn't what was verified"
    );
    record.set("etag", &found.etag)?;
    draft.put(record)
}

/// Find what a request relies on, so that the objects of those can be looked at.
pub(crate) fn inspect(rows: &impl Read, request: &mut Request) -> Result<()> {
    for rooted in request.nodes.iter().filter_map(|n| n.as_ref().ok()) {
        let parent = &rooted.node;
        if rooted.known {
            let itself = [parent.id.clone()].into();
            inspect_children(rows, &itself, &mut request.proofs)?;
        } else if node(rows, &parent.id)?.is_none() {
            inspect_children(rows, &parent.edges, &mut request.proofs)?;
        }
    }
    Ok(())
}
pub(crate) fn inspect_children(
    rows: &impl Read,
    edges: &BTreeSet<String>,
    proofs: &mut Proofs,
) -> Result<()> {
    for id in edges {
        if proofs.contains_key(id) {
            continue;
        }
        let proof = match node(rows, id)? {
            Some(row) if row.freed.is_empty() => Ok(Child {
                revision: row.revision,
                length: row.length,
                etag: row.etag,
            }),
            Some(_) => Err(NodeError {
                code: "child_freed",
                message: "child is awaiting reclamation",
            }),
            None => Err(NodeError {
                code: "child_unknown",
                message: "child has no reserved allocation",
            }),
        };
        proofs.insert(id.clone(), proof);
    }
    Ok(())
}
/// Whether a node has another allocation than the one that a client was given. One that
/// has none is for others to refuse.
fn check_stated(rows: &impl Read, stated: &Stated) -> Result<Option<NodeError>> {
    for (id, revision) in stated {
        if node(rows, id)?.is_some_and(|row| row.revision != *revision) {
            return Ok(Some(NodeError {
                code: "child_replaced",
                message: "child has another allocation than its edge's",
            }));
        }
    }
    Ok(None)
}
/// What is wrong with children, if anything is: each has to be what a client was given and what was found
/// of it, with its object.
pub(crate) fn check_children(
    rows: &impl Read,
    edges: &BTreeSet<String>,
    stated: &Stated,
    proofs: &Proofs,
) -> Result<Option<NodeError>> {
    if let Some(error) = check_stated(rows, stated)? {
        return Ok(Some(error));
    }
    for id in edges {
        let proof = match proofs.get(id) {
            Some(Ok(proof)) => proof,
            Some(Err(error)) => return Ok(Some(error.clone())),
            None => {
                return Ok(Some(NodeError {
                    code: "child_unverified",
                    message: "child object has not been verified",
                }));
            }
        };
        if !node(rows, id)?.is_some_and(|row| row.is_still(proof)) {
            return Ok(Some(NodeError {
                code: "child_changed",
                message: "child allocation changed during verification; retry",
            }));
        }
    }
    Ok(None)
}

/// What is staged for the Flow's next Viewpoint, if anything is.
pub(crate) fn staging_area(rows: &impl Read, flow: &str) -> Result<Option<StagingArea>> {
    let Some(area) = rows.get("staging_areas", &texts([flow]))? else {
        return Ok(None);
    };
    Ok(Some(StagingArea {
        viewpoint: area.text("viewpoint")?.into(),
        opened: area.text("opened")?.into(),
        heartbeat: area.text("heartbeat")?.into(),
    }))
}
/// Why a retainer may hold nothing new, if it may not.
fn refuse(rows: &impl Read, retainer: &Retainer) -> Result<Option<Refusal>> {
    Ok(match retainer {
        Retainer::Stage { flow, viewpoint } => {
            let latest = commits::latest(rows, flow)?;
            let next = latest.map_or_else(Viewpoint::first, |v| v.next());
            let mismatch = *viewpoint != next;
            mismatch.then_some(Refusal::Viewpoint {
                next: Position { viewpoint: next },
            })
        }
        Retainer::Lease { flow, strength } => match erasure::floor(rows, flow)? {
            None => Some(Refusal::Missing {}),
            Some(least) if *strength < least => Some(Refusal::Strength { strength: least }),
            Some(_) => None,
        },
    })
}
/// What is wrong with a node that is there already, if anything is.
fn collides(
    (row, edges): &(HeapNode, BTreeSet<String>),
    node: &crate::heap::Node,
) -> Option<NodeError> {
    let (code, message) = if !row.freed.is_empty() {
        (
            "node_freed",
            "node is awaiting cleanup; retry after reclamation",
        )
    } else if *edges != node.edges {
        ("edges_collision", "node already has different children")
    } else if row.context != node.context {
        ("context_collision", "node already has different context")
    } else {
        return None;
    };
    Some(NodeError { code, message })
}

/// Decide what of a request is accepted, and what the next event is to have of it, if anything.
pub(crate) fn plan(
    rows: &impl Read,
    request: &Request,
    at: &str,
) -> Result<(Option<Command>, Outcome)> {
    let mut outcome = Outcome::default();
    let mut planned = BTreeMap::<String, (HeapNode, BTreeSet<String>)>::new();
    let mut nodes = BTreeMap::<String, Allocation>::new();
    let mut found = BTreeMap::new();
    let mut stages = BTreeMap::new();
    for (index, retainer) in request.retainers.iter().enumerate() {
        if let Some(refusal) = refuse(rows, retainer)? {
            outcome.retainers.insert(index, refusal.into());
        }
    }
    // A repeat of a durable reservation changes nothing and publishes no event.
    let mut changed = false;
    for (index, rooted) in request.nodes.iter().enumerate() {
        let rooted = match rooted {
            Ok(rooted) => rooted,
            Err(error) => {
                outcome.errors.insert(index, error.clone());
                continue;
            }
        };
        let (roots, stated) = (&rooted.roots, &rooted.stated);
        if roots
            .iter()
            .any(|root| *root >= request.retainers.len() || outcome.retainers.contains_key(root))
        {
            outcome.errors.insert(index, invalid_root());
            continue;
        }
        // One that is only named is as it was reserved.
        let mut wanted = rooted.node.clone();
        let current = match planned.get(&wanted.id) {
            Some(current) => Some(current.clone()),
            None => match node(rows, &wanted.id)? {
                Some(row) => Some((row, children(rows, &wanted.id)?)),
                None => None,
            },
        };
        // What the next event has of the objects that were found.
        let mut verified = BTreeSet::new();
        let error = if rooted.known {
            let itself = [wanted.id.clone()].into();
            let error = check_children(rows, &itself, stated, &request.proofs)?;
            if let (None, Some((row, edges))) = (&error, &current) {
                (wanted.context, wanted.edges) = (row.context.clone(), edges.clone());
                if row.etag.is_empty() {
                    verified = itself;
                }
            }
            error.map(of_itself)
        } else if let Some(current) = &current {
            check_stated(rows, stated)?.or_else(|| collides(current, &wanted))
        } else {
            verified = wanted.edges.clone();
            check_children(rows, &wanted.edges, stated, &request.proofs)?
        };
        if let Some(error) = error {
            outcome.errors.insert(index, error);
            continue;
        }
        changed |= current.is_none() || !verified.is_empty();
        let mut retainers = BTreeSet::new();
        for retainer in roots.iter().map(|root| &request.retainers[*root]) {
            let key = retainer.key();
            changed |= !retains(rows, &wanted.id, &key)?;
            retainers.insert(key);
            if let Retainer::Stage { flow, viewpoint } = retainer {
                stages.insert(flow.clone(), viewpoint.clone());
            }
        }
        let current = match current {
            Some((row, _)) => row,
            None => {
                let revision = uuid::Uuid::new_v4().to_string();
                HeapNode::new(&wanted.context, wanted.length, &revision, at)
            }
        };
        outcome.results.insert(
            index,
            Reserved {
                context: wanted.context.clone(),
                id: wanted.id.clone(),
                revision: current.revision.clone(),
                length: wanted.length,
                write: current.etag.is_empty(),
                preview: !current.is_promoted(),
            },
        );
        let allocation = nodes
            .entry(wanted.id.clone())
            .or_insert_with(|| Allocation {
                context: current.context.clone(),
                id: wanted.id.clone(),
                length: wanted.length,
                retainers: Default::default(),
                revision: current.revision.clone(),
                edges: wanted.edges.clone(),
            });
        allocation.retainers.extend(retainers);
        planned.insert(wanted.id.clone(), (current, wanted.edges));
        for id in verified {
            let proof = request.proofs.get(&id).context("an unverified child")?;
            let proof = proof.clone().map_err(|e| anyhow::anyhow!(e.code))?;
            found.insert(id, proof);
        }
    }
    // Except that one now and then shows that a client is still at work.
    for flow in stages.keys() {
        changed |= match staging_area(rows, flow)? {
            Some(area) => date(at)? - date(&area.heartbeat)? > QUIET,
            None => true,
        };
    }
    for result in outcome.results.values_mut() {
        if found.contains_key(&result.id) {
            result.write = false;
        }
    }
    let command = changed.then(|| Command {
        stages,
        reserved: at.into(),
        nodes: nodes.into_values().collect(),
        children: found,
    });
    Ok((command, outcome))
}

/// Make what was planned.
pub(crate) fn reserve(draft: &mut Draft<impl Read>, command: &Command) -> Result<()> {
    command.validate()?;
    let at = command.reserved.as_str();
    for (id, viewpoint) in &command.stages {
        if draft.get("flows", &texts([id]))?.is_none() {
            draft.put(flow(id, &Viewpoint::default())?)?;
        }
        let key = texts([id]);
        let mut area = match draft.get("staging_areas", &key)? {
            Some(area) => area,
            None => {
                let mut area = Record::new("staging_areas", key)?;
                area.set("viewpoint", &viewpoint.decimal())?;
                area.set("opened", at)?;
                area
            }
        };
        area.set("heartbeat", at)?;
        draft.put(area)?;
    }
    for (id, child) in &command.children {
        verified(draft, id, child)?;
    }
    for reserved in &command.nodes {
        let Allocation {
            context,
            edges,
            id,
            length,
            retainers,
            revision,
        } = reserved;
        match node(draft, id)? {
            Some(row) => ensure!(
                row.revision == *revision
                    && row.freed.is_empty()
                    && row.length == *length
                    && row.context == *context
                    && children(draft, id)? == *edges,
                "node {id:?} isn't what was planned"
            ),
            None => draft.put(HeapNode::new(context, *length, revision, at).record(id)?)?,
        }
        for retainer in retainers {
            retain(draft, id, retainer)?;
        }
        for child in edges {
            retain(draft, child, id)?;
        }
    }
    Ok(())
}
