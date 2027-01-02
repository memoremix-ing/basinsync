//! Internal, shallow KernelSpace reservations and Basin backup roots.
use crate::object_read::Retrying;
use crate::{
    cleanup::KERNELSPACE,
    engine, event, heap,
    later::Later,
    lexidecimal::Viewpoint,
    rows::Value,
    store::{Draft, Read, Record, Scan, texts},
    timeline,
};
use anyhow::{Context, Result, ensure};
use num_bigint::BigUint;
use s3::Bucket;
use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;

pub mod compaction;
pub mod orders;
pub mod promotion;
pub(crate) mod roots;

pub const HEAP: &str = "kernelspace/basin/heap/";
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Generation {
    Young,
    Old,
}
use Generation::{Old, Young};
/// The rows that the Basin's first event adds to what it changes.
pub(crate) fn genesis() -> Result<[Record; 2]> {
    let mut state = Record::new("kernel_state", vec![Value::Int(1)])?;
    state.set("next_viewpoint", "1")?;
    state.set("activity", "0")?;
    let mut compactions = Record::new("kernel_compactions", vec![Value::Int(1)])?;
    for field in ["requested", "through", "finished", "viewpoint"] {
        compactions.set(field, "0")?;
    }
    compactions.set("recheck", "")?;
    Ok([state, compactions])
}

#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub struct Node {
    pub id: String,
    pub revision: String,
    pub length: u64,
    pub sha384: String,
}
impl Node {
    pub fn new(length: u64, sha384: String) -> Self {
        let token = uuid::Uuid::new_v4();
        Self {
            id: heap::node_id(0, 0, token.as_bytes(), length),
            revision: uuid::Uuid::new_v4().to_string(),
            length,
            sha384,
        }
    }
    pub fn key(&self, generation: Generation) -> Result<String> {
        self.validate()?;
        let generation = match generation {
            Young => "young",
            Old => "old",
        };
        Ok(format!("{HEAP}{generation}/{}/{}", self.id, self.revision))
    }
    pub fn validate(&self) -> Result<()> {
        heap::Node {
            context: Default::default(),
            id: self.id.clone(),
            length: self.length,
            edges: Default::default(),
        }
        .validate()?;
        ensure!(
            self.id
                .starts_with(&format!("n-{}/", crate::lexidecimal::encode(&(-1).into()))),
            "backup nodes must have height zero"
        );
        ensure!(
            uuid::Uuid::parse_str(&self.revision)?.get_version_num() == 4
                && uuid::Uuid::parse_str(&self.revision)?.to_string() == self.revision,
            "expected UUIDv4 revision"
        );
        ensure!(self.length > 0, "an empty backup node");
        check_digest(&self.sha384)
    }
}
fn check_digest(text: &str) -> Result<()> {
    let hex = |b: u8| b.is_ascii_digit() || (b'a'..=b'f').contains(&b);
    ensure!(text.len() == 96 && text.bytes().all(hex), "invalid digest");
    Ok(())
}
fn number(text: &str) -> Result<BigUint> {
    let n: BigUint = text.parse()?;
    ensure!(
        n.to_string() == text && n != BigUint::ZERO,
        "noncanonical backup prefix"
    );
    Ok(n)
}
/// A file that has every row, as they were at a Milestone.
#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub struct Image {
    /// What kind of file it is.
    pub engine: String,
    pub milestone: String,
    pub node: Node,
}
/// What rows changed from where the one before ends until this Milestone.
#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub struct Changed {
    pub milestone: String,
    pub node: Node,
}
/// A group of collections, at the backup's Milestone.
#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub struct Group {
    /// The last event that changed it.
    pub milestone: String,
    /// The digest of all its rows and schemas.
    pub sha384: String,
}
/// The most that a backup is made of. Merging keeps them far fewer.
const PARTS: usize = 256;
#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub struct Graph {
    pub milestone: String,
    pub coordinate: String,
    pub crc32c: String,
    pub parent: String,
    /// Every group that has schemas.
    pub state: BTreeMap<String, Group>,
    pub image: Image,
    /// In order, through this backup's Milestone.
    pub changes: Vec<Changed>,
}
impl Graph {
    pub(crate) fn new(
        snapshot: &timeline::Snapshot,
        image: Image,
        changes: Vec<Changed>,
    ) -> Result<Self> {
        let prefix = &snapshot.prefix;
        let result = Self {
            milestone: prefix.milestone().to_string(),
            coordinate: prefix.coordinate().to_string(),
            crc32c: crate::checksum::format(prefix.crc32c()),
            parent: prefix.digest().context("backup has no predecessor")?.into(),
            state: snapshot.groups()?,
            image,
            changes,
        };
        result.validate()?;
        Ok(result)
    }
    /// One that is an image alone.
    pub(crate) fn whole(
        snapshot: &timeline::Snapshot,
        engine: engine::Kind,
        node: Node,
    ) -> Result<Self> {
        let image = Image {
            engine: engine.format().into(),
            milestone: snapshot.prefix.milestone().to_string(),
            node,
        };
        Self::new(snapshot, image, vec![])
    }
    pub fn validate(&self) -> Result<()> {
        // Whoever replays this needs no such engine. Only whoever opens the image does.
        ensure!(
            engine::Kind::is_format(&self.image.engine),
            "invalid image engine"
        );
        number(&self.coordinate)?;
        check_digest(&self.parent)?;
        crate::checksum::parse(&self.crc32c)?;
        let milestone = number(&self.milestone)?;
        for group in self.state.values() {
            check_digest(&group.sha384)?;
            ensure!(
                number(&group.milestone)? <= milestone,
                "a group that changed later"
            );
        }
        ensure!(self.changes.len() < PARTS, "a backup of too many parts");
        // Each goes on from the one before, until the backup's own Milestone.
        let mut last = number(&self.image.milestone)?;
        for changed in &self.changes {
            let next = number(&changed.milestone)?;
            ensure!(next > last, "changes out of order");
            last = next;
        }
        ensure!(last == milestone, "changes that end elsewhere");
        let page = engine::PAGE_SIZE as u64;
        ensure!(
            self.image.node.length.is_multiple_of(page),
            "invalid image length"
        );
        self.nodes().try_for_each(Node::validate)?;
        let ids: std::collections::BTreeSet<_> = self.nodes().map(|node| &node.id).collect();
        ensure!(ids.len() == self.nodes().count(), "a node named twice");
        Ok(())
    }
    /// What is stored for it in KernelSpace.
    pub fn nodes(&self) -> impl Iterator<Item = &Node> {
        let changes = self.changes.iter().map(|changed| &changed.node);
        std::iter::once(&self.image.node).chain(changes)
    }
    /// The only one that was made for it. It shares the others with the backup before.
    pub(crate) fn newest(&self) -> &Node {
        let last = self.changes.last().map(|changed| &changed.node);
        last.unwrap_or(&self.image.node)
    }
    pub fn encode(&self) -> Result<Vec<u8>> {
        self.validate()?;
        Ok(flexbuffers::to_vec(self)?)
    }
    pub fn decode(bytes: &[u8]) -> Result<Self> {
        crate::flexbuffer::check_layout(bytes)?;
        let graph: Self = flexbuffers::from_slice(bytes)?;
        graph.validate()?;
        Ok(graph)
    }
    pub fn checkpoint(
        &self,
        viewpoint: Viewpoint,
        blob: &[u8],
    ) -> Result<crate::epilogue::Checkpoint> {
        ensure!(
            Self::decode(blob)? == *self,
            "backup message disagrees with graph"
        );
        Ok(crate::epilogue::Checkpoint {
            crc32c: crate::checksum::parse(&self.crc32c)?,
            coordinate: self.coordinate.parse()?,
            viewpoint,
            milestone: self.milestone.parse()?,
            digest: self.parent.clone(),
            sha384: event::digest(blob),
            engine: self.image.engine.clone(),
        })
    }
}
/// A `commitkernel` command. Like a Commitflow marker it carries the root
/// message's exact bytes, so its digest never depends on re-encoding: other
/// writers may lay out the same FlexBuffers map differently.
#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(try_from = "CommitWire", into = "CommitWire")]
pub struct Commit {
    pub viewpoint: String,
    pub graph: Graph,
    pub blob: Vec<u8>,
}
impl Commit {
    pub fn new(viewpoint: String, graph: Graph) -> Result<Self> {
        let blob = graph.encode()?;
        Ok(Self {
            viewpoint,
            graph,
            blob,
        })
    }
    pub fn from_blob(viewpoint: String, blob: Vec<u8>) -> Result<Self> {
        Ok(Self {
            viewpoint,
            graph: Graph::decode(&blob)?,
            blob,
        })
    }
}
#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct CommitWire {
    viewpoint: String,
    sha384: String,
    #[serde(with = "serde_bytes")]
    blob: Vec<u8>,
}
impl TryFrom<CommitWire> for Commit {
    type Error = anyhow::Error;
    fn try_from(wire: CommitWire) -> Result<Self> {
        ensure!(
            wire.sha384 == event::digest(&wire.blob),
            "commitkernel digest mismatch"
        );
        Self::from_blob(wire.viewpoint, wire.blob)
    }
}
impl From<Commit> for CommitWire {
    fn from(commit: Commit) -> Self {
        Self {
            viewpoint: commit.viewpoint,
            sha384: event::digest(&commit.blob),
            blob: commit.blob,
        }
    }
}
#[derive(Clone)]
pub enum Operation {
    Reserve(Graph),
    Promote(promotion::Change),
    Compact(compaction::Step),
    /// Change the indexes of BulkOrders.
    Orders(crate::archive::Change),
    Commit {
        command: Commit,
        /// Of the newest node.
        etag: String,
    },
}
pub struct Request {
    pub span: tracing::Span,
    pub operation: Operation,
    pub reply: tokio::sync::oneshot::Sender<Result<Viewpoint>>,
}

/// The one row of a table of this.
fn only(rows: &impl Read, of: &str) -> Result<Record> {
    let found = rows.get(of, &[Value::Int(1)])?;
    found.with_context(|| format!("missing {of}"))
}
pub(crate) fn next(rows: &impl Read) -> Result<Viewpoint> {
    Viewpoint::parse(only(rows, "kernel_state")?.text("next_viewpoint")?)
}
pub(crate) fn activity(rows: &impl Read) -> Result<BigUint> {
    Ok(only(rows, "kernel_state")?.text("activity")?.parse()?)
}
/// Note the last event that did more than keep this database.
pub(crate) fn be_active(draft: &mut Draft<impl Read>, milestone: &str) -> Result<()> {
    let mut state = only(draft, "kernel_state")?;
    state.set("activity", milestone)?;
    draft.put(state)
}
fn retainer(kind: &str, viewpoint: &Viewpoint) -> String {
    format!(
        "_{kind}_basin/v.{}/e.{}",
        crate::lexidecimal::encode(&0.into()),
        viewpoint.lexidecimal()
    )
}
/// The latest backup.
pub(crate) fn latest(rows: &impl Read) -> Result<Option<roots::Index>> {
    let latest = Scan::of("kernel_commits", "viewpoint")?.through(vec![]);
    let latest = rows.first(&latest, 1)?;
    latest.first().map(roots::Index::of).transpose()
}
/// What the latest backup covers.
pub(crate) fn covered(rows: &impl Read) -> Result<Option<BigUint>> {
    Ok(latest(rows)?.map(|root| root.covered))
}
/// The row of a node that the latest backup has, which nobody lets go of before a later one is committed.
fn shared(rows: &impl Read, node: &Node) -> Result<Record> {
    let latest = latest(rows)?.context("no backup to share with")?;
    let held = texts([&node.id, &retainer("m", &latest.viewpoint)]);
    ensure!(
        rows.get("kernelspace_edges", &held)?.is_some(),
        "the backup before has no such node"
    );
    let found = rows.get("kernelspace_nodes", &texts([&node.id]))?;
    let found = found.context("a node that is gone")?;
    ensure!(Node::of(&found)? == *node, "a node that changed");
    Ok(found)
}
fn advancing(rows: &impl Read, graph: &Graph) -> Result<()> {
    if let Some(previous) = covered(rows)? {
        ensure!(
            graph.milestone.parse::<BigUint>()? > previous,
            "backup prefix must advance"
        );
    }
    Ok(())
}
/// Have a retainer retain a node.
fn retain(draft: &mut Draft<impl Read>, node: &Node, retainer: &str) -> Result<()> {
    draft.put(Record::new(
        "kernelspace_edges",
        texts([&node.id, retainer]),
    )?)
}
pub(crate) fn reserve(
    draft: &mut Draft<impl Read>,
    graph: &Graph,
    viewpoint: &Viewpoint,
    at: &str,
) -> Result<()> {
    graph.validate()?;
    advancing(draft, graph)?;
    for node in graph.nodes() {
        if node != graph.newest() {
            shared(draft, node)?;
        } else if let Some(found) = draft.get("kernelspace_nodes", &texts([&node.id]))? {
            ensure!(Node::of(&found)? == *node, "conflicting kernel reservation");
        } else {
            let mut reserved = node.record()?;
            reserved.set("reserved", at)?;
            draft.put(reserved)?;
        }
        retain(draft, node, &retainer("a", viewpoint))?;
    }
    Ok(())
}
pub(crate) fn commit(
    draft: &mut Draft<impl Read>,
    command: &Commit,
    etag: &str,
    upstream: &BigUint,
    at: &str,
) -> Result<()> {
    let viewpoint = Viewpoint::parse(&command.viewpoint)?;
    ensure!(next(draft)? == viewpoint, "Kernel Viewpoint mismatch");
    command.graph.validate()?;
    advancing(draft, &command.graph)?;
    orders::settled(draft, &command.graph.milestone.parse()?)?;
    let stage = retainer("a", &viewpoint);
    for node in command.graph.nodes() {
        let staged = draft.get("kernelspace_edges", &texts([&node.id, &stage]))?;
        let found = draft.get("kernelspace_nodes", &texts([&node.id]))?;
        let mut found = found
            .filter(|_| staged.is_some())
            .context("missing kernel reservation")?;
        ensure!(Node::of(&found)? == *node, "changed kernel reservation");
        // The others were verified for the backup that they were made for.
        if node == command.graph.newest() {
            found.set("etag", etag)?;
        }
        ensure!(!found.text("etag")?.is_empty(), "unverified kernel edge");
        draft.put(found)?;
        retain(draft, node, &retainer("m", &viewpoint))?;
    }
    KERNELSPACE.let_go(draft, &stage)?;
    let index = roots::Index::from_command(command, upstream)?;
    draft.put(index.record()?)?;
    let mut task = Record::new(
        "kernel_marking_tasks",
        texts(["basin", &viewpoint.lexidecimal()]),
    )?;
    task.set("upstream", &crate::promotion::upstream_key(upstream))?;
    task.set("prioritized", at)?;
    draft.put(task)?;
    let mut state = only(draft, "kernel_state")?;
    state.set("next_viewpoint", &viewpoint.next().decimal())?;
    draft.put(state)
}
/// Every backup that is left, in order.
pub(crate) fn committed(rows: &impl Read) -> Result<Vec<roots::Index>> {
    let all = rows.first(&Scan::of("kernel_commits", "viewpoint")?, usize::MAX)?;
    all.iter().map(roots::Index::of).collect()
}

/// Read the immutable revision outside the writer; the transaction rechecks its
/// descriptor. Young counts only with the reserved length and checksum, but any
/// object in the old generation is present, whatever young holds.
pub async fn verify(bucket: &Bucket, node: &Node) -> Result<String> {
    let mut failure = "kernel node is not uploaded";
    for generation in [Young, Old] {
        let (head, status) = crate::object_read::if_present(bucket)?
            .head_retrying(node.key(generation)?)
            .await?;
        match status {
            200 if generation == Young
                && (head.content_length != Some(i64::try_from(node.length)?)
                    || head.metadata.as_ref().and_then(|m| m.get("sha384"))
                        != Some(&node.sha384)) =>
            {
                failure = "kernel node length or checksum metadata mismatch";
            }
            200 => return head.e_tag.context("kernel node has no ETag"),
            404 | 412 => {}
            _ => anyhow::bail!("kernel node HEAD returned HTTP {status}"),
        }
    }
    anyhow::bail!(failure)
}
/// Both generations answered, and what they hold is not the image the root's
/// checksum names. A failed or ambiguous read is never reported this way, and
/// neither is absence, which a concurrent promotion can make transient.
#[derive(Debug)]
pub struct CorruptImage;
impl std::fmt::Display for CorruptImage {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("image checksum mismatch")
    }
}
impl std::error::Error for CorruptImage {}

/// The files whose bytes the root names.
pub async fn restore(bucket: &Bucket, graph: &Graph) -> Result<(engine::Image, Vec<Later>)> {
    let image = async {
        let image = engine::Image::new(engine::Kind::of(&graph.image.engine)?)?;
        fetch(bucket, &graph.image.node, &image.path()).await?;
        anyhow::Ok(image)
    };
    let changes = graph.changes.iter().map(|changed| &changed.node);
    let (image, changes) = tokio::join!(image, changes_in(bucket, changes));
    both(image, changes)
}
/// If either failed, why. That one is damaged only matters if nothing else is wrong: the other may be gone since
/// there is a later backup, or may be there when it is asked for again.
fn both<A, B>(one: Result<A>, other: Result<B>) -> Result<(A, B)> {
    match (one, other) {
        (Err(damaged), Err(error)) if damaged.is::<CorruptImage>() => Err(error),
        (one, other) => Ok((one?, other?)),
    }
}
/// Changes that a backup has.
pub(crate) async fn changes_in(
    bucket: &Bucket,
    nodes: impl Iterator<Item = &Node>,
) -> Result<Vec<Later>> {
    let fetched = nodes.map(async |node| {
        let file = Later::new()?;
        fetch(bucket, node, &file.path()).await?;
        anyhow::Ok(file)
    });
    let fetched = futures_util::future::join_all(fetched).await;
    let mut all = Ok(vec![]);
    for one in fetched {
        all = both(all, one).map(|(mut all, one)| {
            all.push(one);
            all
        });
    }
    all
}
/// Have a file for the bytes of a node, from whichever generation holds them.
/// The server reclaims objects by this state, so other bytes are never used.
async fn fetch(bucket: &Bucket, node: &Node, path: &std::path::Path) -> Result<()> {
    let mut corrupt = false;
    // Old first, then young, then old again: promotion DELETEs the young object
    // only after its COPY lands, so a reader that missed both can find the old.
    for generation in [Old, Young, Old] {
        let key = node.key(generation)?;
        match crate::object_read::download(bucket, &key, path).await? {
            (200, digest) if digest == node.sha384 => return Ok(()),
            (200, _) => corrupt = true,
            (404 | 412, _) => {}
            (status, _) => anyhow::bail!("kernel node GET returned HTTP {status}"),
        }
    }
    if corrupt {
        return Err(CorruptImage.into());
    }
    Err(crate::sequence::Evicted("backup image".into()).into())
}

pub async fn upload(
    bucket: &Bucket,
    node: &Node,
    image: &std::path::Path,
    mut headers: axum::http::HeaderMap,
) -> Result<()> {
    let file = tokio::fs::File::open(image).await?;
    headers.insert(
        axum::http::header::CONTENT_LENGTH,
        node.length.to_string().parse()?,
    );
    let signed = headers
        .iter()
        .map(|(k, v)| Ok((k.to_string(), v.to_str()?.to_string())))
        .collect::<Result<BTreeMap<_, _>>>()?;
    let access = crate::range_get::signed_request(bucket, &node.key(Young)?, "PUT", signed).await?;
    let mut request = bucket.http_client().put(&access.url).body(file);
    for (key, value) in access.headers {
        request = request.header(key, value);
    }
    if let Some(timeout) = bucket.request_timeout {
        request = request.timeout(timeout);
    }
    let response = request.send().await.map_err(|error| error.without_url())?;
    ensure!(
        response.status().is_success(),
        "kernel node upload returned HTTP {}",
        response.status()
    );
    Ok(())
}

#[cfg(test)]
pub(crate) mod tests {
    use super::*;

    /// Whichever is found first.
    #[test]
    fn damage_matters_only_if_nothing_else_is_wrong() {
        let damaged = || Err::<(), _>(CorruptImage.into());
        let gone = || Err::<(), _>(crate::sequence::Evicted("backup image".into()).into());
        for found in [both(damaged(), gone()), both(gone(), damaged())] {
            assert!(found.unwrap_err().is::<crate::sequence::Evicted>());
        }
        for found in [both(damaged(), Ok(())), both(Ok(()), damaged())] {
            assert!(found.unwrap_err().is::<CorruptImage>());
        }
    }

    /// An image, and then what changed until each of these Milestones.
    pub(super) fn graph(milestones: &[u32]) -> Graph {
        let digest = "ab".repeat(48);
        let node = |milestone: &u32| (milestone.to_string(), Node::new(1 << 14, digest.clone()));
        let (milestone, image) = node(&milestones[0]);
        let changes = milestones[1..].iter().map(node);
        let changes = changes.map(|(milestone, node)| Changed { milestone, node });
        let group = Group {
            milestone: "1".into(),
            sha384: digest.clone(),
        };
        Graph {
            milestone: milestones.last().unwrap().to_string(),
            coordinate: "4096".into(),
            crc32c: "00000000".into(),
            parent: digest.clone(),
            state: [("basin".into(), group)].into(),
            image: Image {
                engine: engine::Kind::chosen().unwrap().format().into(),
                milestone,
                node: image,
            },
            changes: changes.collect(),
        }
    }
    /// One built on another.
    pub(super) fn after(graph: &Graph, milestone: u32) -> Graph {
        let mut next = self::graph(&[1, milestone]);
        let new = next.changes.pop().unwrap();
        next.image = graph.image.clone();
        next.changes = graph.changes.clone();
        next.changes.push(new);
        next
    }

    /// A backup covers more than the last, when all BulkOrders before it are there, and names only what was
    /// reserved for it and is uploaded. Then it alone keeps its nodes.
    #[test]
    fn backups_need_all_that_they_name() -> Result<()> {
        use crate::{analogue::Order, archive::Change, checksum::Run, testing::Table};
        let rows = Table::new()?;
        let at = crate::cleanup::now()?;
        let covering = |milestone: u32| graph(&[milestone]);
        let reserve = |graph: &Graph| {
            let viewpoint = next(&rows)?;
            rows.decide(|draft| super::reserve(draft, graph, &viewpoint, &at))
        };
        let commit = |viewpoint: u32, graph: &Graph, etag: &str| {
            let command = Commit::new(viewpoint.to_string(), graph.clone())?;
            let upstream = 20u8.into();
            rows.decide(|draft| super::commit(draft, &command, etag, &upstream, &at))
        };
        let order = |lowest: u32, highest: u32| orders::Planned {
            order: Order {
                lowest: lowest.into(),
                highest: highest.into(),
            },
            coordinate: (100 * (lowest - 1)).into(),
            length: (100 * (highest - lowest)) as usize,
            run: Run {
                before: 0,
                after: 0,
            },
            etag: String::new(),
        };
        let change =
            |change: Change| rows.decide(|draft| orders::decide(draft, &change, &20u8.into()));
        let plan = |planned| {
            change(Change::Plan {
                basin: vec![planned],
                flows: vec![],
            })
        };
        let complete = |lowest: u32| {
            change(Change::Complete {
                basin: vec![(lowest.into(), "e".into())],
                flows: vec![],
            })
        };

        let (first, left) = (covering(5), covering(8));
        reserve(&first)?;
        reserve(&left)?;
        plan(order(1, 4))?;
        assert!(commit(1, &first, "e").is_err(), "a BulkOrder is not there");
        assert!(complete(2).is_err(), "no such BulkOrder");
        complete(1)?;
        assert!(plan(order(5, 6)).is_err() && plan(order(3, 6)).is_err());
        plan(order(4, 8))?;
        complete(4)?;
        assert!(commit(1, &first, "e").is_err(), "a BulkOrder goes past it");
        let covers =
            |event: u32| -> Result<usize> { Ok(orders::after(&rows, &event.into())?.len()) };
        for (event, orders) in [(0, 2), (2, 2), (3, 1), (6, 1), (7, 0)] {
            assert_eq!(covers(event)?, orders, "after {event}");
        }

        let first = covering(7);
        // It has the image that the first has, and what changed since.
        let more = after(&first, 9);
        assert!(reserve(&more).is_err(), "no backup has its image");
        reserve(&first)?;
        assert!(
            reserve(&more).is_err(),
            "nor is the image known to be there"
        );
        assert!(commit(1, &more, "e").is_err(), "not reserved");
        assert!(commit(1, &first, "").is_err(), "not uploaded");
        assert!(commit(2, &first, "e").is_err(), "not the next");
        commit(1, &first, "e")?;
        assert_eq!(covered(&rows)?, Some(7u8.into()));
        let mut kept = Scan::of("kernelspace_edges", "retainer node")?;
        kept = kept.with(texts([&retainer("m", &Viewpoint::first())]));
        assert_eq!(rows.first(&kept, 9)?.len(), first.nodes().count());
        // What else was reserved meanwhile is no longer kept.
        let idle = KERNELSPACE.idle(&rows, "", 9)?;
        assert_eq!(idle.len(), 2 * left.nodes().count());

        assert!(commit(2, &left, "e").is_err(), "reserved for the last");
        assert!(reserve(&covering(7)).is_err(), "it covers no more");
        let mut other = more.clone();
        other.image.node.sha384 = "cd".repeat(48);
        assert!(reserve(&other).is_err(), "that is another image");
        reserve(&more)?;
        assert!(commit(2, &more, "").is_err(), "its changes aren't uploaded");
        commit(2, &more, "e")?;
        let shared = rows.get(
            "kernelspace_edges",
            &texts([
                &first.image.node.id,
                &retainer("m", &Viewpoint::parse("2")?),
            ]),
        )?;
        assert!(shared.is_some(), "the second needs the image too");
        assert_eq!(next(&rows)?.decimal(), "3");
        // Where the archive goes on after a backup that has every event before it.
        plan(order(10, 12))
    }

    /// The same map as another FlexBuffers writer might lay it out: fields
    /// are written in the opposite order.
    fn foreign(graph: &Graph) -> Vec<u8> {
        let mut builder = flexbuffers::Builder::default();
        let mut root = builder.start_map();
        root.start_vector("changes").end_vector();
        root.push("parent", graph.parent.as_str());
        root.push("milestone", graph.milestone.as_str());
        let mut image = root.start_map("image");
        let mut node = image.start_map("node");
        node.push("sha384", graph.image.node.sha384.as_str());
        node.push("revision", graph.image.node.revision.as_str());
        node.push("length", graph.image.node.length);
        node.push("id", graph.image.node.id.as_str());
        node.end_map();
        image.push("milestone", graph.image.milestone.as_str());
        image.push("engine", graph.image.engine.as_str());
        image.end_map();
        let mut state = root.start_map("state");
        for (name, group) in &graph.state {
            let mut one = state.start_map(name.as_str());
            one.push("sha384", group.sha384.as_str());
            one.push("milestone", group.milestone.as_str());
            one.end_map();
        }
        state.end_map();
        root.push("crc32c", graph.crc32c.as_str());
        root.push("coordinate", graph.coordinate.as_str());
        root.end_map();
        builder.take_buffer()
    }

    /// The writer may have had another engine too, as only whoever opens the image needs that.
    #[test]
    fn commitkernel_keeps_another_writers_layout() -> Result<()> {
        let mut graph = graph(&[3]);
        graph.image.engine = "another/9".into();
        assert!(engine::Kind::of(&graph.image.engine).is_err());
        let blob = foreign(&graph);
        assert_ne!(
            blob,
            graph.encode()?,
            "the layouts must differ to test anything"
        );
        let command = Commit::from_blob("1".into(), blob.clone())?;
        assert_eq!(command.graph, graph);

        // A round trip through the wire form keeps the bytes and their digest.
        let wire = flexbuffers::to_vec(&command)?;
        let decoded: Commit = flexbuffers::from_slice(&wire)?;
        assert_eq!((&decoded.graph, &decoded.blob), (&graph, &blob));

        // So does replay: the recovered index matches the writer's, and its
        // checkpoint covers the writer's bytes.
        let index = roots::Index::from_command(&decoded, &5u8.into())?;
        assert_eq!(index.sha384, event::digest(&blob));
        assert_eq!(index.graph(&blob)?, graph);
        let checkpoint = graph.checkpoint(index.viewpoint.clone(), &blob)?;
        assert_eq!(checkpoint.sha384, event::digest(&blob));
        assert!(index.graph(&graph.encode()?).is_err());
        Ok(())
    }

    #[test]
    fn commitkernel_rejects_wrong_digests_and_unknown_fields() -> Result<()> {
        let blob = graph(&[3]).encode()?;
        let wire = |sha384: String, extra: bool| {
            let mut builder = flexbuffers::Builder::default();
            let mut map = builder.start_map();
            map.push("viewpoint", "1");
            map.push("sha384", sha384.as_str());
            map.push("blob", flexbuffers::Blob(&blob[..]));
            if extra {
                map.push("graph", "");
            }
            map.end_map();
            builder.take_buffer()
        };
        let decode = |bytes: Vec<u8>| flexbuffers::from_slice::<Commit>(&bytes);
        decode(wire(event::digest(&blob), false))?;
        let error = decode(wire("ab".repeat(48), false))
            .unwrap_err()
            .to_string();
        assert!(error.contains("commitkernel digest mismatch"), "{error}");
        assert!(decode(wire(event::digest(&blob), true)).is_err());
        Ok(())
    }
}
