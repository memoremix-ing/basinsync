//! Token-free heap reservations. Raw authentication material stops at this boundary.
use crate::object_read::Retrying;
use crate::{
    deltaflow::Leases,
    event,
    lexidecimal::{self, Viewpoint},
    range_get::{self, Access},
};
use anyhow::{Result, ensure};
use num_bigint::BigInt;
use serde::{Deserialize, Serialize};
use std::{
    collections::{BTreeMap, BTreeSet},
    ops::Range,
};

pub const YOUNG: &str = "userspace/heap/young/";
pub const OLD: &str = "userspace/heap/old/";

pub fn canonical_context(context: &BTreeMap<String, String>) -> Result<BTreeMap<String, String>> {
    crate::details::context_headers(context)?;
    Ok(context
        .iter()
        .map(|(key, value)| (key.to_ascii_lowercase(), value.clone()))
        .collect())
}

pub struct Limits {
    pub max_height: u64,
    pub max_degree: usize,
    pub max_token_bytes: usize,
}
impl Default for Limits {
    fn default() -> Self {
        Self {
            max_height: 128,
            max_degree: 128,
            max_token_bytes: 64,
        }
    }
}

#[derive(Clone, Debug, Serialize, PartialEq, Eq)]
pub struct NodeError {
    pub code: &'static str,
    pub message: &'static str,
}
fn invalid(code: &'static str, message: &'static str) -> NodeError {
    NodeError { code, message }
}

/// What is wrong with a child, said of a node that a request names itself.
pub(crate) fn of_itself(error: NodeError) -> NodeError {
    let (code, message) = match error.code {
        "child_unknown" => ("node_unknown", "node has no reserved allocation"),
        "child_freed" => ("node_freed", "node is awaiting reclamation"),
        "child_missing" => (
            "node_missing",
            "node's object is absent from both generations",
        ),
        "child_length_mismatch" => (
            "node_length_mismatch",
            "node's object length differs from its reservation",
        ),
        "child_unavailable" => ("node_unavailable", "node's object verification failed"),
        "child_unverified" => ("node_unverified", "node's object has not been verified"),
        "child_replaced" => (
            "node_replaced",
            "node has another allocation than its pointer's",
        ),
        "child_changed" => (
            "node_changed",
            "node's allocation changed during verification; retry",
        ),
        _ => return error,
    };
    invalid(code, message)
}
pub(crate) fn invalid_root() -> NodeError {
    invalid("invalid_root", "node names an invalid retainer")
}

/// Why a retainer is invalid.
#[derive(Clone, Debug, Serialize, PartialEq, Eq)]
#[serde(untagged)]
pub enum Refusal {
    Viewpoint {
        next: Position,
    },
    Strength {
        #[serde(serialize_with = "crate::json0::serialize_bytes")]
        strength: Vec<u8>,
    },
    Missing {},
}
/// Where a Flow's next CommitMarker goes.
#[derive(Clone, Debug, Serialize, PartialEq, Eq)]
pub struct Position {
    #[serde(serialize_with = "crate::json0::serialize_viewpoint")]
    pub viewpoint: Viewpoint,
}
#[derive(Clone, Debug, Serialize, PartialEq, Eq)]
pub struct RetainerError {
    pub code: &'static str,
    pub message: &'static str,
    #[serde(flatten)]
    pub refusal: Refusal,
}
impl From<Refusal> for RetainerError {
    fn from(refusal: Refusal) -> Self {
        let (code, message) = match &refusal {
            Refusal::Viewpoint { .. } => (
                "viewpoint_mismatch",
                "only the Flow's next Viewpoint can be staged",
            ),
            Refusal::Strength { .. } => ("lease_too_weak", "lease is weaker than the Flow's floor"),
            Refusal::Missing {} => ("flow_not_found", "Flow does not exist"),
        };
        Self {
            code,
            message,
            refusal,
        }
    }
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct WireRequest {
    retainers: Vec<WireRetainer>,
    nodes: Vec<serde_json::Value>,
}
#[derive(Deserialize)]
struct WireRetainer(u64, String, serde_json::Value);
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct WireStage {
    #[serde(deserialize_with = "crate::json0::deserialize_text")]
    flow: String,
    #[serde(deserialize_with = "crate::json0::deserialize_viewpoint")]
    viewpoint: Viewpoint,
}
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct WireLease {
    #[serde(deserialize_with = "crate::json0::deserialize_text")]
    flow: String,
    #[serde(deserialize_with = "crate::json0::deserialize_bytes")]
    strength: Vec<u8>,
}
#[derive(Deserialize)]
struct Auth(
    u64,
    u64,
    #[serde(deserialize_with = "crate::json0::deserialize_bytes")] Vec<u8>,
);
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct WireNode {
    roots: Vec<u64>,
    #[serde(default, deserialize_with = "crate::json0::deserialize_text_map")]
    context: BTreeMap<String, String>,
    auth: Auth,
    length: u64,
    /// Null for a node that is there already, which its pointer alone names.
    #[serde(deserialize_with = "Option::deserialize")]
    edges: Option<Vec<WirePointer>>,
    /// Only beside null `edges`.
    #[serde(default, deserialize_with = "crate::json0::deserialize_optional_text")]
    revision: Option<String>,
}

/// What names one allocation of a node, and shows that its reader was given it.
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub struct WirePointer {
    auth: Auth,
    length: u64,
    #[serde(deserialize_with = "crate::json0::deserialize_text")]
    revision: String,
}
/// Node ids, each with a revision that a client gave for it.
pub type Stated = BTreeSet<(String, String)>;
/// The error for a pointer that isn't one.
fn malformed() -> NodeError {
    invalid("invalid_node", "invalid node fields or authentication")
}
fn authenticate(auth: Auth, length: u64, limits: &Limits) -> Result<(u64, String), NodeError> {
    let Auth(height, version, token) = auth;
    if height > limits.max_height {
        return Err(invalid(
            "height_limit",
            "node height exceeds the service limit",
        ));
    }
    if version != 0 {
        return Err(invalid(
            "unsupported_version",
            "only version zero is supported",
        ));
    }
    if token.len() > limits.max_token_bytes {
        return Err(invalid(
            "token_limit",
            "access token exceeds the service limit",
        ));
    }
    if length > i64::MAX as u64 {
        return Err(invalid(
            "invalid_length",
            "content length exceeds the database integer range",
        ));
    }
    Ok((height, node_id(height, version, &token, length)))
}
pub fn authenticate_edges(
    wire: Vec<WirePointer>,
    limits: &Limits,
    parent_height: Option<u64>,
) -> Result<(BTreeSet<String>, Stated), NodeError> {
    let (mut edges, mut stated) = (BTreeSet::new(), Stated::new());
    for edge in wire {
        valid_revision(&edge.revision).map_err(|_| malformed())?;
        let (height, id) = authenticate(edge.auth, edge.length, limits)?;
        if parent_height.is_some_and(|p| height >= p) {
            return Err(invalid(
                "invalid_height",
                "parent height must exceed every child height",
            ));
        }
        edges.insert(id.clone());
        stated.insert((id, edge.revision));
        if edges.len() > limits.max_degree {
            return Err(invalid(
                "degree_limit",
                "node degree exceeds the service limit",
            ));
        }
    }
    Ok((edges, stated))
}
pub fn marker_retainer(flow: &str, viewpoint: &Viewpoint) -> String {
    retainer(flow, viewpoint).replacen("_a_", "_m_", 1)
}
#[derive(Clone, Debug)]
pub struct Child {
    pub revision: String,
    pub length: u64,
    pub etag: String,
}

/// What is to hold the nodes that a reservation accepts.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Retainer {
    /// The staging area of a Flow's next Viewpoint.
    Stage { flow: String, viewpoint: Viewpoint },
    /// A leasing window of a Flow.
    Lease { flow: String, strength: Vec<u8> },
}
impl Retainer {
    fn parse(wire: WireRetainer) -> Result<Self> {
        let WireRetainer(version, kind, fields) = wire;
        ensure!(version == 0, "only version zero is supported");
        match kind.as_str() {
            "stage" => {
                let WireStage { flow, viewpoint } = serde_json::from_value(fields)?;
                let flow = event::normalize_flow(&flow)?;
                crate::epilogue::check_flow_key(&flow, &viewpoint)?;
                Ok(Self::Stage { flow, viewpoint })
            }
            "lease" => {
                let WireLease { flow, strength } = serde_json::from_value(fields)?;
                ensure!(
                    strength.len() <= crate::deltaflow::MAX_STRENGTH,
                    "strength exceeds its limit"
                );
                let flow = event::normalize_flow(&flow)?;
                Ok(Self::Lease { flow, strength })
            }
            _ => anyhow::bail!("unknown kind of retainer"),
        }
    }
    pub fn flow(&self) -> &str {
        match self {
            Self::Stage { flow, .. } | Self::Lease { flow, .. } => flow,
        }
    }
    /// The relation to its Flow that a client needs to use it.
    pub fn relation(&self) -> &'static str {
        match self {
            Self::Stage { .. } => "writer",
            Self::Lease { .. } => "appender",
        }
    }
    /// What an edge from it has as its `retainer`.
    pub fn key(&self) -> String {
        match self {
            Self::Stage { flow, viewpoint } => retainer(flow, viewpoint),
            Self::Lease { flow, strength } => leasing_window(flow, strength),
        }
    }
}

/// A node to reserve, and which of the request's retainers are to hold it.
#[derive(Clone, Debug)]
pub struct Rooted {
    pub roots: BTreeSet<usize>,
    pub node: Node,
    /// Whether it must be there already. Its context and children are then left out.
    pub known: bool,
    /// The revisions that its children were given with, or itself if it is `known`.
    pub stated: Stated,
}
pub struct Request {
    pub retainers: Vec<Retainer>,
    pub nodes: Vec<Result<Rooted, NodeError>>,
    pub proofs: BTreeMap<String, Result<Child, NodeError>>,
}
impl Request {
    pub fn parse(bytes: &[u8], limits: &Limits) -> Result<Self> {
        // Never propagate deserializer errors that could quote authentication material.
        let wire: WireRequest =
            serde_json::from_slice(bytes).map_err(|_| anyhow::anyhow!("invalid heap request"))?;
        let retainers = wire.retainers.into_iter().map(Retainer::parse);
        let retainers = retainers
            .collect::<Result<Vec<_>>>()
            .map_err(|_| anyhow::anyhow!("invalid retainer"))?;
        let nodes = wire
            .nodes
            .into_iter()
            .map(|value| {
                let wire: WireNode = serde_json::from_value(value).map_err(|_| malformed())?;
                let roots: BTreeSet<_> = (wire.roots.iter())
                    .map(|root| usize::try_from(*root).unwrap_or(usize::MAX))
                    .collect();
                match roots.last() {
                    None => return Err(invalid("no_roots", "node names no retainer")),
                    Some(last) if *last >= retainers.len() => return Err(invalid_root()),
                    Some(_) => {}
                }
                let context = canonical_context(&wire.context)
                    .map_err(|_| invalid("invalid_context", "invalid S3 context metadata"))?;
                let (height, id) = authenticate(wire.auth, wire.length, limits)?;
                let known = wire.edges.is_none();
                if known && !context.is_empty() {
                    let message = "a node given by its pointer alone has no context";
                    return Err(invalid("invalid_node", message));
                }
                if known != wire.revision.is_some() {
                    let message = "a node has a revision exactly if its edges are null";
                    return Err(invalid("invalid_node", message));
                }
                let edges = wire.edges.unwrap_or_default();
                let (edges, mut stated) = authenticate_edges(edges, limits, Some(height))?;
                if let Some(revision) = wire.revision {
                    valid_revision(&revision).map_err(|_| malformed())?;
                    stated.insert((id.clone(), revision));
                }
                let node = Node {
                    context,
                    id,
                    length: wire.length,
                    edges,
                };
                Ok(Rooted {
                    roots,
                    node,
                    known,
                    stated,
                })
            })
            .collect();
        Ok(Self {
            retainers,
            nodes,
            proofs: BTreeMap::new(),
        })
    }
    /// Whether an object has to be there for any of its nodes.
    pub fn rests(&self) -> bool {
        let mut nodes = self.nodes.iter().filter_map(|node| node.as_ref().ok());
        nodes.any(|rooted| rooted.known || !rooted.node.edges.is_empty())
    }
    pub async fn verify_children(
        &mut self,
        bucket: &s3::Bucket,
        permits: std::sync::Arc<tokio::sync::Semaphore>,
    ) {
        verify_children(&mut self.proofs, bucket, permits).await;
    }
}

/// Pointers to be made into URLs, for whoever may read some Flow.
pub struct Pointers {
    /// Node ids and revisions.
    nodes: Vec<(String, String)>,
}
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct WirePointers {
    nodes: Vec<WirePointer>,
}
#[derive(Serialize)]
pub struct Reading {
    preview: Access,
    read: Access,
}
#[derive(Serialize)]
pub struct Resolution {
    actions: Reading,
}
#[derive(Serialize)]
pub struct Resolutions {
    results: Vec<Resolution>,
}
impl Pointers {
    pub fn parse(bytes: &[u8], limits: &Limits) -> Result<Self> {
        // Never propagate deserializer errors that could quote authentication material.
        let invalid = || anyhow::anyhow!("invalid pointers");
        let wire: WirePointers = serde_json::from_slice(bytes).map_err(|_| invalid())?;
        let nodes = wire.nodes.into_iter().map(|node| {
            valid_revision(&node.revision).map_err(|_| invalid())?;
            let named = authenticate(node.auth, node.length, limits);
            let (_, id) = named.map_err(|error| anyhow::anyhow!(error.message))?;
            Ok((id, node.revision))
        });
        Ok(Self {
            nodes: nodes.collect::<Result<_>>()?,
        })
    }
    /// Sign where each node may be. That needs no state: an object's key has the revision, so
    /// one that is gone, or never came, is for the bucket to miss.
    pub async fn sign(self, bucket: &s3::Bucket) -> Result<Resolutions> {
        let mut results = Vec::with_capacity(self.nodes.len());
        for (id, revision) in self.nodes {
            let actions = Reading {
                preview: range_get::presign_whole(bucket, &key(YOUNG, &id, &revision)).await?,
                read: range_get::presign_whole(bucket, &key(OLD, &id, &revision)).await?,
            };
            results.push(Resolution { actions });
        }
        Ok(Resolutions { results })
    }
}

pub type Proofs = BTreeMap<String, Result<Child, NodeError>>;
pub async fn verify_children(
    proofs: &mut Proofs,
    bucket: &s3::Bucket,
    permits: std::sync::Arc<tokio::sync::Semaphore>,
) {
    let candidates = std::mem::take(proofs);
    let mut running = tokio::task::JoinSet::new();
    let mut pending = candidates.into_iter();
    loop {
        while running.len() < 8 {
            let Some((id, proof)) = pending.next() else {
                break;
            };
            let bucket = bucket.clone();
            let permits = permits.clone();
            running.spawn(async move {
                let verified = match proof {
                    Ok(mut child) if child.etag.is_empty() => {
                        let _permit = permits
                            .acquire_owned()
                            .await
                            .expect("heap HEAD limiter stays open");
                        match child_etag(&bucket, &id, &child).await {
                            Ok(etag) => {
                                child.etag = etag;
                                Ok(child)
                            }
                            Err(error) => Err(error),
                        }
                    }
                    other => other,
                };
                (id, verified)
            });
        }
        let Some(result) = running.join_next().await else {
            break;
        };
        if let Ok((id, proof)) = result {
            proofs.insert(id, proof);
        }
    }
}

/// Young counts only with the reserved length. Any object in the old generation
/// counts: something was promoted there, so it overrides young's absence or
/// wrong length.
async fn child_etag(bucket: &s3::Bucket, id: &str, child: &Child) -> Result<String, NodeError> {
    let reader = crate::object_read::if_present(bucket)
        .map_err(|_| invalid("child_unavailable", "child object verification failed"))?;
    let mut failure = invalid(
        "child_missing",
        "child object is absent from both generations",
    );
    for generation in [YOUNG, OLD] {
        let result = reader
            .head_retrying(key(generation, id, &child.revision))
            .await;
        match result {
            Ok((head, 200))
                if generation == YOUNG
                    && head.content_length.and_then(|n| u64::try_from(n).ok())
                        != Some(child.length) =>
            {
                failure = invalid(
                    "child_length_mismatch",
                    "child object length differs from its reservation",
                );
            }
            Ok((head, 200)) => {
                return head
                    .e_tag
                    .filter(|s| !s.is_empty())
                    .ok_or_else(|| invalid("child_unavailable", "child object has no ETag"));
            }
            Ok((_, 404 | 412)) => {}
            _ => {
                return Err(invalid(
                    "child_unavailable",
                    "child object verification failed",
                ));
            }
        }
    }
    Err(failure)
}

pub fn node_id(height: u64, version: u64, token: &[u8], length: u64) -> String {
    format!(
        "n-{}/v.{}/t.{}/d_{}/b.{}",
        lexidecimal::encode(&!BigInt::from(height)),
        lexidecimal::encode(&BigInt::from(version)),
        lexidecimal::encode(&BigInt::from(token.len())),
        event::digest(token),
        lexidecimal::encode(&BigInt::from(length))
    )
}
pub fn retainer(flow: &str, viewpoint: &Viewpoint) -> String {
    format!(
        "_a_{flow}/v.{}/e.{}",
        lexidecimal::encode(&0.into()),
        viewpoint.lexidecimal()
    )
}

/// What every one of a Flow's leasing windows starts with.
fn leasing_windows(flow: &str) -> String {
    format!("_w_{flow}/v.{}/s.", lexidecimal::encode(&0.into()))
}
pub fn leasing_window(flow: &str, strength: &[u8]) -> String {
    leasing_windows(flow) + &lexidecimal::hex(strength)
}
/// The leasing windows of a Flow that are weaker than `floor` and outside every one of
/// `bands`, as ranges of keys.
pub(crate) fn releasable(flow: &str, floor: &[u8], mut bands: Vec<Leases>) -> Vec<Range<String>> {
    bands.sort_by(|a, b| a.min.cmp(&b.min));
    let end = leasing_window(flow, floor);
    let mut start = leasing_windows(flow);
    let mut ranges = vec![];
    for band in bands {
        let next = leasing_window(flow, &band.min).min(end.clone());
        if start < next {
            ranges.push(start.clone()..next);
        }
        // The least key after that of its strongest.
        start = start.max(leasing_window(flow, &band.max) + "\0");
    }
    if start < end {
        ranges.push(start..end);
    }
    ranges
}

/// What a branch without a marker holds its source with.
pub fn branch_holder(destination: &str) -> String {
    format!("_f_{destination}")
}
pub fn branch_of(holder: &str) -> Result<&str> {
    let destination = holder.strip_prefix("_f_");
    destination.ok_or_else(|| anyhow::anyhow!("no branch has the lock of {holder:?}"))
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Node {
    pub context: BTreeMap<String, String>,
    pub id: String,
    pub length: u64,
    pub edges: BTreeSet<String>,
}
impl Node {
    pub fn validate(&self) -> Result<()> {
        ensure!(
            canonical_context(&self.context)? == self.context,
            "noncanonical node context"
        );
        ensure!(
            node_length(&self.id)? == self.length,
            "a node's id has another length"
        );
        let height = node_height(&self.id)?;
        for edge in &self.edges {
            node_length(edge)?;
            ensure!(node_height(edge)? < height, "invalid edge height");
        }
        Ok(())
    }
}

/// How long the content of a node is by its id, which has to be a valid one.
pub fn node_length(id: &str) -> Result<u64> {
    let parts: Vec<_> = id.split('/').collect();
    let [_, version, size, digest, length] = parts[..] else {
        anyhow::bail!("invalid node id");
    };
    node_height(id)?;
    ensure!(
        version == format!("v.{}", lexidecimal::encode(&0.into())),
        "invalid node version"
    );
    let natural = |part: &str, prefix: &str| {
        let value = lexidecimal::decode(part.strip_prefix(prefix)?).ok()?;
        u64::try_from(value).ok().filter(|n| *n <= i64::MAX as u64)
    };
    ensure!(natural(size, "t.").is_some(), "invalid token size");
    ensure!(
        digest.strip_prefix("d_").is_some_and(|digest| {
            let hex = |b: u8| b.is_ascii_digit() || (b'a'..=b'f').contains(&b);
            digest.len() == 96 && digest.bytes().all(hex)
        }),
        "invalid derived subkey"
    );
    natural(length, "b.").ok_or_else(|| anyhow::anyhow!("invalid content length"))
}

pub fn node_height(id: &str) -> Result<BigInt> {
    let encoded = id
        .split('/')
        .next()
        .and_then(|s| s.strip_prefix("n-"))
        .ok_or_else(|| anyhow::anyhow!("missing height"))?;
    let n = lexidecimal::decode(encoded)?;
    ensure!(
        n < 0.into() && lexidecimal::encode(&n) == encoded,
        "invalid complemented height"
    );
    Ok(!n)
}

pub fn valid_revision(revision: &str) -> Result<()> {
    let uuid = uuid::Uuid::parse_str(revision)?;
    ensure!(
        uuid.get_version_num() == 4
            && uuid.get_variant() == uuid::Variant::RFC4122
            && uuid.to_string() == revision,
        "invalid node revision"
    );
    Ok(())
}
pub fn key(generation: &str, id: &str, revision: &str) -> String {
    format!("{generation}{id}/{revision}")
}
#[derive(Clone, Debug)]
pub struct Allocation {
    pub context: BTreeMap<String, String>,
    pub edges: BTreeSet<String>,
    pub id: String,
    pub length: u64,
    pub retainers: BTreeSet<String>,
    pub revision: String,
}
impl Allocation {
    fn validate(&self) -> Result<()> {
        Node {
            context: self.context.clone(),
            id: self.id.clone(),
            length: self.length,
            edges: self.edges.clone(),
        }
        .validate()?;
        ensure!(!self.retainers.is_empty(), "no retainer for reserved node");
        valid_revision(&self.revision)
    }
}
#[derive(Clone, Debug)]
pub struct Command {
    /// Flows whose staging areas hold some of the nodes, and their next Viewpoints.
    pub stages: BTreeMap<String, Viewpoint>,
    pub reserved: String,
    pub nodes: Vec<Allocation>,
    pub children: BTreeMap<String, Child>,
}
impl Command {
    pub fn validate(&self) -> Result<()> {
        for flow in self.stages.keys() {
            event::valid_flow(flow)?;
        }
        ensure!(!self.nodes.is_empty(), "empty heap reservation command");
        time::OffsetDateTime::parse(
            &self.reserved,
            &time::format_description::well_known::Rfc3339,
        )?;
        let mut ids = std::collections::BTreeSet::new();
        for node in &self.nodes {
            node.validate()?;
            ensure!(ids.insert(&node.id), "duplicate reserved node");
        }
        Ok(())
    }
}

pub struct Reserved {
    pub context: BTreeMap<String, String>,
    pub id: String,
    pub revision: String,
    pub length: u64,
    pub write: bool,
    pub preview: bool,
}
#[derive(Default)]
pub struct Outcome {
    pub retainers: BTreeMap<usize, RetainerError>,
    pub errors: BTreeMap<usize, NodeError>,
    pub results: BTreeMap<usize, Reserved>,
}
#[derive(Serialize)]
pub struct Actions {
    pub write: Option<Access>,
    pub preview: Option<Access>,
    pub read: Access,
}
#[derive(Serialize)]
pub struct NodeResult {
    #[serde(serialize_with = "crate::json0::serialize_text")]
    pub revision: String,
    pub actions: Actions,
}
#[derive(Serialize)]
pub struct Response {
    pub retainers: Option<BTreeMap<usize, RetainerError>>,
    pub errors: Option<BTreeMap<usize, NodeError>>,
    pub results: Option<BTreeMap<usize, NodeResult>>,
}
impl Outcome {
    pub async fn actions(self, bucket: &s3::Bucket) -> Result<Response> {
        let mut results = BTreeMap::new();
        for (index, node) in self.results {
            let young = key(YOUNG, &node.id, &node.revision);
            let actions = Actions {
                write: if node.write {
                    Some(
                        range_get::presign_write(bucket, &young, node.length, &node.context)
                            .await?,
                    )
                } else {
                    None
                },
                preview: if node.preview {
                    Some(range_get::presign_whole(bucket, &young).await?)
                } else {
                    None
                },
                read: range_get::presign_whole(bucket, &key(OLD, &node.id, &node.revision)).await?,
            };
            let revision = node.revision;
            results.insert(index, NodeResult { revision, actions });
        }
        Ok(Response {
            retainers: (!self.retainers.is_empty()).then_some(self.retainers),
            errors: (!self.errors.is_empty()).then_some(self.errors),
            results: (!results.is_empty()).then_some(results),
        })
    }
}

#[cfg(test)]
pub(crate) mod tests {
    use super::*;
    use base64::Engine;
    pub(crate) fn seeded(flows: &[&str]) -> Result<crate::timeline::State> {
        let markers = flows
            .iter()
            .map(|flow| (flow.to_string(), marker("1")))
            .collect();
        // These WAL tests replay the UserSpace database in isolation.
        let commands = vec![event::FlowCommand { markers }];
        let mut writer = crate::turso::wal::Writer::open(crate::turso::State::genesis()?)?;
        let edit = writer.prepare(&0u8.into(), None, &commands)?;
        let mut replay = crate::timeline::State::default();
        replay.apply_entry(1u8.into(), &event::encode_wal(commands, edit)?)?;
        Ok(replay)
    }
    fn marker(viewpoint: &str) -> event::Marker {
        event::Marker {
            leases: None,
            covers: "0".into(),
            viewpoint: viewpoint.into(),
            blob: vec![],
            sha384: event::digest(&[]),
            context: Default::default(),
            edges: Default::default(),
            verified: Default::default(),
        }
    }
    pub(crate) fn stage(flow: &str, viewpoint: Viewpoint) -> Retainer {
        let flow = flow.into();
        Retainer::Stage { flow, viewpoint }
    }
    /// Nodes that one retainer is to hold.
    pub(crate) fn held(retainer: Retainer, nodes: Vec<Node>) -> Request {
        let roots = BTreeSet::from([0]);
        let nodes = nodes.into_iter().map(|node| Rooted {
            roots: roots.clone(),
            node,
            known: false,
            stated: Default::default(),
        });
        Request {
            retainers: vec![retainer],
            nodes: nodes.map(Ok).collect(),
            proofs: BTreeMap::new(),
        }
    }
    pub(crate) fn request(flow: &str, token: &[u8], length: u64) -> Request {
        let token = format!(
            "0*{}",
            base64::engine::general_purpose::URL_SAFE_NO_PAD.encode(token)
        );
        Request::parse(serde_json::json!({"retainers":[[0,"stage",{"flow":flow,"viewpoint":"0x1"}]],"nodes":[{"roots":[0],"auth":[0,0,token],"length":length,"edges":[]}]}).to_string().as_bytes(),&Limits::default()).unwrap()
    }
    #[test]
    fn ordered_node_ids_and_per_node_validation() {
        let child = node_id(0, 0, b"child", 0);
        let parent = node_id(1, 0, b"parent", 0);
        assert!(parent < child);
        assert_ne!(node_id(0, 0, b"child", 1), child);
        assert!(retainer("snow-flow", &Viewpoint::first()) < child);
        assert!(marker_retainer("snow-flow", &Viewpoint::first()) < child);
        Node {
            context: Default::default(),
            id: child,
            edges: BTreeSet::new(),
            length: 0,
        }
        .validate()
        .unwrap();
        assert!(request("f", &[42; 64], 1).nodes[0].is_ok());
        assert_eq!(
            request("f", &[42; 65], 1).nodes[0]
                .as_ref()
                .unwrap_err()
                .code,
            "token_limit"
        );
        let request=Request::parse(br#"{"retainers":[[0,"stage",{"flow":"f","viewpoint":"0x1"}]],"nodes":[{"roots":[0],"auth":[1,0,"0*"],"length":0,"edges":[]},{"roots":[0],"auth":[0,1,"0*"],"length":0,"edges":[]},{"roots":[0],"auth":[0,0,"0*"],"length":0,"edges":["edge"]},{"roots":[0],"auth":[0,0,"secret-not-json0"],"length":0,"edges":[]}]}"#,&Limits::default()).unwrap();
        assert_eq!(
            request
                .nodes
                .iter()
                .skip(1)
                .map(|n| n.as_ref().unwrap_err().code)
                .collect::<Vec<_>>(),
            ["unsupported_version", "invalid_node", "invalid_node"]
        );
    }

    /// The UserSpace database that `state` has, in a file of its own.
    fn copy(state: &crate::timeline::State) -> Result<crate::turso::State> {
        crate::turso::State::from_image(&state.database.as_ref().unwrap().image()?)
    }

    #[test]
    fn heap_frames_reconstruct_without_tokens_and_reject_false_commands() -> Result<()> {
        let secret = b"heap-test-secret-only-the-client-knows-92741";
        let mut missing = request("missing", secret, 128);
        missing.retainers = vec![stage("missing", Viewpoint::first().next())];
        let mut request = request("f", secret, 128);
        let mut recovered = seeded(&["f"])?;
        let mut writer = crate::turso::wal::Writer::resume(copy(&recovered)?)?;
        let (captured, outcome) =
            writer.prepare_heap(&recovered.milestone, recovered.head.as_deref(), &missing)?;
        assert!(captured.is_none());
        assert_eq!(outcome.retainers[&0].code, "viewpoint_mismatch");
        assert_eq!(outcome.errors[&0].code, "invalid_root");
        request.retainers = vec![stage("f", Viewpoint::first().next())];
        let (captured, outcome) =
            writer.prepare_heap(&recovered.milestone, recovered.head.as_deref(), &request)?;
        assert_eq!(outcome.results.len(), 1);
        let (command, edit) = captured.unwrap();
        let bytes = event::encode_wal(vec![], edit)?;
        let envelopes = crate::envbuf::all(crate::event::envelope(&bytes)?.content)?;
        assert_eq!(envelopes.len(), 2);
        assert_eq!(crate::event::envelope(&bytes)?.end, bytes.len());
        assert!(event::blob_ranges(&bytes)?.is_empty());
        assert!(!bytes.windows(secret.len()).any(|w| w == secret));
        let before = copy(&recovered)?;
        recovered.apply_entry(2u8.into(), &bytes)?;
        let state = recovered.database.as_ref().unwrap();
        assert!(!state.image()?.windows(secret.len()).any(|w| w == secret));
        assert_eq!(recovered.latest("f")?, Some(Viewpoint::first()));
        let event::Entry::Wal { edit, .. } = event::decode_entry(&bytes)? else {
            unreachable!()
        };
        let logical = crate::turso::State::ingest_logical(&before, &edit.logical)?;
        assert_eq!(logical.image()?, state.image()?);
        state.verify_heap(&before, &command)?;
        for fault in 0..4 {
            let mut command = command.clone();
            match fault {
                0 => command.nodes[0].length += 1,
                1 => command.reserved = "2000-01-01T00:00:00Z".into(),
                2 => {
                    command.nodes[0]
                        .context
                        .insert("changed".into(), "metadata".into());
                }
                _ => {
                    command.stages.insert("f".into(), Viewpoint::first());
                }
            }
            assert!(state.verify_heap(&before, &command).is_err());
        }
        Ok(())
    }

    /// A Flow that a reservation creates has no CommitMarker until its first commit, which
    /// keeps its revision and queues the sweep of what was staged.
    #[test]
    fn a_reservation_creates_its_flow() -> Result<()> {
        let mut stager = crate::timeline::State::default().into_stager();
        let mut replay = crate::timeline::State::default();
        let mut refused = request("f", b"node", 1);
        refused.retainers = vec![stage("f", Viewpoint::first().next())];
        assert!(stager.prepare_heap(&refused)?.0.is_none());
        refused.retainers = vec![stage("f", Viewpoint::first())];
        refused.nodes = vec![Err(NodeError {
            code: "invalid_node",
            message: "",
        })];
        assert!(stager.prepare_heap(&refused)?.0.is_none());

        let (prepared, _) = stager.prepare_heap(&request("f", b"node", 1))?;
        replay.apply_entry(1u8.into(), prepared.unwrap().bytes())?;
        let staged = copy(&replay)?;
        let revision = staged.flow_revision("f")?;
        assert!(revision.is_some());
        assert_eq!((staged.latest("f")?, replay.latest("f")?), (None, None));
        assert_eq!(stager.expected("f")?, Viewpoint::first());

        let markers = [("f".into(), marker("1"))].into();
        let commit = stager.prepare(vec![event::FlowCommand { markers }])?;
        replay.apply_entry(2u8.into(), commit.bytes())?;
        let committed = copy(&replay)?;
        assert_eq!(committed.latest("f")?, Some(Viewpoint::first()));
        assert_eq!(committed.flow_revision("f")?, revision);
        assert!(committed.sweeping_task(&crate::cleanup::Task {
            flow: "f".into(),
            viewpoint: Viewpoint::first().decimal(),
        })?);
        Ok(())
    }

    /// Each accepted node is held by all that it names. A retainer is judged by what is
    /// published, whatever else the request asks for, and refuses the nodes that name it.
    #[test]
    fn nodes_are_held_by_every_retainer_they_name() -> Result<()> {
        use serde_json::json;
        let parse = |retainers: serde_json::Value, roots: &[serde_json::Value]| {
            let nodes = roots.iter().enumerate().map(|(n, roots)| {
                let token =
                    crate::json0::encode_scalar(&crate::json0::Scalar::Bytes(vec![n as u8]));
                json!({ "roots": roots, "auth": [0, 0, token.unwrap()], "length": 1, "edges": [] })
            });
            let nodes: Vec<_> = nodes.collect();
            let body = json!({ "retainers": retainers, "nodes": nodes }).to_string();
            Request::parse(body.as_bytes(), &Limits::default())
        };
        let mut stager = seeded(&["f"])?.summarized()?.into_stager();
        let retainers = json!([
            [0, "stage", { "flow": "F", "viewpoint": "0x2" }],
            [0, "lease", { "flow": "f", "strength": "0*" }],
            [0, "lease", { "flow": "f", "strength": "0*Bw" }],
            [0, "stage", { "flow": "new", "viewpoint": "0x1" }],
            [0, "lease", { "flow": "new", "strength": "0*Bw" }],
            [0, "stage", { "flow": "f", "viewpoint": "0x1" }],
        ]);
        let roots = [
            json!([0, 1, 1]),
            json!([2]),
            json!([4]),
            json!([0, 5]),
            json!([]),
            json!([6]),
            json!([3]),
        ];
        let (prepared, outcome) = stager.prepare_heap(&parse(retainers.clone(), &roots)?)?;
        let codes = |outcome: &Outcome| {
            let retainers = outcome.retainers.iter().map(|(at, e)| (*at, e.code));
            let errors = outcome.errors.iter().map(|(at, e)| (*at, e.code));
            (retainers.collect::<Vec<_>>(), errors.collect::<Vec<_>>())
        };
        let expected = (
            vec![(4, "flow_not_found"), (5, "viewpoint_mismatch")],
            vec![
                (2, "invalid_root"),
                (3, "invalid_root"),
                (4, "no_roots"),
                (5, "invalid_root"),
            ],
        );
        assert_eq!(codes(&outcome), expected);
        let next = serde_json::to_value(&outcome.retainers[&5])?;
        assert_eq!(next["next"], json!({ "viewpoint": "0x2" }));
        assert!(prepared.is_some());
        // The Flow is there now, so its lease is valid. That alone adds an edge.
        let repeat = parse(retainers, &[json!([0, 1]), json!([2, 4])])?;
        let (prepared, outcome) = stager.prepare_heap(&repeat)?;
        assert_eq!(codes(&outcome).0, [(5, "viewpoint_mismatch")]);
        assert!(outcome.errors.is_empty() && prepared.is_some());
        assert!(stager.prepare_heap(&repeat)?.0.is_none());
        let snapshot = prepared.unwrap().snapshot().unwrap();
        let state = crate::turso::State::at(snapshot.view.clone())?;
        let stage = retainer("f", &Viewpoint::first().next());
        let held = [
            vec![stage, leasing_window("f", &[])],
            vec![leasing_window("f", &[7]), leasing_window("new", &[7])],
        ];
        for (rooted, held) in repeat.nodes.iter().zip(&held) {
            let id = &rooted.as_ref().unwrap().node.id;
            for retainer in held {
                assert!(state.heap_edge(id, retainer)?, "{retainer}");
            }
        }
        let edges = held.iter().flatten().count() as u64;
        assert_eq!(state.heap_counts()?["userspace_edges"], edges + 1);

        // So is one that the request names twice, by all that either names.
        let leases = ["f", "new"].map(|f| json!([0, "lease", { "flow": f, "strength": "0*Bw" }]));
        let mut twice = parse(json!(leases), &[json!([0])])?;
        let mut again = twice.nodes[0].as_ref().unwrap().clone();
        again.roots = [1].into();
        twice.nodes.push(Ok(again));
        let snapshot = stager.prepare_heap(&twice)?.0.unwrap().snapshot().unwrap();
        let state = crate::turso::State::at(snapshot.view.clone())?;
        let id = &twice.nodes[0].as_ref().unwrap().node.id;
        for flow in ["f", "new"] {
            assert!(state.heap_edge(id, &leasing_window(flow, &[7]))?, "{flow}");
        }

        // A Flow that has been compacted tells how strong a lease must be.
        let raised = state.writable()?;
        let raise = "INSERT INTO flow_compactions(flow,viewpoint,finished,floor) VALUES('f','0','0',x'0700')";
        raised.connection().execute(raise)?;
        let lease = |strength| json!([0, "lease", { "flow": "f", "strength": strength }]);
        let leases = json!([lease("0*Bw"), lease("0*BwA"), lease("0*CA")]);
        let (_, outcome) = raised.plan_heap(&parse(leases, &[])?)?;
        assert_eq!(codes(&outcome).0, [(0, "lease_too_weak")]);
        let refusal = serde_json::to_value(&outcome.retainers[&0])?;
        assert_eq!(refusal["strength"], "0*BwA");

        let long = crate::json0::encode_scalar(&crate::json0::Scalar::Bytes(vec![0; 65]))?;
        for malformed in [
            json!([1, "lease", { "flow": "f", "strength": "0*" }]),
            json!([0, "keep", { "flow": "f", "strength": "0*" }]),
            json!([0, "lease", { "flow": "f", "strength": "7" }]),
            json!([0, "lease", { "flow": "f", "viewpoint": "0x2" }]),
            json!([0, "stage", { "flow": "f", "viewpoint": 2 }]),
            json!([0, "stage", { "flow": "", "viewpoint": "0x2" }]),
            lease(&long),
        ] {
            assert!(parse(json!([malformed]), &[]).is_err(), "{malformed}");
        }
        Ok(())
    }

    /// A text as JSON0 has it.
    pub(crate) fn text(value: &str) -> serde_json::Value {
        crate::json0::serialize_text(value, serde_json::value::Serializer).unwrap()
    }

    /// A node that is there already may be held by its pointer alone, if its object is there too.
    /// That allocates nothing, and leaves no more to upload.
    #[test]
    fn a_known_node_is_held_by_its_pointer_alone() -> Result<()> {
        use serde_json::{Value, json};
        let mut stager = seeded(&["f"])?.summarized()?.into_stager();
        let lease = |strength: &str| json!([0, "lease", { "flow": "f", "strength": strength }]);
        let parse = |retainer: Value, edges: Value, more: Value| {
            let mut node =
                json!({ "roots": [0], "auth": [0, 0, "0*Bw"], "length": 1, "edges": edges });
            let more = more.as_object().unwrap().clone();
            node.as_object_mut().unwrap().extend(more);
            let body = json!({ "retainers": [retainer], "nodes": [node] }).to_string();
            Request::parse(body.as_bytes(), &Limits::default())
        };
        // As if HEADs found every object.
        let ask = |stager: &mut crate::timeline::Stager, request: &mut Request| -> Result<_> {
            assert!(request.rests());
            stager.inspect_heap(request)?;
            for child in request.proofs.values_mut().flatten() {
                if child.etag.is_empty() {
                    child.etag = "\"etag\"".into();
                }
            }
            stager.prepare_heap(request)
        };
        let code = |outcome: &Outcome| outcome.errors.get(&0).map(|error| error.code);
        let context = json!({ "context": { "tag": "x" } });
        let other = json!({ "revision": text(&uuid::Uuid::new_v4().to_string()) });
        let mut unknown = parse(lease("0*Bw"), Value::Null, other)?;
        let (prepared, outcome) = ask(&mut stager, &mut unknown)?;
        assert!(prepared.is_none() && code(&outcome) == Some("node_unknown"));
        let whole = parse(lease("0*Bw"), json!([]), context.clone())?;
        let (_, outcome) = stager.prepare_heap(&whole)?;
        let revision = json!({ "revision": text(&outcome.results[&0].revision) });
        let known = |strength| parse(lease(strength), Value::Null, revision.clone());
        let (prepared, outcome) = stager.prepare_heap(&known("0*CA")?)?;
        assert!(prepared.is_none() && code(&outcome) == Some("node_unverified"));
        for error in ["child_missing", "child_length_mismatch"] {
            let mut absent = known("0*CA")?;
            let id = absent.nodes[0].as_ref().unwrap().node.id.clone();
            (absent.proofs).insert(id, Err(invalid(error, "found by a HEAD")));
            let (prepared, outcome) = stager.prepare_heap(&absent)?;
            let expected = error.replace("child", "node");
            assert!(prepared.is_none() && code(&outcome) == Some(&expected));
        }

        let mut request = known("0*CA")?;
        let (prepared, outcome) = ask(&mut stager, &mut request)?;
        assert!(outcome.errors.is_empty() && !outcome.results[&0].write);
        let snapshot = prepared.unwrap().snapshot().unwrap();
        let state = crate::turso::State::at(snapshot.view.clone())?;
        let node = &request.nodes[0].as_ref().unwrap().node;
        let row = state.heap_node(&node.id)?.unwrap();
        assert_eq!((row.etag.as_str(), &*row.context["tag"]), ("\"etag\"", "x"));
        for strength in [[7], [8]] {
            assert!(state.heap_edge(&node.id, &leasing_window("f", &strength))?);
        }
        assert_eq!(state.heap_counts()?["userspace_nodes"], 1);
        // No HEAD is needed again.
        let mut again = known("0*CQ")?;
        stager.inspect_heap(&mut again)?;
        assert_eq!(again.proofs[&node.id].as_ref().unwrap().etag, "\"etag\"");
        // JSON0 has another `0` before a text that starts with one, as some revisions do.
        let zero = "0a5e1b4c-6d2f-4a37-9c81-5b7e3f20d946".to_owned();
        let named = parse(
            lease("0*CA"),
            Value::Null,
            json!({ "revision": format!("0{zero}") }),
        )?;
        let stated = &named.nodes[0].as_ref().unwrap().stated;
        assert_eq!(*stated, [(node.id.clone(), zero.clone())].into());
        let read = Access {
            url: String::new(),
            headers: Default::default(),
        };
        let result = NodeResult {
            revision: zero.clone(),
            actions: Actions {
                write: None,
                preview: None,
                read,
            },
        };
        assert_eq!(
            serde_json::to_value(result)?["revision"],
            format!("0{zero}")
        );
        // What it was reserved with can't be said with it, or be left out.
        let both = json!({ "context": { "tag": "x" }, "revision": revision["revision"] });
        for (edges, more) in [
            (Value::Null, both),
            (Value::Null, json!({})),
            (Value::Null, json!({ "revision": "1" })),
            (Value::Null, json!({ "revision": zero })),
            (json!([]), revision.clone()),
            (json!([{ "auth": [0, 0, "0*"], "length": 1 }]), json!({})),
            (
                json!([{ "auth": [0, 0, "0*"], "length": 1, "revision": "1" }]),
                json!({}),
            ),
        ] {
            let named = parse(lease("0*CA"), edges, more)?;
            let error = named.nodes[0].as_ref().err().map(|e| e.code);
            assert_eq!(error, Some("invalid_node"));
        }
        let whole = json!({ "retainers": [lease("0*CA")], "nodes": [{ "roots": [0], "auth": [0, 0, "0*Bw"], "length": 1 }] });
        let whole = Request::parse(whole.to_string().as_bytes(), &Limits::default())?;
        assert!(whole.nodes[0].is_err());
        Ok(())
    }

    #[test]
    fn repeated_heap_histories_have_identical_logical_and_physical_images() -> Result<()> {
        let mut recovered = seeded(&["f-0", "f-1", "f-2", "f-3"])?;
        let mut writer = crate::turso::wal::Writer::resume(copy(&recovered)?)?;
        let mut parent = recovered.head.clone();
        for step in 0..40u32 {
            let n = step % 11;
            let node = Node {
                context: BTreeMap::from([
                    ("owner".into(), format!("owner-{n}")),
                    ("tag".into(), format!("0x{n:x}")),
                ]),
                id: node_id(
                    0,
                    0,
                    format!("history-client-token-{n}").as_bytes(),
                    n as u64,
                ),
                edges: BTreeSet::new(),
                length: n as u64,
            };
            let flow = format!("f-{}", step % 4);
            let stage = stage(&flow, Viewpoint::first().next());
            let request = held(stage, vec![node.clone(), node]);
            let base = num_bigint::BigUint::from(step + 1);
            let (captured, outcome) = writer.prepare_heap(&base, parent.as_deref(), &request)?;
            assert!(outcome.errors.is_empty());
            assert_eq!(outcome.results.len(), 2);
            let (command, edit) = captured.unwrap();
            let before = copy(&recovered)?;
            let logical = crate::turso::State::ingest_logical(&before, &edit.logical)?;
            let bytes = event::encode_wal(vec![], edit)?;
            recovered.apply_entry((step + 2).into(), &bytes)?;
            let state = recovered.database.as_ref().unwrap();
            state.verify_heap(&before, &command)?;
            assert!(
                logical.image()? == state.image()?,
                "heap history step {step}"
            );
            parent = Some(event::entry_digest(&bytes)?);
        }
        Ok(())
    }
    #[test]
    fn authenticated_edges_enforce_height_degree_and_child_limits() {
        use serde_json::{Value, json};
        let revision = text(&uuid::Uuid::new_v4().to_string());
        let long = |auth: Value, length: u64| json!({ "auth": auth, "length": length, "revision": revision });
        let edge = |auth| long(auth, 1);
        let auth = |h: u64, token: &[u8]| {
            serde_json::json!([
                h,
                0,
                format!(
                    "0*{}",
                    base64::engine::general_purpose::URL_SAFE_NO_PAD.encode(token)
                )
            ])
        };
        let parse = |edges: serde_json::Value| {
            Request::parse(serde_json::json!({"retainers":[[0,"stage",{"flow":"f","viewpoint":"0x1"}]],"nodes":[{"roots":[0],"auth":auth(2,b"parent"),"length":1,"edges":edges}]}).to_string().as_bytes(),&Limits {max_degree:2,..Limits::default()}).unwrap()
        };
        let edges = serde_json::json!([
            edge(auth(0, b"a")),
            edge(auth(1, b"b")),
            edge(auth(0, b"a"))
        ]);
        assert_eq!(parse(edges).nodes[0].as_ref().unwrap().node.edges.len(), 2);
        // Another length makes another node.
        let edges = json!([edge(auth(0, b"a")), long(auth(0, b"a"), 2)]);
        assert_eq!(parse(edges).nodes[0].as_ref().unwrap().node.edges.len(), 2);
        for (edges, code) in [
            (
                json!([
                    edge(auth(0, b"a")),
                    edge(auth(0, b"b")),
                    edge(auth(0, b"c"))
                ]),
                "degree_limit",
            ),
            (json!([edge(auth(2, b"a"))]), "invalid_height"),
            (json!([edge(auth(3, b"a"))]), "invalid_height"),
            (json!([edge(auth(0, &[42; 65]))]), "token_limit"),
            (json!([edge(json!([0, 1, "0*"]))]), "unsupported_version"),
            (json!([edge(json!([0, 0, "bad-secret"]))]), "invalid_node"),
            (
                json!([{ "auth": auth(0, b"a"), "revision": revision }]),
                "invalid_node",
            ),
            (json!([long(auth(0, b"a"), 1u64 << 63)]), "invalid_length"),
        ] {
            assert_eq!(parse(edges).nodes[0].as_ref().unwrap_err().code, code);
        }
    }
}
