//! Token-free heap reservations. Raw authentication material stops at this boundary.
use crate::object_read::Retrying;
use crate::{
    event,
    lexidecimal::{self, Viewpoint},
    range_get::{self, Access},
};
use anyhow::{Result, ensure};
use num_bigint::BigInt;
use serde::{Deserialize, Serialize};
use std::collections::{BTreeMap, BTreeSet};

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
            Refusal::Strength { .. } => {
                ("lease_too_weak", "lease is weaker than the Flow's strength")
            }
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
    edges: Vec<WireEdge>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub struct WireEdge {
    auth: Auth,
}
fn authenticate(auth: Auth, limits: &Limits) -> Result<(u64, String), NodeError> {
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
    Ok((height, node_id(height, version, &token)))
}
pub fn authenticate_edges(
    wire: Vec<WireEdge>,
    limits: &Limits,
    parent_height: Option<u64>,
) -> Result<BTreeSet<String>, NodeError> {
    let mut edges = BTreeSet::new();
    for edge in wire {
        let (height, id) = authenticate(edge.auth, limits)?;
        if parent_height.is_some_and(|p| height >= p) {
            return Err(invalid(
                "invalid_height",
                "parent height must exceed every child height",
            ));
        }
        edges.insert(id);
        if edges.len() > limits.max_degree {
            return Err(invalid(
                "degree_limit",
                "node degree exceeds the service limit",
            ));
        }
    }
    Ok(edges)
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
                let wire: WireNode = serde_json::from_value(value).map_err(|_| {
                    invalid("invalid_node", "invalid node fields or authentication")
                })?;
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
                let (height, id) = authenticate(wire.auth, limits)?;
                let edges = authenticate_edges(wire.edges, limits, Some(height))?;
                if wire.length > i64::MAX as u64 {
                    return Err(invalid(
                        "invalid_length",
                        "content length exceeds the database integer range",
                    ));
                }
                let node = Node {
                    context,
                    id,
                    length: wire.length,
                    edges,
                };
                Ok(Rooted { roots, node })
            })
            .collect();
        Ok(Self {
            retainers,
            nodes,
            proofs: BTreeMap::new(),
        })
    }
    pub async fn verify_children(
        &mut self,
        bucket: &s3::Bucket,
        permits: std::sync::Arc<tokio::sync::Semaphore>,
    ) {
        verify_children(&mut self.proofs, bucket, permits).await;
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

pub fn node_id(height: u64, version: u64, token: &[u8]) -> String {
    format!(
        "n-{}/v.{}/t.{}/d_{}",
        lexidecimal::encode(&!BigInt::from(height)),
        lexidecimal::encode(&BigInt::from(version)),
        lexidecimal::encode(&BigInt::from(token.len())),
        event::digest(token)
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
/// The leasing windows of a Flow that are weaker than `strength`, as a range of keys.
pub(crate) fn weaker_windows(flow: &str, strength: &[u8]) -> std::ops::Range<String> {
    leasing_windows(flow)..leasing_window(flow, strength)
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
        let parts: Vec<_> = self.id.split('/').collect();
        ensure!(
            parts.len() == 4
                && parts[0].starts_with("n-")
                && parts[1] == format!("v.{}", lexidecimal::encode(&0.into())),
            "invalid node id"
        );
        let height = node_height(&self.id)?;
        for edge in &self.edges {
            Node {
                context: Default::default(),
                id: edge.clone(),
                length: 0,
                edges: BTreeSet::new(),
            }
            .validate()?;
            ensure!(node_height(edge)? < height, "invalid edge height");
        }
        let size = parts[2]
            .strip_prefix("t.")
            .ok_or_else(|| anyhow::anyhow!("missing token size"))?;
        let size = lexidecimal::decode(size)?;
        ensure!(
            size >= 0.into() && format!("t.{}", lexidecimal::encode(&size)) == parts[2],
            "invalid token size"
        );
        let digest = parts[3]
            .strip_prefix("d_")
            .ok_or_else(|| anyhow::anyhow!("missing derived subkey"))?;
        ensure!(
            digest.len() == 96
                && digest
                    .bytes()
                    .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b)),
            "invalid derived subkey"
        );
        ensure!(self.length <= i64::MAX as u64, "invalid content length");
        Ok(())
    }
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
            results.insert(index, NodeResult { actions });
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
            .map(|flow| (flow.to_string(), covering("1", None)))
            .collect();
        // These WAL tests replay the UserSpace database in isolation.
        let commands = vec![event::FlowCommand { markers }];
        let mut writer = crate::turso::wal::Writer::open(crate::turso::State::genesis(
            crate::reservoir::Reservoir::Basin,
        )?)?;
        let edit = writer.prepare(&0u8.into(), None, &commands)?;
        let mut replay = crate::timeline::State::default();
        replay.apply_entry(1u8.into(), &event::encode_wal(commands, edit)?)?;
        Ok(replay)
    }
    fn covering(viewpoint: &str, covers: Option<&str>) -> event::Marker {
        event::Marker {
            covers: covers.map(Into::into),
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
        let child = node_id(0, 0, b"child");
        let parent = node_id(1, 0, b"parent");
        assert!(parent < child);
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

        let markers = [("f".into(), covering("1", None))].into();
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
        let mut stager = seeded(&["f"])?.into_stager();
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

        // A Flow that has become stronger tells how strong a lease must be.
        let markers = [("f".into(), covering("2", Some("1")))].into();
        stager.prepare(vec![event::FlowCommand { markers }])?;
        let task = crate::cleanup::Task {
            flow: "f".into(),
            viewpoint: "2".into(),
        };
        let then = crate::cleanup::Then::Raise(vec![7, 0]);
        stager.prepare_cleanup(crate::cleanup::Command {
            tasks: vec![crate::cleanup::Sweep { task, then }],
            erased: vec![],
            detaching: vec![],
            freed_at: crate::cleanup::now()?,
            edge_limit: 16,
        })?;
        let lease = |strength| json!([0, "lease", { "flow": "f", "strength": strength }]);
        let leases = json!([lease("0*Bw"), lease("0*BwA"), lease("0*CA")]);
        let (_, outcome) = stager.prepare_heap(&parse(leases, &[])?)?;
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
                id: node_id(0, 0, format!("history-client-token-{n}").as_bytes()),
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
        use base64::Engine;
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
        let edges =
            serde_json::json!([{"auth":auth(0,b"a")},{"auth":auth(1,b"b")},{"auth":auth(0,b"a")}]);
        assert_eq!(parse(edges).nodes[0].as_ref().unwrap().node.edges.len(), 2);
        for (edges, code) in [
            (
                serde_json::json!([{"auth":auth(0,b"a")},{"auth":auth(0,b"b")},{"auth":auth(0,b"c")}]),
                "degree_limit",
            ),
            (serde_json::json!([{"auth":auth(2,b"a")}]), "invalid_height"),
            (serde_json::json!([{"auth":auth(3,b"a")}]), "invalid_height"),
            (
                serde_json::json!([{"auth":auth(0,&[42;65])}]),
                "token_limit",
            ),
            (
                serde_json::json!([{"auth":[0,1,"0*"]}]),
                "unsupported_version",
            ),
            (
                serde_json::json!([{"auth":[0,0,"bad-secret"]}]),
                "invalid_node",
            ),
        ] {
            assert_eq!(parse(edges).nodes[0].as_ref().unwrap_err().code, code);
        }
    }
}
