//! Postorder marking and restartable, revision-scoped promotion.
use crate::object_read::Retrying;
use crate::{
    cleanup::{PAGE, USERSPACE},
    heap,
    lexidecimal::Viewpoint,
    rows::Changes,
    store::{Draft, Read, Record, Scan, texts},
};
use anyhow::{Context, Result, ensure};
use num_bigint::BigUint;
use std::collections::BTreeSet;
use tracing::Instrument;

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Task {
    pub flow: String,
    pub revision: uuid::Uuid,
    pub viewpoint: String,
    pub upstream: BigUint,
}
pub(crate) fn upstream_key(upstream: &BigUint) -> String {
    crate::lexidecimal::encode(&num_bigint::BigInt::from(upstream.clone()))
}
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Node {
    pub id: String,
    pub revision: String,
    pub etag: String,
    pub length: u64,
}
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct Command {
    pub tasks: Vec<Task>,
    pub marked: Vec<Node>,
    pub promoted: Vec<Node>,
    pub signed: Vec<ConfirmedSign>,
    pub at: String,
}
#[derive(Debug, PartialEq, Eq)]
pub struct Work {
    pub marking: Command,
    pub promote: Vec<Node>,
    pub ready: Vec<Task>,
}
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ConfirmedSign {
    task: Task,
}
impl ConfirmedSign {
    pub(crate) fn task(&self) -> &Task {
        &self.task
    }
    #[cfg(test)]
    pub(crate) fn simulated(task: Task) -> Self {
        Self { task }
    }
}
impl Command {
    pub fn validate(&self) -> Result<()> {
        ensure!(
            self.tasks.len() <= 4096
                && self.marked.len() <= 4096
                && self.promoted.len() <= 4096
                && self.signed.len() <= 4096,
            "promotion batch too large"
        );
        let phases = [
            !self.marked.is_empty(),
            !self.promoted.is_empty(),
            !self.signed.is_empty(),
        ];
        ensure!(
            phases.into_iter().filter(|phase| *phase).count() <= 1,
            "mixed promotion phase"
        );
        time::OffsetDateTime::parse(&self.at, &time::format_description::well_known::Rfc3339)?;
        Ok(())
    }
}
/// A node that nothing has freed, if it still is this allocation.
fn still(rows: &impl Read, node: &Node) -> Result<Option<Record>> {
    let found = rows.get("userspace_nodes", &texts([&node.id]))?;
    let Some(found) = found else { return Ok(None) };
    let same = found.text("revision")? == node.revision && found.text("freed")?.is_empty();
    Ok(same.then_some(found))
}
/// The row of a marking task, if it still waits.
pub(crate) fn queued(rows: &impl Read, task: &Task) -> Result<Option<Record>> {
    let flow = rows.get("flows", &texts([&task.flow]))?;
    let Some(flow) = flow else { return Ok(None) };
    let found = rows.get("marking_tasks", &texts([&task.flow, &task.viewpoint]))?;
    let Some(found) = found else { return Ok(None) };
    let same = flow.text("revision")? == task.revision.to_string()
        && found.text("upstream")? == upstream_key(&task.upstream);
    Ok(same.then_some(found))
}
/// What a marker retains its nodes with.
fn owner(task: &Task) -> Result<String> {
    let viewpoint = Viewpoint::parse(&task.viewpoint)?;
    Ok(heap::marker_retainer(&task.flow, &viewpoint))
}
/// What a step of marking and promotion changes, if anything. Another may have come first, or a node may be
/// another allocation by now. A node comes after all that it retains, and the sign of a marker too.
pub(crate) fn decide(rows: &impl Read, command: &Command) -> Result<Option<Changes>> {
    command.validate()?;
    let mut draft = Draft::over(rows);
    let mut wanted = false;
    for task in &command.tasks {
        wanted |= queued(rows, task)?.is_some();
    }
    for node in command.marked.iter().filter(|_| wanted) {
        if let Some(mut found) = still(&draft, node)?
            && found.text("marked")?.is_empty()
            && !found.text("etag")?.is_empty()
            && USERSPACE.is_ready(&draft, &node.id, "marked")?
        {
            found.set("marked", &command.at)?;
            draft.put(found)?;
        }
    }
    for sign in &command.signed {
        if let Some(task) = queued(&draft, sign.task())?
            && USERSPACE.is_ready(&draft, &owner(sign.task())?, "promoted")?
        {
            draft.delete(&task)?;
        }
    }
    for node in &command.promoted {
        if let Some(mut found) = still(&draft, node)?
            && !found.text("marked")?.is_empty()
            && found.text("promoted")?.is_empty()
            && found.text("etag")? == node.etag
            && USERSPACE.is_ready(&draft, &node.id, "promoted")?
        {
            found.set("promoted", &command.at)?;
            draft.put(found)?;
        }
    }
    let changes = draft.finish();
    Ok((!changes.rows.is_empty()).then_some(changes))
}
impl Node {
    fn of(record: &Record) -> Result<Self> {
        Ok(Self {
            id: record.text("id")?.into(),
            revision: record.text("revision")?.into(),
            etag: record.text("etag")?.into(),
            length: record.int("content_length")?.try_into()?,
        })
    }
}
/// The tasks that wait, those due first first.
fn tasks(rows: &impl Read, limit: usize) -> Result<Vec<Task>> {
    let queue = Scan::of("marking_tasks", "prioritized flow viewpoint")?;
    let mut tasks = vec![];
    for task in rows.first(&queue, limit)? {
        let upstream = crate::lexidecimal::decode(task.text("upstream")?)?;
        let upstream = upstream.to_biguint().context("invalid marking upstream")?;
        ensure!(upstream > 0u8.into(), "marking upstream must be positive");
        let flow = rows.get("flows", &texts([task.text("flow")?]))?;
        let flow = flow.context("missing Flow revision")?;
        tasks.push(Task {
            flow: task.text("flow")?.into(),
            revision: uuid::Uuid::parse_str(flow.text("revision")?)?,
            viewpoint: task.text("viewpoint")?.into(),
            upstream,
        });
    }
    Ok(tasks)
}
/// The nodes that what these tasks are for retains and that aren't marked, each after all below it.
fn unmarked(rows: &impl Read, tasks: &[Task], limit: usize) -> Result<Vec<Node>> {
    let children = |retainer: &str| -> Result<Vec<(String, bool)>> {
        let edges = USERSPACE.held(rows, retainer, usize::MAX)?;
        let nodes = edges.iter().rev().map(|edge| edge.text("node"));
        nodes.map(|node| Ok((node?.to_owned(), false))).collect()
    };
    let (mut found, mut planned) = (vec![], BTreeSet::new());
    for task in tasks {
        let mut stack = children(&owner(task)?)?;
        while let Some((id, expanded)) = stack.pop() {
            if planned.contains(&id) {
                continue;
            }
            let node = rows.get("userspace_nodes", &texts([&id]))?;
            let node = node.context("retained node missing during marking")?;
            ensure!(
                node.text("freed")?.is_empty(),
                "retained node freed during marking"
            );
            if !node.text("marked")?.is_empty() {
                continue;
            }
            if expanded {
                planned.insert(id);
                found.push(Node::of(&node)?);
                if found.len() == limit {
                    return Ok(found);
                }
            } else {
                let nested = children(&id)?;
                stack.push((id, true));
                stack.extend(nested);
            }
        }
    }
    Ok(found)
}
/// Marked nodes to promote, those marked first first, all below which are promoted.
fn promotable(rows: &impl Read, limit: usize) -> Result<Vec<Node>> {
    let (mut found, mut after) = (vec![], texts([""]));
    loop {
        let queue = Scan::of("userspace_nodes", "promoted marked")?.with(texts([""]));
        let page = rows.first(&queue.after(after), PAGE)?;
        let Some(last) = page.last() else {
            return Ok(found);
        };
        after = texts([last.text("marked")?, last.text("id")?]);
        for node in page {
            let id = node.text("id")?;
            if node.text("freed")?.is_empty() && USERSPACE.is_ready(rows, id, "promoted")? {
                found.push(Node::of(&node)?);
                if found.len() == limit {
                    return Ok(found);
                }
            }
        }
    }
}
/// What there is to mark, to promote, and to sign. Only its bounded postorder is submitted, and the event checks
/// that again.
pub fn scan(
    snapshot: &crate::timeline::Snapshot,
    task_limit: usize,
    node_limit: usize,
) -> Result<Work> {
    let rows = crate::turso::Rows::of(snapshot.view.connect()?);
    look(&rows, task_limit, node_limit)
}
fn look(rows: &impl Read, task_limit: usize, node_limit: usize) -> Result<Work> {
    ensure!(
        (1..=4096).contains(&task_limit) && (1..=4096).contains(&node_limit),
        "invalid marking limits"
    );
    let tasks = tasks(rows, task_limit)?;
    let mut ready = vec![];
    for task in &tasks {
        if USERSPACE.is_ready(rows, &owner(task)?, "promoted")? {
            ready.push(task.clone());
        }
    }
    Ok(Work {
        promote: promotable(rows, node_limit)?,
        ready,
        marking: Command {
            marked: unmarked(rows, &tasks, node_limit)?,
            tasks,
            at: crate::cleanup::now()?,
            ..Default::default()
        },
    })
}
pub async fn confirm_signs(
    bucket: &s3::Bucket,
    tasks: Vec<Task>,
    concurrency: usize,
) -> Vec<ConfirmedSign> {
    let mut pending = tasks.into_iter();
    let mut running = tokio::task::JoinSet::new();
    let mut confirmed = Vec::new();
    loop {
        while running.len() < concurrency.max(1) {
            let Some(task) = pending.next() else {
                break;
            };
            let bucket = bucket.clone();
            running.spawn(
                async move {
                    let result = async {
                        crate::epilogue::confirm_flow_sign(
                            &bucket,
                            (&task.flow, &task.revision),
                            &Viewpoint::parse(&task.viewpoint)?,
                            &task.upstream,
                        )
                        .await
                    }
                    .await;
                    match result {
                        Ok(()) => Some(ConfirmedSign { task }),
                        Err(error) => {
                            tracing::warn!(%error,"PromotionSign deferred");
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
        if let Ok(Some(sign)) = result {
            confirmed.push(sign);
        }
    }
    confirmed
}
/// Presence is the whole check: the ETag confirmed at allocation already proves
/// the upload, so a copy's length and ETag may differ from the original.
async fn old_exists(bucket: &s3::Bucket, node: &Node) -> Result<bool> {
    let (_, status) = crate::object_read::if_present(bucket)?
        .head_retrying(heap::key(heap::OLD, &node.id, &node.revision))
        .await?;
    match status {
        200 => Ok(true),
        404 | 412 => Ok(false),
        _ => anyhow::bail!("old heap HEAD returned HTTP {status}"),
    }
}
async fn source_context(
    bucket: &s3::Bucket,
    node: &Node,
) -> Result<std::collections::BTreeMap<String, String>> {
    let mut reader = bucket.clone();
    reader.add_header("if-match", &node.etag);
    let (head, status) = reader
        .head_retrying(heap::key(heap::YOUNG, &node.id, &node.revision))
        .await?;
    ensure!(status == 200, "young heap object changed or missing");
    let context = head
        .metadata
        .unwrap_or_default()
        .into_iter()
        .filter_map(|(name, value)| {
            name.to_ascii_lowercase()
                .strip_prefix("ctx-")
                .map(|key| (key.to_owned(), value))
        })
        .collect();
    crate::details::context_headers(&context)?
        .iter()
        .map(|(name, value)| Ok((name.to_string(), value.to_str()?.to_owned())))
        .collect::<Result<_>>()
}

#[tracing::instrument(skip_all, name = "s3.copy")]
pub(crate) async fn conditional_copy(
    bucket: &s3::Bucket,
    source: &str,
    destination: &str,
    etag: &str,
    context: &std::collections::BTreeMap<String, String>,
) -> Result<u16> {
    let timer = crate::observability::Timer::new("copy", "heap");
    let result = async {
        let mut headers = std::collections::BTreeMap::from([
            ("If-None-Match".into(), "*".into()),
            (
                "x-amz-copy-source".into(),
                format!("{}/{}", bucket.name(), source),
            ),
            ("x-amz-copy-source-if-match".into(), etag.into()),
            ("x-amz-metadata-directive".into(), "REPLACE".into()),
            ("x-amz-meta-basinsync-source-etag".into(), etag.into()),
        ]);
        headers.extend(context.clone());
        let access = crate::range_get::signed_request(bucket, destination, "PUT", headers).await?;
        let mut request = bucket.http_client().put(&access.url).body(Vec::new());
        for (name, value) in access.headers {
            request = request.header(name, value);
        }
        if let Some(timeout) = bucket.request_timeout {
            request = request.timeout(timeout);
        }
        let response = request.send().await.map_err(|error| error.without_url())?;
        let status = response.status().as_u16();
        // COPY may embed an error in HTTP 200; the verified HEAD is authoritative.
        response
            .bytes()
            .await
            .map_err(|error| error.without_url())?;
        metrics::counter!("basinsync_s3_copy_total", "status"=>status.to_string()).increment(1);
        Ok::<_, anyhow::Error>(status)
    }
    .await;
    timer.finish(
        result
            .as_ref()
            .is_ok_and(|status| (200..300).contains(status)),
    );
    result
}
pub async fn promote_one(bucket: &s3::Bucket, node: &Node) -> Result<()> {
    ensure!(!node.etag.is_empty(), "marked node has no verified ETag");
    if !old_exists(bucket, node).await? {
        let context = source_context(bucket, node).await?;
        let source = heap::key(heap::YOUNG, &node.id, &node.revision);
        let destination = heap::key(heap::OLD, &node.id, &node.revision);
        if let Err(e) = conditional_copy(bucket, &source, &destination, &node.etag, &context).await
        {
            tracing::debug!(%e,"heap copy completion uncertain");
        }
        ensure!(
            old_exists(bucket, node).await?,
            "heap promotion has no verified destination"
        );
    }
    let young = heap::key(heap::YOUNG, &node.id, &node.revision);
    crate::object_read::delete(bucket, &young).await
}
pub async fn promote(bucket: &s3::Bucket, nodes: Vec<Node>, concurrency: usize) -> Vec<Node> {
    let mut pending = nodes.into_iter();
    let mut running = tokio::task::JoinSet::new();
    let mut completed = Vec::new();
    loop {
        while running.len() < concurrency.max(1) {
            let Some(node) = pending.next() else {
                break;
            };
            let bucket = bucket.clone();
            running.spawn(
                async move {
                    match crate::observability::measured(
                        "promotion",
                        "userspace",
                        promote_one(&bucket, &node),
                    )
                    .await
                    {
                        Ok(()) => Some(node),
                        Err(error) => {
                            tracing::warn!(%error,"heap promotion deferred");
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
        if let Ok(Some(node)) = result {
            completed.push(node);
        }
    }
    completed
}
