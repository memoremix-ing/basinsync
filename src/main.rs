use anyhow::{Context, Result, bail};
use axum::{
    Extension, Json, Router,
    body::Bytes,
    extract::{
        DefaultBodyLimit, FromRequest, Multipart, Query, State, multipart::MultipartRejection,
        rejection::QueryRejection,
    },
    http::StatusCode,
    response::{IntoResponse, Response},
    routing::{get, post, put},
    serve::ListenerExt,
};
use basinsync::{
    auth::{Gate, Presented},
    cleanup,
    details::CommitDetails,
    event::{self, Marker},
    follower::Site,
    heap::{self, Position},
    lexidecimal::Viewpoint,
    observability as obs, timeline,
};
use s3::{Bucket, Region, creds::Credentials};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha384};
use std::{env, future::IntoFuture, net::SocketAddr, sync::Arc, time::Duration};
use tokio::sync::{OwnedSemaphorePermit, Semaphore, broadcast, mpsc, oneshot, watch};
use tracing::Instrument;

const MAX_BODY: usize = 8 * 1024 * 1024;
const PIPELINE_BATCHES: usize = 2;

#[cfg(test)]
mod fake_s3;
mod server_auth;
mod server_branching;
mod server_compaction;
mod server_kernel;
mod server_pipeline;
mod server_reads;
mod server_relay;
mod server_role;
mod server_rsocket;

struct App {
    route: server_role::Route,
    /// Bounds the writes a server that may follow holds, if it is one.
    held: Option<Arc<Semaphore>>,
    report: server_role::Report,
    admission: Arc<Semaphore>,
    published: watch::Receiver<timeline::Prefix>,
    bucket: Box<Bucket>,
    heap_limits: heap::Limits,
    heap_heads: Arc<Semaphore>,
    metrics: metrics_exporter_prometheus::PrometheusHandle,
    door: Arc<server_auth::Door>,
    rsocket: Arc<server_rsocket::Listener>,
}

type Shared = Arc<App>;

/// The term that decides a request.
type Current = Extension<Arc<server_role::Term>>;

#[derive(Clone, Serialize)]
struct ApiError {
    #[serde(serialize_with = "basinsync::json0::serialize_text")]
    error: &'static str,
    #[serde(serialize_with = "basinsync::json0::serialize_text")]
    message: String,
}

#[derive(Clone)]
enum Failure {
    Error(StatusCode, ApiError),
    Mismatch(ViewpointMismatch),
    Covers(CoversTooLow),
    Weak(LeaseTooWeak),
    Beyond(MilestoneTooHigh),
    TooHigh(server_compaction::ViewpointTooHigh),
}

#[derive(Clone, Serialize)]
struct ViewpointMismatch {
    next: Position,
}

/// Refuses a marker that covers less than the one before, which covers this much.
#[derive(Clone, Serialize)]
struct CoversTooLow {
    #[serde(flatten)]
    error: ApiError,
    #[serde(serialize_with = "basinsync::json0::serialize_biguint")]
    covers: num_bigint::BigUint,
}

/// Refuses a marker that relies on a lease which its Flow has passed, being this strong.
#[derive(Clone, Serialize)]
struct LeaseTooWeak {
    #[serde(flatten)]
    error: ApiError,
    #[serde(serialize_with = "basinsync::json0::serialize_bytes")]
    strength: Vec<u8>,
}

/// Refuses a Milestone that is past what there is, which ends at this one.
#[derive(Clone, Serialize)]
struct MilestoneTooHigh {
    #[serde(flatten)]
    error: ApiError,
    #[serde(serialize_with = "basinsync::json0::serialize_biguint")]
    latest: num_bigint::BigUint,
}

impl Failure {
    fn new(status: StatusCode, error: &'static str, message: impl ToString) -> Self {
        Self::Error(
            status,
            ApiError {
                error,
                message: message.to_string(),
            },
        )
    }
    fn bad(message: impl ToString) -> Self {
        Self::new(StatusCode::BAD_REQUEST, "invalid_request", message)
    }
}
/// An event could not be prepared.
fn unprepared(error: &anyhow::Error) -> Failure {
    let status = StatusCode::INTERNAL_SERVER_ERROR;
    Failure::new(status, "transaction_failed", format!("{error:#}"))
}

#[derive(Clone, Serialize)]
struct TimelinePosition {
    #[serde(serialize_with = "basinsync::json0::serialize_biguint")]
    milestone: num_bigint::BigUint,
}

#[derive(Clone, Serialize)]
struct Timelines {
    basin: TimelinePosition,
}

#[derive(Serialize)]
struct ApiResponse<T> {
    #[serde(flatten)]
    body: T,
    timelines: Timelines,
}

struct ApiFailure {
    failure: Failure,
    timelines: Timelines,
}
type ApiReply<T> = Result<ApiResponse<T>, ApiFailure>;

fn observed<T>(result: Result<T, Failure>, prefix: &timeline::Prefix) -> ApiReply<T> {
    let timelines = Timelines {
        basin: TimelinePosition {
            milestone: prefix.milestone().clone(),
        },
    };
    match result {
        Ok(body) => Ok(ApiResponse { body, timelines }),
        Err(failure) => Err(ApiFailure { failure, timelines }),
    }
}

impl IntoResponse for ApiFailure {
    fn into_response(self) -> Response {
        let Self { failure, timelines } = self;
        match failure {
            Failure::Error(status, body) => {
                let stopped = body.error == STOPPED;
                let mut response = (status, Json(ApiResponse { body, timelines })).into_response();
                if status == StatusCode::UNAUTHORIZED {
                    server_auth::challenge(&mut response);
                }
                if stopped {
                    response.extensions_mut().insert(server_relay::Stopped);
                }
                response
            }
            Failure::Mismatch(body) => {
                (StatusCode::CONFLICT, Json(ApiResponse { body, timelines })).into_response()
            }
            Failure::Covers(body) => {
                let status = StatusCode::UNPROCESSABLE_ENTITY;
                (status, Json(ApiResponse { body, timelines })).into_response()
            }
            Failure::Weak(body) => {
                let status = StatusCode::UNPROCESSABLE_ENTITY;
                (status, Json(ApiResponse { body, timelines })).into_response()
            }
            Failure::Beyond(body) => {
                let status = StatusCode::UNPROCESSABLE_ENTITY;
                (status, Json(ApiResponse { body, timelines })).into_response()
            }
            Failure::TooHigh(body) => {
                let status = StatusCode::UNPROCESSABLE_ENTITY;
                (status, Json(ApiResponse { body, timelines })).into_response()
            }
        }
    }
}

impl App {
    fn respond<T: Serialize>(
        &self,
        status: StatusCode,
        result: Result<ApiReply<T>, Failure>,
    ) -> Response {
        let result =
            result.unwrap_or_else(|failure| observed(Err(failure), &self.published.borrow()));
        let milestone = match &result {
            Ok(body) => &body.timelines.basin.milestone,
            Err(failure) => &failure.timelines.basin.milestone,
        };
        tracing::Span::current().record("milestone", tracing::field::display(milestone));
        match result {
            Ok(body) => (status, Json(body)).into_response(),
            Err(failure) => failure.into_response(),
        }
    }

    fn failure(&self, failure: Failure) -> Response {
        self.respond::<Position>(StatusCode::OK, Err(failure))
    }
}

struct Commit {
    /// The revisions that its edges state.
    stated: heap::Stated,
    proofs: heap::Proofs,
    covers: num_bigint::BigUint,
    flow: String,
    marker: Marker,
    viewpoint: Viewpoint,
}

impl Commit {
    async fn read(mut form: Multipart, limits: &heap::Limits) -> Result<Self, Failure> {
        let (mut details, mut blob) = (None, None);
        while let Some(field) = form
            .next_field()
            .await
            .map_err(|e| Failure::new(e.status(), "invalid_multipart", e))?
        {
            let name = field.name().unwrap_or("").to_owned();
            let slot = match name.as_str() {
                "details" if details.is_none() => &mut details,
                "blob" if blob.is_none() => &mut blob,
                _ => return Err(Failure::bad("unknown, unnamed, or duplicate field")),
            };
            *slot = Some(
                field
                    .bytes()
                    .await
                    .map_err(|e| Failure::new(e.status(), "invalid_multipart", e))?,
            );
        }
        let CommitDetails {
            context,
            covers,
            flow,
            leases,
            viewpoint,
            sha384,
            edges,
        } = serde_json::from_slice(&details.ok_or_else(|| Failure::bad("missing details"))?)
            .map_err(|_| Failure::bad("invalid commit details"))?;
        let flow = event::normalize_flow(&flow).map_err(Failure::bad)?;
        basinsync::epilogue::check_flow_key(&flow, &viewpoint).map_err(Failure::bad)?;
        let leases = leases.map(|leases| leases.of(&flow)).transpose();
        let leases = leases.map_err(Failure::bad)?;
        let blob = blob.ok_or_else(|| Failure::bad("missing blob"))?;
        // Structure (400) is settled above; content failures below are 422.
        basinsync::details::context_headers(&context)
            .map_err(|e| Failure::new(StatusCode::UNPROCESSABLE_ENTITY, "invalid_context", e))?;
        let (edges, stated) = heap::authenticate_edges(edges, limits, None)
            .map_err(|e| Failure::new(StatusCode::UNPROCESSABLE_ENTITY, e.code, e.message))?;
        let digest = Sha384::digest(&blob);
        if sha384.as_slice() != &digest[..] {
            return Err(Failure::new(
                StatusCode::UNPROCESSABLE_ENTITY,
                "digest_mismatch",
                "sha384 must equal the blob's 48-byte SHA-384",
            ));
        }
        Ok(Self {
            stated,
            proofs: Default::default(),
            covers: covers.clone(),
            flow,
            marker: Marker {
                leases,
                context,
                covers: covers.to_string(),
                edges,
                verified: Default::default(),
                viewpoint: viewpoint.decimal(),
                sha384: format!("{digest:x}"),
                blob: blob.to_vec(),
            },
            viewpoint,
        })
    }
}

#[derive(Serialize)]
#[serde(untagged)]
enum EpilogueStatus {
    Status {
        latest: Option<ShownMarker>,
        origin: Option<server_branching::Origin>,
    },
    Marker {
        marker: ShownMarker,
    },
}

#[derive(Serialize)]
struct ShownMarker {
    #[serde(serialize_with = "basinsync::json0::serialize_viewpoint")]
    viewpoint: Viewpoint,
    #[serde(serialize_with = "basinsync::json0::serialize_biguint")]
    covers: num_bigint::BigUint,
    length: u64,
    #[serde(flatten)]
    access: Option<basinsync::range_get::Access>,
}

async fn commit(
    State(app): State<Shared>,
    Extension(term): Current,
    Extension(caller): Extension<server_auth::Caller>,
    form: Result<Multipart, MultipartRejection>,
) -> Response {
    let result = async {
        let form =
            form.map_err(|error| Failure::new(error.status(), "invalid_multipart", error))?;
        let admission = obs::measured("admission", "commit", app.admission.clone().acquire_owned())
            .await
            .map_err(|_| stopped())?;
        let mut request = Commit::read(form, &app.heap_limits).await?;
        if !request.marker.edges.is_empty() {
            let (reply, received) = oneshot::channel();
            term.queue()?
                .send(Message::InspectCommit { request, reply })
                .await
                .map_err(|_| stopped())?;
            request = received
                .await
                .map_err(|_| stopped())?
                .map_err(|_| stopped())?;
            heap::verify_children(&mut request.proofs, &app.bucket, app.heap_heads.clone()).await;
        }
        tracing::Span::current()
            .record("flow", &request.flow)
            .record("viewpoint", request.viewpoint.decimal());
        let (reply, result) = oneshot::channel();
        let queued = tracing::enabled!(tracing::Level::DEBUG)
            .then(|| (request.flow.clone(), request.viewpoint.decimal()));
        term.queue()?
            .send(Message::Commit(QueuedCommit {
                key: caller.0,
                request,
                reply,
                admission,
                trace: obs::Submission::new("commit"),
            }))
            .await
            .map_err(|_| stopped())?;
        if let Some((flow, viewpoint)) = queued {
            tracing::debug!(%flow,%viewpoint,"commit queued");
        }
        result.await.map_err(|_| stopped())
    }
    .await;
    app.respond(StatusCode::CREATED, result)
}

const STOPPED: &str = "stopped";
fn stopped() -> Failure {
    Failure::new(
        StatusCode::SERVICE_UNAVAILABLE,
        STOPPED,
        "publication stopped; the outcome may be unknown",
    )
}
struct QueuedCommit {
    key: Option<Presented>,
    trace: obs::Submission,
    request: Commit,
    admission: OwnedSemaphorePermit,
    reply: oneshot::Sender<ApiReply<Position>>,
}
struct QueuedReservation {
    key: Option<Presented>,
    trace: obs::Submission,
    request: heap::Request,
    admission: OwnedSemaphorePermit,
    reply: oneshot::Sender<ApiReply<heap::Outcome>>,
}
impl QueuedReservation {
    /// The grants that it takes, each once.
    fn needs(&self) -> std::collections::BTreeSet<(&'static str, String)> {
        let retainers = self.request.retainers.iter();
        retainers
            .map(|retainer| (retainer.relation(), format!("flow:{}", retainer.flow())))
            .collect()
    }
}
impl QueuedCommit {
    fn size(&self) -> usize {
        self.request.flow.len()
            + self.request.marker.viewpoint.len()
            + self.request.marker.blob.len()
            + self.request.marker.sha384.len()
    }
}
enum Message {
    Deltaflow(server_rsocket::Queued),
    BackupBarrier(oneshot::Sender<Result<()>>),
    Kernel(basinsync::kernel::Request),
    InspectCommit {
        request: Commit,
        reply: oneshot::Sender<Result<Commit>>,
    },
    Promote {
        command: basinsync::promotion::Command,
        reply: oneshot::Sender<Result<()>>,
    },
    Commit(QueuedCommit),
    Reserve(QueuedReservation),
    InspectHeap {
        request: heap::Request,
        reply: oneshot::Sender<Result<heap::Request>>,
    },
    Cleanup {
        command: cleanup::Command,
        reply: oneshot::Sender<Result<()>>,
    },
    /// Publish all that any server has by now.
    CatchUp(oneshot::Sender<()>),
    Auth(server_auth::Queued),
    Compactions(server_compaction::Queued),
    Branches(server_branching::Queued),
    Kernels(server_kernel::Queued),
    Compaction {
        command: basinsync::compaction::Command,
        reply: oneshot::Sender<Result<()>>,
    },
    Status {
        key: Option<Presented>,
        span: tracing::Span,
        flow: String,
        /// For the marker there, rather than the latest and the Flow's origin.
        viewpoint: Option<Viewpoint>,
        reply: oneshot::Sender<ApiReply<EpilogueStatus>>,
    },
    /// Only whether a key may read some Flow.
    Admit {
        key: Option<Presented>,
        span: tracing::Span,
        reply: oneshot::Sender<ApiReply<()>>,
    },
}
impl Message {
    fn reject(self, prefix: &timeline::Prefix) {
        match self {
            Self::BackupBarrier(reply) => {
                let _ = reply.send(Err(anyhow::anyhow!("publication stopped")));
            }
            Self::Kernel(request) => {
                let _ = request
                    .reply
                    .send(Err(anyhow::anyhow!("publication stopped")));
            }
            Self::Deltaflow(queued) => queued.reject(prefix),
            Self::Commit(c) => {
                c.trace
                    .finish("failed", prefix.milestone(), !c.reply.is_closed());
                let _ = c.reply.send(observed(Err(stopped()), prefix));
            }
            Self::Reserve(r) => {
                r.trace
                    .finish("failed", prefix.milestone(), !r.reply.is_closed());
                let _ = r.reply.send(observed(Err(stopped()), prefix));
            }
            Self::InspectCommit { reply, .. } => {
                let _ = reply.send(Err(anyhow::anyhow!("publication stopped")));
            }
            Self::Promote { reply, .. } => {
                let _ = reply.send(Err(anyhow::anyhow!("publication stopped")));
            }
            Self::InspectHeap { reply, .. } => {
                let _ = reply.send(Err(anyhow::anyhow!("publication stopped")));
            }
            Self::Compactions(request) => request.reject(prefix),
            Self::Branches(request) => request.reject(prefix),
            Self::Kernels(request) => request.reject(prefix),
            Self::Compaction { reply, .. } | Self::Cleanup { reply, .. } => {
                let _ = reply.send(Err(anyhow::anyhow!("publication stopped")));
            }
            // Dropping the reply says that publication stopped.
            Self::CatchUp(_) => {}
            Self::Auth(request) => {
                let open = !request.reply.is_closed();
                (request.trace).finish("failed", prefix.milestone(), open);
                let _ = request.reply.send(observed(Err(stopped()), prefix));
            }
            Self::Status { reply, .. } => {
                let _ = reply.send(observed(Err(stopped()), prefix));
            }
            Self::Admit { reply, .. } => {
                let _ = reply.send(observed(Err(stopped()), prefix));
            }
        }
    }
}
/// The Basin's pipeline, backups, and archive, while this server leads.
struct Worker {
    /// Set once another server is known to lead, before anything is answered so.
    lost: watch::Sender<Option<basinsync::follower::Lost>>,
    /// Gets each published event, if the server may have followers.
    updates: broadcast::Sender<server_role::Update>,
    maintenance: mpsc::Sender<Message>,
    gate: Gate,
    /// Gets each published state.
    snapshots: watch::Sender<Option<timeline::Snapshot>>,
    bucket: Site,
    state: timeline::State,
    settings: Settings,
}

/// What a leader works with.
#[derive(Clone)]
struct Settings {
    cleanup: server_pipeline::CleanupConfig,
    batch_max: usize,
    batch_wait: Duration,
    backup_interval: Duration,
    backup_on_shutdown: bool,
    backup_bytes: num_bigint::BigUint,
    backup_gets: num_bigint::BigUint,
    backup_changes: u64,
    archive: basinsync::analogue::Config,
    status_probe_max_age: Duration,
}

#[derive(Deserialize)]
struct FlowQuery {
    flow: String,
}

async fn epilogue_status(
    State(app): State<Shared>,
    Extension(term): Current,
    Extension(caller): Extension<server_auth::Caller>,
    query: Result<Query<FlowQuery>, QueryRejection>,
) -> Response {
    let result = async {
        let Query(query) =
            query.map_err(|error| Failure::new(error.status(), "invalid_query", error))?;
        let flow = event::normalize_flow(&query.flow).map_err(Failure::bad)?;
        basinsync::epilogue::check_flow_key(&flow, &Viewpoint::first()).map_err(Failure::bad)?;
        epilogue_look(&term, caller, flow, None).await
    }
    .await;
    app.respond(StatusCode::OK, result)
}
#[derive(Deserialize)]
struct MarkerQuery {
    flow: String,
    #[serde(deserialize_with = "basinsync::json0::deserialize_viewpoint")]
    viewpoint: Viewpoint,
}
async fn epilogue_marker(
    State(app): State<Shared>,
    Extension(term): Current,
    Extension(caller): Extension<server_auth::Caller>,
    query: Result<Query<MarkerQuery>, QueryRejection>,
) -> Response {
    let result = async {
        let Query(MarkerQuery { flow, viewpoint }) =
            query.map_err(|error| Failure::new(error.status(), "invalid_query", error))?;
        let flow = event::normalize_flow(&flow).map_err(Failure::bad)?;
        basinsync::epilogue::check_flow_key(&flow, &viewpoint).map_err(Failure::bad)?;
        epilogue_look(&term, caller, flow, Some(viewpoint)).await
    }
    .await;
    app.respond(StatusCode::OK, result)
}
async fn epilogue_look(
    term: &server_role::Term,
    caller: server_auth::Caller,
    flow: String,
    viewpoint: Option<Viewpoint>,
) -> Result<ApiReply<EpilogueStatus>, Failure> {
    tracing::Span::current().record("flow", &flow);
    let (reply, result) = oneshot::channel();
    term.queue()?
        .send(Message::Status {
            key: caller.0,
            flow,
            viewpoint,
            reply,
            span: tracing::Span::current(),
        })
        .await
        .map_err(|_| stopped())?;
    result.await.map_err(|_| stopped())
}

/// URLs to read the nodes that pointers name, for whoever may read any Flow.
async fn heap_resolve(
    State(app): State<Shared>,
    Extension(term): Current,
    Extension(caller): Extension<server_auth::Caller>,
    body: axum::extract::Request,
) -> Response {
    let result = async {
        let _admission = obs::measured(
            "admission",
            "resolve",
            app.admission.clone().acquire_owned(),
        )
        .await
        .map_err(|_| stopped())?;
        let body = Bytes::from_request(body, &app).await.map_err(|e| {
            Failure::new(e.status(), "invalid_request", "invalid heap request body")
        })?;
        let pointers = heap::Pointers::parse(&body, &app.heap_limits).map_err(Failure::bad)?;
        let (reply, result) = oneshot::channel();
        term.queue()?
            .send(Message::Admit {
                key: caller.0,
                span: tracing::Span::current(),
                reply,
            })
            .await
            .map_err(|_| stopped())?;
        let timelines = match result.await.map_err(|_| stopped())? {
            Ok(admitted) => admitted.timelines,
            Err(error) => return Ok(Err(error)),
        };
        Ok(match pointers.sign(&app.bucket).await {
            Ok(body) => Ok(ApiResponse { body, timelines }),
            Err(_) => Err(ApiFailure {
                failure: Failure::new(
                    StatusCode::SERVICE_UNAVAILABLE,
                    "signing_failed",
                    "unable to sign heap actions",
                ),
                timelines,
            }),
        })
    }
    .await;
    app.respond(StatusCode::OK, result)
}

async fn heap_reserve(
    State(app): State<Shared>,
    Extension(term): Current,
    Extension(caller): Extension<server_auth::Caller>,
    body: axum::extract::Request,
) -> Response {
    let result = async {
        let admission = obs::measured(
            "admission",
            "reserve",
            app.admission.clone().acquire_owned(),
        )
        .await
        .map_err(|_| stopped())?;
        let body = Bytes::from_request(body, &app).await.map_err(|e| {
            Failure::new(e.status(), "invalid_request", "invalid heap request body")
        })?;
        let mut request = heap::Request::parse(&body, &app.heap_limits)
            .map_err(|_| Failure::bad("invalid heap request"))?;
        if request.rests() {
            let (reply, inspected) = oneshot::channel();
            term.queue()?
                .send(Message::InspectHeap { request, reply })
                .await
                .map_err(|_| stopped())?;
            request = inspected
                .await
                .map_err(|_| stopped())?
                .map_err(|_| stopped())?;
            request
                .verify_children(&app.bucket, app.heap_heads.clone())
                .await;
        }
        // The first of its retainers stands for them all.
        if let Some(retainer) = request.retainers.first() {
            tracing::Span::current().record("flow", retainer.flow());
            if let heap::Retainer::Stage { viewpoint, .. } = retainer {
                tracing::Span::current().record("viewpoint", viewpoint.decimal());
            }
        }
        let (reply, result) = oneshot::channel();
        term.queue()?
            .send(Message::Reserve(QueuedReservation {
                key: caller.0,
                request,
                admission,
                reply,
                trace: obs::Submission::new("reserve"),
            }))
            .await
            .map_err(|_| stopped())?;
        let result = result.await.map_err(|_| stopped())?;
        Ok(match result {
            Ok(response) => match response.body.actions(&app.bucket).await {
                Ok(body) => Ok(ApiResponse {
                    body,
                    timelines: response.timelines,
                }),
                Err(_) => Err(ApiFailure {
                    failure: Failure::new(
                        StatusCode::SERVICE_UNAVAILABLE,
                        "signing_failed",
                        "unable to sign heap actions; reservation may already be durable",
                    ),
                    timelines: response.timelines,
                }),
            },
            Err(error) => Err(error),
        })
    }
    .await;
    app.respond(StatusCode::OK, result)
}

fn required(name: &str) -> Result<String> {
    env::var(name).with_context(|| format!("set {name}"))
}

async fn shutdown_signal() -> std::io::Result<()> {
    #[cfg(unix)]
    {
        let mut terminate =
            tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate())?;
        tokio::select! {
            result = tokio::signal::ctrl_c() => result,
            _ = terminate.recv() => Ok(()),
        }
    }
    #[cfg(not(unix))]
    tokio::signal::ctrl_c().await
}

/// The most requests to publish at once, and how long to wait for them.
fn batching() -> Result<(usize, Duration)> {
    let batch_max = env::var("BASINSYNC_BATCH_MAX")
        .unwrap_or_else(|_| "256".into())
        .parse()?;
    let batch_wait: u64 = env::var("BASINSYNC_BATCH_WAIT_MS")
        .unwrap_or_else(|_| "2".into())
        .parse()?;
    anyhow::ensure!(
        (1..=256).contains(&batch_max) && batch_wait <= 1000,
        "invalid batch limits"
    );
    Ok((batch_max, Duration::from_millis(batch_wait)))
}

/// The HTTP API, and what the server says of itself.
fn router(app: Shared) -> Router {
    let api = Router::new()
        .route("/epilogue", put(commit))
        .route("/epilogue/status", get(epilogue_status))
        .route("/epilogue/marker", get(epilogue_marker))
        .route("/userspace/heap/reserve", post(heap_reserve))
        .route("/userspace/heap/resolve", post(heap_resolve))
        .route("/branches", post(server_branching::branch))
        .route("/branches/peers", get(server_branching::peers))
        .route("/locks", get(server_branching::locks))
        .route(server_rsocket::PATH, get(server_rsocket::upgrade))
        .route(
            "/compactions",
            get(server_compaction::status).post(server_compaction::request),
        )
        .route(
            "/compactions/kernel",
            get(server_kernel::status).post(server_kernel::request),
        )
        .route(
            "/keys",
            get(server_auth::list_keys).post(server_auth::create_key),
        )
        .route(
            "/keys/{id}",
            get(server_auth::read_key)
                .patch(server_auth::change_key)
                .delete(server_auth::delete_key),
        )
        .route(
            "/openfga/stores/{*path}",
            axum::routing::any(server_auth::openfga_api),
        )
        .fallback(|State(app): State<Shared>| async move {
            app.failure(Failure::new(
                StatusCode::NOT_FOUND,
                "not_found",
                "route not found",
            ))
        })
        .method_not_allowed_fallback(|State(app): State<Shared>| async move {
            app.failure(Failure::new(
                StatusCode::METHOD_NOT_ALLOWED,
                "method_not_allowed",
                "method not allowed",
            ))
        })
        .layer(axum::middleware::from_fn_with_state(
            app.clone(),
            server_relay::relay,
        ));
    Router::new()
        .nest("/api/v0", api)
        .route(
            "/metrics",
            get(|State(app): State<Shared>| async move {
                (
                    [(
                        axum::http::header::CONTENT_TYPE,
                        "text/plain; version=0.0.4; charset=utf-8",
                    )],
                    app.metrics.render(),
                )
            }),
        )
        .route("/health", get(server_relay::health))
        .layer(axum::middleware::from_fn(obs::http))
        .layer(DefaultBodyLimit::max(MAX_BODY))
        .with_state(app)
}

/// What a server runs, once its environment is read.
struct Plan {
    gate: Gate,
    recovery: basinsync::recovery::Config,
    heap_limits: heap::Limits,
    settings: Settings,
    /// Those whose pages may open WebSockets.
    origins: Arc<[String]>,
    metrics: metrics_exporter_prometheus::PrometheusHandle,
}

struct Running {
    app: Shared,
    router: Router,
    basin: tokio::task::JoinHandle<Result<()>>,
    basin_stop: watch::Sender<bool>,
    /// Says that the Basin failed.
    failure: watch::Receiver<bool>,
    followers: Option<tokio::task::JoinHandle<()>>,
    followers_stop: watch::Sender<bool>,
}

impl Running {
    async fn failed(&self) {
        let _ = self.failure.clone().wait_for(|failed| *failed).await;
    }
    /// Take no more requests, and finish those taken.
    async fn drain(self) -> Result<()> {
        self.app.admission.close();
        if let Some(held) = &self.app.held {
            held.close();
        }
        self.app.rsocket.drain().await;
        self.basin_stop.send_replace(true);
        let basin = self.basin.await.context("Basin supervisor panicked")?;
        self.followers_stop.send_replace(true);
        if let Some(followers) = self.followers {
            followers.await.context("follower listener panicked")?;
        }
        basin
    }
}

/// Recover the Basin, and let this server lead, or follow whoever does.
async fn start(
    bucket: Box<Bucket>,
    peers: Option<(&server_role::Presence, server_role::Peers)>,
    plan: Plan,
) -> Result<Running> {
    let (presence, peers) = peers.unzip();
    let mut site = Site::new(&bucket);
    site.identity = presence.map(server_role::Presence::identity);
    let state = obs::measured(
        "recovery",
        "basin",
        timeline::recover_with(&site, plan.recovery),
    )
    .await
    .context("recover Basin Timeline")?;
    let next = &state.milestone + 1u8;
    timeline::key(&next)?;
    tracing::info!(next_milestone = %next, "Basin recovered");
    let capacity = (plan.settings.batch_max * PIPELINE_BATCHES).max(32);
    if !plan.gate.on(state.prefix().auth()) {
        tracing::warn!("anyone who can reach this server may use it; set BASINSYNC_ADMIN_KEY");
    }
    let snapshots = watch::Sender::new(None);
    let recorded = snapshots.subscribe();
    let station = server_role::Station::new(
        site.clone(),
        plan.settings,
        plan.gate.clone(),
        snapshots,
        &state,
        peers,
    );
    let route = station.route();
    let published = station.published();
    let door = server_auth::Door::new(plan.gate, site, route.clone(), published.clone());
    let rsocket = server_rsocket::Listener::new(
        Arc::new(door),
        route.clone(),
        recorded,
        plan.origins,
        capacity,
    );
    let endpoint = rsocket.endpoint.clone();
    let app = Arc::new(App {
        door: endpoint.door.clone(),
        route,
        rsocket: Arc::new(rsocket),
        held: presence.map(|_| Arc::new(Semaphore::new(capacity))),
        report: station.report(),
        admission: Arc::new(Semaphore::new(capacity)),
        published,
        bucket,
        heap_limits: plan.heap_limits,
        heap_heads: Arc::new(Semaphore::new(8)),
        metrics: plan.metrics,
    });
    let router = router(app.clone());
    let (followers_stop, leaving) = watch::channel(false);
    let followers = presence.map(|presence| {
        let clerk = server_relay::Clerk {
            router: router.clone(),
            admission: app.admission.clone(),
            endpoint,
        };
        let listener = presence.endpoint.clone();
        tokio::spawn(server_role::receive(
            listener,
            station.post(),
            clerk,
            leaving,
        ))
    });
    let (basin_stop, basin_stopped) = watch::channel(false);
    let (failing, failure) = watch::channel(false);
    let basin = tokio::spawn(async move {
        let job = tokio::spawn(station.run(state, basin_stopped));
        let result = job.await.context("Basin panicked").and_then(|r| r);
        if let Err(error) = &result {
            tracing::error!(error = format!("{error:#}"), "Basin stopped");
            failing.send_replace(true);
        }
        result
    });
    Ok(Running {
        app,
        router,
        basin,
        basin_stop,
        failure,
        followers,
        followers_stop,
    })
}

#[tokio::main]
async fn main() -> Result<()> {
    let metrics = obs::init()?;
    // Neither this nor the next sweep need finish before the server starts.
    tokio::task::spawn_blocking(basinsync::scratch::sweep);
    s3::set_retries(0);
    basinsync::object_read::set_read_retry_limit(
        env::var("BASINSYNC_READ_RETRY_LIMIT")
            .unwrap_or_else(|_| "3".into())
            .parse()
            .context("BASINSYNC_READ_RETRY_LIMIT")?,
    );
    let region = Region::Custom {
        region: env::var("AWS_REGION").unwrap_or_else(|_| "us-east-1".into()),
        endpoint: required("S3_ENDPOINT")?,
    };
    let credentials = Credentials::new(
        Some(&required("AWS_ACCESS_KEY_ID")?),
        Some(&required("AWS_SECRET_ACCESS_KEY")?),
        None,
        env::var("AWS_SESSION_TOKEN")
            .ok()
            .filter(|token| !token.is_empty())
            .as_deref(),
        None,
    )?;
    let bucket = Bucket::new(&required("S3_BUCKET")?, region, credentials)?
        .with_path_style()
        .with_request_timeout(Duration::from_secs(10))?;
    tokio::spawn({
        let bucket = bucket.clone();
        async move { basinsync::follower::sweep(&bucket).await }
    });
    let presence = match server_role::Listen::from_env()? {
        Some(listen) => Some(server_role::Presence::start(listen, &bucket).await?),
        None => None,
    };
    let (shutdown_tx, shutdown_rx) = watch::channel(false);
    let shutdown_timeout = Duration::from_millis(
        env::var("BASINSYNC_SHUTDOWN_TIMEOUT_MS")
            .unwrap_or_else(|_| "30000".into())
            .parse()?,
    );
    anyhow::ensure!(
        !shutdown_timeout.is_zero(),
        "shutdown timeout must be positive"
    );
    let (batch_max, batch_wait) = batching()?;
    let heap_limits = heap::Limits {
        max_degree: env::var("BASINSYNC_NODE_MAX_DEGREE")
            .unwrap_or_else(|_| "128".into())
            .parse()?,
        max_height: env::var("BASINSYNC_HEAP_MAX_HEIGHT")
            .unwrap_or_else(|_| "128".into())
            .parse()?,
        max_token_bytes: env::var("BASINSYNC_HEAP_MAX_TOKEN_BYTES")
            .unwrap_or_else(|_| "64".into())
            .parse()?,
    };
    let cleanup = server_pipeline::CleanupConfig {
        marking: env::var("BASINSYNC_MARK_BATCH_SIZE")
            .unwrap_or_else(|_| "256".into())
            .parse()?,
        interval: Duration::from_millis(
            env::var("BASINSYNC_CLEANUP_INTERVAL_MS")
                .unwrap_or_else(|_| "1000".into())
                .parse()?,
        ),
        tasks: env::var("BASINSYNC_SWEEP_BATCH_SIZE")
            .unwrap_or_else(|_| "16".into())
            .parse()?,
        edges: env::var("BASINSYNC_SWEEP_EDGE_BATCH_SIZE")
            .unwrap_or_else(|_| "256".into())
            .parse()?,
        nodes: env::var("BASINSYNC_ERASE_BATCH_SIZE")
            .unwrap_or_else(|_| "32".into())
            .parse()?,
        concurrency: env::var("BASINSYNC_ERASE_CONCURRENCY")
            .unwrap_or_else(|_| "4".into())
            .parse()?,
        recheck: Duration::from_millis(
            env::var("BASINSYNC_COMPACTION_RECHECK_MS")
                .unwrap_or_else(|_| "3600000".into())
                .parse()
                .context("BASINSYNC_COMPACTION_RECHECK_MS")?,
        ),
    };
    anyhow::ensure!(
        cleanup.recheck <= Duration::from_secs(366 * 86400),
        "BASINSYNC_COMPACTION_RECHECK_MS is over a year"
    );
    anyhow::ensure!(
        (1..=4096).contains(&cleanup.marking)
            && (1..=4096).contains(&cleanup.tasks)
            && (1..=4096).contains(&cleanup.edges)
            && (1..=4096).contains(&cleanup.nodes)
            && (1..=32).contains(&cleanup.concurrency),
        "invalid cleanup limits"
    );
    basinsync::engine::Kind::chosen()?;
    let settings = Settings {
        archive: basinsync::analogue::Config {
            target_bytes: env::var("BASINSYNC_BULK_TARGET_BYTES")
                .unwrap_or_else(|_| (5 * 1024 * 1024).to_string())
                .parse()?,
            max_age: Duration::from_millis(
                env::var("BASINSYNC_BULK_MAX_AGE_MS")
                    .unwrap_or_else(|_| "30000".into())
                    .parse()?,
            ),
        },
        cleanup,
        batch_max,
        batch_wait,
        backup_on_shutdown: env::var("BASINSYNC_BACKUP_ON_SHUTDOWN")
            .unwrap_or_else(|_| "false".into())
            .parse()
            .context("BASINSYNC_BACKUP_ON_SHUTDOWN must be true or false")?,
        backup_interval: Duration::from_millis(
            env::var("BASINSYNC_BACKUP_INTERVAL_MS")
                .unwrap_or_else(|_| "1000".into())
                .parse()?,
        ),
        backup_bytes: env::var("BASINSYNC_BACKUP_MIN_BYTES")
            .unwrap_or_else(|_| (64u64 << 20).to_string())
            .parse()
            .context("BASINSYNC_BACKUP_MIN_BYTES must be a nonnegative integer")?,
        backup_gets: env::var("BASINSYNC_BACKUP_MIN_GETS")
            .unwrap_or_else(|_| "64".into())
            .parse()
            .context("BASINSYNC_BACKUP_MIN_GETS must be a nonnegative integer")?,
        backup_changes: env::var("BASINSYNC_BACKUP_CHANGES_PERCENT")
            .unwrap_or_else(|_| "25".into())
            .parse()
            .context("BASINSYNC_BACKUP_CHANGES_PERCENT must be a nonnegative integer")?,
        status_probe_max_age: Duration::from_millis(
            env::var("BASINSYNC_STATUS_PROBE_MAX_AGE_MS")
                .unwrap_or_else(|_| "3000".into())
                .parse()?,
        ),
    };
    anyhow::ensure!(
        settings.archive.target_bytes > 0,
        "BulkOrder byte target must be positive"
    );
    let peers = match &presence {
        Some(presence) => Some(server_role::Peers::from_env(presence)?),
        None => None,
    };
    let admin = env::var("BASINSYNC_ADMIN_KEY").ok();
    let origins = env::var("BASINSYNC_WEBSOCKET_ORIGINS").unwrap_or_default();
    let origins = origins.split(',').map(|origin| origin.trim().to_owned());
    let plan = Plan {
        gate: Gate::new(admin.as_deref())?,
        recovery: basinsync::recovery::Config::from_env()?,
        heap_limits,
        settings,
        origins: origins.filter(|origin| !origin.is_empty()).collect(),
        metrics,
    };
    let running = start(bucket, presence.as_ref().zip(peers), plan).await?;
    let telemetry_upkeep = tokio::spawn(obs::upkeep(
        running.app.metrics.clone(),
        shutdown_rx.clone(),
    ));
    let address: SocketAddr = env::var("BASINSYNC_LISTEN")
        .unwrap_or_else(|_| "127.0.0.1:3000".into())
        .parse()?;
    let listener = tokio::net::TcpListener::bind(address).await?;
    tracing::info!(address = %listener.local_addr()?, "ready");
    let listener = listener.tap_io(|stream| {
        let _ = stream.set_nodelay(true);
    });
    let server = axum::serve(listener, running.router.clone())
        .with_graceful_shutdown(async move {
            let mut shutdown_rx = shutdown_rx;
            let _ = shutdown_rx.wait_for(|stopped| *stopped).await;
        })
        .into_future();
    tokio::pin!(server);
    let served = tokio::select! {
        result = &mut server => Some(result),
        () = running.failed() => None,
        signal = shutdown_signal() => { signal.context("listen for shutdown signal")?; None },
    };
    let timeout = match *running.failure.borrow() {
        // Bound failure shutdown even if a client holds an unfinished request open.
        true => Duration::from_secs(5),
        false => shutdown_timeout,
    };
    shutdown_tx.send_replace(true);
    let drained = tokio::time::timeout(timeout, async {
        let worker = running.drain().await;
        let served = match served {
            Some(result) => result,
            None => server.await,
        };
        telemetry_upkeep
            .await
            .context("telemetry upkeep panicked")?;
        served?;
        worker
    })
    .await
    .context("shutdown drain timed out; in-flight outcomes require recovery")
    .and_then(|drained| drained);
    if let Some(presence) = presence {
        let _ = tokio::time::timeout(Duration::from_secs(5), presence.stop()).await;
    }
    drained
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn responses_use_json0_bigints_and_escape_literal_strings() {
        let viewpoint = Viewpoint::parse("340282366920938463463374607431768211456").unwrap();
        let prefix = timeline::State {
            milestone: "340282366920938463463374607431768211457".parse().unwrap(),
            ..Default::default()
        }
        .prefix();
        let status = observed(
            Ok(EpilogueStatus::Status {
                latest: Some(ShownMarker {
                    viewpoint,
                    covers: 0u8.into(),
                    length: 0,
                    access: None,
                }),
                origin: None,
            }),
            &prefix,
        )
        .ok()
        .unwrap();
        assert_eq!(
            serde_json::to_value(status).unwrap(),
            serde_json::json!({
                "latest": {"viewpoint": "0x100000000000000000000000000000000", "covers": "0x0", "length": 0},
                "origin": null,
                "timelines": {"basin": {"milestone": "0x100000000000000000000000000000001"}},
            })
        );
        assert_eq!(
            serde_json::to_value(
                observed(
                    Ok(ApiError {
                        error: "0x_literal",
                        message: "0$message".into(),
                    }),
                    &prefix
                )
                .ok()
                .unwrap()
            )
            .unwrap(),
            serde_json::json!({"error": "00x_literal", "message": "00$message", "timelines": {"basin": {"milestone": "0x100000000000000000000000000000001"}}})
        );
    }
}
