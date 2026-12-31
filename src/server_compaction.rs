//! Compacting Flows: the API, and the rounds that the Basin's leader works through.
use crate::{server_auth::Caller, *};
use basinsync::{
    archive::Demand,
    compaction::{self, Command, Erasure, Progress, Ready, Step},
};
use std::{
    collections::{BTreeMap, BTreeSet},
    sync::Mutex,
};
use tokio::{sync::Notify, task::JoinSet, time::Instant};

#[cfg(test)]
pub(crate) mod tests;

/// How often to look whether a round can begin.
const LOOK: Duration = Duration::from_millis(if cfg!(test) { 50 } else { 3000 });
/// Markers to replace before what they retain is released.
const MARKERS: usize = 64;

// The API.

/// A request to compact a Flow, or if it gives no Viewpoint, to say how far that has come.
pub struct Queued {
    key: Option<Presented>,
    flow: String,
    viewpoint: Option<Viewpoint>,
    reply: oneshot::Sender<ApiReply<Compacting>>,
    trace: obs::Submission,
}
impl Queued {
    pub fn writes(&self) -> bool {
        self.viewpoint.is_some()
    }
    pub fn span(&self) -> tracing::Span {
        self.trace.span.clone()
    }
    pub fn reject(self, prefix: &timeline::Prefix) {
        let open = !self.reply.is_closed();
        self.trace.finish("failed", prefix.milestone(), open);
        let _ = self.reply.send(observed(Err(stopped()), prefix));
    }
}

#[derive(Serialize)]
pub struct Compacting {
    compaction: Shown,
}
#[derive(Serialize)]
struct Shown {
    #[serde(serialize_with = "basinsync::json0::serialize_viewpoint")]
    requested: Viewpoint,
    #[serde(serialize_with = "basinsync::json0::serialize_viewpoint")]
    viewpoint: Viewpoint,
    #[serde(serialize_with = "basinsync::json0::serialize_viewpoint")]
    finished: Viewpoint,
    /// How many ranges before `viewpoint` are kept for branches.
    kept: usize,
}
impl From<Progress> for Compacting {
    fn from(progress: Progress) -> Self {
        let Progress {
            requested,
            viewpoint,
            finished,
            kept,
        } = progress;
        Self {
            compaction: Shown {
                requested,
                viewpoint,
                finished,
                kept,
            },
        }
    }
}

/// Refuses a Viewpoint after the Flow's latest.
#[derive(Clone, Serialize)]
pub struct ViewpointTooHigh {
    #[serde(flatten)]
    error: ApiError,
    #[serde(serialize_with = "basinsync::json0::serialize_viewpoint")]
    latest: Viewpoint,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Asked {
    #[serde(deserialize_with = "basinsync::json0::deserialize_text")]
    flow: String,
    #[serde(deserialize_with = "basinsync::json0::deserialize_viewpoint")]
    viewpoint: Viewpoint,
}

async fn ask(
    term: &server_role::Term,
    Caller(key): Caller,
    (flow, viewpoint): (&str, Option<Viewpoint>),
) -> Result<ApiReply<Compacting>, Failure> {
    let flow = event::normalize_flow(flow).map_err(Failure::bad)?;
    let shown = viewpoint.clone().unwrap_or_else(Viewpoint::first);
    basinsync::epilogue::check_flow_key(&flow, &shown).map_err(Failure::bad)?;
    tracing::Span::current().record("flow", &flow);
    if let Some(viewpoint) = &viewpoint {
        if viewpoint.is_none() {
            return Err(Failure::bad("Viewpoints begin at one"));
        }
        tracing::Span::current().record("viewpoint", viewpoint.decimal());
    }
    let (reply, answer) = oneshot::channel();
    let queued = Queued {
        key,
        flow,
        viewpoint,
        reply,
        trace: obs::Submission::new("compaction"),
    };
    let sent = term.queue()?.send(Message::Compactions(queued)).await;
    sent.map_err(|_| stopped())?;
    answer.await.map_err(|_| stopped())
}

pub async fn request(
    State(app): State<Shared>,
    Extension(term): Current,
    Extension(caller): Extension<Caller>,
    body: axum::extract::Request,
) -> Response {
    let result = async {
        let body = Bytes::from_request(body, &app)
            .await
            .map_err(|e| Failure::new(e.status(), "invalid_request", "invalid request body"))?;
        let asked: Asked = serde_json::from_slice(&body)
            .map_err(|_| Failure::bad("invalid compaction request"))?;
        ask(&term, caller, (&asked.flow, Some(asked.viewpoint))).await
    };
    app.respond(StatusCode::ACCEPTED, result.await)
}

pub async fn status(
    State(app): State<Shared>,
    Extension(term): Current,
    Extension(caller): Extension<Caller>,
    query: Result<Query<FlowQuery>, QueryRejection>,
) -> Response {
    let result = async {
        let Query(query) =
            query.map_err(|error| Failure::new(error.status(), "invalid_query", error))?;
        ask(&term, caller, (&query.flow, None)).await
    };
    app.respond(StatusCode::OK, result.await)
}

pub fn not_found(flow: &str) -> Failure {
    let message = format!("nothing has created Flow {flow:?}");
    Failure::new(StatusCode::NOT_FOUND, "flow_not_found", message)
}

/// Say how far a Flow's compaction has come.
pub fn look(
    gate: &Gate,
    key: Option<&Presented>,
    flow: &str,
    state: &timeline::State,
) -> Result<Result<Compacting, Failure>> {
    let object = format!("flow:{flow}");
    if let Err(refusal) = gate.decide(&state.auth, key, [("admin", object.as_str())]) {
        return Ok(Err(refusal.into()));
    }
    Ok(match state.flow_revision(flow)? {
        None => Err(not_found(flow)),
        Some(_) => Ok(state.compaction(flow)?.into()),
    })
}
impl Queued {
    pub fn needs(&self) -> (Option<Presented>, String) {
        (self.key.clone(), self.flow.clone())
    }
    pub fn answer(self, result: Result<Compacting, Failure>, prefix: &timeline::Prefix) {
        let outcome = if result.is_ok() { "ok" } else { "rejected" };
        let open = !self.reply.is_closed();
        self.trace.finish(outcome, prefix.milestone(), open);
        let _ = self.reply.send(observed(result, prefix));
    }
}

/// What a request comes to, and what answers it once that is published.
pub struct Decided<T> {
    pub prepared: Option<timeline::Prepared>,
    pub result: Result<T, Failure>,
    pub reply: oneshot::Sender<ApiReply<T>>,
    pub trace: obs::Submission,
}
/// Decide a request to compact a Flow, in its turn.
pub fn decide(
    stager: &mut timeline::Stager,
    gate: &Gate,
    request: Queued,
    recheck: Duration,
) -> Decided<Compacting> {
    let Queued {
        key,
        flow,
        viewpoint,
        reply,
        trace,
    } = request;
    let mut prepared = None;
    let failed = |error: anyhow::Error| unprepared(&error);
    let decide = || {
        let object = format!("flow:{flow}");
        gate.decide(stager.auth(), key.as_ref(), [("admin", object.as_str())])?;
        let latest = stager.known(&flow).map_err(failed)?;
        let latest = latest.ok_or_else(|| not_found(&flow))?;
        let viewpoint = viewpoint.ok_or_else(|| Failure::bad("no Viewpoint"))?;
        if viewpoint > latest {
            return Err(Failure::TooHigh(ViewpointTooHigh {
                error: ApiError {
                    error: "viewpoint_too_high",
                    message: "the Flow has no such marker yet".into(),
                },
                latest,
            }));
        }
        let command = compaction::after(recheck).and_then(|recheck| {
            Ok(Command {
                flow: flow.clone(),
                step: Step::Ask { viewpoint, recheck },
                at: cleanup::now()?,
                edge_limit: 1,
            })
        });
        prepared = command
            .and_then(|command| stager.prepare_compaction(&command))
            .map_err(failed)?;
        Ok(stager.compaction(&flow).map_err(failed)?.into())
    };
    let result = decide();
    Decided {
        prepared,
        result,
        reply,
        trace,
    }
}

// The rounds.

/// Flows of which a sweep ended, whose late uploads are to be looked for.
#[derive(Default)]
pub struct Swept {
    flows: Mutex<BTreeSet<String>>,
    bell: Notify,
}
impl Swept {
    pub fn add(&self, flows: BTreeSet<String>) {
        if !flows.is_empty() {
            self.flows.lock().unwrap().extend(flows);
            self.bell.notify_one();
        }
    }
}

/// What working through the rounds takes.
#[derive(Clone)]
pub struct Rounds {
    pub bucket: Site,
    pub snapshots: watch::Receiver<Option<timeline::Snapshot>>,
    pub queue: mpsc::Sender<Message>,
    /// Has events given BulkOrders at once.
    pub demand: Arc<Demand>,
    pub config: server_pipeline::CleanupConfig,
}
/// When to work on a Flow again, if there is more to do.
type Again = Option<Duration>;

impl Rounds {
    /// Work through what is due until dropped. Every step may be repeated.
    pub async fn run(self, swept: Arc<Swept>) {
        let rounds = Arc::new(self);
        let concurrency = rounds.config.concurrency;
        let mut running = JoinSet::<(String, Result<Again>)>::new();
        let mut busy = BTreeSet::new();
        let mut waits = BTreeMap::<String, Instant>::new();
        loop {
            tokio::select! {
                Some(ended) = running.join_next() => match ended {
                    Ok((flow, result)) => {
                        busy.remove(&flow);
                        let again = result.unwrap_or_else(|error| {
                            tracing::warn!(%flow, error = format!("{error:#}"), "compaction will retry");
                            Some(LOOK)
                        });
                        if let Some(again) = again {
                            waits.insert(flow, Instant::now() + again);
                        }
                    }
                    Err(error) => {
                        tracing::error!(%error, "compaction panicked");
                        return;
                    }
                },
                () = tokio::time::sleep(rounds.config.interval) => {}
                () = swept.bell.notified() => {}
            }
            let now = Instant::now();
            waits.retain(|_, until| *until > now);
            let room = concurrency.saturating_sub(busy.len());
            // Those that are busy keep their turn, as what is being done may have looked before.
            let late: Vec<_> = {
                let mut flows = swept.flows.lock().unwrap();
                let idle = flows.iter().filter(|flow| !busy.contains(*flow));
                let some: Vec<_> = idle.take(room).cloned().collect();
                flows.retain(|flow| !some.contains(flow));
                some
            };
            for flow in late {
                busy.insert(flow.clone());
                let rounds = rounds.clone();
                running.spawn(async move {
                    let tidied = rounds.tidy(&flow).await;
                    (flow, tidied.map(|()| None))
                });
            }
            let room = concurrency.saturating_sub(busy.len());
            let Some(snapshot) = rounds.snapshots.borrow().clone() else {
                continue;
            };
            let skip: BTreeSet<_> = busy.iter().chain(waits.keys()).cloned().collect();
            let due = tokio::task::spawn_blocking(move || {
                compaction::due(&snapshot, room, |flow| !skip.contains(flow))
            });
            let due = match due
                .await
                .context("compaction scan panicked")
                .and_then(|r| r)
            {
                Ok(due) => due,
                Err(error) => {
                    tracing::warn!(error = format!("{error:#}"), "no compaction tasks read");
                    continue;
                }
            };
            for flow in due {
                busy.insert(flow.clone());
                let rounds = rounds.clone();
                running.spawn(async move {
                    let result = obs::measured("compaction", "userspace", rounds.work(&flow)).await;
                    (flow, result)
                });
            }
        }
    }

    fn snapshot(&self) -> Result<timeline::Snapshot> {
        self.snapshots.borrow().clone().context("no Basin yet")
    }
    /// Publish one step.
    async fn take(&self, flow: &str, step: Step) -> Result<()> {
        let command = Command {
            flow: flow.into(),
            step,
            at: cleanup::now()?,
            edge_limit: self.config.edges,
        };
        let (reply, complete) = oneshot::channel();
        let message = Message::Compaction { command, reply };
        (self.queue.send(message).await)
            .ok()
            .context("the Basin stopped")?;
        complete.await.context("compaction publication stopped")?
    }

    /// Do what there is to do for a Flow.
    async fn work(&self, flow: &str) -> Result<Again> {
        let mut waiting = false;
        loop {
            let snapshot = self.snapshot()?;
            let work = compaction::work(&snapshot, flow)?;
            let place = (flow, &work.revision);
            if let Some(viewpoint) = work.round.as_ref().filter(|_| !waiting) {
                let recheck = compaction::after(self.config.recheck)?;
                let round = (&work.revision, viewpoint);
                match compaction::prepare(&self.bucket, &snapshot, flow, round, recheck).await? {
                    Ready::Begin(step) => {
                        self.take(flow, step).await?;
                        continue;
                    }
                    Ready::Unarchived => self.demand.add(flow),
                    Ready::Waiting => {}
                }
                waiting = true;
            }
            // Neither an erasure nor a look for late uploads need wait for that.
            if let Some(erasure) = &work.erasure {
                self.erase(&snapshot, place, erasure).await?;
            } else if let Some(prioritized) = work.recheck {
                self.tidy(flow).await?;
                self.take(flow, Step::Forget { prioritized }).await?;
            } else {
                return Ok(waiting.then_some(LOOK));
            }
        }
    }
    /// Let go of a range of markers and of events, and delete what S3 has of them.
    async fn erase(
        &self,
        snapshot: &timeline::Snapshot,
        place: (&str, &uuid::Uuid),
        erasure: &Erasure,
    ) -> Result<()> {
        let (flow, revision) = place;
        let cut = compaction::trim(&self.bucket, snapshot, place, erasure).await?;
        if let Some(cut) = cut {
            self.take(flow, cut).await?;
        }
        let latest = || self.snapshot();
        compaction::delete_orders(&self.bucket, latest, place, &erasure.span).await?;
        loop {
            let (markers, leases) = compaction::left(&self.snapshot()?, flow, erasure, MARKERS)?;
            if leases {
                self.take(flow, Step::Leases).await?;
                continue;
            }
            let Some(through) = markers.last().cloned() else {
                break;
            };
            for viewpoint in &markers {
                compaction::retire(&self.bucket, flow, revision, viewpoint).await?;
            }
            let erasure = erasure.viewpoint.clone();
            self.take(flow, Step::Markers { erasure, through }).await?;
        }
        let recheck = compaction::after(self.config.recheck)?;
        let erasure = erasure.viewpoint.clone();
        self.take(flow, Step::Done { erasure, recheck }).await
    }
    /// Look once for BulkOrders that came back after they were deleted.
    async fn tidy(&self, flow: &str) -> Result<()> {
        let revision = self.snapshot()?.flow_revision(flow)?.context("no Flow")?;
        let latest = || self.snapshot();
        let late = compaction::delete_late(&self.bucket, latest, (flow, &revision)).await?;
        if late > 0 {
            tracing::info!(%flow, late, "deleted BulkOrders that had come back");
        }
        Ok(())
    }
}
