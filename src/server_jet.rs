//! The Jet: its deltaflow pipeline, and the RSocket endpoint that feeds it.
use super::{
    server_pipeline::{Answer, Batch, Preparation, Publication, Work, answer_kernel},
    *,
};
use basinsync::{
    deltaflow::{Code, Draft, Outcome, Request, Row, Verdict},
    flow_orders,
};
use basinsync_rsocket::{
    Error as SocketError, Failure as Refusal, Payload, Setup,
    connection::Limits,
    memory::Memory,
    socket::{RSocket, Receiver, Responder, Sender},
    websocket::{self, Policy},
};
use num_bigint::BigUint;
use std::{
    collections::{BTreeMap, BTreeSet, VecDeque},
    future::pending,
};
use tokio::{
    net::{TcpListener, TcpStream},
    sync::SemaphorePermit,
    task::JoinSet,
    time::timeout,
};
use uuid::Uuid;

const CONNECTIONS: usize = 1024;
/// Channels open at once, on all connections.
const CHANNELS: usize = 1024;
/// Bytes of requests held at once, until their batch is prepared, and connections
/// that may be sending long ones.
const HELD_BYTES: usize = 32 * MAX_BODY;
const LONG_MESSAGES: usize = 8;
/// Requests all channels may have unanswered, beyond one each.
const SHARED_CREDIT: usize = 4096;
/// Bytes one channel may have unanswered, judging by its largest request so far.
const CHANNEL_BYTES: usize = 8 * MAX_BODY;
/// How long a client may take to open its connection, and to leave a closing one.
const OPENING: Duration = Duration::from_secs(10);
const CLOSING: Duration = Duration::from_secs(10);

#[cfg(test)]
mod tests;

type Answered = (Outcome, BigUint);

pub struct Queued {
    request: Request,
    reply: oneshot::Sender<Answered>,
    trace: obs::Submission,
}
pub enum Message {
    Deltaflow(Queued),
    Kernel(Box<basinsync::kernel::Request>),
    Barrier(oneshot::Sender<Result<()>>),
}

/// Where the Jet finds Flows it has not recorded.
pub struct Basin {
    pub queue: mpsc::Sender<super::Message>,
    pub published: watch::Receiver<Option<timeline::Snapshot>>,
}
impl Basin {
    /// Each Flow's revision, or `None` once the Basin has caught up without it.
    async fn revisions(&self, flows: Vec<String>) -> Result<BTreeMap<String, Option<Uuid>>> {
        let snapshot = self.published.borrow().clone();
        // A revision never changes, so any published state that has one will do.
        let mut found = tokio::task::spawn_blocking(move || {
            flows
                .into_iter()
                .map(|flow| {
                    let revision = match &snapshot {
                        Some(snapshot) => snapshot.flow_revision(&flow)?,
                        None => None,
                    };
                    Ok((flow, revision))
                })
                .collect::<Result<BTreeMap<_, _>>>()
        })
        .await
        .context("Flow lookup panicked")??;
        let missing: Vec<_> = found
            .iter()
            .filter(|(_, revision)| revision.is_none())
            .map(|(flow, _)| flow.clone())
            .collect();
        if !missing.is_empty() {
            let (reply, revisions) = oneshot::channel();
            self.queue
                .send(super::Message::Revisions {
                    flows: missing,
                    reply,
                })
                .await
                .map_err(|_| anyhow::anyhow!("the Basin stopped"))?;
            let revisions = revisions.await.context("the Basin stopped")?;
            found.extend(revisions.into_iter().map(|(flow, id)| (flow, Some(id))));
        }
        Ok(found)
    }
}

fn unknown_outcome() -> Outcome {
    Outcome::Failure(
        Code::Stopped,
        "the Jet is stopping; the outcome may be unknown".into(),
    )
}

pub enum Reply {
    Kernel {
        channel: oneshot::Sender<Result<Viewpoint>>,
        viewpoint: Viewpoint,
    },
    Deltaflow {
        trace: obs::Submission,
        channel: oneshot::Sender<Answered>,
        outcome: Outcome,
    },
}
impl Answer for Reply {
    fn kernel(channel: oneshot::Sender<Result<Viewpoint>>, viewpoint: Viewpoint) -> Self {
        Self::Kernel { channel, viewpoint }
    }
    #[cfg(test)]
    fn is_kernel(&self) -> bool {
        matches!(self, Self::Kernel { .. })
    }
    fn accepts(&self) -> bool {
        matches!(
            self,
            Self::Deltaflow {
                outcome: Outcome::Success,
                ..
            }
        )
    }
    fn finish(self, published: bool, prefix: &timeline::Prefix) {
        match self {
            Self::Kernel { channel, viewpoint } => answer_kernel(channel, viewpoint, published),
            Self::Deltaflow {
                trace,
                channel,
                outcome,
            } => {
                let outcome = if published {
                    outcome
                } else {
                    unknown_outcome()
                };
                let result = match outcome.code() {
                    None => "ok",
                    Some(Code::Internal | Code::Stopped) => "failed",
                    Some(_) => "rejected",
                };
                trace.finish(result, prefix.milestone(), !channel.is_closed());
                let _ = channel.send((outcome, prefix.milestone().clone()));
            }
        }
    }
}

impl Work for Message {
    type Reply = Reply;
    type Context = Basin;
    fn kernel(request: basinsync::kernel::Request) -> Self {
        Self::Kernel(request.into())
    }
    fn barrier(reply: oneshot::Sender<Result<()>>) -> Self {
        Self::Barrier(reply)
    }
    fn batched(&self) -> Option<usize> {
        match self {
            Self::Deltaflow(queued) => Some(queued.request.bytes().len()),
            _ => None,
        }
    }
    fn reject(self, prefix: &timeline::Prefix) {
        match self {
            Self::Deltaflow(queued) => Reply::Deltaflow {
                trace: queued.trace,
                channel: queued.reply,
                outcome: unknown_outcome(),
            }
            .finish(false, prefix),
            Self::Kernel(request) => {
                let _ = request
                    .reply
                    .send(Err(anyhow::anyhow!("publication stopped")));
            }
            Self::Barrier(reply) => {
                let _ = reply.send(Err(anyhow::anyhow!("publication stopped")));
            }
        }
    }
    async fn prepare(
        preparation: &mut Preparation<Self>,
        queue: &mut mpsc::Receiver<Self>,
    ) -> Result<()> {
        let mut pending = None;
        loop {
            let message = match pending.take() {
                Some(message) => Some(message),
                None => preparation.next(queue).await?,
            };
            match message {
                None => return Ok(()),
                Some(Self::Barrier(reply)) => preparation.barrier(reply).await?,
                Some(Self::Kernel(request)) => {
                    let span = request.span.clone();
                    preparation.kernel(*request).instrument(span).await?;
                }
                Some(first) => {
                    let permit = preparation.slot().await?;
                    let batch;
                    (batch, pending) = preparation.collect(queue, first).await?;
                    let batch = batch
                        .into_iter()
                        .filter_map(|message| match message {
                            Self::Deltaflow(queued) => Some(queued),
                            _ => None,
                        })
                        .collect();
                    let batch = deltaflow(preparation, batch, permit).await?;
                    preparation.send(Publication::Batch(batch)).await?;
                }
            }
        }
    }
}

enum Decision {
    Decided(Draft, Vec<Outcome>),
    /// Flows whose revisions the Basin must give first.
    Unrecorded(Vec<String>),
}

/// Check each request against the Flows that everything prepared before it leaves.
fn decide(
    stager: &mut timeline::Stager,
    batch: &[Queued],
    revisions: &BTreeMap<String, Option<Uuid>>,
) -> Result<Decision> {
    let flows: BTreeSet<_> = batch.iter().flat_map(|q| q.request.flows()).collect();
    let mut rows = BTreeMap::new();
    let mut unrecorded = vec![];
    for flow in flows {
        match (stager.flow(flow)?, revisions.get(flow)) {
            (Some(row), _) => drop(rows.insert(flow.as_str(), row)),
            (None, Some(Some(revision))) => drop(rows.insert(flow, Row::new(*revision))),
            (None, Some(None)) => {}
            (None, None) => unrecorded.push(flow.clone()),
        }
    }
    if !unrecorded.is_empty() {
        return Ok(Decision::Unrecorded(unrecorded));
    }
    let mut draft = Draft::default();
    let mut outcomes = Vec::with_capacity(batch.len());
    for queued in batch {
        let verdict = draft.decide(queued.request.clone(), |flow| Ok(rows.get(flow).cloned()))?;
        outcomes.push(match verdict {
            Verdict::Accepted => Outcome::Success,
            Verdict::Missing(flow) => Outcome::Failure(
                Code::FlowNotFound,
                format!("commit Flow {flow:?} before appending to it"),
            ),
            Verdict::Conflict(latest) => Outcome::Conflict(latest),
        });
    }
    Ok(Decision::Decided(draft, outcomes))
}

async fn deltaflow(
    preparation: &mut Preparation<Message>,
    mut batch: Vec<Queued>,
    permit: OwnedSemaphorePermit,
) -> Result<Batch<Reply>> {
    let mut trace = obs::BatchTrace::new("deltaflow");
    for queued in &mut batch {
        queued.trace.assigned(&trace);
    }
    // `write_stager` probes whenever nothing is unpublished.
    let mut fresh = preparation.settled()?;
    let mut stager = preparation.write_stager().await?;
    let mut revisions = BTreeMap::new();
    let (draft, outcomes) = loop {
        let decision;
        (stager, batch, revisions, decision) = tokio::task::spawn_blocking(move || {
            let decision = decide(&mut stager, &batch, &revisions)?;
            Ok::<_, anyhow::Error>((stager, batch, revisions, decision))
        })
        .await
        .context("deltaflow validation panicked")??;
        match decision {
            Decision::Unrecorded(flows) => {
                revisions.extend(preparation.context.revisions(flows).await?);
            }
            // Without an event to prove it, only a probe since these requests
            // arrived shows that no other server is ahead.
            Decision::Decided(draft, _) if draft.requests().is_empty() && !fresh => {
                preparation.stager = Some(stager);
                stager = preparation.refreshed(true).await?.into_stager();
                fresh = true;
            }
            Decision::Decided(draft, outcomes) => break (draft, outcomes),
        }
    };
    let (stager, batch) = tokio::task::spawn_blocking(move || {
        let _entered = trace.span.clone().entered();
        let mut outcomes = outcomes;
        let mut prepared = None;
        if !draft.requests().is_empty() {
            match stager.prepare_deltaflow(&draft) {
                Ok(event) => prepared = Some(event),
                Err(error) => {
                    trace.preparation_failed();
                    anyhow::ensure!(!stager.poisoned(), "database group restoration failed");
                    // Conflicts too may rest on what this batch failed to append.
                    for outcome in &mut outcomes {
                        if !matches!(outcome, Outcome::Failure(..)) {
                            *outcome = Outcome::Failure(Code::Internal, format!("{error:#}"));
                        }
                    }
                }
            }
        }
        let prefix = stager.prefix();
        trace.prepared(prefix.milestone());
        let replies = batch
            .into_iter()
            .zip(outcomes)
            .map(|(queued, outcome)| Reply::Deltaflow {
                trace: queued.trace,
                channel: queued.reply,
                outcome,
            })
            .collect();
        let batch = Batch {
            trace,
            prepared,
            prefix,
            replies,
            _permit: permit,
        };
        Ok((stager, batch))
    })
    .await
    .context("deltaflow preparation panicked")??;
    preparation.stager = Some(stager);
    Ok(batch)
}

/// Answers deltaflow channels, on any number of connections.
#[derive(Clone)]
struct Endpoint {
    queue: mpsc::Sender<Message>,
    published: watch::Receiver<timeline::Prefix>,
    stop: watch::Receiver<bool>,
    channels: Arc<Semaphore>,
    credit: Arc<Semaphore>,
    /// The most requests one channel may have unanswered.
    window: usize,
}

enum Pending {
    Answered(Outcome),
    Queued(oneshot::Receiver<Answered>),
    /// Its reply waits for the client to take it.
    Settled(Payload, Option<Code>),
}

impl Endpoint {
    async fn submit(&self, payload: Payload) -> Pending {
        let trace = obs::Submission::new("deltaflow");
        let request = Request::decode(payload.data).and_then(|request| {
            flow_orders::check_keys(&request)?;
            Ok(request)
        });
        let request = match request {
            Ok(request) => request,
            Err(error) => {
                trace.finish("rejected", self.published.borrow().milestone(), true);
                return Pending::Answered(Outcome::Failure(Code::Malformed, format!("{error:#}")));
            }
        };
        let (reply, answer) = oneshot::channel();
        let queued = Message::Deltaflow(Queued {
            request,
            reply,
            trace,
        });
        if let Err(error) = self.queue.send(queued).await {
            error.0.reject(&self.published.borrow());
        }
        Pending::Queued(answer)
    }

    /// The reply, and its error if any. It keeps its progress when dropped.
    async fn answer(&self, pending: &mut Pending) -> Result<(Payload, Option<Code>), Refusal> {
        let published = || self.published.borrow().milestone().clone();
        let (outcome, milestone) = match pending {
            Pending::Settled(reply, code) => return Ok((reply.clone(), *code)),
            Pending::Answered(outcome) => (outcome.clone(), published()),
            // A worker that fails drops what it had not answered.
            Pending::Queued(answer) => {
                (answer.await).unwrap_or_else(|_| (unknown_outcome(), published()))
            }
        };
        let reply = outcome.encode(&milestone);
        let reply = Payload::new(reply.map_err(|error| Refusal::application(error.to_string()))?);
        *pending = Pending::Settled(reply.clone(), outcome.code());
        Ok((reply, outcome.code()))
    }
}

async fn stopped_by(stop: &mut watch::Receiver<bool>) {
    let _ = stop.wait_for(|stopped| *stopped).await;
}

impl Responder for Endpoint {
    async fn request_channel(&self, input: Receiver, output: &mut Sender) -> Result<(), Refusal> {
        let mut stop = self.stop.clone();
        let Ok(_channel) = self.channels.try_acquire() else {
            return Err(Refusal::rejected("too many open channels"));
        };
        if *stop.borrow() {
            return Err(Refusal::rejected("the Jet is stopping"));
        }
        // The first grant counts the payload that opened the channel.
        let _ = input.grant(1);
        let mut input = Some(input);
        let mut borrowed: Option<SemaphorePermit> = None;
        let mut window = self.window;
        let mut unanswered = VecDeque::new();
        while input.is_some() || !unanswered.is_empty() {
            let open = input.is_some();
            let receive = async {
                match &mut input {
                    Some(input) => input.recv().await,
                    None => pending().await,
                }
            };
            // While the client leaves a reply untaken, go on taking its requests, so
            // that they do not keep the memory all clients share.
            let answer = async {
                match unanswered.front_mut() {
                    Some(first) => {
                        let (reply, code) = self.answer(first).await?;
                        Ok::<_, Refusal>((output.send(reply).await, code))
                    }
                    None => pending().await,
                }
            };
            let mut grant = 0;
            let held = 1 + borrowed.as_ref().map_or(0, SemaphorePermit::num_permits);
            tokio::select! {
                biased;
                () = stopped_by(&mut stop), if open => input = None,
                answered = answer => {
                    let (sent, code) = answered?;
                    unanswered.pop_front();
                    if sent.is_err() || code == Some(Code::Stopped) {
                        return Ok(());
                    }
                    // Give back borrowed credit that is too much or that others need.
                    let excess = held > window || self.credit.available_permits() == 0;
                    match borrowed.as_mut().filter(|_| excess).and_then(|b| b.split(1)) {
                        Some(returned) => drop(returned),
                        None => grant += 1,
                    }
                }
                payload = receive => match payload {
                    Some(Ok(payload)) => {
                        window = window.min((CHANNEL_BYTES / payload.data.len().max(1)).max(1));
                        unanswered.push_back(self.submit(payload).await);
                        // A busy channel doubles its credit until it has a window.
                        for _ in held..window.min(held + 2) {
                            if let Ok(more) = self.credit.try_acquire() {
                                match &mut borrowed {
                                    Some(borrowed) => borrowed.merge(more),
                                    None => borrowed = Some(more),
                                }
                                grant += 1;
                            }
                        }
                    }
                    // Its stream has already failed.
                    Some(Err(_)) => return Ok(()),
                    None => input = None,
                },
            }
            if grant > 0
                && let Some(input) = &input
            {
                let _ = input.grant(grant);
            }
        }
        Ok(())
    }
}

/// What the Jet allows a client, and what all of them share.
fn policy(origins: Arc<[String]>) -> Policy {
    let limits = Limits {
        max_payload: MAX_BODY,
        max_streams: 64,
        max_unfinished: 2 * MAX_BODY,
        ..Limits::default()
    };
    Policy {
        limits,
        memory: Memory::new(HELD_BYTES, LONG_MESSAGES),
        origins,
    }
}

async fn connection(
    stream: TcpStream,
    policy: Policy,
    endpoint: Endpoint,
) -> Result<(), SocketError> {
    let mut stop = endpoint.stop.clone();
    let (open, opened) = oneshot::channel::<RSocket>();
    let serving = websocket::serve_public(stream, &policy, |_: Setup, socket| async move {
        let _ = open.send(socket);
        Ok(endpoint)
    });
    tokio::pin!(serving);
    let socket = tokio::select! {
        result = &mut serving => return result,
        opened = timeout(OPENING, opened) => match opened {
            Ok(Ok(socket)) => socket,
            _ => return Err(SocketError::Closed("no SETUP in time".into())),
        },
    };
    tokio::select! {
        result = &mut serving => result,
        () = stopped_by(&mut stop) => {
            socket.drain();
            serving.await
        }
    }
}

/// Serve connections until told to stop, then let each answer what it can.
async fn listen(listener: TcpListener, policy: Policy, endpoint: Endpoint) {
    let mut connections = JoinSet::new();
    let mut stop = endpoint.stop.clone();
    loop {
        tokio::select! {
            biased;
            () = stopped_by(&mut stop) => break,
            Some(ended) = connections.join_next() => match ended {
                Ok(Ok(())) => {}
                Ok(Err(error)) => tracing::debug!(%error, "Jet connection ended"),
                Err(error) => tracing::error!(%error, "Jet connection panicked"),
            },
            // The rest wait in the listener's backlog.
            accepted = listener.accept(), if connections.len() < CONNECTIONS => match accepted {
                Ok((stream, _)) => {
                    let _ = stream.set_nodelay(true);
                    connections.spawn(connection(stream, policy.clone(), endpoint.clone()));
                }
                Err(error) => {
                    tracing::warn!(%error, "Jet accept failed");
                    tokio::time::sleep(Duration::from_millis(100)).await;
                }
            },
        }
    }
    drop(listener);
    let drained = async { while connections.join_next().await.is_some() {} };
    if timeout(CLOSING, drained).await.is_err() {
        connections.shutdown().await;
    }
}

/// Recover the Jet and serve it until `stop`, or until it fails: that ends the Jet
/// alone. The returned task ends once its connections and pipeline have.
pub async fn start(
    listener: TcpListener,
    origins: Arc<[String]>,
    site: Site,
    settings: Settings,
    basin: Basin,
    mut stop: watch::Receiver<bool>,
) -> Result<tokio::task::JoinHandle<()>> {
    let state = obs::measured(
        "recovery",
        "jet",
        timeline::recover_with(&site, basinsync::recovery::Config::jet_from_env()?),
    )
    .await
    .context("recover Jet Timeline")?;
    let next = &state.milestone + 1u8;
    timeline::key(site.reservoir, &next)?;
    let window = (settings.batch_max * PIPELINE_BATCHES).max(32);
    let (queue, receiver) = mpsc::channel(window);
    let (published, published_rx) = watch::channel(state.prefix());
    let (closing, closed) = watch::channel(false);
    let (shutdown, shutdown_rx) = watch::channel(false);
    let endpoint = Endpoint {
        queue: queue.clone(),
        published: published_rx,
        stop: closed,
        channels: Arc::new(Semaphore::new(CHANNELS)),
        credit: Arc::new(Semaphore::new(SHARED_CREDIT)),
        window,
    };
    let worker = Worker {
        maintenance: queue,
        context: basin,
        snapshots: watch::Sender::new(None),
        bucket: site,
        state,
        settings,
    };
    tracing::info!(address = %listener.local_addr()?, next_milestone = %next, "Jet ready");
    let mut worker = tokio::spawn(worker.run(receiver, published, shutdown_rx));
    let listening = tokio::spawn(listen(listener, policy(origins), endpoint));
    Ok(tokio::spawn(async move {
        let ended = tokio::select! {
            ended = &mut worker => Some(ended),
            () = stopped_by(&mut stop) => None,
        };
        closing.send_replace(true);
        if let Err(error) = listening.await {
            tracing::error!(%error, "Jet listener panicked");
        }
        shutdown.send_replace(true);
        let ended = match ended {
            Some(ended) => ended,
            None => worker.await,
        };
        if let Err(error) = ended.context("Jet worker panicked").and_then(|r| r) {
            tracing::error!(%error, "Jet stopped");
        }
    }))
}
