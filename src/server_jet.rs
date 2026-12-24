//! The Jet: its deltaflow pipeline, and the RSocket endpoint that feeds it.
use super::{
    server_auth::{Door, Half},
    server_pipeline::{Answer, Batch, Preparation, Publication, Work, answer_kernel},
    server_reads::{self, Reads, UNTAKEN_REPLIES},
    server_role::{Desk, Lookup, Peers, Post, Report, Role, Route, Station, Term},
    *,
};
use basinsync::{
    auth::{Gate, Intent, Presented},
    deltaflow::{Code, Draft, Outcome, Request, Row, Verdict, is_stopped},
    flow_orders,
    follower::Message as Tuple,
};
use basinsync_rsocket::{
    Error as SocketError, Failure as Refusal, Payload, Setup,
    connection::Limits,
    frame::code,
    memory::Memory,
    socket::{RSocket, Receiver, Responder, Sender},
    websocket::{self, Policy},
};
use iroh::endpoint::{RecvStream, SendStream};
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
/// Changes to keys and grants that one stream may carry.
const INTENTS: usize = 1024;
/// How long a client may take to open its connection, and to leave a closing one.
const OPENING: Duration = Duration::from_secs(10);
const CLOSING: Duration = Duration::from_secs(10);
/// How long a client may take none of what waits for it.
const UNTAKEN: Duration = Duration::from_secs(30);
/// How long requests wait for a leader once their Jet is told to stop.
const SEEKING: Duration = Duration::from_secs(1);

#[cfg(test)]
pub(crate) mod tests;

type Answered = (Outcome, BigUint);

pub struct Queued {
    key: Option<Presented>,
    request: Request,
    reply: oneshot::Sender<Answered>,
    trace: obs::Submission,
}
pub enum Message {
    Deltaflow(Queued),
    Kernel(Box<basinsync::kernel::Request>),
    Barrier(oneshot::Sender<Result<()>>),
    Lookup(Lookup),
    /// Changes that the Basin journaled, in order.
    Intents(Vec<Intent>),
}

/// Where the Jet finds Flows it has not recorded.
#[derive(Clone)]
pub struct Basin {
    pub route: Route<super::Message>,
    pub published: watch::Receiver<Option<timeline::Snapshot>>,
    /// How the Jet beside it decides who may append.
    pub gate: Gate,
}
impl Basin {
    /// Each Flow's revision, or `None` once the Basin has caught up without it.
    pub async fn revisions(&self, flows: Vec<String>) -> Result<BTreeMap<String, Option<Uuid>>> {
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
            let revisions = self.route.look_up(missing).await?;
            found.extend(revisions.into_iter().map(|(flow, id)| (flow, Some(id))));
        }
        Ok(found)
    }
}

fn unknown_outcome() -> Outcome {
    Outcome::Failure(
        Code::Stopped,
        "publication stopped; the outcome may be unknown".into(),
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
    const NAME: &str = "Jet";
    fn lookup(lookup: Lookup) -> Self {
        Self::Lookup(lookup)
    }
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
            // Dropping the reply says so, and the Basin pushes again.
            Self::Lookup(_) | Self::Intents(_) => {}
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
                Some(Self::Lookup(lookup)) => preparation.look_up(lookup).await?,
                Some(Self::Intents(intents)) => pushed(preparation, intents).await?,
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
    gate: &Gate,
    batch: &[Queued],
    revisions: &BTreeMap<String, Option<Uuid>>,
) -> Result<Decision> {
    let auth = stager.auth();
    let refusals = batch.iter().map(|queued| {
        let flows = queued.request.flows().map(|flow| format!("flow:{flow}"));
        let flows: Vec<_> = flows.collect();
        let needs = flows.iter().map(|flow| ("appender", flow.as_str()));
        gate.decide(auth, queued.key.as_ref(), needs).err()
    });
    let refusals: Vec<_> = refusals.collect();
    let allowed = batch.iter().zip(&refusals).filter(|(_, r)| r.is_none());
    let flows: BTreeSet<_> = allowed.flat_map(|(q, _)| q.request.flows()).collect();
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
    for (queued, refusal) in batch.iter().zip(refusals) {
        if let Some(refusal) = refusal {
            let message = refusal.message().into();
            outcomes.push(Outcome::Failure(refusal.into(), message));
            continue;
        }
        let verdict = draft.decide(queued.request.clone(), |flow| Ok(rows.get(flow).cloned()))?;
        outcomes.push(match verdict {
            Verdict::Accepted => Outcome::Success,
            Verdict::Missing(flow) => Outcome::Failure(
                Code::FlowNotFound,
                format!("commit to Flow {flow:?}, or reserve nodes for it, before appending to it"),
            ),
            Verdict::Conflict(latest) => Outcome::Conflict(latest),
        });
    }
    Ok(Decision::Decided(draft, outcomes))
}

/// Put in effect those of `intents` that come next.
async fn pushed(preparation: &mut Preparation<Message>, intents: Vec<Intent>) -> Result<()> {
    let next = |stager: &timeline::Stager, mut intents: Vec<Intent>| {
        let mut number = stager.auth().effect.number;
        intents.retain(|intent| {
            let next = intent.number == number + 1;
            number += u64::from(next);
            next
        });
        intents
    };
    let stager = (preparation.stager.as_ref()).context("missing preparation state")?;
    let intents = next(stager, intents);
    if intents.is_empty() {
        return Ok(());
    }
    let permit = preparation.slot().await?;
    let mut stager = preparation.write_stager().await?;
    let (stager, batch) = tokio::task::spawn_blocking(move || {
        let mut trace = obs::BatchTrace::new("jet_auth");
        let _entered = trace.span.clone().entered();
        // Another server may have been pushed some of them.
        let intents = next(&stager, intents);
        let mut prepared = None;
        if !intents.is_empty() {
            match stager.prepare_pushed(&intents) {
                Ok(event) => prepared = Some(event),
                Err(error) => {
                    trace.preparation_failed();
                    anyhow::ensure!(!stager.poisoned(), "database group restoration failed");
                    tracing::error!(error = format!("{error:#}"), "authintent refused");
                }
            }
        }
        let prefix = stager.prefix();
        trace.prepared(prefix.milestone());
        let batch = Batch {
            trace,
            prepared,
            prefix,
            replies: vec![],
            _permit: permit,
        };
        Ok::<_, anyhow::Error>((stager, batch))
    })
    .await
    .context("authintent preparation panicked")??;
    preparation.stager = Some(stager);
    preparation.send(Publication::Batch(batch)).await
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
        let gate = preparation.context.gate.clone();
        (stager, batch, revisions, decision) = tokio::task::spawn_blocking(move || {
            let decision = decide(&mut stager, &gate, &batch, &revisions)?;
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
pub struct Endpoint {
    route: Route<Message>,
    pub published: watch::Receiver<timeline::Prefix>,
    pub stop: watch::Receiver<bool>,
    channels: Arc<Semaphore>,
    credit: Arc<Semaphore>,
    /// Shared by clients and followers.
    pub memory: Memory,
    /// The most requests one channel may have unanswered.
    window: usize,
    pub door: Arc<Door<Message>>,
    /// What this connection's client presented.
    pub key: Option<Presented>,
    pub reads: Arc<Reads>,
    /// This connection's turns to make replies to reads.
    pub untaken: Arc<Semaphore>,
    pub basin: Basin,
    pub bucket: Site,
}

/// A request handed on, and how its answer comes back.
enum Waiting {
    /// No term need see it.
    Refused(Outcome),
    /// No one took it.
    Unapplied,
    Unknown,
    Worker(Arc<Term<Message>>, oneshot::Receiver<Answered>),
    Leader(oneshot::Receiver<Option<Vec<u8>>>),
}
enum Settled {
    Answered(Outcome, BigUint),
    /// The leader's own reply.
    Relayed(Vec<u8>),
    /// It was not and will not be applied by the term that had it.
    Unapplied,
}

impl Endpoint {
    fn checked(&self, payload: Payload) -> Result<Request, Outcome> {
        Request::decode(payload.data)
            .and_then(|request| {
                flow_orders::check_keys(&request)?;
                Ok(request)
            })
            .map_err(|error| {
                obs::Submission::new("deltaflow").finish(
                    "rejected",
                    self.published.borrow().milestone(),
                    true,
                );
                Outcome::Failure(Code::Malformed, format!("{error:#}"))
            })
    }

    /// Queue `request` in a term of this server's own.
    async fn submit(
        &self,
        term: &Arc<Term<Message>>,
        key: Option<Presented>,
        request: Request,
    ) -> Waiting {
        let Role::Leading(reign) = &term.role else {
            return Waiting::Unapplied;
        };
        let Ok(slot) = reign.queue.reserve().await else {
            return Waiting::Unapplied;
        };
        let (reply, answer) = oneshot::channel();
        slot.send(Message::Deltaflow(Queued {
            key,
            request,
            reply,
            trace: obs::Submission::new("deltaflow"),
        }));
        Waiting::Worker(term.clone(), answer)
    }

    /// Take the changes that a follower's Basin pushes.
    async fn pushed(
        &self,
        term: &Term<Message>,
        first: Intent,
        mut recv: RecvStream,
    ) -> Result<()> {
        let mut intents = vec![first];
        while let Some(message) = Tuple::read(&mut recv).await? {
            let Tuple::Authintent(intent) = message else {
                bail!("not an authintent");
            };
            anyhow::ensure!(intents.len() < INTENTS, "too many authintents at once");
            intents.push(intent);
        }
        if let Role::Leading(reign) = &term.role {
            let _ = reign.queue.send(Message::Intents(intents)).await;
        }
        Ok(())
    }

    /// Cancellation loses nothing.
    async fn settled(&self, waiting: &mut Waiting) -> Settled {
        let published = || self.published.borrow().milestone().clone();
        let unknown = || Settled::Answered(unknown_outcome(), published());
        match waiting {
            Waiting::Refused(outcome) => Settled::Answered(outcome.clone(), published()),
            Waiting::Unapplied => Settled::Unapplied,
            Waiting::Unknown => unknown(),
            // A worker that fails drops what it had not answered.
            Waiting::Worker(term, answer) => {
                let answer = answer.await.ok();
                let stopped = (answer.as_ref())
                    .is_none_or(|(outcome, _)| outcome.code() == Some(Code::Stopped));
                match answer {
                    _ if stopped && matches!(&term.role, Role::Leading(r) if r.lost()) => {
                        Settled::Unapplied
                    }
                    Some((outcome, milestone)) => Settled::Answered(outcome, milestone),
                    None => unknown(),
                }
            }
            Waiting::Leader(answer) => match answer.await {
                Ok(Some(reply)) => Settled::Relayed(reply),
                Ok(None) => Settled::Unapplied,
                Err(_) => unknown(),
            },
        }
    }
}

type Forward = (Request, oneshot::Sender<Option<Vec<u8>>>);

/// Carry one client channel's requests to the leader, and its replies back. A
/// dropped reply is one whose outcome is unknown.
async fn upstream(
    term: Arc<Term<Message>>,
    key: Option<Presented>,
    mut requests: mpsc::UnboundedReceiver<Forward>,
) {
    let Role::Following(link, _) = &term.role else {
        return;
    };
    let opened = async {
        let (mut send, recv) = link.open().await?;
        send.write_all(&Tuple::Channel { key }.encode()?).await?;
        Ok::<_, anyhow::Error>((send, recv))
    };
    let Ok((mut send, mut recv)) = opened.await else {
        while let Some((_, reply)) = requests.recv().await {
            if link.over() {
                let _ = reply.send(None);
            }
        }
        return;
    };
    let (sent, mut unanswered) = mpsc::unbounded_channel::<oneshot::Sender<_>>();
    let write = async move {
        while let Some((request, reply)) = requests.recv().await {
            let written = match Tuple::Deltaflow(request).encode() {
                Ok(message) => send.write_all(&message).await.is_ok(),
                Err(_) => false,
            };
            if written {
                let _ = sent.send(reply);
            } else if link.over() {
                // A leader cannot act on part of a message.
                let _ = reply.send(None);
            }
        }
        let _ = send.finish();
    };
    let read = async {
        while let Some(reply) = unanswered.recv().await {
            let Ok(Some(Tuple::Replied(replied))) = Tuple::read(&mut recv).await else {
                return;
            };
            let _ = reply.send(replied);
        }
    };
    tokio::pin!(read);
    tokio::select! {
        () = &mut read => {}
        () = write => read.await,
    }
}

enum Entry {
    /// Kept until it is settled, in case a term hands it back. A malformed one is
    /// already `Refused`, and settled in its turn: replies never go back in time.
    Open(Option<Request>, Waiting),
    /// Its reply waits for the client to take it. `true` for `stopped`.
    Settled(Bytes, bool),
}

/// One client channel's unanswered requests, in order. Those a term hands back go
/// to the next, still in order.
#[derive(Default)]
struct Lane {
    entries: VecDeque<Entry>,
    /// How many entries, from the front, are settled.
    settled: usize,
    /// How many are settled or with `term`.
    sent: usize,
    term: Option<Arc<Term<Message>>>,
    /// The leader's end, if `term` follows one.
    leader: Option<mpsc::UnboundedSender<Forward>>,
    /// The last term that handed requests back.
    after: Option<u64>,
}
impl Lane {
    fn push(&mut self, entry: Entry) {
        self.entries.push_back(entry);
    }
    /// The first reply that the client may take.
    fn first(&self) -> Option<(Payload, bool)> {
        match self.entries.front() {
            Some(Entry::Settled(reply, stopped)) => Some((Payload::new(reply.clone()), *stopped)),
            _ => None,
        }
    }
    /// The client took that.
    fn pop(&mut self) {
        self.entries.pop_front();
        self.settled -= 1;
        self.sent -= 1;
    }
    /// The first request not settled, unless it has yet to be sent.
    fn unsettled(&mut self) -> Option<&mut Waiting> {
        match self.entries.get_mut(self.settled) {
            Some(Entry::Open(request, waiting))
                if request.is_none() || self.settled < self.sent =>
            {
                Some(waiting)
            }
            _ => None,
        }
    }
    fn settle(&mut self, reply: Vec<u8>, stopped: bool) {
        self.entries[self.settled] = Entry::Settled(reply.into(), stopped);
        self.settled += 1;
        self.sent = self.sent.max(self.settled);
    }
    /// Whether to send more. Another term's requests must be settled first.
    fn ready(&self, endpoint: &Endpoint) -> bool {
        self.sent < self.entries.len()
            && (self.sent == self.settled
                || (self.term.as_ref())
                    .is_some_and(|term| term.number == endpoint.route.current().number))
    }
    async fn send(&mut self, endpoint: &Endpoint, term: Arc<Term<Message>>) {
        if (self.term.as_ref()).is_none_or(|current| current.number != term.number) {
            self.leader = None;
            if let Role::Following(..) = &term.role {
                let (leader, requests) = mpsc::unbounded_channel();
                tokio::spawn(upstream(term.clone(), endpoint.key.clone(), requests));
                self.leader = Some(leader);
            }
            self.term = Some(term.clone());
        }
        for entry in self.entries.iter_mut().skip(self.sent) {
            self.sent += 1;
            let Entry::Open(Some(request), waiting) = entry else {
                continue;
            };
            *waiting = match &term.role {
                Role::Stopped => Waiting::Unknown,
                Role::Following(link, _) => {
                    let (reply, answer) = oneshot::channel();
                    let forward = (request.clone(), reply);
                    match self.leader.as_ref().map(|leader| leader.send(forward)) {
                        Some(Ok(())) => Waiting::Leader(answer),
                        _ if link.over() => Waiting::Unapplied,
                        _ => Waiting::Unknown,
                    }
                }
                _ => {
                    endpoint
                        .submit(&term, endpoint.key.clone(), request.clone())
                        .await
                }
            };
        }
    }
    /// Take back everything `term` had.
    fn retract(&mut self) {
        self.sent = self.settled;
        self.leader = None;
        self.after = self.term.take().map(|term| term.number);
    }
}

fn refusable<T>(result: Result<T>) -> Result<T, Refusal> {
    result.map_err(|error| Refusal::application(error.to_string()))
}

pub async fn stopped_by(stop: &mut watch::Receiver<bool>) {
    let _ = stop.wait_for(|stopped| *stopped).await;
}

impl Responder for Endpoint {
    async fn request_stream(&self, request: Payload, output: &mut Sender) -> Result<(), Refusal> {
        server_reads::serve(self, request, output).await
    }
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
        let mut lane = Lane::default();
        let mut stopping = self.stop.clone();
        while input.is_some() || !lane.entries.is_empty() {
            let open = input.is_some();
            let receive = async {
                match &mut input {
                    Some(input) => input.recv().await,
                    None => pending().await,
                }
            };
            let (ready, after) = (lane.ready(self), lane.after);
            let next = async {
                tokio::select! {
                    term = self.route.next(after) => term,
                    // Clients of a Jet that stops need not wait for a leader.
                    () = async {
                        stopped_by(&mut stopping).await;
                        tokio::time::sleep(SEEKING).await;
                    } => Term::stopped(),
                }
            };
            // While the client leaves a reply untaken, go on settling and taking its
            // requests, so that they do not keep the memory all clients share.
            let first = lane.first();
            let send = async {
                match first {
                    Some((reply, stopped)) => (output.send(reply).await, stopped),
                    None => pending().await,
                }
            };
            let settle = async {
                match lane.unsettled() {
                    Some(waiting) => self.settled(waiting).await,
                    None => pending().await,
                }
            };
            let mut grant = 0;
            let held = 1 + borrowed.as_ref().map_or(0, SemaphorePermit::num_permits);
            tokio::select! {
                biased;
                () = stopped_by(&mut stop), if open => input = None,
                (sent, stopped) = send => {
                    lane.pop();
                    if sent.is_err() || stopped {
                        return Ok(());
                    }
                    // Give back borrowed credit that is too much or that others need.
                    let excess = held > window || self.credit.available_permits() == 0;
                    match borrowed.as_mut().filter(|_| excess).and_then(|b| b.split(1)) {
                        Some(returned) => drop(returned),
                        None => grant += 1,
                    }
                }
                settled = settle => match settled {
                    Settled::Unapplied => lane.retract(),
                    Settled::Relayed(reply) => {
                        let stopped = is_stopped(&reply);
                        lane.settle(reply, stopped);
                    }
                    Settled::Answered(outcome, milestone) => {
                        let stopped = outcome.code() == Some(Code::Stopped);
                        lane.settle(refusable(outcome.encode(&milestone))?, stopped);
                    }
                },
                term = next, if ready => lane.send(self, term).await,
                payload = receive => match payload {
                    Some(Ok(payload)) => {
                        window = window.min((CHANNEL_BYTES / payload.data.len().max(1)).max(1));
                        lane.push(match self.checked(payload) {
                            Ok(request) => Entry::Open(Some(request), Waiting::Unapplied),
                            Err(outcome) => Entry::Open(None, Waiting::Refused(outcome)),
                        });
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

impl Desk for Endpoint {
    type Work = Message;
    /// Serve a follower's client's channel, with one term's worth of answers.
    async fn serve(
        &self,
        term: Arc<Term<Message>>,
        first: Tuple,
        mut send: SendStream,
        mut recv: RecvStream,
    ) -> Result<()> {
        let key = match first {
            Tuple::Channel { key } => key,
            Tuple::Authintent(first) => return self.pushed(&term, first, recv).await,
            _ => bail!("not a Jet request"),
        };
        let _channel = self
            .channels
            .try_acquire()
            .context("too many open channels")?;
        let held = Arc::new(Semaphore::new(CHANNEL_BYTES));
        let (submitted, mut unanswered) = mpsc::channel(self.window);
        let submit = async {
            // Dropped where this ends, so that the replies end too.
            let submitted = submitted;
            loop {
                self.memory.room().await;
                let Some(message) = Tuple::read(&mut recv).await? else {
                    break;
                };
                let Tuple::Deltaflow(request) = message else {
                    bail!("not a deltaflow request");
                };
                let request = request.held_by(|bytes| self.memory.hold(bytes));
                let size = request.bytes().len().min(CHANNEL_BYTES) as u32;
                let room = held.clone().acquire_many_owned(size).await?;
                let waiting = self.submit(&term, key.clone(), request).await;
                if submitted.send((waiting, room)).await.is_err() {
                    break;
                }
            }
            Ok(())
        };
        let reply = async {
            while let Some((mut waiting, _room)) = unanswered.recv().await {
                let (reply, stopped) = match self.settled(&mut waiting).await {
                    Settled::Answered(outcome, milestone) => (
                        Some(outcome.encode(&milestone)?),
                        outcome.code() == Some(Code::Stopped),
                    ),
                    _ => (None, false),
                };
                send.write_all(&Tuple::Replied(reply).encode()?).await?;
                if stopped {
                    break;
                }
            }
            send.finish()?;
            Ok(())
        };
        tokio::pin!(reply);
        tokio::select! {
            replied = &mut reply => replied,
            submitted = submit => {
                submitted?;
                reply.await
            }
        }
    }
}

/// What the Jet allows a client, and what all of them share.
fn policy(origins: Arc<[String]>, memory: Memory) -> Policy {
    let limits = Limits {
        max_payload: MAX_BODY,
        max_streams: 64,
        max_unfinished: 2 * MAX_BODY,
        ..Limits::default()
    };
    Policy {
        limits,
        memory,
        patience: UNTAKEN,
        origins,
    }
}

/// The MIME type and bearer type of RSocket's authentication extension.
const AUTHENTICATION: &str = "message/x.rsocket.authentication.v0";
const BEARER: u8 = 0x81;
fn presented(setup: &Setup) -> Option<Presented> {
    let metadata = setup.payload.metadata.as_ref();
    let metadata = metadata.filter(|_| setup.metadata_mime == AUTHENTICATION)?;
    let token = metadata.strip_prefix(&[BEARER])?;
    Some(Presented::new(std::str::from_utf8(token).ok()?))
}

async fn connection(
    stream: TcpStream,
    policy: Policy,
    endpoint: Endpoint,
) -> Result<(), SocketError> {
    let mut stop = endpoint.stop.clone();
    let (open, opened) = oneshot::channel::<RSocket>();
    let serving = websocket::serve_public(stream, &policy, |setup: Setup, socket| async move {
        let key = presented(&setup);
        let refused = |why: &str| Err(Refusal::new(code::REJECTED_SETUP, why));
        match endpoint.door.admits(key.as_ref()).await {
            Ok(true) => {}
            Ok(false) => return refused(basinsync::auth::Refusal::Unauthenticated.message()),
            Err(error) => {
                tracing::warn!(error = format!("{error:#}"), "API key lookup failed");
                return refused("unable to look up the API key now");
            }
        }
        let _ = open.send(socket);
        let untaken = Arc::new(Semaphore::new(UNTAKEN_REPLIES));
        Ok(Endpoint {
            key,
            untaken,
            ..endpoint
        })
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

/// A running Jet.
pub struct Jet {
    /// Ends once its connections and pipeline have.
    pub task: tokio::task::JoinHandle<()>,
    pub report: Report,
    pub half: Half,
    pub post: Post<Message>,
    pub endpoint: Endpoint,
}

/// Recover the Jet and serve it until `stop`, or until it fails: that ends the Jet
/// alone.
pub async fn start(
    listener: TcpListener,
    origins: Arc<[String]>,
    site: Site,
    settings: Settings,
    basin: Basin,
    peers: Option<Peers>,
    mut stop: watch::Receiver<bool>,
) -> Result<Jet> {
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
    let (closing, closed) = watch::channel(false);
    let (shutdown, shutdown_rx) = watch::channel(false);
    let snapshots = watch::Sender::new(None);
    let reads = Arc::new(Reads::default());
    let following = tokio::spawn(reads.hub.clone().follow(snapshots.subscribe()));
    let gate = basin.gate.clone();
    let place = site.clone();
    let beside = basin.clone();
    let station = Station::new(site, settings, basin, snapshots, &state, peers);
    let door = Door::new(gate, place.clone(), station.route(), station.published());
    let endpoint = Endpoint {
        door: Arc::new(door),
        key: None,
        reads,
        untaken: Arc::new(Semaphore::new(UNTAKEN_REPLIES)),
        basin: beside,
        bucket: place,
        route: station.route(),
        published: station.published(),
        stop: closed,
        channels: Arc::new(Semaphore::new(CHANNELS)),
        credit: Arc::new(Semaphore::new(SHARED_CREDIT)),
        memory: Memory::new(HELD_BYTES, LONG_MESSAGES),
        window,
    };
    let (report, post) = (station.report(), station.post());
    let half = Half {
        route: station.route(),
        published: station.published(),
    };
    tracing::info!(address = %listener.local_addr()?, next_milestone = %next, "Jet ready");
    let mut worker = tokio::spawn(station.run(state, shutdown_rx));
    let policy = policy(origins, endpoint.memory.clone());
    let listening = tokio::spawn(listen(listener, policy, endpoint.clone()));
    let task = tokio::spawn(async move {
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
        following.abort();
        if let Err(error) = ended.context("Jet worker panicked").and_then(|r| r) {
            tracing::error!(%error, "Jet stopped");
        }
    });
    Ok(Jet {
        task,
        report,
        half,
        post,
        endpoint,
    })
}
