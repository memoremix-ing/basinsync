//! The RSocket endpoint: deltaflow channels, and connections that also read Flows.
use super::{
    server_auth::Door,
    server_reads::{self, Reads, UNTAKEN_REPLIES},
    server_role::{Role, Route, Term},
    *,
};
use axum::{body::Body, extract::Request as HttpRequest, http::header::ORIGIN};
use basinsync::{
    deltaflow::{Code, Outcome, Request, is_stopped},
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
use hyper::upgrade::OnUpgrade;
use hyper_util::rt::TokioIo;
use iroh::endpoint::{RecvStream, SendStream};
use num_bigint::BigUint;
use std::{collections::VecDeque, future::pending};
use tokio::{
    sync::{OwnedSemaphorePermit, SemaphorePermit},
    time::timeout,
};

const CONNECTIONS: usize = 1024;
/// Channels open at once, on all connections.
const CHANNELS: usize = 1024;
/// Bytes of requests held at once, until their batch is prepared, and connections
/// that may be sending long ones.
pub(crate) const HELD_BYTES: usize = 32 * MAX_BODY;
const LONG_MESSAGES: usize = 8;
/// Bytes of untaken replies held at once, beyond one for each channel.
const REPLY_BYTES: usize = 16 * MAX_BODY;
/// Requests all channels may have unanswered, beyond one each.
const SHARED_CREDIT: usize = 4096;
/// Bytes one channel may have unanswered, judging by its largest request so far.
const CHANNEL_BYTES: usize = 8 * MAX_BODY;
/// How long a client may take to open its connection, and to leave a closing one.
const OPENING: Duration = Duration::from_secs(10);
const CLOSING: Duration = Duration::from_secs(10);
/// How long a client may take none of what waits for it.
const UNTAKEN: Duration = Duration::from_secs(30);
/// How long requests wait for a leader once their server is told to stop.
const SEEKING: Duration = Duration::from_secs(1);

#[cfg(test)]
pub(crate) mod tests;

pub type Answered = (Outcome, BigUint);

pub struct Queued {
    pub key: Option<Presented>,
    pub request: Request,
    pub reply: oneshot::Sender<Answered>,
    pub trace: obs::Submission,
}
impl Queued {
    /// Answer that publication stopped.
    pub fn reject(self, prefix: &timeline::Prefix) {
        let milestone = prefix.milestone();
        (self.trace).finish("failed", milestone, !self.reply.is_closed());
        let _ = self.reply.send((unknown_outcome(), milestone.clone()));
    }
}

pub fn unknown_outcome() -> Outcome {
    Outcome::Failure(
        Code::Stopped,
        "publication stopped; the outcome may be unknown".into(),
    )
}

/// Answers deltaflow channels, on any number of connections.
#[derive(Clone)]
pub struct Endpoint {
    pub door: Arc<Door>,
    route: Route,
    pub stop: watch::Receiver<bool>,
    channels: Arc<Semaphore>,
    credit: Arc<Semaphore>,
    /// Shared by clients and followers.
    pub memory: Memory,
    /// What followers' messages have, from before they are read until they count as clients'
    /// requests or are decided.
    bodies: Arc<Semaphore>,
    /// What replies that wait to be taken have to themselves, so that they keep no request out.
    replies: Memory,
    /// The most requests one channel may have unanswered.
    window: usize,
    /// What this connection's client presented.
    pub key: Option<Presented>,
    pub reads: Arc<Reads>,
    /// This connection's turns to make replies to reads.
    pub untaken: Arc<Semaphore>,
}

/// A request handed on, and how its answer comes back.
enum Waiting {
    /// No term need see it.
    Refused(Outcome),
    /// No one took it.
    Unapplied,
    Unknown,
    Worker(Arc<Term>, oneshot::Receiver<Answered>),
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
    /// The last Milestone known here to be published.
    pub fn milestone(&self) -> BigUint {
        self.door.published.borrow().milestone().clone()
    }
    fn checked(&self, payload: Payload) -> Result<Request, Outcome> {
        Request::decode(payload.data)
            .and_then(|request| {
                flow_orders::check_keys(&request)?;
                Ok(request)
            })
            .map_err(|error| {
                let trace = obs::Submission::new("deltaflow");
                trace.finish("rejected", &self.milestone(), true);
                Outcome::Failure(Code::Malformed, format!("{error:#}"))
            })
    }

    /// Queue `request` in a term of this server's own.
    async fn submit(&self, term: &Arc<Term>, key: Option<Presented>, request: Request) -> Waiting {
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

    /// Cancellation loses nothing.
    async fn settled(&self, waiting: &mut Waiting) -> Settled {
        let unknown = || Settled::Answered(unknown_outcome(), self.milestone());
        match waiting {
            Waiting::Refused(outcome) => Settled::Answered(outcome.clone(), self.milestone()),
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
    term: Arc<Term>,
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
    term: Option<Arc<Term>>,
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
    /// Keep a reply until the client takes it. Fails if others wait too and there is no room.
    fn settle(&mut self, replies: &Memory, reply: Vec<u8>, stopped: bool) -> Result<(), Refusal> {
        if self.settled > 0 && replies.full() {
            let why = "too many replies wait to be taken; the outcomes of others are unknown";
            return Err(Refusal::application(why));
        }
        self.entries[self.settled] = Entry::Settled(replies.hold(reply.into()), stopped);
        self.settled += 1;
        self.sent = self.sent.max(self.settled);
        Ok(())
    }
    /// Whether to send more. Another term's requests must be settled first.
    fn ready(&self, endpoint: &Endpoint) -> bool {
        self.sent < self.entries.len()
            && (self.sent == self.settled
                || (self.term.as_ref())
                    .is_some_and(|term| term.number == endpoint.route.current().number))
    }
    async fn send(&mut self, endpoint: &Endpoint, term: Arc<Term>) {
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
            return Err(Refusal::rejected("the server is stopping"));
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
                    // Clients of a server that stops need not wait for a leader.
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
                        lane.settle(&self.replies, reply, stopped)?;
                    }
                    Settled::Answered(outcome, milestone) => {
                        let stopped = outcome.code() == Some(Code::Stopped);
                        let reply = refusable(outcome.encode(&milestone))?;
                        lane.settle(&self.replies, reply, stopped)?;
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

impl Endpoint {
    /// Wait for room for a follower's message.
    pub async fn body(&self, length: usize) -> Result<OwnedSemaphorePermit> {
        let length = length.try_into()?;
        Ok(self.bodies.clone().acquire_many_owned(length).await?)
    }
    /// Serve a follower's client's channel, with one term's worth of answers.
    pub async fn serve(
        &self,
        term: Arc<Term>,
        key: Option<Presented>,
        mut send: SendStream,
        mut recv: RecvStream,
    ) -> Result<()> {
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
                let admit = async |length| {
                    let room = self.body(length).await?;
                    self.memory.room().await;
                    Ok(room)
                };
                let Some((message, body)) = Tuple::read_admitted(&mut recv, admit).await? else {
                    break;
                };
                let Tuple::Deltaflow(request) = message else {
                    bail!("not a deltaflow request");
                };
                let request = request.held_by(|bytes| self.memory.hold(bytes));
                drop(body);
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

/// What a client may do, and what all of them share.
fn policy(memory: Memory) -> Policy {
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

/// Clients' connections, until they are told to leave.
pub struct Listener {
    pub endpoint: Endpoint,
    /// Those whose pages may connect. Browsers always name the page's, and other clients
    /// normally none, which is allowed.
    origins: Arc<[String]>,
    policy: Policy,
    places: Arc<Semaphore>,
    stop: watch::Sender<bool>,
    /// Ends the connections that do not leave in time.
    cut: watch::Sender<bool>,
}
impl Listener {
    pub fn new(
        door: Arc<Door>,
        route: Route,
        snapshots: watch::Receiver<Option<timeline::Snapshot>>,
        origins: Arc<[String]>,
        window: usize,
    ) -> Self {
        let (stop, stopped) = watch::channel(false);
        let memory = Memory::new(HELD_BYTES, LONG_MESSAGES);
        let reads = Arc::new(Reads::default());
        tokio::spawn(reads.hub.clone().follow(snapshots));
        Self {
            policy: policy(memory.clone()),
            endpoint: Endpoint {
                door,
                route,
                stop: stopped,
                channels: Arc::new(Semaphore::new(CHANNELS)),
                credit: Arc::new(Semaphore::new(SHARED_CREDIT)),
                memory,
                replies: Memory::new(REPLY_BYTES, 0),
                bodies: Arc::new(Semaphore::new(HELD_BYTES)),
                window,
                key: None,
                reads,
                untaken: Arc::new(Semaphore::new(UNTAKEN_REPLIES)),
            },
            origins,
            places: Arc::new(Semaphore::new(CONNECTIONS)),
            stop,
            cut: watch::Sender::new(false),
        }
    }
    fn admits(&self, request: &HttpRequest) -> bool {
        let mut origins = request.headers().get_all(ORIGIN).iter();
        origins.all(|origin| self.origins.iter().any(|o| o.as_bytes() == origin))
    }
    /// Take no more connections, and let each answer what it can.
    pub async fn drain(&self) {
        self.stop.send_replace(true);
        let gone = || self.places.acquire_many(CONNECTIONS as u32);
        if timeout(CLOSING, gone()).await.is_err() {
            self.cut.send_replace(true);
            let _ = gone().await;
        }
    }
    /// Serve a connection once it is upgraded.
    async fn connection(self: Arc<Self>, upgrade: OnUpgrade) -> Result<()> {
        let stream = timeout(OPENING, upgrade).await.context("no upgrade")??;
        let endpoint = self.endpoint.clone();
        let mut stop = endpoint.stop.clone();
        let (open, opened) = oneshot::channel::<RSocket>();
        let accept = |setup: Setup, socket| async move {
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
        };
        let serving = websocket::serve_public(TokioIo::new(stream), &self.policy, accept);
        tokio::pin!(serving);
        let socket = tokio::select! {
            result = &mut serving => return Ok(result?),
            opened = timeout(OPENING, opened) => match opened {
                Ok(Ok(socket)) => socket,
                _ => return Err(SocketError::Closed("no SETUP in time".into()).into()),
            },
        };
        tokio::select! {
            result = &mut serving => Ok(result?),
            () = stopped_by(&mut stop) => {
                socket.drain();
                Ok(serving.await?)
            }
        }
    }
}

/// Where it is in the API.
pub const PATH: &str = "/rsocket";

/// Make a connection an RSocket over WebSockets.
pub async fn upgrade(State(app): State<Shared>, mut request: HttpRequest) -> Response {
    let listener = app.rsocket.clone();
    if !listener.admits(&request) {
        let why = "this origin may not connect";
        return app.failure(Failure::new(StatusCode::FORBIDDEN, "forbidden", why));
    }
    let upgrade = hyper::upgrade::on(&mut request);
    let response = match websocket::handshake(&request.map(|_| ())) {
        Ok(response) => response,
        Err(error) => return app.failure(Failure::bad(error)),
    };
    let place = listener.places.clone().try_acquire_owned();
    let Some(place) = place.ok().filter(|_| !*listener.stop.borrow()) else {
        let why = "too many connections, or the server is stopping";
        let status = StatusCode::SERVICE_UNAVAILABLE;
        return app.failure(Failure::new(status, "unavailable", why));
    };
    tokio::spawn(async move {
        let _place = place;
        let mut cut = listener.cut.subscribe();
        tokio::select! {
            ended = listener.connection(upgrade) => if let Err(error) = ended {
                tracing::debug!(error = format!("{error:#}"), "connection ended");
            },
            () = stopped_by(&mut cut) => {}
        }
    });
    response.map(|()| Body::empty())
}
