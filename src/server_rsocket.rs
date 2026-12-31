//! The RSocket endpoint, and deltaflow channels on it.
use super::*;
use axum::{body::Body, extract::Request as HttpRequest, http::header::ORIGIN};
use basinsync::{
    deltaflow::{Code, Outcome, Request},
    flow_orders,
};
use basinsync_rsocket::{
    Error as SocketError, Failure as Refusal, Payload, Setup,
    connection::Limits,
    memory::Memory,
    socket::{RSocket, Receiver, Responder, Sender},
    websocket::{self, Policy},
};
use hyper::upgrade::OnUpgrade;
use hyper_util::rt::TokioIo;
use num_bigint::BigUint;
use std::{collections::VecDeque, future::pending};
use tokio::{sync::SemaphorePermit, time::timeout};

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
/// How long a client may take none of what waits for it.
const UNTAKEN: Duration = Duration::from_secs(30);

#[cfg(test)]
pub(crate) mod tests;

pub type Answered = (Outcome, BigUint);

pub struct Queued {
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
    Refused(Outcome),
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
                return Pending::Refused(Outcome::Failure(Code::Malformed, format!("{error:#}")));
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
            // In its turn, so that replies never go back in time.
            Pending::Refused(outcome) => (outcome.clone(), published()),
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
            return Err(Refusal::rejected("the server is stopping"));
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

/// What a client may do, and what all of them share.
fn policy() -> Policy {
    let limits = Limits {
        max_payload: MAX_BODY,
        max_streams: 64,
        max_unfinished: 2 * MAX_BODY,
        ..Limits::default()
    };
    Policy {
        limits,
        memory: Memory::new(HELD_BYTES, LONG_MESSAGES),
        patience: UNTAKEN,
    }
}

/// Clients' connections, until they are told to leave.
pub struct Listener {
    endpoint: Endpoint,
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
        queue: mpsc::Sender<Message>,
        published: watch::Receiver<timeline::Prefix>,
        origins: Arc<[String]>,
        window: usize,
    ) -> Self {
        let (stop, stopped) = watch::channel(false);
        Self {
            policy: policy(),
            endpoint: Endpoint {
                queue,
                published,
                stop: stopped,
                channels: Arc::new(Semaphore::new(CHANNELS)),
                credit: Arc::new(Semaphore::new(SHARED_CREDIT)),
                window,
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
        let accept = |_: Setup, socket| async move {
            let _ = open.send(socket);
            Ok(endpoint)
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
