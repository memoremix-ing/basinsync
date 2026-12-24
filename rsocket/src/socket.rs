//! Runs a [`Connection`] over any transport of whole messages.
//!
//! One task owns the connection. Handles send it commands; it feeds payloads
//! back through per-stream channels that credit keeps bounded. It never stops
//! reading in order to write, so two peers with full buffers cannot block each
//! other: only payloads wait for a slow transport.
use crate::connection::{Connection, Event, Limits, Phase};
use crate::frame::{Interaction, MAX_N};
use crate::memory::Meter;
use crate::{Error, Failure, Payload, Setup};
use bytes::Bytes;
use futures_util::stream::{SplitSink, SplitStream};
use futures_util::{Sink, SinkExt, Stream, StreamExt, future::poll_fn};
use std::collections::HashMap;
use std::future::Future;
use std::pin::Pin;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::task::{Context, Poll, ready};
use std::time::Duration;
use tokio::sync::{Semaphore, mpsc, watch};
use tokio::task::AbortHandle;
use tokio::time::{Instant, sleep_until, timeout};

/// Whole messages, one frame each, in order.
pub trait Transport:
    Stream<Item = Result<Bytes, Error>> + Sink<Bytes, Error = Error> + Send + Unpin + 'static
{
}
impl<T> Transport for T where
    T: Stream<Item = Result<Bytes, Error>> + Sink<Bytes, Error = Error> + Send + Unpin + 'static
{
}

/// Frames, and bytes of them, waiting to be written before payloads are held back.
const PAYLOADS_WAITING: usize = 64;
const BYTES_WAITING: usize = 256 << 10;
/// How long to wait for the peer's side of the closing handshake.
const CLOSING: Duration = Duration::from_secs(1);

/// Answers the peer's requests. Defaults reject them.
///
/// A handler's future is dropped when its stream ends early: the peer cancels or
/// fails it, or the connection ends. A fire-and-forget has no stream to end.
pub trait Responder: Send + Sync + 'static {
    fn fire_and_forget(&self, request: Payload) -> impl Future<Output = ()> + Send {
        let _ = request;
        async {}
    }
    fn request_response(
        &self,
        request: Payload,
    ) -> impl Future<Output = Result<Option<Payload>, Failure>> + Send {
        let _ = request;
        async { Err(Failure::rejected("request-response is not implemented")) }
    }
    /// Returning completes or fails the stream.
    fn request_stream(
        &self,
        request: Payload,
        output: &mut Sender,
    ) -> impl Future<Output = Result<(), Failure>> + Send {
        let _ = (request, output);
        async { Err(Failure::rejected("request-stream is not implemented")) }
    }
    /// `input` starts with the request's own payload; grant it credit to
    /// receive more. Dropping it cancels the requester's payloads.
    fn request_channel(
        &self,
        input: Receiver,
        output: &mut Sender,
    ) -> impl Future<Output = Result<(), Failure>> + Send {
        let _ = (input, output);
        async { Err(Failure::rejected("request-channel is not implemented")) }
    }
    fn metadata_push(&self, metadata: Bytes) {
        let _ = metadata;
    }
}

/// Rejects every request.
pub struct NoResponder;
impl Responder for NoResponder {}

/// Names a stream before it has an id.
type Key = u64;

enum Command {
    Request {
        interaction: Interaction,
        n: u32,
        payload: Payload,
        key: Key,
        half: Half,
    },
    Respond {
        key: Key,
        result: Result<Option<Payload>, Failure>,
    },
    Send {
        key: Key,
        payload: Payload,
    },
    Complete {
        key: Key,
    },
    Abort {
        key: Key,
        failure: Failure,
    },
    Cancel {
        key: Key,
    },
    Grant {
        key: Key,
        n: u32,
    },
    MetadataPush(Bytes),
    Drain,
    /// Every handle is gone.
    Leave,
}

enum Item {
    Payload(Payload),
    Complete,
    Error(Error),
}

/// The driver's ends of one stream.
struct Half {
    items: Option<mpsc::UnboundedSender<Item>>,
    credit: Option<Arc<Semaphore>>,
}

/// Commands to the driver. `payloads` is bounded, to hold senders back while the
/// transport is slow.
#[derive(Clone)]
struct Commands {
    control: mpsc::UnboundedSender<Command>,
    payloads: mpsc::Sender<Command>,
    keys: Arc<AtomicU64>,
}

impl Commands {
    fn key(&self) -> Key {
        self.keys.fetch_add(1, Ordering::Relaxed)
    }
    fn control(&self, command: Command) -> Result<(), Error> {
        self.control.send(command).map_err(|_| closed())
    }
    async fn payload(&self, command: Command) -> Result<(), Error> {
        self.payloads.send(command).await.map_err(|_| closed())
    }
}

fn closed() -> Error {
    Error::Closed("the connection has ended".into())
}

/// Makes requests on a connection.
///
/// A client's connection closes once every clone is dropped and its streams have
/// ended; a server's lasts until its client leaves.
#[derive(Clone)]
pub struct RSocket {
    commands: Commands,
    ended: watch::Receiver<Option<Result<(), Error>>>,
    _leave: Option<Arc<LeaveOnDrop>>,
}

struct LeaveOnDrop(Commands);
impl Drop for LeaveOnDrop {
    fn drop(&mut self) {
        let _ = self.0.control(Command::Leave);
    }
}

impl RSocket {
    /// Send a request and expect no answer, not even that it arrived.
    pub fn fire_and_forget(&self, request: Payload) -> Result<(), Error> {
        let half = Half {
            items: None,
            credit: None,
        };
        self.request(Interaction::FireAndForget, 0, request, half)?;
        Ok(())
    }

    /// Dropping the future cancels the request.
    pub async fn request_response(&self, request: Payload) -> Result<Option<Payload>, Error> {
        let mut response = self.receive(Interaction::Response, 0, request, None)?;
        let payload = response.recv().await.transpose()?;
        // A response ends with its payload.
        response.done = true;
        Ok(payload)
    }

    /// `n` is the number of payloads the receiver starts with credit for.
    pub fn request_stream(&self, request: Payload, n: u32) -> Result<Receiver, Error> {
        self.receive(Interaction::Stream, n, request, None)
    }

    /// The sender waits for the responder's credit.
    pub fn request_channel(&self, request: Payload, n: u32) -> Result<(Sender, Receiver), Error> {
        let credit = Arc::new(Semaphore::new(0));
        let receiver = self.receive(Interaction::Channel, n, request, Some(credit.clone()))?;
        let sender = Sender::new(receiver.key, credit, self.commands.clone());
        Ok((sender, receiver))
    }

    pub fn metadata_push(&self, metadata: impl Into<Bytes>) -> Result<(), Error> {
        self.commands
            .control(Command::MetadataPush(metadata.into()))
    }

    /// Refuse new requests, finish the live streams, then close. A peer may
    /// end its streams at once instead, as rsocket-java does.
    pub fn drain(&self) {
        let _ = self.commands.control(Command::Drain);
    }

    /// Wait for the connection to end, with an error unless it was drained.
    pub async fn closed(&self) -> Result<(), Error> {
        let mut ended = self.ended.clone();
        let result = match ended.wait_for(Option::is_some).await {
            Ok(result) => result.clone(),
            Err(_) => None,
        };
        result.unwrap_or_else(|| Err(closed()))
    }

    fn receive(
        &self,
        interaction: Interaction,
        n: u32,
        payload: Payload,
        credit: Option<Arc<Semaphore>>,
    ) -> Result<Receiver, Error> {
        let (items, received) = mpsc::unbounded_channel();
        let half = Half {
            items: Some(items),
            credit,
        };
        let key = self.request(interaction, n, payload, half)?;
        Ok(Receiver::new(key, received, self.commands.clone()))
    }

    fn request(
        &self,
        interaction: Interaction,
        n: u32,
        payload: Payload,
        half: Half,
    ) -> Result<Key, Error> {
        let credited = matches!(interaction, Interaction::Stream | Interaction::Channel);
        if credited && !(1..=MAX_N).contains(&n) {
            return Err(Error::Invalid("n must be 1 to 2147483647"));
        }
        let key = self.commands.key();
        self.commands.control(Command::Request {
            interaction,
            n,
            payload,
            key,
            half,
        })?;
        Ok(key)
    }
}

/// Payloads from the peer. Dropping it early cancels them.
pub struct Receiver {
    key: Key,
    items: mpsc::UnboundedReceiver<Item>,
    commands: Commands,
    done: bool,
    /// The window to keep granted, and payloads received since the last grant.
    window: Option<(u32, u32)>,
}

impl Receiver {
    fn new(key: Key, items: mpsc::UnboundedReceiver<Item>, commands: Commands) -> Self {
        Self {
            key,
            items,
            commands,
            done: false,
            window: None,
        }
    }

    /// Accept `n` more payloads. On a channel's responder the first grant
    /// counts the request's own payload.
    pub fn grant(&self, n: u32) -> Result<(), Error> {
        if !(1..=MAX_N).contains(&n) {
            return Err(Error::Invalid("n must be 1 to 2147483647"));
        }
        self.commands.control(Command::Grant { key: self.key, n })
    }

    /// From now on, grant again for payloads as `recv` returns them, half of
    /// `window` at a time. Grant or request the window itself first.
    pub fn refill(mut self, window: u32) -> Self {
        self.window = Some((window, 0));
        self
    }

    /// The next payload, or `None` once the peer completes.
    pub async fn recv(&mut self) -> Option<Result<Payload, Error>> {
        poll_fn(|cx| self.poll_recv(cx)).await
    }

    fn poll_recv(&mut self, cx: &mut Context<'_>) -> Poll<Option<Result<Payload, Error>>> {
        if self.done {
            return Poll::Ready(None);
        }
        let error = match ready!(self.items.poll_recv(cx)) {
            Some(Item::Payload(payload)) => {
                if let Some((window, taken)) = &mut self.window {
                    *taken += 1;
                    if *taken >= window.div_ceil(2) {
                        let n = std::mem::take(taken);
                        let _ = self.grant(n);
                    }
                }
                return Poll::Ready(Some(Ok(payload)));
            }
            Some(Item::Complete) => None,
            Some(Item::Error(error)) => Some(error),
            // Not a completion: the driver is gone.
            None => Some(closed()),
        };
        self.done = true;
        Poll::Ready(error.map(Err))
    }
}

impl Stream for Receiver {
    type Item = Result<Payload, Error>;
    fn poll_next(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        self.poll_recv(cx)
    }
}

impl Drop for Receiver {
    fn drop(&mut self) {
        if !self.done {
            let _ = self.commands.control(Command::Cancel { key: self.key });
        }
    }
}

/// Payloads to the peer. Dropping it before `complete` or `fail` fails the
/// stream.
pub struct Sender {
    key: Key,
    credit: Arc<Semaphore>,
    commands: Commands,
    done: bool,
}

impl Sender {
    fn new(key: Key, credit: Arc<Semaphore>, commands: Commands) -> Self {
        Self {
            key,
            credit,
            commands,
            done: false,
        }
    }

    /// Wait for the peer's credit, then send. Fails with [`Error::Canceled`]
    /// once the peer wants no more.
    pub async fn send(&mut self, payload: Payload) -> Result<(), Error> {
        let credit = self.credit.acquire().await.map_err(|_| Error::Canceled)?;
        let command = Command::Send {
            key: self.key,
            payload,
        };
        self.commands.payload(command).await?;
        credit.forget();
        Ok(())
    }

    /// Wait until the peer will accept a payload, so as to make it only then. Fails
    /// with [`Error::Canceled`] once the peer wants no more.
    pub async fn ready(&self) -> Result<(), Error> {
        // Dropping the permit gives it back.
        let ready = self.credit.acquire().await;
        ready.map(drop).map_err(|_| Error::Canceled)
    }

    /// Payloads the peer will accept now.
    pub fn credit(&self) -> usize {
        self.credit.available_permits()
    }

    pub async fn complete(mut self) -> Result<(), Error> {
        self.end(Ok(())).await
    }

    pub async fn fail(mut self, failure: Failure) -> Result<(), Error> {
        self.end(Err(failure)).await
    }

    /// Follows payloads already sent, through the same queue.
    async fn end(&mut self, result: Result<(), Failure>) -> Result<(), Error> {
        let key = self.key;
        self.commands
            .payload(match result {
                Ok(()) => Command::Complete { key },
                Err(failure) => Command::Abort { key, failure },
            })
            .await?;
        self.done = true;
        Ok(())
    }
}

impl Drop for Sender {
    fn drop(&mut self) {
        if !self.done {
            let _ = self.commands.control(Command::Abort {
                key: self.key,
                failure: Failure::application("the sender was dropped"),
            });
        }
    }
}

/// Connect as a client. The SETUP is sent at once, and requests need not wait
/// for its acceptance: a refusal fails them and ends the connection.
pub fn connect<R: Responder>(
    transport: impl Transport,
    setup: &Setup,
    limits: Limits,
    responder: R,
) -> Result<RSocket, Error> {
    let connection = Connection::client(setup, limits)?;
    let (mut driver, mut socket) = Driver::new(transport, connection);
    driver.respond_with(responder);
    driver.keep_alive(setup, true);
    socket._leave = Some(Arc::new(LeaveOnDrop(socket.commands.clone())));
    tokio::spawn(driver.run(|_, _| async { Err(Failure::rejected("not a server")) }));
    Ok(socket)
}

/// Serve one client until its connection ends. `accept` sees the client's SETUP
/// and a handle for requests to it, and returns what answers its requests or
/// the reason to refuse it.
///
/// Using the handle before returning accepts the SETUP: `accept` can then await
/// the client's answers, but a refusal only closes the connection, with
/// `CONNECTION_ERROR`. The client's own requests wait until `accept` returns. It
/// is dropped if the connection ends first.
pub async fn serve<R, A, F>(
    transport: impl Transport,
    limits: Limits,
    accept: A,
) -> Result<(), Error>
where
    R: Responder,
    A: FnOnce(Setup, RSocket) -> F + Send,
    F: Future<Output = Result<R, Failure>> + Send,
{
    serve_metered(transport, limits, None, accept).await
}

/// As [`serve`], reading only while `meter` has room.
pub(crate) async fn serve_metered<R, A, F>(
    transport: impl Transport,
    limits: Limits,
    meter: Option<Arc<Meter>>,
    accept: A,
) -> Result<(), Error>
where
    R: Responder,
    A: FnOnce(Setup, RSocket) -> F + Send,
    F: Future<Output = Result<R, Failure>> + Send,
{
    let (mut driver, socket) = Driver::new(transport, Connection::server(limits)?);
    driver.meter = meter;
    driver.run(accept).await;
    socket.closed().await
}

struct Entry {
    key: Key,
    half: Half,
    /// The handler, while the stream is one the peer requested.
    task: Option<AbortHandle>,
}

struct Driver<T, R> {
    connection: Connection,
    meter: Option<Arc<Meter>>,
    sink: SplitSink<T, Bytes>,
    stream: SplitStream<T>,
    unflushed: bool,
    leaving: bool,
    socket: RSocket,
    control: mpsc::UnboundedReceiver<Command>,
    payloads: mpsc::Receiver<Command>,
    ended: watch::Sender<Option<Result<(), Error>>>,
    /// Handlers wait for it while a server's application is deciding.
    responder: watch::Sender<Option<Arc<R>>>,
    /// Metadata pushed before the responder was known.
    pushed: Vec<Bytes>,
    setup: Option<Setup>,
    entries: HashMap<u32, Entry>,
    ids: HashMap<Key, u32>,
    /// A client's keepalive interval, and when the next is due.
    beat: Option<(Duration, Instant)>,
    /// How long the peer may be silent, and since when it is.
    lifetime: Option<Duration>,
    heard: Instant,
}

enum Woke<R> {
    Accepted(Result<R, Failure>),
    Wrote(Result<(), Error>),
    Read(Option<Result<Bytes, Error>>),
    Command(Command),
    Payload(Command),
    Beat,
    Expired,
}

impl<T: Transport, R: Responder> Driver<T, R> {
    fn new(transport: T, connection: Connection) -> (Self, RSocket) {
        let (control, control_rx) = mpsc::unbounded_channel();
        let (payloads, payloads_rx) = mpsc::channel(PAYLOADS_WAITING);
        let (ended, ended_rx) = watch::channel(None);
        let socket = RSocket {
            commands: Commands {
                control,
                payloads,
                keys: Arc::default(),
            },
            ended: ended_rx,
            _leave: None,
        };
        let (sink, stream) = transport.split();
        let driver = Self {
            connection,
            meter: None,
            sink,
            stream,
            unflushed: false,
            leaving: false,
            socket: socket.clone(),
            control: control_rx,
            payloads: payloads_rx,
            ended,
            responder: watch::Sender::new(None),
            pushed: Vec::new(),
            setup: None,
            entries: HashMap::new(),
            ids: HashMap::new(),
            beat: None,
            lifetime: None,
            heard: Instant::now(),
        };
        (driver, socket)
    }

    fn keep_alive(&mut self, setup: &Setup, client: bool) {
        let interval = Duration::from_millis(setup.keepalive.into());
        self.beat = client.then(|| (interval, Instant::now() + interval));
        self.lifetime = Some(Duration::from_millis(setup.lifetime.into()));
        self.heard = Instant::now();
    }

    async fn run<A, F>(mut self, accept: A)
    where
        A: FnOnce(Setup, RSocket) -> F,
        F: Future<Output = Result<R, Failure>>,
    {
        let mut accept = Some(accept);
        let mut accepting = None;
        while self.connection.phase() != Phase::Closed {
            if let Some(setup) = self.setup.take() {
                self.keep_alive(&setup, false);
                let accept = accept.take().expect("a server gets one SETUP");
                accepting = Some(Box::pin(accept(setup, self.socket.clone())));
            }
            let woke = self.wait(&mut accepting).await;
            if matches!(woke, Woke::Accepted(_)) {
                accepting = None;
            }
            let read = matches!(woke, Woke::Read(_));
            self.wake(woke);
            self.events();
            if read {
                self.received();
            }
            if self.leaving && self.entries.is_empty() {
                self.connection.drain();
                self.events();
            }
        }
        // The last frames, such as the reason for closing, still go out.
        let _ = timeout(CLOSING, async {
            poll_fn(|cx| self.poll_write(cx)).await?;
            self.sink.close().await?;
            while let Some(Ok(_)) = self.stream.next().await {}
            Ok::<_, Error>(())
        })
        .await;
    }

    async fn wait<F>(&mut self, accepting: &mut Option<Pin<Box<F>>>) -> Woke<R>
    where
        F: Future<Output = Result<R, Failure>>,
    {
        // Until the SETUP is answered, the client's frames wait in the
        // transport, and its silence means nothing.
        let deciding = self.connection.phase() == Phase::Deciding;
        let deadline = self.lifetime.filter(|_| !deciding);
        let accepted = async {
            match accepting {
                Some(accepting) => accepting.await,
                None => std::future::pending().await,
            }
        };
        let waiting = self.connection.frames_waiting();
        let writing = waiting > 0 || self.unflushed;
        let room = waiting < PAYLOADS_WAITING && self.connection.bytes_waiting() < BYTES_WAITING;
        let (connection, sink, unflushed) =
            (&mut self.connection, &mut self.sink, &mut self.unflushed);
        let read = async {
            if let Some(meter) = &self.meter {
                meter.memory.room().await;
            }
            self.stream.next().await
        };
        let due = async |at: Option<Instant>| match at {
            Some(at) => sleep_until(at).await,
            None => std::future::pending().await,
        };
        tokio::select! {
            result = accepted => Woke::Accepted(result),
            result = poll_fn(|cx| write(connection, sink, unflushed, cx)), if writing => Woke::Wrote(result),
            message = read, if !deciding => Woke::Read(message),
            Some(command) = self.control.recv() => Woke::Command(command),
            Some(command) = self.payloads.recv(), if room => Woke::Payload(command),
            () = due(self.beat.map(|(_, at)| at)) => Woke::Beat,
            () = due(deadline.map(|lifetime| self.heard + lifetime)) => Woke::Expired,
        }
    }

    fn poll_write(&mut self, cx: &mut Context<'_>) -> Poll<Result<(), Error>> {
        write(
            &mut self.connection,
            &mut self.sink,
            &mut self.unflushed,
            cx,
        )
    }

    fn accept(&mut self) {
        if self.connection.phase() == Phase::Deciding {
            self.connection.accept();
            self.heard = Instant::now();
        }
    }

    fn respond_with(&mut self, responder: R) {
        for metadata in self.pushed.drain(..) {
            responder.metadata_push(metadata);
        }
        self.responder.send_replace(Some(Arc::new(responder)));
    }

    fn wake(&mut self, woke: Woke<R>) {
        match woke {
            Woke::Accepted(Ok(responder)) => {
                self.accept();
                self.respond_with(responder);
            }
            Woke::Accepted(Err(failure)) => self.connection.reject(&failure.message),
            Woke::Wrote(Ok(())) => {}
            Woke::Read(Some(Ok(frame))) => {
                self.heard = Instant::now();
                self.connection.receive(&frame);
            }
            Woke::Wrote(Err(error)) | Woke::Read(Some(Err(error))) => {
                self.connection.disconnect(&error.to_string())
            }
            Woke::Read(None) => self.connection.disconnect("the peer closed the transport"),
            Woke::Command(command) => self.command(command),
            Woke::Payload(command) => {
                // The payload queue must not overtake the request it follows.
                while let Ok(command) = self.control.try_recv() {
                    self.command(command);
                }
                self.command(command);
            }
            Woke::Beat => {
                self.connection.keepalive(&[]);
                if let Some((interval, at)) = &mut self.beat {
                    *at = Instant::now() + *interval;
                }
            }
            // Whatever the peer said, this end was not listening.
            Woke::Expired if self.meter.as_ref().is_some_and(|m| m.waits()) => {
                self.heard = Instant::now();
            }
            Woke::Expired => self.connection.expire(),
        }
    }

    fn command(&mut self, command: Command) {
        // Only an endpoint that accepted the SETUP sends anything else.
        self.accept();
        // A stream may have ended while its command waited: those are no
        // longer errors, and `ids` no longer names them.
        let id = |key| self.ids.get(&key).copied();
        let (id, result) = match command {
            Command::Request {
                interaction,
                n,
                payload,
                key,
                half,
            } => return self.request(interaction, n, payload, key, half),
            Command::MetadataPush(metadata) => {
                let _ = self.connection.metadata_push(&metadata);
                return;
            }
            Command::Drain => return self.connection.drain(),
            Command::Leave => {
                self.leaving = true;
                return;
            }
            Command::Respond { key, result } => {
                let Some(id) = id(key) else { return };
                let result = match result {
                    Ok(Some(payload)) => self.connection.send(id, &payload, true),
                    Ok(None) => self.connection.complete(id),
                    Err(failure) => self.connection.abort(id, &failure),
                };
                (id, result)
            }
            Command::Send { key, payload } => {
                let Some(id) = id(key) else { return };
                // rsocket-java completes with a frame of its own, and
                // rsocket-go needs that after a fragmented payload.
                (id, self.connection.send(id, &payload, false))
            }
            Command::Complete { key } => {
                let Some(id) = id(key) else { return };
                (id, self.connection.complete(id))
            }
            Command::Abort { key, failure } => {
                let Some(id) = id(key) else { return };
                (id, self.connection.abort(id, &failure))
            }
            Command::Cancel { key } => {
                let Some(id) = id(key) else { return };
                (id, self.connection.cancel(id))
            }
            Command::Grant { key, n } => {
                let Some(id) = id(key) else { return };
                (id, self.connection.grant(id, n))
            }
        };
        let _ = result;
        self.forget(id);
    }

    fn request(
        &mut self,
        interaction: Interaction,
        n: u32,
        payload: Payload,
        key: Key,
        half: Half,
    ) {
        match self.connection.request(interaction, n, &payload, false) {
            Ok(id) if self.connection.is_live(id) => {
                self.ids.insert(key, id);
                let task = None;
                self.entries.insert(id, Entry { key, half, task });
            }
            Ok(_) => {}
            Err(error) => {
                if let Some(credit) = half.credit {
                    credit.close();
                }
                if let Some(items) = half.items {
                    let _ = items.send(Item::Error(error));
                }
            }
        }
    }

    /// The peer wants nothing more of a stream: stop its handler and sender.
    fn stop(&mut self, id: u32) {
        if let Some(entry) = self.entries.get(&id) {
            if let Some(credit) = &entry.half.credit {
                credit.close();
            }
            if let Some(task) = &entry.task {
                task.abort();
            }
        }
    }

    /// Drop the ends of a stream the connection has finished with.
    fn forget(&mut self, id: u32) {
        if !self.connection.is_live(id)
            && let Some(entry) = self.entries.remove(&id)
        {
            self.ids.remove(&entry.key);
            if let Some(credit) = entry.half.credit {
                credit.close();
            }
        }
    }

    fn give(&self, id: u32, item: Item) {
        if let Some(items) = self.entries.get(&id).and_then(|e| e.half.items.as_ref()) {
            // A dropped receiver has sent its cancellation.
            let _ = items.send(item);
        }
    }

    /// Count what the application gets against the shared memory.
    fn hold(&self, mut payload: Payload) -> Payload {
        if let Some(meter) = &self.meter {
            payload.metadata = payload.metadata.map(|bytes| meter.memory.hold(bytes));
            payload.data = meter.memory.hold(payload.data);
        }
        payload
    }

    fn events(&mut self) {
        while let Some(event) = self.connection.poll_event() {
            match event {
                Event::Setup(mut setup) => {
                    setup.payload = self.hold(setup.payload);
                    self.setup = Some(setup);
                }
                Event::Request {
                    id,
                    interaction,
                    payload,
                } => self.respond(id, interaction, self.hold(payload)),
                Event::Payload { id, payload } => self.give(id, Item::Payload(self.hold(payload))),
                Event::Complete { id } => {
                    self.give(id, Item::Complete);
                    self.forget(id);
                }
                Event::Error { id, error } => {
                    self.give(id, Item::Error(error));
                    self.stop(id);
                    self.forget(id);
                }
                Event::Credit { id, n } => {
                    if let Some(credit) = self.entries.get(&id).and_then(|e| e.half.credit.as_ref())
                    {
                        credit.add_permits(n as usize);
                    }
                }
                Event::Cancel { id } => {
                    self.stop(id);
                    self.forget(id);
                }
                Event::MetadataPush(metadata) => {
                    let metadata = self.hold(Payload::new(metadata)).data;
                    let responder = self.responder.borrow().clone();
                    match responder {
                        Some(responder) => responder.metadata_push(metadata),
                        None => self.pushed.push(metadata),
                    }
                }
                Event::Closed(error) => {
                    self.ended.send_replace(Some(error.map_or(Ok(()), Err)));
                }
            }
        }
    }

    /// Now that its events hold what was whole, count only the rest as unfinished.
    fn received(&self) {
        if let Some(meter) = &self.meter {
            meter.received(self.connection.unfinished());
        }
    }

    /// Run the responder's handler for a new stream.
    fn respond(&mut self, id: u32, interaction: Interaction, request: Payload) {
        let mut responder = self.responder.subscribe();
        // None once the connection ends without one.
        let responder = async move { responder.wait_for(Option::is_some).await.ok()?.clone() };
        let commands = self.socket.commands.clone();
        let key = commands.key();
        let credit = Arc::new(Semaphore::new(0));
        let mut half = Half {
            items: None,
            credit: Some(credit.clone()),
        };
        let task = match interaction {
            Interaction::FireAndForget => {
                tokio::spawn(async move {
                    if let Some(responder) = responder.await {
                        responder.fire_and_forget(request).await
                    }
                });
                return;
            }
            Interaction::Response => tokio::spawn(async move {
                let answer = Answer::new(key, commands);
                let Some(responder) = responder.await else {
                    return;
                };
                let result = responder.request_response(request).await;
                answer.send(result).await;
            }),
            Interaction::Stream => tokio::spawn(async move {
                let mut output = Sender::new(key, credit, commands);
                let Some(responder) = responder.await else {
                    return;
                };
                let result = responder.request_stream(request, &mut output).await;
                let _ = output.end(result).await;
            }),
            Interaction::Channel => {
                let (items, received) = mpsc::unbounded_channel();
                let _ = items.send(Item::Payload(request));
                half.items = Some(items);
                tokio::spawn(async move {
                    let mut output = Sender::new(key, credit, commands.clone());
                    let input = Receiver::new(key, received, commands);
                    let Some(responder) = responder.await else {
                        return;
                    };
                    let result = responder.request_channel(input, &mut output).await;
                    let _ = output.end(result).await;
                })
            }
        };
        self.ids.insert(key, id);
        let task = Some(task.abort_handle());
        self.entries.insert(id, Entry { key, half, task });
    }
}

/// Handlers do not outlive their connection, even if its future is dropped.
impl<T, R> Drop for Driver<T, R> {
    fn drop(&mut self) {
        for task in self.entries.values().filter_map(|e| e.task.as_ref()) {
            task.abort();
        }
    }
}

/// Answers a request-response, with an error if its handler panics.
struct Answer(Option<(Key, Commands)>);

impl Answer {
    fn new(key: Key, commands: Commands) -> Self {
        Self(Some((key, commands)))
    }
    /// Waits its turn among the payloads, so that a peer that reads slowly
    /// leaves responses with their handlers.
    async fn send(mut self, result: Result<Option<Payload>, Failure>) {
        if let Some((key, commands)) = self.0.take() {
            let _ = commands.payload(Command::Respond { key, result }).await;
        }
    }
}

impl Drop for Answer {
    fn drop(&mut self) {
        if let Some((key, commands)) = self.0.take() {
            let result = Err(Failure::application("the handler stopped"));
            let _ = commands.control(Command::Respond { key, result });
        }
    }
}

/// Write every waiting frame and flush. It keeps its progress when dropped.
fn write<S: Sink<Bytes, Error = Error> + Unpin>(
    connection: &mut Connection,
    sink: &mut S,
    unflushed: &mut bool,
    cx: &mut Context<'_>,
) -> Poll<Result<(), Error>> {
    while connection.frames_waiting() > 0 {
        ready!(sink.poll_ready_unpin(cx))?;
        if let Some(frame) = connection.poll_frame() {
            sink.start_send_unpin(frame)?;
            *unflushed = true;
        }
    }
    ready!(sink.poll_flush_unpin(cx))?;
    *unflushed = false;
    Poll::Ready(Ok(()))
}
