//! The interactions end to end over real WebSockets.
use anyhow::Context;
use basinsync_rsocket::connection::{Connection, Event, Limits};
use basinsync_rsocket::frame::{Interaction, MAX_N};
use basinsync_rsocket::memory::{Memory, SMALL};
use basinsync_rsocket::socket::{RSocket, Receiver, Responder, Sender, connect as connect_over};
use basinsync_rsocket::websocket::{self, Policy};
use basinsync_rsocket::{Error, Failure, Payload, Setup, code};
use bytes::Bytes;
use futures_util::{SinkExt, StreamExt};
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::{Duration, Instant};
use tokio::io::AsyncWriteExt;
use tokio::net::{TcpListener, TcpSocket, TcpStream};
use tokio::sync::{mpsc, watch};
use tokio::time::timeout;
use tokio_tungstenite::WebSocketStream;
use tokio_tungstenite::tungstenite::Message;

type Result<T = (), E = anyhow::Error> = std::result::Result<T, E>;
const PATIENCE: Duration = Duration::from_secs(20);

/// Small frames, so that most payloads are fragmented.
fn limits() -> Limits {
    Limits {
        mtu: 64,
        ..Limits::default()
    }
}

/// Reports fire-and-forgets, metadata pushes, and dropped handlers.
/// Its channels echo, or if the flag is set wait on something else forever.
struct App(mpsc::UnboundedSender<String>, bool);

struct Note(mpsc::UnboundedSender<String>, &'static str);
impl Drop for Note {
    fn drop(&mut self) {
        let _ = self.0.send(self.1.into());
    }
}

fn text(payload: &Payload) -> String {
    String::from_utf8_lossy(&payload.data).into()
}

impl Responder for App {
    async fn fire_and_forget(&self, request: Payload) {
        let _ = self.0.send(text(&request));
    }
    async fn request_response(&self, request: Payload) -> Result<Option<Payload>, Failure> {
        match text(&request).as_str() {
            "nothing" => Ok(None),
            "error" => Err(Failure::new(0x301, "as asked")),
            "panic" => panic!("as asked"),
            "never" => {
                let _note = Note(self.0.clone(), "response dropped");
                std::future::pending().await
            }
            _ => Ok(Some(request)),
        }
    }
    /// Counts to the number requested, each padded beyond one frame.
    async fn request_stream(&self, request: Payload, output: &mut Sender) -> Result<(), Failure> {
        let _note = Note(self.0.clone(), "stream dropped");
        let count: u32 = text(&request).parse().unwrap_or(u32::MAX);
        for i in 0..count {
            if output
                .send(Payload::new(format!("{i:0100}")))
                .await
                .is_err()
            {
                return Ok(());
            }
        }
        Ok(())
    }
    async fn request_channel(&self, input: Receiver, output: &mut Sender) -> Result<(), Failure> {
        let _ = input.grant(4);
        let mut input = input.refill(4);
        if self.1 {
            let _ = output.send(Payload::new("started")).await;
            let _note = Note(self.0.clone(), "channel dropped");
            std::future::pending::<()>().await;
        }
        while let Some(payload) = input.recv().await {
            let payload = payload.map_err(|e| Failure::application(e.to_string()))?;
            if output.send(payload).await.is_err() {
                break;
            }
        }
        Ok(())
    }
    fn metadata_push(&self, metadata: Bytes) {
        let _ = self.0.send(String::from_utf8_lossy(&metadata).into());
    }
}

/// Serve one connection; its URL, the app's reports, and how it ended.
async fn serve() -> Result<(
    String,
    mpsc::UnboundedReceiver<String>,
    tokio::task::JoinHandle<Result<(), Error>>,
)> {
    let listener = TcpListener::bind("127.0.0.1:0").await?;
    let url = format!("ws://{}", listener.local_addr()?);
    let (reports, reported) = mpsc::unbounded_channel();
    let task = tokio::spawn(async move {
        let (stream, _) = listener.accept().await.unwrap();
        websocket::serve(
            stream,
            limits(),
            async |setup: Setup, _: RSocket| match text(&setup.payload).as_str() {
                "refuse" => Err(Failure::rejected("as asked")),
                "wait" => Ok(App(reports, true)),
                _ => Ok(App(reports, false)),
            },
        )
        .await
    });
    Ok((url, reported, task))
}

async fn connect(url: &str) -> Result<RSocket, Error> {
    let (reports, _) = mpsc::unbounded_channel();
    websocket::connect(url, &Setup::default(), limits(), App(reports, false)).await
}

async fn within<T>(future: impl Future<Output = Result<T>>) -> Result<T> {
    timeout(PATIENCE, future).await?
}

async fn all(mut receiver: Receiver) -> Result<Vec<Payload>, Error> {
    let mut payloads = Vec::new();
    while let Some(payload) = receiver.recv().await {
        payloads.push(payload?);
    }
    Ok(payloads)
}

#[tokio::test]
async fn every_interaction() -> Result {
    within(async {
        let (url, mut reported, server) = serve().await?;
        let socket = connect(&url).await?;

        let big = Payload::new(vec![7; 5000]).with_metadata(vec![1; 500]);
        assert_eq!(socket.request_response(big.clone()).await?, Some(big));
        assert_eq!(
            socket.request_response(Payload::new("nothing")).await?,
            None
        );
        let error = socket.request_response(Payload::new("error")).await;
        assert_eq!(error, Err(Error::Peer(Failure::new(0x301, "as asked"))));
        let error = socket.request_response(Payload::new("panic")).await;
        assert!(matches!(error, Err(Error::Peer(f)) if f.code == code::APPLICATION_ERROR));

        socket.fire_and_forget(Payload::new("forgotten"))?;
        assert_eq!(reported.recv().await.as_deref(), Some("forgotten"));
        socket.metadata_push("pushed")?;
        assert_eq!(reported.recv().await.as_deref(), Some("pushed"));

        // A window of 3 refills until the stream completes.
        let stream = socket.request_stream(Payload::new("50"), 3)?.refill(3);
        let numbers: Vec<u32> = all(stream)
            .await?
            .iter()
            .map(|p| text(p).parse().unwrap())
            .collect();
        assert_eq!(numbers, (0..50).collect::<Vec<_>>());

        let (mut output, input) = socket.request_channel(Payload::new("first"), 2)?;
        let echoed = tokio::spawn(all(input.refill(2)));
        let mut sent = vec![Payload::new("first")];
        for i in 0..50 {
            sent.push(Payload::new(format!("{i:0100}")));
            output.send(sent[i + 1].clone()).await?;
        }
        output.complete().await?;
        assert_eq!(echoed.await??, sent);
        // Completing needs no credit, and follows its request.
        let (output, input) = socket.request_channel(Payload::new("only"), 2)?;
        output.complete().await?;
        assert_eq!(all(input).await?, [Payload::new("only")]);

        // Dropping the last handle waits for the stream still running.
        let stream = socket.request_stream(Payload::new("20"), 1)?.refill(1);
        drop(socket);
        assert_eq!(all(stream).await?.len(), 20);
        server.await??;
        Ok(())
    })
    .await
}

#[tokio::test]
async fn dropping_a_receiver_cancels_the_handler() -> Result {
    within(async {
        let (url, mut reported, _) = serve().await?;
        let socket = connect(&url).await?;
        let mut stream = socket.request_stream(Payload::new("forever"), 1)?;
        stream.recv().await.unwrap()?;
        drop(stream);
        assert_eq!(reported.recv().await.as_deref(), Some("stream dropped"));
        let response = socket.request_response(Payload::new("never"));
        assert!(timeout(Duration::from_millis(100), response).await.is_err());
        assert_eq!(reported.recv().await.as_deref(), Some("response dropped"));
        Ok(())
    })
    .await
}

/// A handler busy with something else also stops when its stream fails, or when
/// its connection is dropped.
#[tokio::test]
async fn a_failed_stream_stops_its_handler() -> Result {
    within(async {
        for dropped in [false, true] {
            let (url, mut reported, server) = serve().await?;
            let setup = Setup {
                payload: Payload::new("wait"),
                ..Setup::default()
            };
            let (reports, _) = mpsc::unbounded_channel();
            let app = App(reports, false);
            let socket = websocket::connect(&url, &setup, limits(), app).await?;
            let (output, mut input) = socket.request_channel(Payload::default(), 1)?;
            assert_eq!(input.recv().await.unwrap()?, Payload::new("started"));
            if dropped {
                server.abort();
            } else {
                output.fail(Failure::application("enough")).await?;
            }
            assert_eq!(reported.recv().await.as_deref(), Some("channel dropped"));
        }
        Ok(())
    })
    .await
}

/// `accept` can await the client's answers, which accepts its SETUP. What the
/// client sent meanwhile is answered once there is a responder.
#[tokio::test]
async fn a_server_can_ask_before_it_answers_a_setup() -> Result {
    within(async {
        for refuses in [false, true] {
            let (near, far) = tokio::io::duplex(1024);
            let (reports, mut reported) = mpsc::unbounded_channel();
            let app = App(reports.clone(), false);
            tokio::spawn(websocket::serve(
                far,
                limits(),
                async move |_: Setup, client: RSocket| {
                    let answer = client.request_response(Payload::new("who?")).await;
                    assert_eq!(answer, Ok(Some(Payload::new("who?"))));
                    match refuses {
                        true => Err(Failure::rejected("not you")),
                        false => Ok(app),
                    }
                },
            ));
            let (stream, _) = tokio_tungstenite::client_async("ws://pipe/", near).await?;
            let transport = websocket::transport(stream);
            let app = App(reports, false);
            let socket = connect_over(transport, &Setup::default(), limits(), app)?;
            socket.metadata_push("pushed")?;
            let early = socket.request_response(Payload::new("early")).await;
            if refuses {
                assert!(early.is_err());
                let failure = Failure::new(code::CONNECTION_ERROR, "not you");
                assert_eq!(socket.closed().await, Err(Error::Peer(failure)));
            } else {
                assert_eq!(early, Ok(Some(Payload::new("early"))));
                assert_eq!(reported.recv().await.as_deref(), Some("pushed"));
            }
        }
        Ok(())
    })
    .await
}

/// Both sides have more to send than the pipe between them holds, which blocks
/// peers that stop reading in order to write.
#[tokio::test]
async fn full_pipes_do_not_deadlock() -> Result {
    within(async {
        let (near, far) = tokio::io::duplex(1024);
        let (reports, _reported) = mpsc::unbounded_channel();
        let app = App(reports.clone(), false);
        tokio::spawn(websocket::serve(far, limits(), async |_, _| Ok(app)));
        let (stream, _) = tokio_tungstenite::client_async("ws://pipe/", near).await?;
        let transport = websocket::transport(stream);
        let socket = connect_over(transport, &Setup::default(), limits(), App(reports, false))?;
        let (mut output, input) = socket.request_channel(Payload::default(), 0x7fff_ffff)?;
        for _ in 0..20 {
            output.send(Payload::new(vec![0; 20_000])).await?;
        }
        output.complete().await?;
        assert_eq!(all(input).await?.len(), 21);

        // One payload is thousands of frames, each way at once.
        let big = || socket.request_response(Payload::new(vec![0; 200_000]));
        let (one, two) = tokio::join!(big(), big());
        assert_eq!(one?.unwrap().data.len() + two?.unwrap().data.len(), 400_000);
        Ok(())
    })
    .await
}

#[tokio::test]
async fn a_refused_setup_fails_its_requests() -> Result {
    within(async {
        let (url, _reported, _) = serve().await?;
        let setup = Setup {
            payload: Payload::new("refuse"),
            ..Setup::default()
        };
        let (reports, _) = mpsc::unbounded_channel();
        let socket = websocket::connect(&url, &setup, limits(), App(reports, false)).await?;
        assert!(socket.request_response(Payload::new("x")).await.is_err());
        let refusal = Failure::new(code::REJECTED_SETUP, "as asked");
        assert_eq!(socket.closed().await, Err(Error::Peer(refusal)));
        Ok(())
    })
    .await
}

/// Only silence beyond the lifetime closes: a client's own keepalives, which
/// the server echoes, keep an idle connection alive.
#[tokio::test]
async fn silence_expires_a_connection() -> Result {
    within(async {
        let setup = Setup {
            keepalive: 50,
            lifetime: 400,
            ..Setup::default()
        };
        let (url, _reported, _) = serve().await?;
        let (reports, _) = mpsc::unbounded_channel();
        let socket =
            websocket::connect(&url, &setup, limits(), App(reports.clone(), false)).await?;
        tokio::time::sleep(Duration::from_millis(1200)).await;
        socket.request_response(Payload::new("alive")).await?;

        // A server that never says anything.
        let listener = TcpListener::bind("127.0.0.1:0").await?;
        let url = format!("ws://{}", listener.local_addr()?);
        let silent = tokio::spawn(async move {
            let (stream, _) = listener.accept().await?;
            let mut socket = tokio_tungstenite::accept_async(stream).await?;
            while let Some(Ok(_)) = socket.next().await {}
            Ok::<_, anyhow::Error>(())
        });
        let socket = websocket::connect(&url, &setup, limits(), App(reports, false)).await?;
        assert!(matches!(socket.closed().await, Err(Error::Closed(_))));
        silent.await??;
        Ok(())
    })
    .await
}

#[tokio::test]
async fn text_messages_are_refused() -> Result {
    within(async {
        let (url, _reported, server) = serve().await?;
        let (mut raw, _) = tokio_tungstenite::connect_async(url).await?;
        raw.send(Message::text("hello")).await?;
        assert!(matches!(server.await?, Err(Error::Closed(_))));
        Ok(())
    })
    .await
}

/// Keeps every payload it gets until the gate opens, granting all it can.
struct Hoarder(watch::Receiver<bool>);
impl Responder for Hoarder {
    async fn request_response(&self, request: Payload) -> Result<Option<Payload>, Failure> {
        Ok(Some(Payload::new(request.data.len().to_string())))
    }
    async fn request_channel(&self, mut input: Receiver, _: &mut Sender) -> Result<(), Failure> {
        let _ = input.grant(1000);
        let mut kept = vec![];
        let mut gate = self.0.clone();
        loop {
            tokio::select! {
                payload = input.recv() => match payload {
                    Some(payload) => kept.push(payload),
                    None => return Ok(()),
                },
                _ = gate.wait_for(|open| *open), if !kept.is_empty() => kept.clear(),
            }
        }
    }
}

/// Upgrade a connection as an HTTP server does.
async fn upgraded(stream: TcpStream) -> Result<TcpStream, Error> {
    let upgraded = tokio_tungstenite::accept_async(stream).await;
    let upgraded = upgraded.map_err(|error| Error::Closed(error.to_string()))?;
    Ok(upgraded.into_inner())
}

/// Serve every connection under one policy.
async fn public(policy: Policy, gate: watch::Receiver<bool>) -> Result<String> {
    let listener = TcpListener::bind("127.0.0.1:0").await?;
    let url = format!("ws://{}", listener.local_addr()?);
    tokio::spawn(async move {
        while let Ok((stream, _)) = listener.accept().await {
            let (policy, app) = (policy.clone(), Hoarder(gate.clone()));
            tokio::spawn(async move {
                let stream = upgraded(stream).await?;
                websocket::serve_public(stream, &policy, async |_, _| Ok(app)).await
            });
        }
    });
    Ok(url)
}

fn policy(memory: &Memory) -> Policy {
    Policy {
        limits: Limits::default(),
        memory: memory.clone(),
        patience: Duration::from_secs(60),
    }
}

/// Credit bounds how many payloads a peer sends, not how long they are. The rest
/// wait with the peer.
#[tokio::test]
async fn a_full_server_stops_reading() -> Result {
    within(async {
        const PAYLOAD: usize = 100_000;
        const COUNT: usize = 100;
        let memory = Memory::new(10 * PAYLOAD, 4);
        let (open, gate) = watch::channel(false);
        let url = public(policy(&memory), gate).await?;
        let mut channels = vec![];
        for _ in 0..2 {
            let socket = connect(&url).await?;
            let (mut output, input) = socket.request_channel(Payload::default(), 1)?;
            let sending = tokio::spawn(async move {
                for _ in 0..COUNT {
                    output.send(Payload::new(vec![0; PAYLOAD])).await?;
                }
                output.complete().await
            });
            channels.push((socket, sending, input));
        }
        while memory.held() < 10 * PAYLOAD {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
        let mut most = 0;
        for _ in 0..100 {
            tokio::time::sleep(Duration::from_millis(5)).await;
            most = most.max(memory.held());
        }
        assert!(most < 13 * PAYLOAD, "held {most} bytes");
        open.send_replace(true);
        for (_, sending, input) in channels {
            sending.await??;
            assert_eq!(all(input).await?, []);
        }
        while memory.held() > 0 {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
        Ok(())
    })
    .await
}

/// Sends long payloads for as long as they are wanted, counting those it makes.
#[derive(Clone, Default)]
struct Spring(Arc<AtomicUsize>);
impl Responder for Spring {
    async fn request_stream(&self, _: Payload, output: &mut Sender) -> Result<(), Failure> {
        while output.ready().await.is_ok() {
            self.0.fetch_add(1, Ordering::Relaxed);
            let _ = output.send(Payload::new(vec![0; SMALL])).await;
        }
        Ok(())
    }
}

/// Payloads are made only for credit. A client that takes none of them in time loses
/// its connection, and one that is only slow does not.
#[tokio::test]
async fn untaken_payloads_end_a_connection() -> Result {
    within(async {
        // So that the system itself holds little.
        let small = || {
            let socket = TcpSocket::new_v4()?;
            socket.set_send_buffer_size(SMALL as u32)?;
            socket.set_recv_buffer_size(SMALL as u32)?;
            Ok::<_, std::io::Error>(socket)
        };
        let patience = Duration::from_millis(500);
        let policy = Policy {
            patience,
            ..policy(&Memory::new(1 << 30, 1))
        };
        // How many payloads were made for each client, by how long it waits to read.
        let serve = async |n: u32, pause: Option<Duration>| {
            let mut connection = Connection::client(&Setup::default(), Limits::default())?;
            connection.request(Interaction::Stream, n, &Payload::default(), false)?;
            let socket = small()?;
            socket.bind("127.0.0.1:0".parse()?)?;
            let listener = socket.listen(1)?;
            let address = listener.local_addr()?;
            let stream = small()?.connect(address).await?;
            let accepted = listener.accept().await?.0;
            let spring = Spring::default();
            let (app, policy) = (spring.clone(), policy.clone());
            let mut served = tokio::spawn(async move {
                let stream = upgraded(accepted).await?;
                websocket::serve_public(stream, &policy, async |_, _| Ok(app)).await
            });
            let (mut socket, _) =
                tokio_tungstenite::client_async(format!("ws://{address}"), stream).await?;
            while let Some(frame) = connection.poll_frame() {
                socket.send(Message::Binary(frame)).await?;
            }
            let began = Instant::now();
            let ended = loop {
                tokio::select! {
                    ended = &mut served => break Some(ended?),
                    () = tokio::time::sleep(pause.unwrap_or(patience * 8)) => {
                        if pause.is_none() || began.elapsed() > patience * 4 {
                            break None;
                        }
                        socket.next().await.context("closed")??;
                    }
                }
            };
            Ok::<_, anyhow::Error>((spring.0.load(Ordering::Relaxed), ended))
        };
        let (few, slow, stuck) = tokio::join!(
            serve(3, None),
            serve(MAX_N, Some(patience / 5)),
            serve(MAX_N, None)
        );
        assert!(matches!(few?, (3, None)));
        assert!(matches!(slow?, (_, None)));
        let (made, ended) = stuck?;
        assert!(made < 90, "made {made}");
        let error = ended.context("the server waits")?.unwrap_err();
        assert!(error.to_string().contains("took nothing"), "{error}");
        Ok(())
    })
    .await
}

/// A client that sends one long request in pieces.
struct Slow {
    connection: Connection,
    socket: WebSocketStream<TcpStream>,
    rest: Bytes,
}
impl Slow {
    async fn start(url: &str, lifetime: u32, length: usize, now: usize) -> Result<Self> {
        let stream = TcpStream::connect(url.trim_start_matches("ws://")).await?;
        let (mut socket, _) = tokio_tungstenite::client_async(url, stream).await?;
        let setup = Setup {
            lifetime,
            ..Setup::default()
        };
        let mut connection = Connection::client(&setup, Limits::default())?;
        let setup = connection.poll_frame().unwrap();
        socket.send(Message::Binary(setup)).await?;
        let mut slow = Self {
            connection,
            socket,
            rest: Bytes::new(),
        };
        slow.ask(length, now).await?;
        Ok(slow)
    }
    /// Begin a request of this length, with `now` bytes of it.
    async fn ask(&mut self, length: usize, now: usize) -> Result {
        let request = Payload::new(vec![0; length]);
        self.connection
            .request(Interaction::Response, 0, &request, false)?;
        // A client's message, with a mask that changes nothing.
        let request = self.connection.poll_frame().unwrap();
        let mut rest = vec![0x82, 0xff];
        rest.extend((request.len() as u64).to_be_bytes());
        rest.extend([0; 4]);
        rest.extend(request);
        self.rest = rest.into();
        self.write(now).await
    }
    async fn write(&mut self, length: usize) -> Result {
        let bytes = self.rest.split_to(length.min(self.rest.len()));
        self.socket.get_mut().write_all(&bytes).await?;
        Ok(())
    }
    async fn answer(&mut self) -> Result<String> {
        loop {
            match self.connection.poll_event() {
                Some(Event::Payload { payload, .. }) => return Ok(text(&payload)),
                Some(Event::Closed(error)) => anyhow::bail!("closed: {error:?}"),
                Some(_) => {}
                None => {
                    let message = self.socket.next().await.unwrap()?;
                    self.connection.receive(&message.into_data());
                }
            }
        }
    }
}

/// Peers that only begin long messages cannot make the server hold many of them,
/// nor keep it from short ones. One that waits its turn is not silent.
#[tokio::test]
async fn long_messages_take_turns() -> Result {
    within(async {
        const LENGTH: usize = 8 * SMALL;
        let memory = Memory::new(1 << 30, 1);
        let (_open, gate) = watch::channel(false);
        let url = public(policy(&memory), gate).await?;
        let mut first = Slow::start(&url, 60_000, LENGTH, LENGTH / 2).await?;
        tokio::time::sleep(Duration::from_millis(100)).await;
        // Far less than it waits, and far more than a busy machine keeps it from answering.
        let mut second = Slow::start(&url, 500, LENGTH, usize::MAX).await?;
        let early = timeout(Duration::from_millis(2000), second.answer()).await;
        assert!(early.is_err(), "answered out of turn: {early:?}");
        let short = connect(&url).await?;
        let answer = short.request_response(Payload::new("short")).await?;
        assert_eq!(answer, Some(Payload::new("5")));
        first.write(usize::MAX).await?;
        assert_eq!(first.answer().await?, LENGTH.to_string());
        assert_eq!(second.answer().await?, LENGTH.to_string());
        Ok(())
    })
    .await
}

/// Silence counts from when a peer's turn came, as nobody listened to it before.
#[tokio::test]
async fn a_turn_starts_the_lifetime_anew() -> Result {
    within(async {
        const LENGTH: usize = 8 * SMALL;
        let (_open, gate) = watch::channel(false);
        let url = public(policy(&Memory::new(1 << 30, 1)), gate).await?;
        let mut first = Slow::start(&url, 60_000, LENGTH, LENGTH / 2).await?;
        tokio::time::sleep(Duration::from_millis(100)).await;
        let mut second = Slow::start(&url, 1000, LENGTH, LENGTH / 2).await?;
        tokio::time::sleep(Duration::from_millis(600)).await;
        first.write(usize::MAX).await?;
        assert_eq!(first.answer().await?, LENGTH.to_string());
        // More than its lifetime since it started, and less since its turn came.
        tokio::time::sleep(Duration::from_millis(700)).await;
        second.write(usize::MAX).await?;
        assert_eq!(second.answer().await?, LENGTH.to_string());
        Ok(())
    })
    .await
}

/// So it does from when there is room again.
#[tokio::test]
async fn room_starts_the_lifetime_anew() -> Result {
    within(async {
        let memory = Memory::new(4 * SMALL, 1);
        let (open, gate) = watch::channel(false);
        let url = public(policy(&memory), gate).await?;
        let mut slow = Slow::start(&url, 1000, 5, usize::MAX).await?;
        assert_eq!(slow.answer().await?, "5");
        let socket = connect(&url).await?;
        let (mut output, _input) = socket.request_channel(Payload::default(), 1)?;
        while !memory.full() {
            output.send(Payload::new(vec![0; SMALL / 2])).await?;
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
        // The server takes this, and then no more of it.
        slow.ask(5, usize::MAX).await?;
        assert_eq!(slow.answer().await?, "5");
        tokio::time::sleep(Duration::from_millis(600)).await;
        open.send_replace(true);
        tokio::time::sleep(Duration::from_millis(700)).await;
        slow.ask(5, usize::MAX).await?;
        assert_eq!(slow.answer().await?, "5");
        Ok(())
    })
    .await
}

/// A long message whose turn comes once the server is full waits for room too.
#[tokio::test]
async fn a_turn_waits_for_room() -> Result {
    within(async {
        const LENGTH: usize = 8 * SMALL;
        let memory = Memory::new(4 * SMALL, 1);
        let (open, gate) = watch::channel(false);
        let url = public(policy(&memory), gate).await?;
        let mut first = Slow::start(&url, 60_000, LENGTH, LENGTH / 2).await?;
        tokio::time::sleep(Duration::from_millis(100)).await;
        // Far less than it waits, and far more than a busy machine keeps it from answering.
        let mut second = Slow::start(&url, 500, LENGTH, usize::MAX).await?;
        let socket = connect(&url).await?;
        let (mut output, _input) = socket.request_channel(Payload::default(), 1)?;
        while !memory.full() {
            output.send(Payload::new(vec![0; SMALL / 2])).await?;
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
        first.write(usize::MAX).await?;
        assert_eq!(first.answer().await?, LENGTH.to_string());
        let early = timeout(Duration::from_millis(2000), second.answer()).await;
        assert!(early.is_err(), "answered without room: {early:?}");
        open.send_replace(true);
        assert_eq!(second.answer().await?, LENGTH.to_string());
        Ok(())
    })
    .await
}
