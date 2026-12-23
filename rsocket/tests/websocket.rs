//! The interactions end to end over real WebSockets.
use basinsync_rsocket::connection::Limits;
use basinsync_rsocket::socket::{RSocket, Receiver, Responder, Sender, connect as connect_over};
use basinsync_rsocket::{Error, Failure, Payload, Setup, code, websocket};
use bytes::Bytes;
use futures_util::{SinkExt, StreamExt};
use std::time::Duration;
use tokio::net::TcpListener;
use tokio::sync::mpsc;
use tokio::time::timeout;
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
