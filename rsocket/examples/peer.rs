//! This crate's side of the interop matrix; `interop/run.py` says what each
//! case does.
//!
//! `peer serve [MTU]` prints its URL and serves; `peer run URL [MTU]` prints a
//! line for each case.
use basinsync_rsocket::connection::Limits;
use basinsync_rsocket::socket::{RSocket, Receiver, Responder, Sender};
use basinsync_rsocket::{Error, Failure, Payload, Setup, websocket};
use bytes::Bytes;
use futures_util::future::try_join_all;
use std::future::Future;
use std::sync::Arc;
use std::sync::atomic::{AtomicU32, Ordering::Relaxed};
use std::time::Duration;
use tokio::net::TcpListener;
use tokio::time::{sleep, timeout};

#[derive(Default)]
struct Counts {
    forgotten: AtomicU32,
    pushed: AtomicU32,
    canceled: AtomicU32,
}

struct App {
    counts: Arc<Counts>,
    peer: Option<RSocket>,
}

fn text(payload: &Payload) -> String {
    String::from_utf8_lossy(&payload.data).into()
}
fn number(i: u32) -> Payload {
    Payload::new(format!("{i:0100}"))
}
fn failure() -> Failure {
    Failure::new(0x301, "as asked")
}

/// Counts a stream abandoned before its handler returned.
struct Running<'a>(&'a Counts, bool);
impl Drop for Running<'_> {
    fn drop(&mut self) {
        if self.1 {
            self.0.canceled.fetch_add(1, Relaxed);
        }
    }
}

impl Responder for App {
    async fn fire_and_forget(&self, _: Payload) {
        self.counts.forgotten.fetch_add(1, Relaxed);
    }
    fn metadata_push(&self, _: Bytes) {
        self.counts.pushed.fetch_add(1, Relaxed);
    }
    async fn request_response(&self, request: Payload) -> Result<Option<Payload>, Failure> {
        match text(&request).as_str() {
            "empty" => Ok(None),
            "fail" => Err(failure()),
            "counts" => Ok(Some(Payload::new(format!(
                "forgotten {} pushed {} canceled {}",
                self.counts.forgotten.load(Relaxed),
                self.counts.pushed.load(Relaxed),
                self.counts.canceled.load(Relaxed)
            )))),
            "callback" => match &self.peer {
                Some(peer) => peer
                    .request_response(Payload::new("called back"))
                    .await
                    .map_err(|e| Failure::application(e.to_string())),
                None => Err(Failure::rejected("only servers call back")),
            },
            _ => Ok(Some(request)),
        }
    }
    async fn request_stream(&self, request: Payload, output: &mut Sender) -> Result<(), Failure> {
        let mut running = Running(&self.counts, true);
        let request = text(&request);
        let count = match request.as_str() {
            "forever" => u32::MAX,
            "fail" => 2,
            n => n
                .parse()
                .map_err(|_| Failure::application("not a number"))?,
        };
        for i in 0..count {
            if output.send(number(i)).await.is_err() {
                return Ok(());
            }
        }
        running.1 = false;
        if request == "fail" {
            Err(failure())
        } else {
            Ok(())
        }
    }
    async fn request_channel(&self, input: Receiver, output: &mut Sender) -> Result<(), Failure> {
        let _ = input.grant(4);
        let mut input = input.refill(4);
        let Some(Ok(request)) = input.recv().await else {
            return Ok(());
        };
        match text(&request).as_str() {
            "fail" => return Err(failure()),
            "halt" => {
                input.recv().await;
                drop(input);
                for i in 0..5 {
                    if output.send(number(i)).await.is_err() {
                        break;
                    }
                }
                return Ok(());
            }
            _ => {}
        }
        let mut next = Some(Ok::<_, Error>(request));
        while let Some(payload) = next {
            let payload = payload.map_err(|e| Failure::application(e.to_string()))?;
            if output.send(payload).await.is_err() {
                break;
            }
            next = input.recv().await;
        }
        Ok(())
    }
}

type Outcome = Result<String, Error>;

fn shown(outcome: Outcome) -> String {
    match outcome {
        Ok(line) => line,
        Err(Error::Peer(f)) => format!("error {:#x} {}", f.code, f.message),
        Err(error) => format!("broken: {error}"),
    }
}

/// Receive to the end, counting payloads and adding up their data.
async fn total(mut input: Receiver) -> Outcome {
    let (mut count, mut bytes) = (0, 0);
    loop {
        match input.recv().await {
            Some(Ok(payload)) => {
                count += 1;
                bytes += payload.data.len();
            }
            end => {
                let end = end.map_or("complete".into(), |e| shown(e.map(|_| String::new())));
                return Ok(format!("{count} payloads {bytes} bytes {end}"));
            }
        }
    }
}

async fn echo(socket: &RSocket, request: Payload) -> Outcome {
    let reply = socket.request_response(request.clone()).await?;
    Ok(if reply == Some(request) {
        "same"
    } else {
        "different"
    }
    .into())
}

/// Asked until it is as expected, since nothing says when these arrive.
async fn counts(socket: &RSocket, expected: &str) -> Outcome {
    loop {
        let reply = socket.request_response(Payload::new("counts")).await?;
        let reply = reply.as_ref().map(text).unwrap_or_default();
        if reply == expected {
            return Ok(reply);
        }
        sleep(Duration::from_millis(20)).await;
    }
}

async fn channel(socket: &RSocket, request: &'static str, count: u32) -> Outcome {
    let (mut output, input) = socket.request_channel(Payload::new(request), 3)?;
    let input = tokio::spawn(total(input.refill(3)));
    for i in 0..count {
        match output.send(number(i)).await {
            Err(Error::Canceled) => break,
            result => result?,
        }
    }
    output.complete().await?;
    input.await.expect("receiving does not panic")
}

async fn case(name: &str, handle: RSocket) -> Outcome {
    let socket = &handle;
    match name {
        "echo" => echo(socket, Payload::new("small")).await,
        "echo-large" => {
            let large = Payload::new(vec![b'd'; 5000]).with_metadata(vec![b'm'; 300]);
            echo(socket, large).await
        }
        "echo-many" => {
            let echoes = (0..500).map(|i| echo(socket, number(i)));
            let same = try_join_all(echoes).await?;
            Ok(format!(
                "{} same",
                same.iter().filter(|s| *s == "same").count()
            ))
        }
        "response-empty" => {
            let reply = socket.request_response(Payload::new("empty")).await?;
            Ok(reply.map_or("empty".into(), |p| text(&p)))
        }
        "response-error" => {
            let reply = socket.request_response(Payload::new("fail")).await?;
            Ok(reply.map_or("empty".into(), |p| text(&p)))
        }
        "stream" => {
            let input = socket.request_stream(Payload::new("50"), 3)?;
            drop(handle);
            total(input.refill(3)).await
        }
        "stream-error" => total(socket.request_stream(Payload::new("fail"), 3)?.refill(3)).await,
        "stream-cancel" => {
            let input = socket.request_stream(Payload::new("forever"), 3)?;
            let mut input = input.refill(3);
            for _ in 0..5 {
                input.recv().await.expect("it goes on forever")?;
            }
            drop(input);
            counts(socket, "forgotten 0 pushed 0 canceled 1").await
        }
        "channel" => channel(socket, "echo", 30).await,
        "channel-request-only" => channel(socket, "echo", 0).await,
        "channel-error" => channel(socket, "fail", 0).await,
        "channel-halt" => channel(socket, "halt", 30).await,
        "channel-cancel" => {
            let (mut output, input) = socket.request_channel(Payload::new("echo"), 3)?;
            let mut input = input.refill(3);
            for i in 0..3 {
                output.send(number(i)).await?;
                input.recv().await.expect("the echo continues")?;
            }
            drop(input);
            echo(socket, Payload::new("small")).await
        }
        "one-way" => {
            for _ in 0..3 {
                socket.fire_and_forget(Payload::new("forget"))?;
            }
            socket.metadata_push("m")?;
            socket.metadata_push("m")?;
            counts(socket, "forgotten 3 pushed 2 canceled 0").await
        }
        "callback" => {
            let reply = socket.request_response(Payload::new("callback")).await?;
            Ok(reply.map_or("empty".into(), |p| text(&p)))
        }
        _ => Ok("unknown case".into()),
    }
}

async fn within(outcome: impl Future<Output = Outcome>) -> String {
    match timeout(Duration::from_secs(5), outcome).await {
        Ok(outcome) => shown(outcome),
        Err(_) => "timeout".into(),
    }
}

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    let args: Vec<String> = std::env::args().skip(1).collect();
    let limits = |mtu: Option<&String>| -> anyhow::Result<Limits> {
        let mut limits = Limits::default();
        if let Some(mtu) = mtu {
            limits.mtu = mtu.parse()?;
        }
        Ok(limits)
    };
    match args.first().map(String::as_str) {
        Some("serve") => {
            let limits = limits(args.get(1))?;
            let listener = TcpListener::bind("127.0.0.1:0").await?;
            println!("ws://{}/", listener.local_addr()?);
            loop {
                let (stream, _) = listener.accept().await?;
                stream.set_nodelay(true)?;
                tokio::spawn(websocket::serve(stream, limits, async |_, peer| {
                    Ok(App {
                        counts: Arc::default(),
                        peer: Some(peer),
                    })
                }));
            }
        }
        Some("run") if args.len() > 3 => {
            let limits = limits(Some(&args[2]))?;
            for name in &args[3..] {
                // A case that breaks its connection must not fail the others.
                let app = App {
                    counts: Arc::default(),
                    peer: None,
                };
                let socket = websocket::connect(&args[1], &Setup::default(), limits, app).await?;
                println!("{name}: {}", within(case(name, socket)).await);
            }
            Ok(())
        }
        _ => anyhow::bail!("usage: peer serve [MTU] | peer run URL MTU CASE..."),
    }
}
