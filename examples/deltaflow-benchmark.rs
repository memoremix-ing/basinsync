//! Deltaflow throughput and acknowledgement latency.
//!
//! Runs the server binary named by `BASINSYNC_SERVER` against an in-process S3 that
//! delays every request, with clients that each keep `depth` requests unanswered
//! on Flows of their own. Each argument is one run, `name=value` pairs joined by
//! commas over the defaults below; each prints one JSON line. `follower=1` measures
//! through a second server, and `takeover` that server's succession. `keys=1` turns
//! authorization on, and `changes` times changes to it. `tails` reads the clients'
//! Flows meanwhile, and `scans` reads the first from its start afterwards. `commits`
//! has other clients commit over HTTP meanwhile. `drain` times a backup of everything,
//! and `restart` recovery.
use anyhow::{Context, Result, ensure};
use base64::Engine;
use basinsync::{
    deltaflow::{Append, Position, encode},
    envbuf, epilogue, event, flow_reads,
    follower::Site,
    lexidecimal, timeline,
};
use basinsync_rsocket::{
    Payload, Setup,
    connection::Limits,
    socket::{NoResponder, RSocket},
    websocket,
};
use fake_s3::Fake;
use sha2::Digest;
use std::{
    collections::{BTreeMap, VecDeque},
    process::{Child, Command, Stdio},
    time::{Duration, Instant},
};
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    task::JoinSet,
};

#[path = "../src/fake_s3.rs"]
mod fake_s3;

const DEFAULTS: [(&str, u64); 21] = [
    ("batch", 256),
    ("wait_ms", 2),
    ("latency_ms", 30),
    ("clients", 16),
    ("depth", 16),
    ("flows", 1),
    ("events", 1),
    ("bytes", 256),
    ("seconds", 3),
    ("backup_ms", 1000),
    // 1: clients use a server that follows another.
    ("follower", 0),
    // Instead of throughput, time how long a follower takes to answer after its
    // leader is killed (1) or told to stop (2).
    ("takeover", 0),
    ("timeout_ms", 10_000),
    // How many API keys there are; clients share the last. 0 leaves authorization off.
    ("keys", 0),
    // 1: that key has a grant on each Flow instead of one on all.
    ("grants", 0),
    // Instead of throughput, time this many keys being made one after another.
    ("changes", 0),
    // Reads that follow the clients' Flows, shared out evenly.
    ("tails", 0),
    // Clients that then read all of the first Flow at once.
    ("scans", 0),
    // Clients that meanwhile commit to Flows of their own, one CommitMarker at a time.
    ("commits", 0),
    // 1: then wait for a backup of all of it, and time that.
    ("drain", 0),
    // 1: then kill the server, and time how long another takes to be ready.
    ("restart", 0),
];

struct Server(Child);
impl Drop for Server {
    fn drop(&mut self) {
        let _ = self.0.kill();
        let _ = self.0.wait();
    }
}

fn free_port() -> Result<u16> {
    let listener = std::net::TcpListener::bind("127.0.0.1:0")?;
    Ok(listener.local_addr()?.port())
}

const ADMIN: &str = "the benchmark's administrator key";

/// Make a key, and return it once that is in effect everywhere.
async fn create_key(http: &str, grants: &[serde_json::Value]) -> Result<String> {
    let body = serde_json::json!({"name": "bench", "grants": grants}).to_string();
    let reply = created(http, "POST /api/v0/keys", "application/json", &body).await?;
    Ok(reply["secret"].as_str().context("no secret")?.into())
}

/// Ask as the administrator for something to be made, on a connection of its own.
async fn created(http: &str, asked: &str, kind: &str, body: &str) -> Result<serde_json::Value> {
    let mut stream = tokio::net::TcpStream::connect(http).await?;
    let request = format!(
        "{asked} HTTP/1.1\r\nhost: {http}\r\nauthorization: Bearer {ADMIN}\r\n\
         content-type: {kind}\r\ncontent-length: {}\r\nconnection: close\r\n\r\n{body}",
        body.len()
    );
    stream.write_all(request.as_bytes()).await?;
    let mut reply = String::new();
    stream.read_to_string(&mut reply).await?;
    ensure!(reply.starts_with("HTTP/1.1 201"), "{reply}");
    let (_, body) = reply.split_once("\r\n\r\n").context("no body")?;
    Ok(serde_json::from_str(body)?)
}

/// Commit to a Flow until `end`, returning the milliseconds each commit since `start` took.
async fn commits(http: String, id: u64, start: Instant, end: Instant) -> Result<Vec<f64>> {
    let digest = base64::prelude::BASE64_STANDARD.encode(sha2::Sha384::digest(b"blob"));
    let mut taken = vec![];
    for viewpoint in 1.. {
        let details = serde_json::json!({
            "flow": format!("committed-{id}"), "viewpoint": format!("0x{viewpoint:x}"),
            "edges": [], "sha384": format!("0%{digest}"), "covers": "0x0",
        });
        let part = |name, body: &str| {
            format!("--X\r\ncontent-disposition: form-data; name=\"{name}\"\r\n\r\n{body}\r\n")
        };
        let body = part("details", &details.to_string()) + &part("blob", "blob") + "--X--\r\n";
        let asked = Instant::now();
        if asked >= end {
            break;
        }
        let kind = "multipart/form-data; boundary=X";
        created(&http, "PUT /api/v0/epilogue", kind, &body).await?;
        if asked >= start {
            taken.push(asked.elapsed().as_secs_f64() * 1e3);
        }
    }
    Ok(taken)
}

fn setup(key: Option<&str>) -> Setup {
    let mut setup = Setup::default();
    if let Some(key) = key {
        setup.metadata_mime = "message/x.rsocket.authentication.v0".into();
        setup.payload.metadata = Some([&[0x81], key.as_bytes()].concat().into());
    }
    setup
}

fn flow(client: u64, index: u64) -> String {
    format!("flow-{client}-{index}")
}

/// Create every client's Flows in one Basin event.
async fn create_flows(bucket: &s3::Bucket, names: Vec<String>) -> Result<()> {
    let marker = event::Marker {
        leases: None,
        covers: "0".into(),
        context: Default::default(),
        edges: Default::default(),
        verified: Default::default(),
        viewpoint: "1".into(),
        sha384: format!("{:x}", sha2::Sha384::digest([])),
        blob: vec![],
    };
    let commands = names
        .into_iter()
        .map(|flow| event::FlowCommand {
            markers: BTreeMap::from([(flow, marker.clone())]),
        })
        .collect();
    let site = Site::new(bucket);
    let state = timeline::State::default();
    let prefix = state.prefix();
    let prepared = state.into_stager().prepare(commands)?;
    prepared.publish(&site, &prefix).await?;
    Ok(())
}

fn accepted(reply: Option<Result<Payload, basinsync_rsocket::Error>>) -> Result<()> {
    #[derive(serde::Deserialize)]
    struct Reply {
        error: Option<serde_json::Value>,
    }
    let reply = reply.context("channel ended")??;
    let reply: Reply = flexbuffers::from_slice(&reply.data)?;
    ensure!(reply.error.is_none(), "{:?}", reply.error);
    Ok(())
}

/// Append until `end`, returning the latency of each request answered since `start`.
async fn client(
    url: String,
    key: Option<String>,
    id: u64,
    run: BTreeMap<String, u64>,
    start: Instant,
    end: Instant,
) -> Result<Vec<Duration>> {
    let mut last = Position::default();
    let mut sent = 0u64;
    let mut next = || {
        // Each event says when it was made.
        let mut content = vec![7; (run["bytes"] as usize).max(8)];
        content[..8].copy_from_slice(&now().to_le_bytes());
        let event = envbuf::nest(&envbuf::wrap(&content)?)?;
        sent += 1;
        let update = [id.to_be_bytes(), sent.to_be_bytes()].concat();
        let append = Append {
            at: last.clone(),
            update: update.clone(),
            events: vec![event; run["events"] as usize],
            ..Default::default()
        };
        last = Position {
            milestone: &last.milestone + run["events"],
            update,
        };
        let appends = (0..run["flows"]).map(|index| (flow(id, index), append.clone()));
        Ok::<_, anyhow::Error>(Payload::new(encode(&appends.collect())?))
    };
    let limits = Limits::default();
    let socket = websocket::connect(&url, &setup(key.as_deref()), limits, NoResponder).await?;
    let mut waiting = VecDeque::from([Instant::now()]);
    let (mut sender, mut receiver) = socket.request_channel(next()?, 1 << 30)?;
    let mut request = next()?;
    let mut latencies = vec![];
    while Instant::now() < end {
        tokio::select! {
            biased;
            reply = receiver.recv() => {
                accepted(reply)?;
                let asked = waiting.pop_front().context("unasked reply")?;
                if Instant::now() >= start {
                    latencies.push(asked.elapsed());
                }
            }
            // A send cut short by a reply has not happened; its request is kept.
            sent = sender.send(request.clone()), if (waiting.len() as u64) < run["depth"] => {
                if let Err(error) = sent {
                    // The replies that remain say why.
                    loop {
                        accepted(receiver.recv().await).with_context(|| error.to_string())?;
                    }
                }
                waiting.push_back(Instant::now());
                request = next()?;
            }
        }
    }
    Ok(latencies)
}

/// Nanoseconds since some time that every task of this process shares.
fn now() -> u64 {
    static BEGAN: std::sync::OnceLock<Instant> = std::sync::OnceLock::new();
    BEGAN.get_or_init(Instant::now).elapsed().as_nanos() as u64
}

#[derive(Default)]
struct Read {
    /// Milliseconds from when each event was made until it arrived.
    delays: Vec<f64>,
    events: usize,
    replies: usize,
    links: usize,
}
/// Read a Flow, until `end` if it is a tail, without following links.
async fn read(socket: RSocket, flow: String, tail: Option<(Instant, Instant)>) -> Result<Read> {
    #[derive(serde::Deserialize)]
    struct Reply {
        error: Option<serde_json::Value>,
        after: String,
        through: String,
        events: Option<serde_bytes::ByteBuf>,
    }
    let number = |text: &str| Ok::<_, anyhow::Error>(usize::try_from(lexidecimal::decode(text)?)?);
    let request = flow_reads::Request {
        flow,
        after: 0u8.into(),
        through: None,
        tail: tail.is_some(),
    };
    let mut receiver = socket
        .request_stream(Payload::new(request.encode()?), 16)?
        .refill(16);
    let mut read = Read::default();
    let end = tail.map_or_else(|| Instant::now() + Duration::from_secs(600), |(_, end)| end);
    while let Ok(Some(reply)) = tokio::time::timeout_at(end.into(), receiver.recv()).await {
        let reply = reply?;
        let arrived = now();
        let reply: Reply = flexbuffers::from_slice(&reply.data)?;
        ensure!(reply.error.is_none(), "{:?}", reply.error);
        read.replies += 1;
        let events = number(&reply.through)? - number(&reply.after)?;
        read.events += events;
        let Some(feed) = reply.events else {
            read.links += usize::from(events > 0);
            continue;
        };
        if tail.is_some_and(|(start, _)| Instant::now() >= start) {
            for event in envbuf::all(&feed)? {
                // After the two envelopes' descriptors and lengths.
                let made = u64::from_le_bytes(feed[event.start + 16..][..8].try_into()?);
                read.delays.push((arrived - made) as f64 / 1e6);
            }
        }
    }
    Ok(read)
}
/// Start `count` reads of `flows`, at most 64 on each connection.
async fn reads(
    url: &str,
    key: Option<&str>,
    flows: &[String],
    count: u64,
    tail: Option<(Instant, Instant)>,
) -> Result<JoinSet<Result<Read>>> {
    let mut reads = JoinSet::new();
    let mut socket = None;
    for index in 0..count as usize {
        if index % 64 == 0 {
            let limits = Limits::default();
            socket = Some(websocket::connect(url, &setup(key), limits, NoResponder).await?);
        }
        let socket = socket.clone().context("just connected")?;
        reads.spawn(read(socket, flows[index % flows.len()].clone(), tail));
    }
    Ok(reads)
}

/// The most memory that a server has had resident, in MiB.
fn peak_memory(server: &Server) -> Result<u64> {
    let status = std::fs::read_to_string(format!("/proc/{}/status", server.0.id()))?;
    let line = status.lines().find_map(|line| line.strip_prefix("VmHWM:"));
    let kib = line.and_then(|line| line.split_whitespace().next());
    Ok(kib.context("no VmHWM")?.parse::<u64>()? / 1024)
}

fn url(address: &str) -> String {
    format!("ws://{address}/api/v0/rsocket")
}

async fn ready(address: &str) -> Result<()> {
    for attempt in 0.. {
        match tokio::net::TcpStream::connect(address).await {
            Ok(_) => break,
            Err(error) => ensure!(attempt < 200, "server not ready: {error}"),
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    Ok(())
}

/// Append one event to the Flow that no client uses, on a connection of its own.
async fn append(address: &str, key: Option<&str>, at: Position) -> Result<()> {
    let append = Append {
        update: if at.update.is_empty() { "one" } else { "two" }.into(),
        at,
        events: vec![envbuf::nest(&envbuf::wrap(b"event")?)?],
        ..Default::default()
    };
    let request = encode(&BTreeMap::from([("extra".into(), append)]))?;
    let limits = Limits::default();
    let socket = websocket::connect(&url(address), &setup(key), limits, NoResponder).await?;
    let (_sender, mut receiver) = socket.request_channel(Payload::new(request), 1)?;
    accepted(receiver.recv().await)
}

fn measure(run: BTreeMap<String, u64>) -> Result<serde_json::Value> {
    let runtime = tokio::runtime::Runtime::new()?;
    let (fake, mut gates) = Fake::start(&runtime, &["kernelspace/", "userspace/"], &["bench"]);
    let (name, mut gate) = gates.remove("bench").context("no gate")?;
    let latency = Duration::from_millis(run["latency_ms"]);
    runtime.spawn(async move {
        while let Some(held) = gate.recv().await {
            tokio::spawn(async move {
                tokio::time::sleep(latency).await;
                held.serve();
            });
        }
    });
    let bucket = fake.bucket(&name);
    let flows = (0..run["clients"]).flat_map(|id| (0..run["flows"]).map(move |i| flow(id, i)));
    let flows = flows.chain(["extra".into()]);
    runtime.block_on(create_flows(&bucket, flows.collect()))?;

    let admin = (run["keys"] + run["changes"] != 0).then_some(ADMIN);
    let start = |iroh: bool| -> Result<(Server, String)> {
        let http = format!("127.0.0.1:{}", free_port()?);
        let server = std::env::var("BASINSYNC_SERVER").context("set BASINSYNC_SERVER")?;
        let mut command = Command::new(server);
        if run["drain"] != 0 {
            // However little is left.
            command.env("BASINSYNC_BACKUP_MIN_BYTES", "0");
        }
        command.envs([
            ("S3_ENDPOINT", fake.endpoint()),
            ("S3_BUCKET", &name),
            ("AWS_ACCESS_KEY_ID", "bench"),
            ("AWS_SECRET_ACCESS_KEY", "bench"),
            ("BASINSYNC_LISTEN", &http),
            ("BASINSYNC_BATCH_MAX", &run["batch"].to_string()),
            ("BASINSYNC_BATCH_WAIT_MS", &run["wait_ms"].to_string()),
            (
                "BASINSYNC_BACKUP_INTERVAL_MS",
                &run["backup_ms"].to_string(),
            ),
            ("RUST_LOG", "error"),
        ]);
        if let Some(admin) = admin {
            command.env("BASINSYNC_ADMIN_KEY", admin);
        }
        if iroh {
            command.envs([
                ("BASINSYNC_IROH_LISTEN", "127.0.0.1:0"),
                (
                    "BASINSYNC_LEADER_TIMEOUT_MS",
                    &run["timeout_ms"].to_string(),
                ),
            ]);
        }
        let server = Server(command.stdout(Stdio::null()).spawn()?);
        runtime.block_on(ready(&http))?;
        Ok((server, http))
    };
    let paired = run["follower"] != 0 || run["takeover"] != 0;
    let (mut leader, http) = start(paired)?;
    let mut served = http.clone();
    let _follower = if paired {
        // A follower finds its leader by the latest event.
        runtime.block_on(append(&served, admin, Position::default()))?;
        let (follower, address) = start(true)?;
        served = address;
        Some(follower)
    } else {
        None
    };
    if run["takeover"] != 0 {
        // Let it finish looking for its leader.
        std::thread::sleep(Duration::from_secs(1));
        let stopped = Instant::now();
        if run["takeover"] == 1 {
            leader.0.kill()?;
        } else {
            let pid = leader.0.id().to_string();
            Command::new("kill").args(["-TERM", &pid]).status()?;
        }
        let at = Position {
            milestone: 1u8.into(),
            update: b"one".to_vec(),
        };
        let attempts = runtime.block_on(async {
            for attempt in 1.. {
                if append(&served, admin, at.clone()).await.is_ok() {
                    return attempt;
                }
            }
            0
        });
        let result = serde_json::json!({
            "seconds": (stopped.elapsed().as_secs_f64() * 100.0).round() / 100.0,
            "attempts": attempts,
        });
        runtime.shutdown_background();
        return Ok(serde_json::json!({"run": run, "result": result}));
    }
    let relation = if run["tails"] + run["scans"] == 0 {
        "appender"
    } else {
        "writer"
    };
    let grant = |object: String| serde_json::json!({"relation": relation, "object": object});
    let everything = [grant("datashed:default".into())];
    if run["changes"] != 0 {
        let mut taken = vec![];
        for _ in 0..run["changes"] {
            let asked = Instant::now();
            runtime.block_on(create_key(&http, &everything))?;
            taken.push(asked.elapsed().as_secs_f64() * 1e3);
        }
        taken.sort_by(f64::total_cmp);
        let result = serde_json::json!({
            "p50_ms": taken[taken.len() / 2].round(),
            "max_ms": taken[taken.len() - 1].round(),
        });
        runtime.shutdown_background();
        return Ok(serde_json::json!({"run": run, "result": result}));
    }
    let key = runtime.block_on(async {
        let mut others = tokio::task::JoinSet::new();
        for _ in 1..run["keys"] {
            let (http, everything) = (http.clone(), everything.clone());
            others.spawn(async move { create_key(&http, &everything).await });
        }
        while let Some(done) = others.join_next().await {
            done??;
        }
        if run["keys"] == 0 {
            return Ok(None);
        }
        let flows = (0..run["clients"]).flat_map(|id| (0..run["flows"]).map(move |i| flow(id, i)));
        let each: Vec<_> = flows.map(|flow| grant(format!("flow:{flow}"))).collect();
        let grants = if run["grants"] == 0 {
            &everything[..]
        } else {
            &each
        };
        create_key(&http, grants).await.map(Some)
    })?;
    let url = url(&served);
    let followed: Vec<_> = (0..run["clients"])
        .flat_map(|id| (0..run["flows"]).map(move |i| flow(id, i)))
        .collect();
    let (mut latencies, tailed, mut committed): (Vec<f64>, Vec<Read>, Vec<f64>) = runtime
        .block_on(async {
            // Leave out the first second, while Flows are looked up and credit grows.
            let start = Instant::now() + Duration::from_secs(1);
            let end = start + Duration::from_secs(run["seconds"]);
            let window = Some((start, end));
            let mut tails = reads(&url, key.as_deref(), &followed, run["tails"], window).await?;
            let mut committers = JoinSet::new();
            for id in 0..run["commits"] {
                committers.spawn(commits(served.clone(), id, start, end));
            }
            let mut clients = tokio::task::JoinSet::new();
            for id in 0..run["clients"] {
                clients.spawn(client(
                    url.clone(),
                    key.clone(),
                    id,
                    run.clone(),
                    start,
                    end,
                ));
            }
            let mut all = vec![];
            while let Some(done) = clients.join_next().await {
                all.extend(done??.iter().map(|taken| taken.as_secs_f64() * 1e3));
            }
            let mut tailed = vec![];
            while let Some(done) = tails.join_next().await {
                tailed.push(done??);
            }
            let mut committed = vec![];
            while let Some(done) = committers.join_next().await {
                committed.extend(done??);
            }
            Ok::<_, anyhow::Error>((all, tailed, committed))
        })?;
    let mut delays: Vec<f64> = tailed.iter().flat_map(|read| read.delays.clone()).collect();
    delays.sort_by(f64::total_cmp);
    let delay = |q: f64| {
        let index = (delays.len().saturating_sub(1) as f64 * q) as usize;
        delays.get(index).map(|delay| (delay * 10.0).round() / 10.0)
    };
    let scanned = runtime.block_on(async {
        let began = Instant::now();
        let mut scans = reads(&url, key.as_deref(), &followed[..1], run["scans"], None).await?;
        let mut all = Read::default();
        while let Some(done) = scans.join_next().await {
            let read = done??;
            all.events += read.events;
            all.replies += read.replies;
            all.links += read.links;
        }
        let events_per_second = (all.events as f64 / began.elapsed().as_secs_f64()) as u64;
        Ok::<_, anyhow::Error>(serde_json::json!({
            "events": all.events, "replies": all.replies, "links": all.links,
            "events_per_second": events_per_second,
        }))
    })?;
    ensure!(!latencies.is_empty(), "nothing was answered");
    committed.sort_by(f64::total_cmp);
    let commit = committed
        .get(committed.len() / 2)
        .map(|taken| taken.round());
    // The last event that a backup covers. The latest backup sorts first.
    let covered = || {
        let store = fake.store();
        let mut backups =
            (store.objects.iter()).filter(|(key, _)| key.starts_with(epilogue::BASIN_PREFIX));
        backups.find_map(|(_, object)| {
            let mut meta = object.meta.iter();
            let found = meta.find(|(name, _)| name == "x-amz-meta-milestone");
            found.and_then(|(_, value)| value.parse::<usize>().ok())
        })
    };
    let drained = if run["drain"] == 0 {
        None
    } else {
        // Backups add events of their own, which need no other.
        let last = {
            let store = fake.store();
            let mut events = store.objects.iter();
            let found = events.find(|(key, object)| {
                // The latest sorts first.
                key.starts_with(timeline::PREFIX)
                    && matches!(event::decode_entry(&object.bytes),
                        Ok(event::Entry::Wal { commands, .. }) if !commands.is_empty())
            });
            let (key, _) = found.context("nothing was appended")?;
            timeline::from_key(key)?.try_into()?
        };
        let began = Instant::now();
        while covered().unwrap_or(0) < last {
            ensure!(began.elapsed() < Duration::from_secs(60), "no backup");
            std::thread::sleep(Duration::from_millis(20));
        }
        Some((began.elapsed().as_secs_f64() * 10.0).round() / 10.0)
    };
    latencies.sort_by(f64::total_cmp);
    let at = |q: f64| {
        let index = ((latencies.len() - 1) as f64 * q) as usize;
        (latencies[index] * 10.0).round() / 10.0
    };
    let covered = covered();
    let (timelines, flow_objects) = {
        let store = fake.store();
        let count =
            |wanted: &dyn Fn(&str) -> bool| store.objects.keys().filter(|key| wanted(key)).count();
        (
            count(&|key| key.starts_with(timeline::PREFIX)),
            count(&|key| key.starts_with("userspace/") && !key.contains("/epilogue/")),
        )
    };
    let peak = peak_memory(&leader)?;
    let (gets, backups) = {
        let store = fake.store();
        let backups = store.objects.keys();
        let backups = backups.filter(|key| key.starts_with(epilogue::BASIN_PREFIX));
        let events = |key: &&String| key.starts_with(timeline::PREFIX);
        (store.got.iter().filter(events).count(), backups.count())
    };
    let restarted = if run["restart"] == 0 {
        None
    } else {
        leader.0.kill()?;
        leader.0.wait()?;
        let began = Instant::now();
        let (after, _) = start(paired)?;
        let taken = (began.elapsed().as_secs_f64() * 1e3).round();
        drop(after);
        Some(taken)
    };
    let requests = latencies.len() as u64 / run["seconds"];
    let result = serde_json::json!({
        "requests_per_second": requests,
        "events_per_second": requests * run["events"] * run["flows"],
        "p50_ms": at(0.5), "p99_ms": at(0.99),
        "commits_per_second": committed.len() as u64 / run["seconds"], "commit_p50_ms": commit,
        "tail_p50_ms": delay(0.5), "tail_p99_ms": delay(0.99),
        "tail_events_per_second": delays.len() as u64 / run["seconds"],
        "scans": scanned,
        "timeline_events": timelines,
        "timeline_bytes": fake.store().objects.iter().filter(|(key, _)| key.starts_with(timeline::PREFIX)).map(|(_, o)| o.bytes.len()).sum::<usize>(),
        // What backups wrote for Flows, and the last event they cover.
        "flow_objects": flow_objects, "covered": covered,
        // The events that the server read from S3, and its backups.
        "gets": gets, "backups": backups, "drain_seconds": drained,
        "peak_mib": peak, "restart_ms": restarted,
    });
    runtime.shutdown_background();
    Ok(serde_json::json!({"run": run, "result": result}))
}

fn main() -> Result<()> {
    s3::set_retries(0);
    for argument in std::env::args().skip(1) {
        let mut run: BTreeMap<String, u64> = DEFAULTS
            .iter()
            .map(|(name, value)| (name.to_string(), *value))
            .collect();
        for pair in argument.split(',').filter(|pair| !pair.is_empty()) {
            let (name, value) = pair.split_once('=').context("expected name=value")?;
            let slot = run
                .get_mut(name)
                .with_context(|| format!("no setting {name}"))?;
            *slot = value.parse()?;
        }
        println!("{}", measure(run).with_context(|| argument)?);
    }
    Ok(())
}
