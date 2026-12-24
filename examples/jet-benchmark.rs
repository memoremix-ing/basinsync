//! Deltaflow throughput and acknowledgement latency.
//!
//! Runs the server binary named by `BASINSYNC_SERVER` against an in-process S3 that
//! delays every request, with clients that each keep `depth` requests unanswered
//! on Flows of their own. Each argument is one run, `name=value` pairs joined by
//! commas over the defaults below; each prints one JSON line. `follower=1` measures
//! through a second server, and `takeover` that server's succession. `keys=1` turns
//! authorization on, and `changes` times changes to it.
use anyhow::{Context, Result, ensure};
use basinsync::{
    deltaflow::{Append, Position, encode},
    envbuf, event,
    reservoir::Site,
    timeline,
};
use basinsync_rsocket::{Payload, Setup, connection::Limits, socket::NoResponder, websocket};
use fake_s3::Fake;
use sha2::Digest;
use std::{
    collections::{BTreeMap, VecDeque},
    process::{Child, Command, Stdio},
    time::{Duration, Instant},
};
use tokio::io::{AsyncReadExt, AsyncWriteExt};

#[path = "../src/fake_s3.rs"]
mod fake_s3;

const DEFAULTS: [(&str, u64); 16] = [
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
    let mut stream = tokio::net::TcpStream::connect(http).await?;
    let request = format!(
        "POST /api/v0/keys HTTP/1.1\r\nhost: {http}\r\nauthorization: Bearer {ADMIN}\r\n\
         content-type: application/json\r\ncontent-length: {}\r\nconnection: close\r\n\r\n{body}",
        body.len()
    );
    stream.write_all(request.as_bytes()).await?;
    let mut reply = String::new();
    stream.read_to_string(&mut reply).await?;
    ensure!(reply.starts_with("HTTP/1.1 201"), "{reply}");
    let (_, body) = reply.split_once("\r\n\r\n").context("no body")?;
    let body: serde_json::Value = serde_json::from_str(body)?;
    Ok(body["secret"].as_str().context("no secret")?.into())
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
        context: Default::default(),
        edges: Default::default(),
        verified: Default::default(),
        viewpoint: "0".into(),
        sha384: format!("{:x}", sha2::Sha384::digest([])),
        blob: vec![],
    };
    let commands = names
        .into_iter()
        .map(|flow| event::FlowCommand {
            markers: BTreeMap::from([(flow, marker.clone())]),
        })
        .collect();
    let site = Site::basin(bucket);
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
    let event = envbuf::nest(&envbuf::wrap(&vec![7; run["bytes"] as usize])?)?;
    let mut last = Position::default();
    let mut sent = 0u64;
    let mut next = || {
        let events: Vec<_> = (0..run["events"])
            .map(|_| {
                sent += 1;
                (
                    [id.to_be_bytes(), sent.to_be_bytes()].concat(),
                    event.clone(),
                )
            })
            .collect();
        let at = last.clone();
        last = Position {
            milestone: &at.milestone + events.len(),
            update: events.last().context("no events")?.0.clone(),
        };
        let append = Append { at, events };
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

async fn ready(jet: &str) -> Result<()> {
    for attempt in 0.. {
        match tokio::net::TcpStream::connect(jet).await {
            Ok(_) => break,
            Err(error) => ensure!(attempt < 200, "server not ready: {error}"),
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    Ok(())
}

/// Append one event to the Flow that no client uses, on a connection of its own.
async fn append(jet: &str, key: Option<&str>, at: Position) -> Result<()> {
    let event = envbuf::nest(&envbuf::wrap(b"event")?)?;
    let update = if at.update.is_empty() { "one" } else { "two" };
    let events = vec![(update.into(), event)];
    let request = encode(&BTreeMap::from([("extra".into(), Append { at, events })]))?;
    let url = format!("ws://{jet}");
    let limits = Limits::default();
    let socket = websocket::connect(&url, &setup(key), limits, NoResponder).await?;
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
    let http = format!("127.0.0.1:{}", free_port()?);
    let start = |iroh: bool, http: &str| -> Result<(Server, String)> {
        let jet = format!("127.0.0.1:{}", free_port()?);
        let server = std::env::var("BASINSYNC_SERVER").context("set BASINSYNC_SERVER")?;
        let mut command = Command::new(server);
        command.envs([
            ("S3_ENDPOINT", fake.endpoint()),
            ("S3_BUCKET", &name),
            ("AWS_ACCESS_KEY_ID", "bench"),
            ("AWS_SECRET_ACCESS_KEY", "bench"),
            ("BASINSYNC_LISTEN", http),
            ("BASINSYNC_JET_LISTEN", &jet),
            ("BASINSYNC_JET_BATCH_MAX", &run["batch"].to_string()),
            ("BASINSYNC_JET_BATCH_WAIT_MS", &run["wait_ms"].to_string()),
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
        runtime.block_on(ready(&jet))?;
        if !http.ends_with(":0") {
            runtime.block_on(ready(http))?;
        }
        Ok((server, jet))
    };
    let paired = run["follower"] != 0 || run["takeover"] != 0;
    let (mut leader, mut jet) = start(paired, &http)?;
    let _follower = if paired {
        // A follower finds its leader by the latest event.
        runtime.block_on(append(&jet, admin, Position::default()))?;
        let (follower, address) = start(true, "127.0.0.1:0")?;
        jet = address;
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
                if append(&jet, admin, at.clone()).await.is_ok() {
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
    let grant = |object: String| serde_json::json!({"relation": "appender", "object": object});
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
    let url = format!("ws://{jet}");
    let mut latencies: Vec<f64> = runtime.block_on(async {
        // Leave out the first second, while Flows are looked up and credit grows.
        let start = Instant::now() + Duration::from_secs(1);
        let end = start + Duration::from_secs(run["seconds"]);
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
        Ok::<_, anyhow::Error>(all)
    })?;
    ensure!(!latencies.is_empty(), "nothing was answered");
    latencies.sort_by(f64::total_cmp);
    let at = |q: f64| {
        let index = ((latencies.len() - 1) as f64 * q) as usize;
        (latencies[index] * 10.0).round() / 10.0
    };
    let (timelines, flow_objects, covered) = {
        let prefix = basinsync::reservoir::Reservoir::Jet.timeline();
        let store = fake.store();
        let count =
            |wanted: &dyn Fn(&str) -> bool| store.objects.keys().filter(|key| wanted(key)).count();
        let milestone = |(name, value): &(String, String)| {
            (name == "x-amz-meta-milestone").then(|| value.clone())
        };
        let backups = store.objects.iter();
        let mut backups = backups
            .filter(|(key, _)| key.starts_with(&basinsync::reservoir::Reservoir::Jet.epilogue()));
        (
            count(&|key| key.starts_with(&prefix)),
            count(&|key| key.starts_with("userspace/") && !key.contains("/epilogue/")),
            // The latest backup sorts first.
            backups.find_map(|(_, object)| object.meta.iter().find_map(milestone)),
        )
    };
    let requests = latencies.len() as u64 / run["seconds"];
    let result = serde_json::json!({
        "requests_per_second": requests,
        "events_per_second": requests * run["events"] * run["flows"],
        "p50_ms": at(0.5), "p99_ms": at(0.99),
        "jet_events": timelines,
        // What backups wrote for Flows, and the last event they cover.
        "flow_objects": flow_objects, "covered": covered,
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
