//! Model-based tests: replay traces of `specs/epilogue.qnt` against the
//! sequence writer and compare state after every step.
//!
//! Two simulated servers, each its own `Bucket`, share one in-process S3. A
//! commit runs `put_feed`; recovery reads each position from the top down, as
//! the Timeline's listing scan does. The fake S3 holds every write on a
//! sequence key until `putNew` releases it; recovery's reads go through with
//! `restart`. Requests and stored bytes are real; the server around them
//! (validation, the expected Viewpoint, the reply) is thin glue.
//!
//! `BASINSYNC_MBT_TRACES` (default 40) deepens a run; `QUINT_SEED` reproduces one.
use super::*;
use crate::fake_s3::{Fake, Held, Kind};
use anyhow::Context;
use quint_connect::{Driver, Result, State as SpecState, Step, switch};
use serde::Deserialize;
use std::time::Duration;
use tokio::{sync::mpsc, task::JoinHandle};

const SERVERS: [&str; 2] = ["s1", "s2"];
const VIEWPOINTS: std::ops::RangeInclusive<i64> = 1..=3;
const PREFIX: &str = "mbt/epilogue/";

fn key(vp: i64) -> String {
    format!("{PREFIX}{vp}")
}

/// What a server's task finished with.
enum Outcome {
    /// The commit's PUT status.
    Written(u16),
    /// The recovered tail: the next Viewpoint.
    Recovered(i64),
}

struct Server {
    bucket: Bucket,
    gate: mpsc::UnboundedReceiver<Held>,
    task: Option<JoinHandle<anyhow::Result<Outcome>>>,
    held: Option<Held>,
    up: bool,
    expected: i64,
    phase: &'static str,
    vp: i64,
}

#[derive(Debug, PartialEq, Eq, Deserialize)]
struct Entry {
    kind: String,
    body: String,
}

#[derive(Debug, PartialEq, Eq, Deserialize)]
struct Write {
    phase: String,
    vp: i64,
}

#[derive(Debug, PartialEq, Eq, Deserialize)]
struct Reply {
    server: String,
    status: i64,
    viewpoint: i64,
}

/// The spec's observable variables, with each server's write phase.
#[derive(Debug, PartialEq, Eq, Deserialize)]
struct EpilogueState {
    bucket: BTreeMap<i64, Entry>,
    up: BTreeMap<String, bool>,
    expected: BTreeMap<String, i64>,
    reply: Reply,
    write: BTreeMap<String, Write>,
}

struct EpilogueDriver {
    runtime: tokio::runtime::Runtime,
    fake: Fake,
    servers: BTreeMap<String, Server>,
    reply: Reply,
}

/// Recovery's listing scan: the tail follows the newest stored position.
async fn recover(bucket: Bucket) -> anyhow::Result<Outcome> {
    for vp in VIEWPOINTS.rev() {
        if present(&bucket, &key(vp)).await? {
            return Ok(Outcome::Recovered(vp + 1));
        }
    }
    Ok(Outcome::Recovered(*VIEWPOINTS.start()))
}

async fn commit(bucket: Bucket, vp: i64, body: String) -> anyhow::Result<Outcome> {
    let mut bytes = vec![];
    crate::envbuf::append(&mut bytes, body.as_bytes(), 0)?;
    let response = put_feed(
        &bucket,
        &key(vp),
        &bytes,
        crate::epilogue::conditional_headers(),
    )
    .await?;
    Ok(Outcome::Written(response.status_code()))
}

impl EpilogueDriver {
    fn new() -> Self {
        let runtime = tokio::runtime::Builder::new_multi_thread()
            .worker_threads(2)
            .enable_all()
            .build()
            .unwrap();
        let (fake, gates) = Fake::start(&runtime, &[PREFIX], &SERVERS);
        let servers = gates
            .into_iter()
            .map(|(s, (name, gate))| {
                let server = Server {
                    bucket: fake.bucket(&name),
                    gate,
                    task: None,
                    held: None,
                    up: true,
                    expected: 1,
                    phase: "idle",
                    vp: -1,
                };
                (s, server)
            })
            .collect();
        Self {
            runtime,
            fake,
            servers,
            reply: Reply {
                server: String::new(),
                status: 0,
                viewpoint: 0,
            },
        }
    }

    fn init(&mut self) -> Result {
        for s in SERVERS {
            self.stop(s)?;
            let server = self.server(s)?;
            server.up = true;
            server.expected = 1;
        }
        *self.fake.store() = Default::default();
        self.reply = Reply {
            server: String::new(),
            status: 0,
            viewpoint: 0,
        };
        Ok(())
    }

    fn server(&mut self, s: &str) -> Result<&mut Server> {
        self.servers.get_mut(s).context("unknown server")
    }

    /// End the server's task, dropping a request it is waiting on.
    fn stop(&mut self, s: &str) -> Result {
        let server = self.servers.get_mut(s).context("unknown server")?;
        if let Some(task) = server.task.take() {
            task.abort();
            let _ = self.runtime.block_on(task);
        }
        server.held = None;
        while server.gate.try_recv().is_ok() {}
        server.phase = "idle";
        server.vp = -1;
        Ok(())
    }

    /// Run the server until it waits on a write the spec must release, or its
    /// task ends. Recovery's reads go through.
    fn advance(&mut self, s: &str) -> Result {
        loop {
            let server = self.servers.get_mut(s).context("unknown server")?;
            let task = server.task.as_mut().context("no task to advance")?;
            let gate = &mut server.gate;
            let event = self.runtime.block_on(async {
                tokio::time::timeout(Duration::from_secs(10), async {
                    tokio::select! {
                        held = gate.recv() => Ok(held),
                        outcome = task => Err(outcome),
                    }
                })
                .await
            })?;
            match event {
                Ok(held) => {
                    let held = held.context("gate closed")?;
                    match held.kind {
                        Kind::PutNew => {
                            server.phase = "new";
                            server.vp =
                                held.key.strip_prefix(PREFIX).context("held key")?.parse()?;
                            server.held = Some(held);
                            return Ok(());
                        }
                        Kind::Head | Kind::Get => {
                            held.serve();
                        }
                        kind => anyhow::bail!("{s} sent {kind:?} {}", held.key),
                    }
                }
                Err(outcome) => {
                    server.task = None;
                    server.phase = "idle";
                    server.vp = -1;
                    match outcome?? {
                        Outcome::Written(status) if (200..300).contains(&status) => {
                            let vp = server.expected;
                            server.expected = vp + 1;
                            self.reply = Reply {
                                server: s.into(),
                                status: 201,
                                viewpoint: vp,
                            };
                        }
                        // Another writer won: stop.
                        Outcome::Written(412) => {
                            server.up = false;
                            server.expected = 0;
                            self.reply = Reply {
                                server: s.into(),
                                status: 503,
                                viewpoint: 0,
                            };
                        }
                        Outcome::Written(status) => anyhow::bail!("{s}: PUT returned {status}"),
                        Outcome::Recovered(tail) => {
                            server.up = true;
                            server.expected = tail;
                        }
                    }
                    return Ok(());
                }
            }
        }
    }

    fn put_new(&mut self, s: &str) -> Result {
        let server = self.server(s)?;
        ensure!(server.phase == "new", "{s} is in phase {}", server.phase);
        let held = server.held.take().context("no held request")?;
        ensure!(held.serve(), "request dropped");
        self.advance(s)
    }

    fn submit(&mut self, s: &str, vp: i64, body: String, valid: bool) -> Result {
        let server = self.server(s)?;
        let reply = if !valid {
            Some((422, 0))
        } else if vp != server.expected {
            Some((409, server.expected))
        } else {
            None
        };
        if let Some((status, viewpoint)) = reply {
            self.reply = Reply {
                server: s.into(),
                status,
                viewpoint,
            };
            return Ok(());
        }
        let bucket = server.bucket.clone();
        let task = self.runtime.spawn(commit(bucket, vp, body));
        self.server(s)?.task = Some(task);
        self.advance(s)
    }

    fn crash(&mut self, s: &str) -> Result {
        self.stop(s)?;
        let server = self.server(s)?;
        server.up = false;
        server.expected = 0;
        Ok(())
    }

    fn restart(&mut self, s: &str) -> Result {
        self.stop(s)?;
        let bucket = self.server(s)?.bucket.clone();
        let task = self.runtime.spawn(recover(bucket));
        self.server(s)?.task = Some(task);
        self.advance(s)
    }

    fn compact(&mut self, vp: i64) {
        self.fake.store().place(key(vp), TOMBSTONE.to_vec());
    }
}

impl Driver for EpilogueDriver {
    type State = EpilogueState;

    fn step(&mut self, step: &Step) -> Result {
        switch!(step {
            init => self.init()?,
            submit(s: String, vp: i64, body: String, valid: bool) => self.submit(&s, vp, body, valid)?,
            putNew(s: String) => self.put_new(&s)?,
            crash(s: String) => self.crash(&s)?,
            restart(s: String) => self.restart(&s)?,
            compact(vp: i64) => self.compact(vp),
        })
    }
}

impl SpecState<EpilogueDriver> for EpilogueState {
    fn from_driver(driver: &EpilogueDriver) -> Result<Self> {
        let mut bucket = BTreeMap::new();
        let guard = driver.fake.store();
        for vp in VIEWPOINTS {
            let (kind, body) = match guard.objects.get(&key(vp)) {
                None => ("absent", String::new()),
                Some(object) if object.bytes == TOMBSTONE => ("tombstone", String::new()),
                Some(object) => {
                    let body = crate::envbuf::message(&object.bytes)?;
                    ensure!(
                        crate::envbuf::all(&object.bytes)?.len() == 1,
                        "entry at {vp} has more than its message"
                    );
                    ("data", String::from_utf8(body.to_vec())?)
                }
            };
            bucket.insert(
                vp,
                Entry {
                    kind: kind.into(),
                    body,
                },
            );
        }
        let servers = &driver.servers;
        Ok(Self {
            bucket,
            up: servers
                .iter()
                .map(|(s, server)| (s.clone(), server.up))
                .collect(),
            expected: servers
                .iter()
                .map(|(s, server)| (s.clone(), server.expected))
                .collect(),
            reply: Reply {
                server: driver.reply.server.clone(),
                status: driver.reply.status,
                viewpoint: driver.reply.viewpoint,
            },
            write: servers
                .iter()
                .map(|(s, server)| {
                    let write = Write {
                        phase: server.phase.into(),
                        vp: server.vp,
                    };
                    (s.clone(), write)
                })
                .collect(),
        })
    }
}

#[test]
fn epilogue_traces() {
    // The runner directly rather than #[quint_run], whose seed is fixed at compile time.
    let env = |name: &str| std::env::var(name).ok();
    let config = quint_connect::runner::Config {
        test_name: "epilogue_traces".into(),
        gen_config: quint_connect::runner::RunConfig {
            spec: concat!(env!("CARGO_MANIFEST_DIR"), "/specs/epilogue.qnt").into(),
            main: Some("epilogue".into()),
            init: None,
            step: None,
            max_samples: Some(
                env("BASINSYNC_MBT_TRACES")
                    .map_or(Ok(40), |n| n.parse())
                    .unwrap(),
            ),
            max_steps: Some(40),
            seed: env("QUINT_SEED").unwrap_or_else(quint_connect::runner::gen_random_seed),
        },
    };
    if let Err(error) = quint_connect::runner::run_test(EpilogueDriver::new(), config) {
        panic!("{error:#}");
    }
}
