//! Model-based tests: replay traces of `specs/timeline_server.qnt` against this
//! server's commit pipeline and compare state after every step.
//!
//! Each simulated server runs the real `Worker`, with cleanup, promotion and
//! BulkOrders off, in a runtime of its own, so that a crash drops every task.
//! Commits enter its queue as the HTTP handler queues them. The servers share
//! an in-process S3 that holds each PUT on a Timeline key until `publish` or
//! `publishFail`, and the preparer waits, holding a batch slot, until `prepare`
//! or `probeFail` lets it close a batch. Progress reports from the pipeline
//! tell when a server can go no further.
//! Replies wait, as if in the network, until `ack` delivers them, and a crash
//! loses them.
//!
//! The backup worker runs a pass only at `backup`. The spec folds a backup's
//! reservation event into its `commitkernel` event, so the driver publishes
//! reservations as they come and leaves them out of the Timeline it compares,
//! numbering Milestones as the spec does. The S3 holds the anchor that follows
//! a published `commitkernel` until `ack`, and serves the roots a pass or a
//! restart repairs. Once a server's publication stops, the S3 fails its
//! requests, so a stopping server leaves its anchor to repair, as in the spec.
//!
//! `BASINSYNC_MBT_TRACES` (default 20) deepens a run; `QUINT_SEED` reproduces one.
use super::*;
use crate::fake_s3::{Fake, Held, Kind, Store};
use anyhow::ensure;
use progress::Phase;
use quint_connect::{Driver, Result, State as SpecState, Step, switch};
use serde::Deserialize;
use std::{
    collections::{BTreeMap, BTreeSet},
    time::Instant,
};

const SERVERS: [&str; 2] = ["s1", "s2"];

/// What starts each bucket's backup passes.
static PASSES: std::sync::LazyLock<std::sync::Mutex<BTreeMap<String, Arc<tokio::sync::Notify>>>> =
    std::sync::LazyLock::new(Default::default);
/// Count the passes of backup workers that start from now on, and drive those in `PASSES`.
fn watch_backups() {
    basinsync::backup::hold(basinsync::backup::Hold {
        passes: |bucket| PASSES.lock().unwrap().get(bucket).cloned(),
        waiting: |bucket| progress::update(bucket, |p| p.backup_waits += 1),
    });
}
/// How often this server's backup worker has waited for a pass, if watched since it started.
pub(crate) fn backup_waits(server: &str) -> usize {
    watch_backups();
    progress::read(server).backup_waits
}
const REQUESTS: [(&str, &str, u8); 4] = [
    ("r1", "f1", 1),
    ("r2", "f1", 2),
    ("r3", "f2", 1),
    ("r4", "f1", 1),
];

/// A live server process.
struct Process {
    runtime: tokio::runtime::Runtime,
    queue: mpsc::Sender<Message>,
    worker: tokio::task::JoinHandle<Result<()>>,
    _shutdown: watch::Sender<bool>,
}

struct Server {
    name: String,
    bucket: Bucket,
    gate: mpsc::UnboundedReceiver<Held>,
    /// PUTs: a Timeline event's, and an anchor's.
    held: Vec<Held>,
    process: Option<Process>,
    /// Requests sent and not yet answered.
    open: BTreeMap<String, oneshot::Receiver<ApiReply<Position>>>,
    /// Messages the driver queued: commits and status probes.
    messages: usize,
    /// Backup passes the driver started.
    passes: usize,
    /// Batches whose replies `ack` delivered.
    acked: usize,
}

/// Which requests on Timeline keys go through while a server settles; others
/// are held.
#[derive(Clone)]
enum Release {
    None,
    /// Reads: a write's probe and catch-up.
    Reads,
    /// Fail the next read, a write's probe.
    FailProbe,
    /// The rest of the write on this key, failing if `fail` says whether it
    /// lands.
    Writing {
        key: String,
        fail: Option<bool>,
    },
    /// Reads, and the roots a backup pass or restart repairs.
    Pass,
    /// The anchor `ack` publishes.
    Anchor,
}

#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Deserialize)]
struct Commit {
    req: String,
    flow: String,
    viewpoint: i64,
}

#[derive(Debug, PartialEq, Eq, Deserialize)]
struct Event {
    kind: String,
    writer: String,
    commits: BTreeSet<Commit>,
    parent: BTreeSet<Commit>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Deserialize)]
struct Answer {
    status: i64,
    milestone: i64,
}

const NO_REPLY: Answer = Answer {
    status: 0,
    milestone: 0,
};

#[derive(Deserialize)]
struct SpecBatch {
    accepted: BTreeSet<String>,
    rejected: BTreeSet<String>,
    backup: i64,
}

#[derive(Deserialize)]
struct SpecVars {
    timeline: BTreeMap<i64, Event>,
    up: BTreeMap<String, bool>,
    replies: BTreeMap<String, Answer>,
    anchors: BTreeMap<i64, serde_json::Value>,
    pipeline: BTreeMap<String, Vec<SpecBatch>>,
}

/// A backup batch, among the requests of the others.
const BACKUP: &str = "backup";

/// The spec's observable variables, but `applied`, which the server reports
/// only in replies, and the Milestones anchors cover, whose images the
/// anchors' recovery checks. Also the requests of each batch prepared and not
/// answered, or `BACKUP`.
#[derive(Debug, PartialEq, Eq, Deserialize)]
#[serde(from = "SpecVars")]
struct TimelineState {
    timeline: BTreeMap<i64, Event>,
    up: BTreeMap<String, bool>,
    replies: BTreeMap<String, Answer>,
    anchors: BTreeSet<i64>,
    batches: BTreeMap<String, Vec<BTreeSet<String>>>,
}

impl From<SpecVars> for TimelineState {
    fn from(vars: SpecVars) -> Self {
        let batches = vars
            .pipeline
            .into_iter()
            .map(|(s, pipeline)| {
                let batches = pipeline
                    .into_iter()
                    .map(|b| {
                        if b.backup >= 0 {
                            BTreeSet::from([BACKUP.to_owned()])
                        } else {
                            b.accepted.union(&b.rejected).cloned().collect()
                        }
                    })
                    .collect();
                (s, batches)
            })
            .collect();
        Self {
            timeline: vars.timeline,
            up: vars.up,
            replies: vars.replies,
            anchors: vars.anchors.into_keys().collect(),
            batches,
        }
    }
}

struct PipelineDriver {
    /// Serves the fake S3.
    _runtime: tokio::runtime::Runtime,
    fake: Fake,
    servers: BTreeMap<String, Server>,
    replies: BTreeMap<String, Answer>,
    admission: Arc<Semaphore>,
    /// The remaining steps of an initial run, whose traces carry no arguments.
    script: std::collections::VecDeque<(&'static str, &'static str, &'static str)>,
}

/// `start_racing`, after its `init`: action, server, request.
const RACING: &[(&str, &str, &str)] = &[
    ("submit", "s1", "r1"),
    ("prepare", "s1", ""),
    ("submit", "s2", "r3"),
    ("prepare", "s2", ""),
];

/// `start_backedUp`, after its `init`.
const BACKED_UP: &[(&str, &str, &str)] = &[
    ("submit", "s1", "r1"),
    ("prepare", "s1", ""),
    ("publish", "s1", ""),
    ("ack", "s1", ""),
    ("backup", "s1", ""),
];

fn answer(reply: ApiReply<Position>) -> Result<Answer> {
    Ok(match reply {
        Ok(response) => Answer {
            status: 201,
            milestone: u64::try_from(&response.timelines.basin.milestone)?.try_into()?,
        },
        Err(ApiFailure {
            failure: Failure::Mismatch(_),
            ..
        }) => Answer {
            status: 409,
            milestone: 0,
        },
        Err(ApiFailure {
            failure:
                Failure::Covers(_) | Failure::Beyond(_) | Failure::TooHigh(_) | Failure::Weak(_),
            ..
        }) => anyhow::bail!("the model covers nothing"),
        Err(ApiFailure {
            failure: Failure::Error(status, _),
            ..
        }) => Answer {
            status: status.as_u16().into(),
            milestone: 0,
        },
    })
}

fn is_read(held: &Held) -> bool {
    matches!(held.kind, Kind::Head | Kind::Get)
}

fn is_put(held: &Held) -> bool {
    matches!(held.kind, Kind::PutNew | Kind::PutMatch)
}

fn on_timeline(held: &Held) -> bool {
    held.key.starts_with(TIMELINE)
}

const TIMELINE: &str = "kernelspace/basin/timeline/";
const EPILOGUE: &str = "kernelspace/basin/epilogue/";

/// What a Timeline event is to the spec.
#[derive(Clone, Copy, PartialEq, Eq)]
enum Class {
    Event,
    /// A backup's `commitkernel`.
    Backup,
    /// A backup's reservation, which the spec folds into its `commitkernel`.
    Reservation,
}

/// Classify an event's bytes, and return its Flow commits and parent digest.
fn classify(bytes: &[u8]) -> Result<(Class, BTreeSet<Commit>, Option<String>)> {
    let event::Entry::Wal {
        commands,
        edit,
        kernels,
        ..
    } = event::decode_entry(bytes)?
    else {
        anyhow::bail!("legacy event");
    };
    let mut commits = BTreeSet::new();
    for (_, command) in commands {
        let event::Command::Commit(command) = command else {
            anyhow::bail!("no deltas are sent here");
        };
        for (flow, marker) in command.markers {
            commits.insert(Commit {
                req: String::from_utf8(marker.blob)?,
                flow,
                viewpoint: marker.viewpoint.parse()?,
            });
        }
    }
    let class = if !commits.is_empty() {
        Class::Event
    } else if !kernels.is_empty() {
        Class::Backup
    } else {
        Class::Reservation
    };
    Ok((class, commits, edit.physical.parent.clone()))
}

/// A held reservation, which the driver publishes as it comes.
fn is_reservation(held: &Held) -> bool {
    is_put(held)
        && on_timeline(held)
        && !held.body.is_empty()
        && classify(&held.body).is_ok_and(|(class, ..)| class == Class::Reservation)
}

struct Stored {
    class: Class,
    writer: String,
    commits: BTreeSet<Commit>,
    parent: Option<String>,
}

/// The stored Timeline, by the server's Milestones.
struct Layout {
    events: BTreeMap<u64, Stored>,
    digests: BTreeMap<String, u64>,
}

impl Layout {
    fn read(store: &Store) -> Result<Self> {
        let mut layout = Self {
            events: BTreeMap::new(),
            digests: BTreeMap::new(),
        };
        let prefix = TIMELINE;
        for (key, object) in store.objects.range(prefix.to_owned()..) {
            if !key.starts_with(prefix) {
                break;
            }
            let milestone = u64::try_from(&timeline::from_key(key)?)?;
            let (class, commits, parent) = classify(&object.bytes)?;
            layout
                .digests
                .insert(event::entry_digest(&object.bytes)?, milestone);
            let stored = Stored {
                class,
                writer: object.writer.clone(),
                commits,
                parent,
            };
            layout.events.insert(milestone, stored);
        }
        Ok(layout)
    }

    /// The spec's Milestone for the server's `m`: events through `m` that the
    /// spec sees.
    fn spec(&self, m: u64) -> i64 {
        self.events
            .range(..=m)
            .filter(|(_, e)| e.class != Class::Reservation)
            .count() as i64
    }

    /// The commits of the event a digest names, looking through reservations.
    fn parent<'a>(&'a self, mut digest: Option<&'a String>) -> Result<BTreeSet<Commit>> {
        while let Some(d) = digest {
            let m = self.digests.get(d).context("unknown parent digest")?;
            let stored = &self.events[m];
            if stored.class != Class::Reservation {
                return Ok(stored.commits.clone());
            }
            digest = stored.parent.as_ref();
        }
        Ok(BTreeSet::new())
    }
}

impl PipelineDriver {
    fn new() -> Self {
        // A failed probe stops the server at once. The S3 client never
        // retries, as in `main`.
        basinsync::object_read::set_read_retry_limit(0);
        s3::set_retries(0);
        watch_backups();
        let runtime = tokio::runtime::Builder::new_multi_thread()
            .worker_threads(2)
            .enable_all()
            .build()
            .unwrap();
        let (fake, gates) = Fake::start(&runtime, &[TIMELINE, EPILOGUE], &SERVERS);
        let servers = gates
            .into_iter()
            .map(|(s, (name, gate))| {
                let server = Server {
                    bucket: fake.bucket(&name),
                    name,
                    gate,
                    held: vec![],
                    process: None,
                    open: BTreeMap::new(),
                    messages: 0,
                    passes: 0,
                    acked: 0,
                };
                (s, server)
            })
            .collect();
        Self {
            _runtime: runtime,
            fake,
            servers,
            replies: BTreeMap::new(),
            admission: Arc::new(Semaphore::new(Semaphore::MAX_PERMITS)),
            script: Default::default(),
        }
    }

    fn server(&mut self, s: &str) -> Result<&mut Server> {
        self.servers.get_mut(s).context("unknown server")
    }

    fn init(&mut self) -> Result {
        for s in SERVERS {
            self.crash(s)?;
        }
        *self.fake.store() = Default::default();
        self.replies = REQUESTS
            .iter()
            .map(|(r, ..)| (r.to_string(), NO_REPLY))
            .collect();
        for s in SERVERS {
            self.restart(s)?;
        }
        Ok(())
    }

    /// End the process: every task, and every request it holds.
    fn kill(server: &mut Server) {
        if let Some(process) = server.process.take() {
            // Join its threads, so that no report of the old process lands later.
            process.runtime.shutdown_timeout(Duration::from_secs(1));
        }
        server.held.clear();
        while server.gate.try_recv().is_ok() {}
        server.messages = 0;
        server.passes = 0;
        server.acked = 0;
        progress::reset(&server.name);
    }

    fn crash(&mut self, s: &str) -> Result {
        let server = self.servers.get_mut(s).context("unknown server")?;
        Self::kill(server);
        for (r, _) in std::mem::take(&mut server.open) {
            self.replies.insert(
                r,
                Answer {
                    status: -1,
                    milestone: 0,
                },
            );
        }
        Ok(())
    }

    fn restart(&mut self, s: &str) -> Result {
        let server = self.servers.get_mut(s).context("unknown server")?;
        ensure!(server.process.is_none(), "{s} is running");
        progress::reset(&server.name);
        progress::gate(&server.name);
        // A new process's worker, so that no pass started for the old one carries over.
        PASSES
            .lock()
            .unwrap()
            .insert(server.name.clone(), Default::default());
        let runtime = tokio::runtime::Builder::new_multi_thread()
            .worker_threads(2)
            .enable_all()
            .build()?;
        let bucket = Site::new(&server.bucket);
        let config = basinsync::recovery::Config {
            mode: basinsync::recovery::Mode::Sequential,
            ..Default::default()
        };
        let recovery = runtime.spawn(async move { timeline::recover_with(&bucket, config).await });
        // Recovery is one step: every read goes through.
        let deadline = Instant::now() + Duration::from_secs(10);
        while !recovery.is_finished() {
            while let Ok(held) = server.gate.try_recv() {
                ensure!(is_read(&held), "{s} wrote {} while recovering", held.key);
                held.serve();
            }
            ensure!(Instant::now() < deadline, "{s} did not recover");
            std::thread::sleep(Duration::from_millis(1));
        }
        let state = runtime.block_on(recovery)??;
        let (published, _) = watch::channel(state.prefix());
        let (shutdown, shutdown_rx) = watch::channel(false);
        let (queue, receiver) = mpsc::channel(32);
        let worker = Worker {
            maintenance: queue.clone(),
            gate: Gate::default(),
            snapshots: watch::Sender::new(None),
            lost: watch::Sender::new(None),
            updates: broadcast::Sender::new(1),
            bucket: Site::new(&server.bucket),
            state,
            settings: Settings {
                cleanup: CleanupConfig {
                    interval: Duration::ZERO,
                    tasks: 16,
                    edges: 256,
                    nodes: 32,
                    concurrency: 4,
                    // Promotion off: a zero batch fails each cycle before any I/O.
                    marking: 0,
                    recheck: Duration::from_secs(3600),
                },
                batch_max: 2,
                batch_wait: Duration::ZERO,
                // Any interval runs the worker; passes start only at `backup`.
                backup_interval: Duration::from_secs(1),
                backup_on_shutdown: false,
                backup_bytes: 0u8.into(),
                backup_gets: 0u8.into(),
                archive: basinsync::analogue::Config {
                    target_bytes: 1 << 20,
                    max_age: Duration::ZERO,
                },
                // Every status request probes, so `backup` catches up first.
                status_probe_max_age: Duration::ZERO,
            },
        };
        let worker = runtime.spawn(worker.run(receiver, published, shutdown_rx));
        server.process = Some(Process {
            runtime,
            queue,
            worker,
            _shutdown: shutdown,
        });
        // The backup worker repairs missing roots as it starts.
        self.settle(s, Release::Pass)
    }

    /// Wait until the server can go no further without the test: its preparer
    /// waits for a message it has not had, for a batch slot, or on a held read,
    /// its publisher waits for a publication or on a held PUT, and its backup
    /// worker waits for a pass or on a held PUT. A server whose worker ends has
    /// stopped; once publication stops, every request fails.
    fn settle(&mut self, s: &str, release: Release) -> Result {
        let server = self.servers.get_mut(s).context("unknown server")?;
        let deadline = Instant::now() + Duration::from_secs(10);
        loop {
            let p = progress::read(&server.name);
            let halted = p.halted.as_ref().is_some_and(|halted| *halted.borrow());
            if halted {
                for held in server.held.drain(..) {
                    held.fail(false);
                }
            }
            while let Ok(held) = server.gate.try_recv() {
                let basin = held.key.starts_with(EPILOGUE);
                if halted {
                    held.fail(false);
                    continue;
                }
                if (basin && is_read(&held)) || is_reservation(&held) {
                    held.serve();
                    continue;
                }
                match &release {
                    Release::Reads | Release::Pass if is_read(&held) => {
                        held.serve();
                    }
                    Release::FailProbe if is_read(&held) => {
                        held.fail(false);
                    }
                    Release::Pass | Release::Anchor if basin => {
                        held.serve();
                    }
                    Release::Writing { key, fail } if held.key == *key => match (held.kind, fail) {
                        (Kind::Head, _) | (Kind::PutMatch, None) => {
                            held.serve();
                        }
                        (Kind::PutMatch, Some(written)) => {
                            held.fail(*written);
                        }
                        _ => server.held.push(held),
                    },
                    _ => server.held.push(held),
                }
            }
            let process = server
                .process
                .as_ref()
                .context("settling a stopped server")?;
            if process.worker.is_finished() {
                return self.stopped(s);
            }
            ensure!(!server.held.iter().any(is_read), "{s} holds a read");
            let put = server.held.iter().any(on_timeline);
            let preparer = match p.preparer {
                Phase::Waiting => p.taken == server.messages + p.kernel,
                Phase::Slot | Phase::Gate => true,
                Phase::Working => false,
            };
            let publisher = match p.publisher {
                Phase::Waiting => p.received == p.sent,
                Phase::Working => put,
                Phase::Slot | Phase::Gate => false,
            };
            let anchor = server.held.iter().any(|held| !on_timeline(held));
            let backup = p.backup_waits == server.passes + 1 || anchor || p.kernel > p.answered;
            // A halted server settles only once its worker ends.
            if preparer && publisher && backup && !halted {
                return Ok(());
            }
            ensure!(
                Instant::now() < deadline,
                "{s} did not settle: {p:?}, {} passes, holding {:?}",
                server.passes,
                server
                    .held
                    .iter()
                    .map(|h| (h.kind, &h.key))
                    .collect::<Vec<_>>()
            );
            std::thread::sleep(Duration::from_millis(1));
        }
    }

    /// The worker ended: replies already sent stand, the rest are 503.
    fn stopped(&mut self, s: &str) -> Result {
        let server = self.servers.get_mut(s).context("unknown server")?;
        let process = server.process.as_mut().context("no process")?;
        let ended = process.runtime.block_on(&mut process.worker)?;
        ensure!(ended.is_err(), "{s}'s worker ended without an error");
        for (r, mut reply) in std::mem::take(&mut server.open) {
            let reply = match reply.try_recv() {
                Ok(reply) => answer(reply)?,
                Err(_) => Answer {
                    status: 503,
                    milestone: 0,
                },
            };
            self.replies.insert(r, reply);
        }
        Self::kill(server);
        Ok(())
    }

    /// Queue a message as the HTTP handler would.
    fn send(&mut self, s: &str, message: Message) -> Result {
        let server = self.server(s)?;
        let process = server
            .process
            .as_ref()
            .context("sending to a stopped server")?;
        process
            .queue
            .try_send(message)
            .map_err(|_| anyhow::anyhow!("{s}'s queue is full"))?;
        server.messages += 1;
        Ok(())
    }

    fn submit(&mut self, s: &str, r: &str) -> Result {
        let (_, flow, viewpoint) = *REQUESTS
            .iter()
            .find(|(name, ..)| *name == r)
            .context("unknown request")?;
        let blob = r.as_bytes().to_vec();
        let (reply, answer) = oneshot::channel();
        let message = Message::Commit(QueuedCommit {
            key: None,
            trace: obs::Submission::new("commit"),
            request: crate::Commit {
                stated: Default::default(),
                proofs: Default::default(),
                covers: Default::default(),
                flow: flow.into(),
                marker: Marker {
                    leases: None,
                    covers: "0".into(),
                    context: Default::default(),
                    edges: Default::default(),
                    verified: Default::default(),
                    viewpoint: viewpoint.to_string(),
                    sha384: format!("{:x}", Sha384::digest(&blob)),
                    blob,
                },
                viewpoint: Viewpoint::parse(&viewpoint.to_string())?,
            },
            admission: self.admission.clone().try_acquire_owned()?,
            reply,
        });
        self.send(s, message)?;
        self.server(s)?.open.insert(r.into(), answer);
        self.replies.insert(r.into(), NO_REPLY);
        self.settle(s, Release::None)
    }

    /// The server's one held Timeline PUT.
    fn take_put(&mut self, s: &str) -> Result<Held> {
        let server = self.server(s)?;
        let puts: Vec<_> = (0..server.held.len())
            .filter(|&i| on_timeline(&server.held[i]))
            .collect();
        ensure!(puts.len() == 1, "{s} holds {} Timeline PUTs", puts.len());
        Ok(server.held.remove(puts[0]))
    }

    /// Let the preparer close a batch: from a drained pipeline, it probes first.
    fn prepare(&mut self, s: &str) -> Result {
        progress::open(&self.server(s)?.name);
        self.settle(s, Release::Reads)
    }

    fn publish(&mut self, s: &str) -> Result {
        let put = self.take_put(s)?;
        let key = put.key.clone();
        put.serve();
        self.settle(s, Release::Writing { key, fail: None })
    }

    /// The PUT that would store the event fails.
    fn publish_fail(&mut self, s: &str, written: bool) -> Result {
        let put = self.take_put(s)?;
        let key = put.key.clone();
        put.fail(written);
        let fail = Some(written);
        self.settle(s, Release::Writing { key, fail })
    }

    fn probe_fail(&mut self, s: &str) -> Result {
        progress::open(&self.server(s)?.name);
        self.settle(s, Release::FailProbe)
    }

    /// Run a backup pass, once a status request has caught the server up.
    fn backup(&mut self, s: &str) -> Result {
        let (reply, _) = oneshot::channel();
        let status = Message::Status {
            key: None,
            span: tracing::Span::none(),
            flow: "f0".into(),
            viewpoint: None,
            reply,
        };
        self.send(s, status)?;
        self.settle(s, Release::Reads)?;
        let server = self.server(s)?;
        let passes = PASSES.lock().unwrap().get(&server.name).cloned();
        server.passes += 1;
        passes.context("no backup worker")?.notify_one();
        self.settle(s, Release::Pass)
    }

    /// Answer the oldest batch: deliver its replies, or publish its anchor.
    fn ack(&mut self, s: &str) -> Result {
        let server = self.servers.get_mut(s).context("unknown server")?;
        let batches = progress::read(&server.name).batches;
        let batch = batches.get(server.acked).context("no batch to answer")?;
        server.acked += 1;
        let Some(batch) = batch else {
            let anchor = (0..server.held.len())
                .find(|&i| !on_timeline(&server.held[i]))
                .context("no anchor to publish")?;
            server.held.remove(anchor).serve();
            return self.settle(s, Release::Anchor);
        };
        for blob in batch {
            let r = String::from_utf8(blob.clone())?;
            let mut reply = server.open.remove(&r).context("answered twice")?;
            let reply = reply
                .try_recv()
                .map_err(|_| anyhow::anyhow!("{r} has no reply yet"))?;
            self.replies.insert(r, answer(reply)?);
        }
        Ok(())
    }
}

impl Driver for PipelineDriver {
    type State = TimelineState;

    fn step(&mut self, step: &Step) -> Result {
        if let Some((action, s, r)) = self.script.pop_front() {
            ensure!(
                step.action_taken == action,
                "{} is not {action}",
                step.action_taken
            );
            return match action {
                "submit" => self.submit(s, r),
                "prepare" => self.prepare(s),
                "publish" => self.publish(s),
                "ack" => self.ack(s),
                "backup" => self.backup(s),
                _ => anyhow::bail!("unscripted {action}"),
            };
        }
        switch!(step {
            init => self.init()?,
            start_racing => {
                self.init()?;
                self.script = RACING.iter().copied().collect();
            },
            start_backedUp => {
                self.init()?;
                self.script = BACKED_UP.iter().copied().collect();
            },
            submit(s: String, r: String) => self.submit(&s, &r)?,
            prepare(s: String) => self.prepare(&s)?,
            publish(s: String) => self.publish(&s)?,
            publishFail(s: String, written: bool) => self.publish_fail(&s, written)?,
            probeFail(s: String) => self.probe_fail(&s)?,
            ack(s: String) => self.ack(&s)?,
            // The server catches up when it next probes, before preparing or
            // backing up.
            catchUp(s: String) => {
                let _ = s;
            },
            crash(s: String) => self.crash(&s)?,
            restart(s: String) => self.restart(&s)?,
            backup(s: String) => self.backup(&s)?,
        })
    }
}

impl SpecState<PipelineDriver> for TimelineState {
    fn from_driver(driver: &PipelineDriver) -> Result<Self> {
        let names: BTreeMap<_, _> = driver
            .servers
            .iter()
            .map(|(s, server)| (server.name.clone(), s.clone()))
            .collect();
        let store = driver.fake.store();
        let layout = Layout::read(&store)?;
        let mut timeline = BTreeMap::new();
        for (&m, stored) in &layout.events {
            let kind = match stored.class {
                Class::Event => "event",
                Class::Backup => "backup",
                Class::Reservation => continue,
            };
            let event = Event {
                kind: kind.into(),
                writer: names.get(&stored.writer).context("unknown writer")?.clone(),
                commits: stored.commits.clone(),
                parent: layout.parent(stored.parent.as_ref())?,
            };
            timeline.insert(layout.spec(m), event);
        }
        let mut anchors = BTreeSet::new();
        let prefix = EPILOGUE;
        for (key, object) in store.objects.range(prefix.to_owned()..) {
            if !key.starts_with(prefix) {
                break;
            }
            let covered = object
                .meta
                .iter()
                .find(|(name, _)| name == "x-amz-meta-milestone");
            if let Some((_, covered)) = covered
                && !object.bytes.is_empty()
            {
                anchors.insert(layout.spec(covered.parse()?));
            }
        }
        let replies = driver
            .replies
            .iter()
            .map(|(r, &reply)| {
                let milestone = if reply.status == 201 {
                    layout.spec(reply.milestone.try_into()?)
                } else {
                    reply.milestone
                };
                Ok((r.clone(), Answer { milestone, ..reply }))
            })
            .collect::<Result<_>>()?;
        let mut up = BTreeMap::new();
        let mut batches = BTreeMap::new();
        for (s, server) in &driver.servers {
            up.insert(s.clone(), server.process.is_some());
            let mut closed = vec![];
            if server.process.is_some() {
                for batch in &progress::read(&server.name).batches[server.acked..] {
                    closed.push(match batch {
                        None => BTreeSet::from([BACKUP.to_owned()]),
                        Some(blobs) => blobs
                            .iter()
                            .map(|blob| String::from_utf8(blob.clone()))
                            .collect::<std::result::Result<_, _>>()?,
                    });
                }
            }
            batches.insert(s.clone(), closed);
        }
        Ok(Self {
            timeline,
            up,
            replies,
            anchors,
            batches,
        })
    }
}

fn traces(test_name: &str, init: Option<&str>, max_steps: usize) {
    // The runner directly rather than #[quint_run], whose seed is fixed at compile time.
    let env = |name: &str| std::env::var(name).ok();
    let config = quint_connect::runner::Config {
        test_name: test_name.into(),
        gen_config: quint_connect::runner::RunConfig {
            spec: concat!(env!("CARGO_MANIFEST_DIR"), "/specs/timeline_server.qnt").into(),
            main: Some("timeline_server".into()),
            init: init.map(Into::into),
            step: Some("serverStep".into()),
            max_samples: Some(
                env("BASINSYNC_MBT_TRACES")
                    .map_or(Ok(20), |n| n.parse())
                    .unwrap(),
            ),
            max_steps: Some(max_steps),
            seed: env("QUINT_SEED").unwrap_or_else(quint_connect::runner::gen_random_seed),
        },
    };
    if let Err(error) = quint_connect::runner::run_test(PipelineDriver::new(), config) {
        panic!("{error:#}");
    }
}

#[test]
fn timeline_traces() {
    traces("timeline_traces", None, 40);
}

/// From two servers racing for Milestone 1.
#[test]
fn racing_traces() {
    traces("racing_traces", Some("start_racing"), 20);
}

/// From a backup queued behind the event it covers.
#[test]
fn backup_traces() {
    traces("backup_traces", Some("start_backedUp"), 30);
}
