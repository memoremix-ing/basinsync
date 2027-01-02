//! Model-based tests: replay traces of `specs/kernel_server.qnt` against servers that share an
//! in-process S3, and compare state after every step.
//!
//! Each server publishes, backs up, compacts and recovers with the code that a running one
//! does it with, but one thing at a time. A gate at its S3 stops it between two requests,
//! where the spec has it wait or crash. Events are read only from the Timeline: a BulkOrder
//! that comes late may have events that are evicted, and whether recovery finds it in time is
//! left to chance.
use super::*;
use crate::{
    analogue::{Builder, End},
    archive::Upkeep,
    backup::{self, Past, Urgency},
    batch,
    collections::Rows,
    envbuf,
    fake_s3::{self, Fake, Held, Kind},
    follower::{Identity, Lost, Site},
    mbt::replay,
    recovery, sequence,
};
use quint_connect::{Driver, State as SpecState, Step as Taken, switch};
use std::{
    collections::BTreeMap,
    sync::{Arc, Mutex},
};
use tokio::{runtime::Runtime, task::JoinHandle};

type Done = quint_connect::Result;
/// The last of them only uploads BulkOrders.
const SERVERS: [&str; 3] = ["s1", "s2", "storage"];
const STARTS: usize = 80;

fn at(viewpoint: usize) -> Viewpoint {
    Viewpoint::parse(&viewpoint.to_string()).unwrap()
}
fn small(number: &BigUint) -> Result<usize> {
    Ok(number.try_into()?)
}

/// Every event that was ever published, and the state that they lead to.
#[derive(Default)]
struct Log {
    state: timeline::State,
    events: Vec<Event>,
}
struct Event {
    /// The client's request that it carries, if it does.
    request: Option<i64>,
    bytes: Vec<u8>,
    before: End,
    /// The state after it, with the digest of all its rows.
    after: timeline::Prefix,
}
impl Log {
    fn add(&mut self, bytes: Vec<u8>, request: Option<i64>) -> Result<()> {
        let before = End {
            milestone: self.state.milestone.clone(),
            coordinate: self.state.coordinate.clone(),
            crc32c: self.state.crc32c,
        };
        let milestone = &self.state.milestone + 1u8;
        self.state.apply_entry(milestone, &bytes)?;
        self.events.push(Event {
            request,
            bytes,
            before,
            after: self.state.prefix(),
        });
        Ok(())
    }
    /// The requests published through a Milestone of the server's.
    fn requests(&self, through: usize) -> Vec<i64> {
        let events = self.events[..through].iter();
        events.filter_map(|event| event.request).collect()
    }
    /// The server's Milestone of the nth request published, or else one after all.
    fn milestone(&self, n: usize) -> usize {
        let events = self.events.iter().enumerate();
        let mut requests = events.filter(|(_, event)| event.request.is_some());
        let found = requests.nth(n - 1).map(|(i, _)| i + 1);
        found.unwrap_or(self.events.len() + n)
    }
    fn rows(&self) -> Option<Rows> {
        (self.state.milestone != BigUint::ZERO).then(|| self.state.rows())
    }
}

/// Which requests are to wait.
type Stop = Box<dyn Fn(&Held) -> bool + Send>;
#[derive(Default)]
struct Gate {
    stop: Option<Stop>,
    /// The last root of a backup that was asked for.
    root: String,
}
fn root(held: &Held) -> bool {
    held.kind == Kind::Get && held.key.starts_with(epilogue::BASIN_PREFIX)
}
/// The key of an object, or what a LIST is of.
fn names(held: &Held, prefix: &str) -> bool {
    held.key.trim_start_matches('?').starts_with(prefix)
}

struct Server {
    name: &'static str,
    /// Ways to reach the bucket that it has not used yet, one for each start.
    ways: Vec<(s3::Bucket, fake_s3::Gate)>,
    site: Site,
    starts: usize,
    gate: Arc<Mutex<Gate>>,
    held: mpsc::UnboundedReceiver<Held>,
    /// The backup that it began to load last.
    base: usize,
    life: Life,
}
enum Life {
    Down,
    Recovering(Recovery),
    Leading(Box<Leader>),
}
struct Recovery {
    task: JoinHandle<Result<timeline::State>>,
    /// What it waits for.
    held: Held,
    /// Whether it has loaded a backup, or has none to load.
    loaded: bool,
}
struct Leader {
    stager: timeline::Stager,
    prefix: timeline::Prefix,
    snapshots: watch::Sender<Option<timeline::Snapshot>>,
    pending: Option<Pending>,
    /// The backup that it has read or made last.
    sound: Option<Viewpoint>,
}
struct Pending {
    request: i64,
    snapshot: timeline::Snapshot,
    creating: Creating,
}
enum Creating {
    Prepared(Box<timeline::Prepared>),
    /// It is there, but the server doesn't know, and asks again.
    Unheard(JoinHandle<Result<(timeline::Prefix, Vec<u8>)>>),
}
/// How work of a server's ended.
enum Ended<T> {
    Done(T),
    /// It came to a step that it was not to take.
    Stopped,
    Lost(Lost),
}
impl<T> Ended<T> {
    fn done(self) -> Result<T> {
        match self {
            Self::Done(done) => Ok(done),
            Self::Stopped => anyhow::bail!("stopped"),
            Self::Lost(lost) => Err(lost.into()),
        }
    }
}

/// Which step of a round a request belongs to, of those that `serverRound` stops after.
fn of_request(held: &Held) -> usize {
    match held {
        held if names(held, analogue::PREFIX) => 1,
        held if names(held, timeline::PREFIX) => 2,
        held if names(held, epilogue::BASIN_PREFIX) => 3,
        _ => ALL,
    }
}
fn of_operation(operation: &Operation) -> usize {
    match operation {
        Operation::Compact(Step::Release { .. }) => 3,
        _ => ALL,
    }
}
const ALL: usize = 4;

impl Leader {
    fn new(state: timeline::State) -> Result<Self> {
        Ok(Self {
            snapshots: watch::Sender::new(state.snapshot()?),
            prefix: state.prefix(),
            sound: state.backup.clone(),
            stager: state.into_stager(),
            pending: None,
        })
    }
    async fn publish(
        &mut self,
        site: &Site,
        log: &mut Log,
        prepared: timeline::Prepared,
        request: Option<i64>,
    ) -> Result<()> {
        let snapshot = prepared.snapshot();
        let (prefix, bytes) = prepared.publish_with_bytes(site, &self.prefix).await?;
        log.add(bytes, request)?;
        self.goes_on(prefix, snapshot);
        Ok(())
    }
    fn goes_on(&mut self, prefix: timeline::Prefix, snapshot: timeline::Snapshot) {
        self.prefix = prefix;
        self.snapshots.send_replace(Some(snapshot));
    }
    /// Check that it does not take a step.
    fn refuses(&mut self, step: Step) -> Done {
        let what = format!("{step:?}");
        let prepared = self.stager.prepare_kernel(Operation::Compact(step));
        ensure!(prepared.is_err(), "the server takes {what}");
        Ok(())
    }
}

impl Server {
    fn new(runtime: &Runtime, name: &'static str, ways: Vec<(s3::Bucket, fake_s3::Gate)>) -> Self {
        let mut server = Self {
            name,
            site: Site::new(&ways[0].0),
            ways,
            starts: 0,
            gate: Default::default(),
            held: mpsc::unbounded_channel().1,
            base: 0,
            life: Life::Down,
        };
        let _entered = runtime.enter();
        server.connect();
        server
    }
    /// Reach the bucket in a new way, and drop what comes by the one before.
    fn connect(&mut self) {
        let (bucket, (_, mut requests)) = self.ways.pop().expect("too many starts");
        self.starts += 1;
        self.site = Site::new(&bucket);
        self.site.identity = Some(Identity {
            endpoint: format!("{}-{}", self.name, self.starts),
            health: Default::default(),
        });
        let (send, held) = mpsc::unbounded_channel();
        (self.gate, self.held) = (Default::default(), held);
        let gate = self.gate.clone();
        tokio::spawn(async move {
            loop {
                let held = tokio::select! {
                    () = send.closed() => return,
                    held = requests.recv() => held,
                };
                let Some(held) = held else { return };
                let mut gate = gate.lock().unwrap();
                if root(&held) {
                    gate.root = held.key.clone();
                }
                if gate.stop.as_ref().is_some_and(|stop| stop(&held)) {
                    let _ = send.send(held);
                } else {
                    held.serve();
                }
            }
        });
    }
    /// Have these requests wait from now on, but none that did.
    fn stop_at(&mut self, stop: impl Fn(&Held) -> bool + Send + 'static) {
        self.gate.lock().unwrap().stop = Some(Box::new(stop));
        while let Ok(held) = self.held.try_recv() {
            held.serve();
        }
    }
    fn stop_at_none(&mut self) {
        self.stop_at(|_| false);
    }
    fn crash(&mut self) {
        match std::mem::replace(&mut self.life, Life::Down) {
            Life::Recovering(recovery) => recovery.task.abort(),
            Life::Leading(leader) => {
                if let Some(Creating::Unheard(task)) = leader.pending.map(|p| p.creating) {
                    task.abort();
                }
            }
            Life::Down => {}
        }
        self.base = 0;
        // What it had asked for is never answered.
        self.held = mpsc::unbounded_channel().1;
    }
    fn leader(&mut self) -> Result<&mut Leader> {
        match &mut self.life {
            Life::Leading(leader) => Ok(leader),
            _ => anyhow::bail!("{} does not lead", self.name),
        }
    }

    // ------------------------------------------------------------- recovering
    /// Recover as far as the root of the latest backup, or as the images that it names.
    async fn recover(&mut self, far: bool) -> Done {
        self.crash();
        self.connect();
        self.stop_at(move |held| match far {
            true => names(held, HEAP) || names(held, timeline::PREFIX),
            false => root(held) || names(held, timeline::PREFIX),
        });
        let site = self.site.clone();
        let config = recovery::Config {
            mode: recovery::Mode::Parallel,
            ..Default::default()
        };
        let recover = async move { timeline::recover_with(&site, config).await };
        self.waits(tokio::spawn(recover)).await
    }
    /// Let it go on until it has recovered, or waits for a backup, or for the Timeline.
    async fn waits(&mut self, mut task: JoinHandle<Result<timeline::State>>) -> Done {
        let held = tokio::select! {
            Some(held) = self.held.recv() => held,
            state = &mut task => {
                self.life = Life::Leading(Leader::new(state??)?.into());
                self.stop_at_none();
                return Ok(());
            }
        };
        // Without a backup, it looks for the last event first.
        let scratch = held.kind == Kind::List;
        self.base = match scratch {
            true => 0,
            false => {
                let root = self.gate.lock().unwrap().root.clone();
                let viewpoint = Viewpoint::from_key(epilogue::BASIN_PREFIX, &root)?;
                viewpoint.decimal().parse()?
            }
        };
        self.life = Life::Recovering(Recovery {
            task,
            loaded: !scratch && names(&held, timeline::PREFIX),
            held,
        });
        Ok(())
    }
    /// Answer what it waits for, and have others wait from now on.
    async fn goes_on(&mut self, stop: impl Fn(&Held) -> bool + Send + 'static) -> Done {
        let Life::Recovering(recovery) = std::mem::replace(&mut self.life, Life::Down) else {
            anyhow::bail!("{} is not recovering", self.name);
        };
        self.stop_at(stop);
        ensure!(recovery.held.serve(), "{} asks no more", self.name);
        self.waits(recovery.task).await
    }
    async fn load(&mut self) -> Done {
        if let Life::Recovering(recovery) = &mut self.life
            && recovery.held.kind == Kind::List
        {
            recovery.loaded = true;
            return Ok(());
        }
        self.goes_on(|held| root(held) || names(held, timeline::PREFIX))
            .await
    }
    async fn replay(&mut self) -> Done {
        self.goes_on(root).await
    }

    // ---------------------------------------------------------------- leading
    /// Do some work of the leader's, and publish what it asks for, up to a step.
    async fn run<T, F: Future<Output = Result<T>>>(
        &mut self,
        log: &mut Log,
        steps: usize,
        work: impl FnOnce(Rounds) -> F,
    ) -> Result<Ended<T>> {
        let (queue, mut requests) = mpsc::channel(1);
        let snapshots = self.leader()?.snapshots.subscribe();
        let work = work(Rounds {
            bucket: Bucket::clone(&self.site),
            snapshots,
            queue,
            demand: watch::Sender::new(BigUint::ZERO),
            look: Duration::from_millis(1),
            recheck: Duration::ZERO,
        });
        tokio::pin!(work);
        let ended = loop {
            self.stop_at(move |held| of_request(held) > steps);
            tokio::select! {
                biased;
                Some(_) = self.held.recv() => return Ok(Ended::Stopped),
                Some(request) = requests.recv() => {
                    if of_operation(&request.operation) > steps {
                        return Ok(Ended::Stopped);
                    }
                    self.stop_at_none();
                    let site = self.site.clone();
                    let leader = self.leader()?;
                    let (prepared, viewpoint) = match leader.stager.prepare_kernel(request.operation) {
                        Ok(prepared) => prepared,
                        Err(error) => {
                            let _ = request.reply.send(Err(error));
                            continue;
                        }
                    };
                    match leader.publish(&site, log, prepared, None).await {
                        Ok(()) => drop(request.reply.send(Ok(viewpoint))),
                        Err(error) => break Ended::Lost(error.downcast()?),
                    }
                }
                done = &mut work => break Ended::Done(done?),
            }
        };
        self.stop_at_none();
        Ok(ended)
    }
    async fn take(&mut self, log: &mut Log, step: Step) -> Result<Ended<()>> {
        self.run(log, ALL, async |rounds| rounds.take(step).await)
            .await
    }
    fn prepare(&mut self, request: i64) -> Done {
        let leader = self.leader()?;
        let flow = format!("request-{request}");
        let prepared = batch::tests::create(&mut leader.stager, &[&flow])?;
        leader.pending = Some(Pending {
            request,
            snapshot: prepared.snapshot(),
            creating: Creating::Prepared(prepared.into()),
        });
        Ok(())
    }
    /// Create the event at hand, but never hear that it is there.
    async fn create_unheard(&mut self, log: &mut Log, fake: &Fake) -> Done {
        self.stop_at(|held| held.kind == Kind::PutNew && names(held, timeline::PREFIX));
        let site = self.site.clone();
        let leader = self.leader()?;
        let prefix = leader.prefix.clone();
        let mut pending = leader.pending.take().context("nothing prepared")?;
        let Creating::Prepared(prepared) = pending.creating else {
            anyhow::bail!("it is there");
        };
        let publish = async move { prepared.publish_with_bytes(&site, &prefix).await };
        pending.creating = Creating::Unheard(tokio::spawn(publish));
        let request = pending.request;
        leader.pending = Some(pending);
        let put = self.held.recv().await.context("no PUT")?;
        let (key, bytes) = (put.key.clone(), put.body.to_vec());
        put.fail(true);
        while !fake.store().objects.contains_key(&key) {
            tokio::time::sleep(Duration::from_millis(1)).await;
        }
        log.add(bytes, Some(request))
    }
    /// Create the event at hand, or ask again. Returns whether it is there, and its request.
    async fn create(&mut self, log: &mut Log) -> Result<(i64, Option<Lost>)> {
        self.stop_at_none();
        let site = self.site.clone();
        let leader = self.leader()?;
        let pending = leader.pending.take().context("nothing prepared")?;
        let created = match pending.creating {
            Creating::Prepared(prepared) => {
                let request = Some(pending.request);
                leader.publish(&site, log, *prepared, request).await
            }
            Creating::Unheard(task) => task.await?.map(|(prefix, _)| {
                leader.goes_on(prefix, pending.snapshot);
            }),
        };
        let lost = match created {
            Ok(()) => None,
            Err(error) => Some(error.downcast()?),
        };
        Ok((pending.request, lost))
    }
}

/// The spec's observable variables, and most of its own.
#[derive(Debug, PartialEq, Eq, Deserialize)]
struct Compacted {
    timeline: BTreeMap<i64, i64>,
    orders: BTreeSet<Order>,
    markers: BTreeSet<usize>,
    parts: Vec<BTreeSet<usize>>,
    stored: BTreeSet<usize>,
    signs: BTreeSet<usize>,
    nodes: BTreeSet<usize>,
    asked: usize,
    target: usize,
    finished: usize,
    forgot: usize,
    marked: usize,
    looks: bool,
    answers: BTreeMap<i64, String>,
    mode: BTreeMap<String, String>,
    seen: BTreeMap<String, Vec<i64>>,
    base: BTreeMap<String, usize>,
    trusts: BTreeMap<String, usize>,
    pending: BTreeMap<String, i64>,
}
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Deserialize)]
struct Order {
    lo: usize,
    hi: usize,
}

/// A round, and what is said that its backup covers.
#[derive(Clone, Copy, Debug, Deserialize)]
struct Start {
    vp: usize,
    through: usize,
}

/// Servers that share a bucket.
struct Cluster {
    runtime: Runtime,
    fake: Fake,
    servers: BTreeMap<String, Server>,
    storage: Server,
    log: Log,
    answers: BTreeMap<i64, String>,
    /// What each backup has, and through which of the server's Milestones.
    graphs: Vec<Graph>,
}
impl Cluster {
    fn new() -> Result<Self> {
        let runtime = tokio::runtime::Builder::new_multi_thread()
            .worker_threads(2)
            .enable_all()
            .build()?;
        // More than a trace has steps.
        let ways = |name: &'static str| (0..STARTS).map(move |n| format!("{name}-{n}"));
        let names: Vec<_> = SERVERS.into_iter().flat_map(ways).collect();
        let names: Vec<_> = names.iter().map(String::as_str).collect();
        let (fake, mut gates) = Fake::start(&runtime, &[""], &names);
        let [mut one, mut two, storage] = SERVERS.map(|name| {
            let ways = ways(name).map(|way| {
                let gate = gates.remove(&way).unwrap();
                (fake.bucket(&gate.0), gate)
            });
            Server::new(&runtime, name, ways.collect())
        });
        for server in [&mut one, &mut two] {
            server.life = Life::Leading(Leader::new(Default::default())?.into());
        }
        Ok(Self {
            servers: [one, two].map(|server| (server.name.into(), server)).into(),
            runtime,
            fake,
            storage,
            log: Log::default(),
            answers: (1..=4).map(|request| (request, String::new())).collect(),
            graphs: vec![],
        })
    }
    fn covers(&self, viewpoint: usize) -> usize {
        let graph = &self.graphs[viewpoint - 1];
        graph.milestone.parse().unwrap()
    }
    fn progress(&self) -> Result<Progress> {
        let rows = self.log.rows();
        rows.map_or_else(|| Ok(Progress::default()), |rows| progress(&rows))
    }
    fn server(&mut self, s: &str) -> (&Runtime, &mut Server, &mut Log) {
        (
            &self.runtime,
            self.servers.get_mut(s).unwrap(),
            &mut self.log,
        )
    }
    fn take(&mut self, s: &str, step: Step) -> Done {
        let (runtime, server, log) = self.server(s);
        runtime.block_on(server.take(log, step))?.done()
    }

    // ---------------------------------------------------------------- leading
    fn prepare(&mut self, s: &str, request: i64) -> Done {
        self.server(s).1.prepare(request)
    }
    fn create(&mut self, s: &str, heard: bool) -> Done {
        let fake = &self.fake;
        let server = self.servers.get_mut(s).unwrap();
        if !heard {
            let create = server.create_unheard(&mut self.log, fake);
            return self.runtime.block_on(create);
        }
        let (request, lost) = self.runtime.block_on(server.create(&mut self.log))?;
        ensure!(lost.is_none(), "{lost:?}");
        self.answers.insert(request, "ok".into());
        Ok(())
    }
    /// Something is there already.
    fn refused(&mut self, s: &str) -> Done {
        let (runtime, server, log) = self.server(s);
        let (request, lost) = runtime.block_on(server.create(log))?;
        let Some(lost) = lost else {
            self.answers.insert(request, "ok".into());
            return Ok(());
        };
        runtime.block_on(server.recover(false))?;
        if lost.unknown {
            self.answers.insert(request, "unknown".into());
        }
        Ok(())
    }
    fn crash(&mut self, s: &str) -> Done {
        let (_, server, _) = self.server(s);
        let lost = server.leader()?.pending.as_ref().map(|p| p.request);
        server.crash();
        // A client can't tell whether its request was published.
        self.answers
            .extend(lost.map(|request| (request, "unknown".into())));
        Ok(())
    }
    /// Have a server that lacks events work, until one of its own is refused.
    fn outdated(&mut self, s: &str) -> Done {
        let (runtime, server, log) = self.server(s);
        let work = server.run(log, ALL, async |rounds| {
            let view = rounds.snapshots.borrow().clone();
            if view.is_some() && progress(&rounds.state()?)?.begun() {
                rounds.work(&mut rounds.search()).await?;
            }
            let milestone = BigUint::ZERO;
            rounds.take(Step::Ask { milestone }).await
        });
        let ended = runtime.block_on(work)?;
        ensure!(matches!(ended, Ended::Lost(_)), "{s} still leads");
        runtime.block_on(server.recover(false))
    }
    /// `much`: whether changes take so much of the last image that it makes another.
    fn backup(&mut self, s: &str, sound: bool, much: bool, demanded: Option<BigUint>) -> Done {
        let (runtime, server, log) = self.server(s);
        let mut past = Past {
            cache: roots::Cache::default(),
            sound: server.leader()?.sound.clone(),
            most: if much { 0 } else { 10_000 },
        };
        let back_up = server.run(log, ALL, async |rounds| {
            let Rounds {
                bucket,
                snapshots,
                queue,
                ..
            } = &rounds;
            let orders = Upkeep::new(archive());
            let urgency = demanded.as_ref().map_or(Urgency::Final, Urgency::Demanded);
            let latest = || snapshots.borrow().clone().context("nothing to back up");
            backup::backup_graph(bucket, &latest()?, queue, &mut past, &orders, urgency).await?;
            backup::publish_roots(bucket, &latest()?, &mut past.cache).await
        });
        runtime.block_on(back_up)?.done()?;
        server.leader()?.sound = past.sound;
        let mut store = self.fake.store();
        let key = at(self.graphs.len() + 1).key(epilogue::BASIN_PREFIX)?;
        let root = store.objects.get(&key).context("no backup was made")?;
        let graph = Graph::decode(envbuf::message(&root.bytes)?)?;
        if !sound {
            let key = graph.newest().key(Young)?;
            let file = store.objects.get_mut(&key).context("no file")?;
            file.bytes.reverse();
        }
        drop(store);
        self.graphs.push(graph);
        Ok(())
    }
    fn mark(&mut self, s: &str) -> Done {
        let (runtime, server, log) = self.server(s);
        let limits = promotion::Limits {
            tasks: 16,
            nodes: 64,
            concurrency: 8,
        };
        let mark = server.run(log, ALL, async |rounds| {
            let mut cache = roots::Cache::default();
            let (snapshots, queue) = (&rounds.snapshots, &rounds.queue);
            promotion::cycle(&rounds.bucket, snapshots, queue, limits, &mut cache).await
        });
        runtime.block_on(mark)?.done()
    }

    // ---------------------------------------------------------------- a round
    fn ask(&mut self, s: &str, request: usize) -> Done {
        let milestone = self.log.milestone(request).into();
        self.take(s, Step::Ask { milestone })
    }
    /// Look for a backup to begin a round with. Returns whether it has begun, and through which
    /// Milestone it wants a backup if not.
    fn begin(&mut self, s: &str) -> Result<(bool, BigUint)> {
        let (runtime, server, log) = self.server(s);
        let begin = server.run(log, ALL, async |rounds| {
            let mut search = rounds.search();
            loop {
                let more = rounds.work(&mut search).await?;
                let begun = progress(&rounds.state()?)?.begun();
                if begun || !more {
                    return Ok((begun, rounds.demand.borrow().clone()));
                }
            }
        });
        runtime.block_on(begin)?.done()
    }
    fn begins(&mut self, s: &str) -> Done {
        ensure!(self.begin(s)?.0, "no round begins");
        Ok(())
    }
    fn demand(&mut self, s: &str) -> Done {
        let (begun, demanded) = self.begin(s)?;
        ensure!(!begun, "a round begins");
        self.backup(s, true, false, Some(demanded))
    }
    /// Work on a round, or once more after it, up to a step.
    fn work(&mut self, s: &str, steps: usize) -> Done {
        let (runtime, server, log) = self.server(s);
        let work = server.run(log, steps, async |rounds| {
            rounds.work(&mut rounds.search()).await
        });
        match (runtime.block_on(work)?, steps) {
            (Ended::Done(true), ALL) => Ok(()),
            (Ended::Stopped, 1..ALL) => {
                server.crash();
                Ok(())
            }
            (Ended::Lost(lost), _) => Err(lost.into()),
            _ => anyhow::bail!("not what was to do"),
        }
    }
    /// Check that a server refuses to begin rounds, to let go of backups, and to end a round.
    fn refuse(&mut self, s: &str, early: &[Start], needed: &[usize], over: bool) -> Done {
        let begins = early.iter().map(|start| {
            let covers = self.covers(start.vp);
            let through = match self.log.requests(covers).len() == start.through {
                true => covers,
                false => self.log.milestone(start.through),
            };
            let (through, viewpoint) = (through.into(), at(start.vp));
            Step::Begin { through, viewpoint }
        });
        let releases = needed.iter().map(|vp| Step::Release { through: at(*vp) });
        let recheck = String::new();
        let finish = over.then_some(Step::Finish { recheck });
        let steps: Vec<_> = begins.chain(releases).chain(finish).collect();
        let leader = self.server(s).1.leader()?;
        steps.into_iter().try_for_each(|step| leader.refuses(step))
    }
    fn forget(&mut self, s: &str) -> Done {
        let forgot = self.forgot()?;
        let kept = self.graphs[forgot..].iter();
        let nodes = kept.flat_map(|graph| graph.nodes());
        let nodes = nodes.map(|node| node.id.clone()).collect();
        self.take(s, Step::Forget { nodes })
    }

    // ---------------------------------------------------------------- storage
    fn land(&mut self, order: Order) -> Done {
        let first = self.log.milestone(order.lo);
        let last = self.log.milestone(order.hi);
        let events = &self.log.events[first - 1..last];
        let mut builder = Builder::new(events[0].before.clone());
        for (milestone, event) in (first..).zip(events) {
            builder.append(&milestone.into(), &event.bytes)?;
        }
        let sealed = builder.finish()?;
        let create = analogue::create(&self.storage.site, analogue::PREFIX, &sealed);
        self.runtime.block_on(create).map(drop)
    }
    fn orders(&self) -> Result<BTreeSet<Order>> {
        let store = self.fake.store();
        let keys = store.objects.keys();
        let keys = keys.filter(|key| key.starts_with(analogue::PREFIX));
        let orders = keys.map(|key| {
            let order = analogue::Order::from_key(analogue::PREFIX, key)?;
            Ok(Order {
                lo: self.log.requests(small(&order.lowest)?).len(),
                hi: self.log.requests(small(&order.highest)? - 1).len(),
            })
        });
        orders.collect()
    }
    /// What is at the Milestone of each request that was published. All events that are
    /// evicted come before the others, and a backup that is there has them.
    fn timeline(&self) -> Result<BTreeMap<i64, i64>> {
        let store = self.fake.store();
        let (mut found, mut evicted) = (BTreeMap::new(), 0);
        for (milestone, event) in (1usize..).zip(&self.log.events) {
            let object = store.objects.get(&timeline::key(&milestone.into())?);
            let object = object.context("an event is deleted")?;
            let gone = object.bytes == sequence::TOMBSTONE;
            if gone {
                ensure!(
                    evicted + 1 == milestone,
                    "an event before {milestone} is there"
                );
                evicted = milestone;
            } else {
                ensure!(object.bytes == event.bytes, "event {milestone} is another");
            }
            if let Some(request) = event.request {
                let request = if gone { 0 } else { request };
                found.insert(found.len() as i64 + 1, request);
            }
        }
        ensure!(
            self.progress()?.through >= evicted.into(),
            "too much is evicted"
        );
        Ok(found)
    }
    /// The backups that have something, as `there` tells.
    fn backups(&self, there: impl Fn(&Viewpoint) -> Result<bool>) -> Result<BTreeSet<usize>> {
        let mut found = BTreeSet::new();
        for n in 1..=self.graphs.len() {
            if there(&at(n))? {
                found.insert(n);
            }
        }
        Ok(found)
    }
    /// The files, as `there` tells, by the backup that each was made for.
    fn files(&self, there: impl Fn(&Node) -> Result<bool>) -> Result<BTreeSet<usize>> {
        self.backups(|vp| there(self.graphs[vp.decimal().parse::<usize>()? - 1].newest()))
    }
    /// The files that each backup has.
    fn parts(&self) -> Result<Vec<BTreeSet<usize>>> {
        let whose = |node: &Node| {
            let found = self.graphs.iter().position(|graph| graph.newest() == node);
            Ok(1 + found.context("a file of no backup")?)
        };
        let parts = self.graphs.iter();
        parts
            .map(|graph| graph.nodes().map(whose).collect())
            .collect()
    }
    fn forgot(&self) -> Result<usize> {
        let Some(rows) = self.log.rows() else {
            return Ok(0);
        };
        let known = before(&rows, &at(self.graphs.len() + 1), usize::MAX)?;
        let forgot = self.graphs.len() - known.len();
        let kept = (forgot + 1..).map(at).take(known.len());
        ensure!(
            known == kept.collect::<Vec<_>>(),
            "a later backup is let go of"
        );
        Ok(forgot)
    }

    // ----------------------------------------------------------------- starts
    /// Have a server publish a request, and back up what there is then.
    fn publish(&mut self, s: &str, request: i64, whole: bool) -> Done {
        self.prepare(s, request)?;
        self.create(s, true)?;
        self.backup(s, true, whole, None)?;
        self.mark(s)
    }
    fn recover(&mut self, s: &str, far: bool) -> Done {
        let (runtime, server, _) = self.server(s);
        runtime.block_on(server.recover(far))
    }
    fn load(&mut self, s: &str) -> Done {
        let (runtime, server, _) = self.server(s);
        runtime.block_on(server.load())
    }
    fn replay(&mut self, s: &str) -> Done {
        let (runtime, server, _) = self.server(s);
        runtime.block_on(server.replay())
    }
    fn start_unsure(&mut self) -> Done {
        self.prepare("s1", 1)?;
        self.create("s1", false)?;
        self.recover("s2", false)?;
        self.load("s2")?;
        self.replay("s2")?;
        self.publish("s2", 2, false)?;
        self.publish("s2", 3, false)?;
        self.ask("s2", 1)?;
        self.begins("s2")?;
        self.ask("s2", 3)?;
        self.work("s2", 2)
    }
    fn start_again(&mut self, early: bool, whole: bool) -> Done {
        if early {
            self.recover("s1", false)?;
        }
        self.publish("s2", 1, false)?;
        self.ask("s2", 1)?;
        self.begins("s2")?;
        self.work("s2", ALL)?;
        self.publish("s2", 2, false)?;
        if !early {
            self.recover("s1", true)?;
        }
        self.publish("s2", 3, whole)?;
        self.ask("s2", 3)?;
        self.begins("s2")?;
        self.work("s2", ALL)
    }
}
fn archive() -> analogue::Config {
    analogue::Config {
        max_age: Duration::ZERO,
        ..Default::default()
    }
}

impl Driver for Cluster {
    type State = Compacted;
    fn step(&mut self, step: &Taken) -> Done {
        switch!(step {
            fresh => { *self = Self::new()?; },
            start_unsureServer => { *self = Self::new()?; self.start_unsure()?; },
            start_againServer(early: bool, whole: bool) => { *self = Self::new()?; self.start_again(early, whole)?; },
            prepare(s: String, r: i64) => { self.prepare(&s, r)?; },
            serverCreate(s: String, heard: bool) => { self.create(&s, heard)?; },
            serverRefused(s: String) => { self.refused(&s)?; },
            serverOutdated(s: String) => { self.outdated(&s)?; },
            serverBackup(s: String, sound: bool, much: bool) => { self.backup(&s, sound, much, None)?; },
            serverMark(s: String) => { self.mark(&s)?; },
            serverAsk(s: String, m: usize) => { self.ask(&s, m)?; },
            serverBegin(s: String) => { self.begins(&s)?; },
            serverWait(s: String) => { ensure!(!self.begin(&s)?.0, "a round begins"); },
            serverDemand(s: String) => { self.demand(&s)?; },
            serverRound(s: String, steps: usize) => { self.work(&s, steps)?; },
            serverLook(s: String) => { self.work(&s, ALL)?; },
            serverForget(s: String) => { self.forget(&s)?; },
            refuse(s: String, early: Vec<Start>, needed: Vec<usize>, over: bool) => {
                self.refuse(&s, &early, &needed, over)?;
            },
            // It is made as it lands.
            upload => {},
            land(o: Order) => { self.land(o)?; },
            serverCrash(s: String) => { self.crash(&s)?; },
            serverStart(s: String, far: bool) => { self.recover(&s, far)?; },
            serverLoad(s: String) => { self.load(&s)?; },
            serverReplay(s: String) => { self.replay(&s)?; },
        })
    }
}
impl SpecState<Cluster> for Compacted {
    fn from_driver(cluster: &Cluster) -> quint_connect::Result<Self> {
        let now = cluster.progress()?;
        let through = small(&now.through)?;
        let target = now.viewpoint.decimal().parse()?;
        if target > 0 {
            ensure!(through == cluster.covers(target), "a round through another");
        }
        let ends = (1..=cluster.graphs.len()).filter(|n| now.finished == cluster.covers(*n).into());
        let finished = ends.last().unwrap_or(0);
        ensure!(
            finished > 0 || now.finished == BigUint::ZERO,
            "no such round"
        );
        let store = cluster.fake.store();
        let there = |key: &str| {
            let object = store.objects.get(key);
            object.is_some_and(|object| object.bytes.len() >= 16)
        };
        let prefix = epilogue::BASIN_PREFIX;
        let markers = cluster.backups(|vp| Ok(there(&vp.key(prefix)?)))?;
        let signs = cluster.backups(|vp| Ok(there(&epilogue::promotion_key(prefix, vp)?)))?;
        let stored =
            cluster.files(|node| Ok(there(&node.key(Young)?) || there(&node.key(Old)?)))?;
        drop(store);
        let rows = cluster.log.rows();
        let rows = || rows.as_ref().context("no state");
        let marks = cluster.backups(|vp| Ok(!unmarked(rows()?, vp)?))?;
        let nodes = cluster.files(|node| {
            let found = rows()?.get("kernelspace_nodes", &texts([&node.id]))?;
            Ok(found.is_some())
        })?;

        let mut found = Self {
            timeline: cluster.timeline()?,
            orders: cluster.orders()?,
            markers,
            parts: cluster.parts()?,
            stored,
            signs,
            nodes,
            asked: cluster.log.requests(small(&now.requested)?).len(),
            target,
            finished,
            forgot: cluster.forgot()?,
            marked: marks.last().copied().unwrap_or(0),
            looks: !now.recheck.is_empty(),
            answers: cluster.answers.clone(),
            mode: BTreeMap::new(),
            seen: BTreeMap::new(),
            base: BTreeMap::new(),
            trusts: BTreeMap::new(),
            pending: BTreeMap::new(),
        };
        for (s, server) in &cluster.servers {
            let (mut seen, mut pending, mut trusts) = (vec![], 0, 0);
            let mode = match &server.life {
                Life::Down => "down",
                // What a backup has is compared once the server has recovered.
                Life::Recovering(recovery) if recovery.loaded => {
                    trusts = server.base;
                    if server.base > 0 {
                        seen = cluster.log.requests(cluster.covers(server.base));
                    }
                    "replaying"
                }
                Life::Recovering(_) => "loading",
                Life::Leading(leader) => {
                    let milestone = small(leader.prefix.milestone())?;
                    if milestone > 0 {
                        let after = &cluster.log.events[milestone - 1].after;
                        ensure!(leader.prefix == *after, "{s} has another state");
                    }
                    seen = cluster.log.requests(milestone);
                    if let Some(sound) = &leader.sound {
                        trusts = sound.decimal().parse()?;
                    }
                    pending = leader.pending.as_ref().map_or(0, |pending| pending.request);
                    "up"
                }
            };
            found.mode.insert(s.clone(), mode.into());
            found.seen.insert(s.clone(), seen);
            found.base.insert(s.clone(), server.base);
            found.trusts.insert(s.clone(), trusts);
            found.pending.insert(s.clone(), pending);
        }
        Ok(found)
    }
}

fn traces(test: &str, init: &str) {
    let driver = Cluster::new().unwrap();
    replay(driver, test, ("kernel_server", Some(init)), (10, 60));
}
#[test]
fn fresh_traces() {
    traces("fresh_traces", "fresh");
}
#[test]
fn unsure_leader_traces() {
    traces("unsure_leader_traces", "start_unsureServer");
}
#[test]
fn later_round_traces() {
    traces("later_round_traces", "start_againServer");
}
