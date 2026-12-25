//! The Jet end to end: RSocket clients over TCP, and servers that share an
//! in-process S3 whose every request on a Jet or Flow key the test decides.
//!
//! Each server runs its Basin and Jet in a runtime of its own, so that a crash
//! drops every task.
use super::*;
use crate::fake_s3::{Fake, Gate, Held, Kind};
use crate::server_auth::Seat;
use basinsync::{
    analogue, checksum,
    deltaflow::{Append, Position, encode},
    envbuf,
};
use basinsync_rsocket::{Error as RSocketError, socket::NoResponder};
use std::sync::Mutex;
use tokio::runtime::Runtime;

pub(crate) const PATIENCE: Duration = Duration::from_secs(20);
const FLOWS: &str = "userspace/flows/";
/// The only origin whose pages may connect.
const LISTED: &str = "https://app.example";

/// What to do with a request that reached S3.
pub(crate) enum Action {
    Serve,
    Fail {
        store: bool,
    },
    /// Leave it with the test, in `Server::held`.
    Hold,
}
pub(crate) type Policy = Box<dyn FnMut(&Held) -> Action + Send>;

struct Server {
    bucket: Bucket,
    policy: Arc<Mutex<Policy>>,
    /// Flows whose BulkOrders lacked events that `commitkernel` covered.
    unarchived: Arc<Mutex<Vec<String>>>,
    held: mpsc::UnboundedReceiver<Held>,
    process: Option<Process>,
}
struct Process {
    runtime: Runtime,
    address: SocketAddr,
    basin: Route<super::super::Message>,
    route: Route<Message>,
    stop: watch::Sender<bool>,
    jet: tokio::task::JoinHandle<()>,
    _basin_stop: watch::Sender<bool>,
}

fn is_event(held: &Held) -> bool {
    held.kind == Kind::PutNew && held.key.starts_with(&Reservoir::Jet.timeline())
}

pub(crate) fn settings() -> Settings {
    Settings {
        cleanup: server_pipeline::CleanupConfig {
            interval: Duration::ZERO,
            tasks: 16,
            edges: 256,
            nodes: 32,
            concurrency: 4,
            marking: 16,
        },
        batch_max: 4,
        batch_wait: Duration::from_millis(2),
        backup_interval: Duration::ZERO,
        backup_on_shutdown: false,
        backup_bytes: 0u8.into(),
        backup_gets: 0u8.into(),
        analogue: analogue::Config {
            target_bytes: 1 << 20,
            max_age: Duration::ZERO,
        },
        flow_order_max_age: Duration::from_secs(3600),
        status_probe_max_age: Duration::from_secs(3600),
    }
}

impl Server {
    fn new(fake: &Arc<Fake>, (name, mut gate): Gate) -> Self {
        let policy: Arc<Mutex<Policy>> = Arc::new(Mutex::new(Box::new(|_| Action::Serve)));
        let (hold, held) = mpsc::unbounded_channel();
        let decide = policy.clone();
        let unarchived = Arc::<Mutex<Vec<String>>>::default();
        let (store, found) = (fake.clone(), unarchived.clone());
        tokio::spawn(async move {
            while let Some(request) = gate.recv().await {
                if is_event(&request) {
                    let missing = unarchived_by(&store, &request.body);
                    found.lock().unwrap().extend(missing.unwrap());
                }
                let action = (decide.lock().unwrap())(&request);
                match action {
                    Action::Serve => drop(request.serve()),
                    Action::Fail { store } => drop(request.fail(store)),
                    Action::Hold => drop(hold.send(request)),
                }
            }
        });
        Self {
            bucket: fake.bucket(&name),
            policy,
            unarchived,
            held,
            process: None,
        }
    }
    fn when(&self, policy: impl FnMut(&Held) -> Action + Send + 'static) {
        *self.policy.lock().unwrap() = Box::new(policy);
    }
    async fn held(&mut self) -> Held {
        let held = timeout(PATIENCE, self.held.recv()).await;
        held.expect("no request to hold").unwrap()
    }

    async fn start(&mut self, jet: Settings) -> Result<()> {
        let runtime = tokio::runtime::Builder::new_multi_thread()
            .worker_threads(2)
            .enable_all()
            .build()?;
        let (stop, stop_rx) = watch::channel(false);
        let (basin_stop, basin_stop_rx) = watch::channel(false);
        let bucket = self.bucket.clone();
        let started = runtime.spawn(async move {
            let site = Site::basin(&bucket);
            let state = timeline::recover(&site).await?;
            let snapshots = watch::Sender::new(None);
            let recorded = snapshots.subscribe();
            let station = Station::new(site, settings(), Seat::default(), snapshots, &state, None);
            let route = station.route();
            let basin = Basin {
                route: route.clone(),
                published: recorded,
                gate: basinsync::auth::Gate::default(),
            };
            tokio::spawn(station.run(state, basin_stop_rx));
            let listener = TcpListener::bind("127.0.0.1:0").await?;
            let address = listener.local_addr()?;
            let site = Site::new(&bucket, Reservoir::Jet);
            let jet = super::start(
                listener,
                Arc::new([LISTED.into()]),
                site,
                jet,
                basin,
                None,
                stop_rx,
            )
            .await?;
            Ok::<_, anyhow::Error>((address, route, jet.endpoint.route, jet.task))
        });
        let (address, basin, route, jet) = timeout(PATIENCE, started).await???;
        self.process = Some(Process {
            runtime,
            address,
            basin,
            route,
            stop,
            jet,
            _basin_stop: basin_stop,
        });
        Ok(())
    }
    fn process(&mut self) -> &mut Process {
        self.process.as_mut().expect("server not running")
    }
    /// Lose the process and whatever it had not finished.
    fn crash(&mut self) {
        if let Some(process) = self.process.take() {
            process.runtime.shutdown_background();
        }
        while self.held.try_recv().is_ok() {}
    }
    /// Wait for the Jet to end by itself.
    async fn ended(&mut self) -> Result<()> {
        timeout(PATIENCE, &mut self.process().jet).await??;
        Ok(())
    }
    async fn client(&mut self) -> Result<Client, RSocketError> {
        Client::connect(self.process().address).await
    }
}
impl Drop for Server {
    fn drop(&mut self) {
        self.crash();
    }
}

#[derive(Debug, Deserialize)]
struct Problem {
    code: String,
}
#[derive(Debug, Deserialize)]
struct Latest {
    milestone: String,
    update: serde_bytes::ByteBuf,
}
#[derive(Debug, Deserialize)]
struct Observed {
    milestone: String,
}
#[derive(Debug, Deserialize)]
pub(crate) struct Answer {
    error: Option<Problem>,
    latest: Option<BTreeMap<String, Latest>>,
    timelines: BTreeMap<String, Observed>,
}
impl Answer {
    /// The error's code, or "ok".
    pub(crate) fn code(&self) -> &str {
        self.error.as_ref().map_or("ok", |error| &error.code)
    }
    /// Every named Flow's latest position, for a conflict.
    fn latest(&self) -> BTreeMap<&str, Position> {
        let latest = self.latest.iter().flatten();
        latest
            .map(|(flow, at)| {
                let position = Position {
                    milestone: positive(&at.milestone),
                    update: at.update.to_vec(),
                };
                (flow.as_str(), position)
            })
            .collect()
    }
    pub(crate) fn milestone(&self) -> BigUint {
        positive(&self.timelines["jet"].milestone)
    }
}

fn positive(lexidecimal: &str) -> BigUint {
    let decoded = basinsync::lexidecimal::decode(lexidecimal).unwrap();
    decoded.to_biguint().unwrap()
}

pub(crate) struct Client {
    socket: RSocket,
    channel: Option<(Sender, Receiver)>,
}
impl Client {
    pub(crate) async fn connect(address: SocketAddr) -> Result<Self, RSocketError> {
        Self::present(address, None).await
    }
    pub(crate) async fn present(
        address: SocketAddr,
        key: Option<&str>,
    ) -> Result<Self, RSocketError> {
        let mut setup = Setup::default();
        if let Some(key) = key {
            setup.metadata_mime = AUTHENTICATION.into();
            let metadata = [&[BEARER], key.as_bytes()].concat();
            setup.payload = Payload::new("").with_metadata(metadata);
        }
        let url = format!("ws://{address}");
        let limits = Limits::default();
        let socket = websocket::connect(&url, &setup, limits, NoResponder).await?;
        Ok(Self {
            socket,
            channel: None,
        })
    }
    /// Later requests take a channel of their own.
    pub(crate) fn renew(&mut self) {
        self.channel = None;
    }
    pub(crate) async fn send(&mut self, request: Vec<u8>) -> Result<()> {
        let payload = Payload::new(request);
        match &mut self.channel {
            Some((sender, _)) => timeout(PATIENCE, sender.send(payload)).await??,
            None => self.channel = Some(self.socket.request_channel(payload, 1 << 20)?),
        }
        Ok(())
    }
    pub(crate) async fn answer(&mut self) -> Result<Option<Answer>> {
        let (_, receiver) = self.channel.as_mut().context("nothing sent")?;
        let payload = timeout(PATIENCE, receiver.recv()).await?.transpose()?;
        payload
            .map(|payload| Ok(flexbuffers::from_slice(&payload.data)?))
            .transpose()
    }
    pub(crate) fn stream(&self, request: Vec<u8>, n: u32) -> Result<Receiver> {
        Ok(self.socket.request_stream(Payload::new(request), n)?)
    }
    pub(crate) async fn ask(&mut self, request: Vec<u8>) -> Result<Answer> {
        self.send(request).await?;
        self.answer().await?.context("channel ended")
    }
}

pub(crate) fn event(n: u64) -> Vec<u8> {
    envbuf::nest(&envbuf::wrap(&vec![n as u8; n as usize % 90]).unwrap()).unwrap()
}
/// The update id of the delta that event `n` is the last of.
pub(crate) fn id(n: u64) -> Vec<u8> {
    format!("update {n}").into_bytes()
}
/// What every delta leaves its Flow at.
pub(crate) const STRENGTH: &[u8] = b"strength";
pub(crate) fn at(milestone: u64, last: u64) -> Position {
    Position {
        milestone: milestone.into(),
        update: if milestone == 0 { vec![] } else { id(last) },
    }
}
/// Per Flow, its Milestone, the number of its last event, and those to append.
pub(crate) fn request(flows: &[(&str, u64, u64, &[u64])]) -> Vec<u8> {
    let appends = flows
        .iter()
        .map(|&(flow, milestone, last, events)| {
            let append = Append {
                at: at(milestone, last),
                update: events.last().map(|&n| id(n)).unwrap_or_default(),
                events: events.iter().map(|&n| event(n)).collect(),
                weakness: STRENGTH.into(),
                strength: STRENGTH.into(),
            };
            (flow.to_owned(), append)
        })
        .collect();
    encode(&appends).unwrap()
}

/// Commit to a Flow as some other server.
pub(crate) async fn commit(bucket: &Bucket, flow: &str) -> Result<()> {
    commit_as(&Site::basin(bucket), flow).await
}
pub(crate) async fn commit_as(site: &Site, flow: &str) -> Result<()> {
    let state = timeline::recover(site).await?;
    let prefix = state.prefix();
    let marker = Marker {
        covers: None,
        context: Default::default(),
        edges: Default::default(),
        verified: Default::default(),
        viewpoint: "1".into(),
        sha384: format!("{:x}", Sha384::digest([])),
        blob: vec![],
    };
    let commands = vec![event::FlowCommand {
        markers: BTreeMap::from([(flow.into(), marker)]),
    }];
    let prepared = state.into_stager().prepare(commands)?;
    prepared.publish(site, &prefix).await?;
    Ok(())
}

/// Reserve a node for a Flow as some other server.
async fn reserve(bucket: &Bucket, flow: &str) -> Result<()> {
    let site = Site::basin(bucket);
    let state = timeline::recover(&site).await?;
    let prefix = state.prefix();
    let node = serde_json::json!({ "roots": [0], "auth": [0, 0, "0*"], "length": 0, "edges": [] });
    let stage = serde_json::json!([0, "stage", { "flow": flow, "viewpoint": "0x1" }]);
    let request = serde_json::json!({ "retainers": [stage], "nodes": [node] }).to_string();
    let request = basinsync::heap::Request::parse(request.as_bytes(), &Default::default()).unwrap();
    let (prepared, _) = state.into_stager().prepare_heap(&request)?;
    prepared.unwrap().publish(&site, &prefix).await?;
    Ok(())
}

/// Two servers and one S3 that has Flows `a`, by a commit, and `b`, by a reservation.
fn with_servers<F: Future<Output = Result<()>>>(
    test: impl FnOnce(Arc<Fake>, Server, Server) -> F,
) -> Result<()> {
    let runtime = Runtime::new()?;
    let prefixes = ["kernelspace/jet/", FLOWS];
    let (fake, mut gates) = Fake::start(&runtime, &prefixes, &["one", "two"]);
    let fake = Arc::new(fake);
    let result = runtime.block_on(async {
        let mut server = |name| Server::new(&fake, gates.remove(name).unwrap());
        let (one, two) = (server("one"), server("two"));
        let unarchived = [one.unarchived.clone(), two.unarchived.clone()];
        commit(&one.bucket, "a").await?;
        reserve(&one.bucket, "b").await?;
        test(fake.clone(), one, two).await?;
        for unarchived in unarchived {
            assert_eq!(*unarchived.lock().unwrap(), Vec::<String>::new());
        }
        Ok(())
    });
    runtime.shutdown_background();
    result
}

/// A client need not await replies: each request sees those before it, whether
/// accepted or not, and one that fails changes nothing and leaves the channel open.
#[test]
fn pipelined_requests_are_answered_in_order() -> Result<()> {
    with_servers(async |_, mut one, _two| {
        one.start(settings()).await?;
        let mut client = one.client().await?;
        // Request n appends event n to `a`, whose Milestone n - 1 holds event n - 1.
        for n in 1..=50u64 {
            client.send(request(&[("a", n - 1, n - 1, &[n])])).await?;
        }
        let cases: [(_, &str); 9] = [
            // Built on an event that `a` does not have, so `b` stays as it was.
            (
                request(&[("a", 50, 49, &[51]), ("b", 0, 0, &[100])]),
                "conflict",
            ),
            // Built on the one that failed.
            (request(&[("a", 51, 51, &[52])]), "conflict"),
            (b"not a request".to_vec(), "malformed"),
            (request(&[("nowhere", 0, 0, &[53])]), "flow_not_found"),
            (
                request(&[("a", 50, 50, &[]), ("nowhere", 0, 0, &[53])]),
                "flow_not_found",
            ),
            (request(&[("a", 50, 50, &[51, 52]), ("b", 0, 0, &[])]), "ok"),
            (request(&[("b", 0, 0, &[]), ("a", 52, 52, &[])]), "ok"),
            (request(&[("b", 0, 0, &[101]), ("a", 52, 52, &[53])]), "ok"),
            (request(&[("a", 52, 52, &[])]), "conflict"),
        ];
        for (bytes, _) in &cases {
            client.send(bytes.clone()).await?;
        }
        let mut published = BigUint::ZERO;
        let mut answers = vec![];
        for n in 0..50 + cases.len() {
            let answer = client.answer().await?.context("channel ended")?;
            let expected = n.checked_sub(50).map_or("ok", |n| cases[n].1);
            assert_eq!(answer.code(), expected, "request {n}: {answer:?}");
            assert_eq!(answer.latest.is_some(), expected == "conflict");
            let milestone = answer.milestone();
            assert!(milestone >= published, "a reply went back in time");
            published = milestone;
            answers.push(answer);
        }
        assert!(published < 50u8.into(), "no requests shared an event");
        assert_eq!(
            answers[50].latest(),
            BTreeMap::from([("a", at(50, 50)), ("b", at(0, 0))])
        );
        assert_eq!(answers[58].latest()["a"], at(53, 53));
        Ok(())
    })
}

/// A request past the limit ends its channel unanswered, even whole in one frame,
/// and leaves its connection's others alone.
#[test]
fn oversized_requests_change_nothing() -> Result<()> {
    with_servers(async |_, mut one, _two| {
        one.start(settings()).await?;
        let mut client = one.client().await?;
        assert_eq!(
            client.ask(request(&[("a", 0, 0, &[1])])).await?.code(),
            "ok"
        );
        let big = envbuf::nest(&envbuf::wrap(&vec![0; MAX_BODY])?)?;
        let append = Append {
            at: at(1, 1),
            update: id(2),
            events: vec![big],
            weakness: STRENGTH.into(),
            strength: STRENGTH.into(),
        };
        client
            .send(encode(&BTreeMap::from([("a".into(), append)]))?)
            .await?;
        assert!(client.answer().await.is_err(), "answered");
        client.channel = None;
        assert_eq!(
            client.ask(request(&[("a", 1, 1, &[2])])).await?.code(),
            "ok"
        );
        Ok(())
    })
}

/// A client that takes no replies cannot keep its requests in memory: they are
/// decided all the same.
#[test]
fn untaken_replies_do_not_hold_requests() -> Result<()> {
    with_servers(async |_, mut one, _two| {
        one.start(settings()).await?;
        let client = one.client().await?;
        let mut other = one.client().await?;
        let mut decided = async |last: u64| {
            timeout(PATIENCE, async {
                let confirm = request(&[("a", 0, 0, &[])]);
                while other.ask(confirm.clone()).await?.latest()["a"].milestone < last.into() {}
                anyhow::Ok(())
            })
            .await?
        };
        let first = Payload::new(request(&[("a", 0, 0, &[1])]));
        let (mut sender, mut receiver) = client.socket.request_channel(first, 1)?;
        let mut last = 1;
        for n in 2..=60u64 {
            let sent = timeout(
                Duration::from_millis(300),
                sender.send(Payload::new(request(&[("a", n - 1, n - 1, &[n])]))),
            );
            let Ok(sent) = sent.await else { break };
            sent?;
            last = n;
            // Each reply taken lets the client have more requests unanswered.
            if n < 20 {
                receiver.recv().await.context("ended")??;
                receiver.grant(1)?;
            }
            // One reply waits for the client before it sends the rest.
            if n == 21 {
                decided(n).await?;
            }
        }
        // Out of credit, so whatever it sent is with the server.
        assert!((25..60).contains(&last), "{last}");
        decided(last).await
    })
}

/// Another server may create a Flow, or append to it, at any time.
#[test]
fn answers_account_for_other_servers() -> Result<()> {
    with_servers(async |_, mut one, mut two| {
        one.start(settings()).await?;
        two.start(settings()).await?;
        let (mut first, mut second) = (one.client().await?, two.client().await?);
        let created = request(&[("c", 0, 0, &[1])]);
        assert_eq!(first.ask(created.clone()).await?.code(), "flow_not_found");
        commit(&two.bucket, "c").await?;
        assert_eq!(first.ask(created).await?.code(), "ok");

        // Nothing told the second server; null feeds alone create no event to prove it.
        let stale = second.ask(request(&[("c", 0, 0, &[])])).await?;
        assert_eq!(stale.code(), "conflict");
        assert_eq!(stale.latest()["c"], at(1, 1));
        assert_eq!(second.ask(request(&[("c", 1, 1, &[])])).await?.code(), "ok");

        // The first server's event lands, and before it hears so the second
        // appends another. A null feed that follows must see both.
        one.when(|held| {
            if is_event(held) {
                Action::Hold
            } else {
                Action::Serve
            }
        });
        first.send(request(&[("c", 1, 1, &[2])])).await?;
        let landed = one.held().await.land().await;
        assert_eq!(
            second.ask(request(&[("c", 2, 2, &[3])])).await?.code(),
            "ok"
        );
        first.send(request(&[("c", 2, 2, &[])])).await?;
        // Give a server that would answer early the time to.
        tokio::time::sleep(Duration::from_millis(200)).await;
        drop(landed);
        assert_eq!(first.answer().await?.unwrap().code(), "ok");
        let behind = first.answer().await?.unwrap();
        assert_eq!(behind.code(), "conflict");
        assert_eq!(behind.latest()["c"], at(3, 3));
        Ok(())
    })
}

/// A Jet that loses a race answers `stopped`, closes, and leaves its Basin running.
#[test]
fn a_jet_that_loses_a_race_stops_alone() -> Result<()> {
    with_servers(async |_, mut one, mut two| {
        one.start(settings()).await?;
        two.start(settings()).await?;
        let (mut first, mut second) = (one.client().await?, two.client().await?);
        let mut idle = one.client().await?;
        assert_eq!(idle.ask(request(&[("b", 0, 0, &[])])).await?.code(), "ok");

        one.when(|held| {
            if is_event(held) {
                Action::Hold
            } else {
                Action::Serve
            }
        });
        first.send(request(&[("a", 0, 0, &[1])])).await?;
        let lost = one.held().await;
        first.send(request(&[("a", 1, 1, &[2])])).await?;
        assert_eq!(
            second.ask(request(&[("a", 0, 0, &[3])])).await?.code(),
            "ok"
        );
        lost.serve();
        assert_eq!(first.answer().await?.unwrap().code(), "stopped");
        // The rest get the same, or nothing.
        while let Ok(Some(answer)) = first.answer().await {
            assert_eq!(answer.code(), "stopped");
        }
        one.ended().await?;
        timeout(PATIENCE, first.socket.closed()).await?.ok();
        timeout(PATIENCE, idle.socket.closed()).await?.ok();
        assert!(one.client().await.is_err(), "a stopped Jet took a client");

        let (reply, revisions) = oneshot::channel();
        let flows = vec!["a".into()];
        let lookup = super::super::Message::Revisions(Lookup { flows, reply });
        assert!(
            one.process()
                .basin
                .current()
                .queue()
                .is_ok_and(|q| q.try_send(lookup).is_ok())
        );
        assert_eq!(timeout(PATIENCE, revisions).await??.len(), 1);
        assert_eq!(
            second.ask(request(&[("a", 1, 3, &[4])])).await?.code(),
            "ok"
        );
        Ok(())
    })
}

/// `stopped` leaves the outcome open; resending the request settles it.
#[test]
fn resending_a_request_settles_a_lost_reply() -> Result<()> {
    for store in [true, false] {
        with_servers(async |_, mut one, _two| {
            one.start(settings()).await?;
            let mut client = one.client().await?;
            one.when(move |held| {
                if is_event(held) {
                    Action::Fail { store }
                } else {
                    Action::Serve
                }
            });
            let sent = request(&[("a", 0, 0, &[1, 2])]);
            assert_eq!(client.ask(sent.clone()).await?.code(), "stopped");
            one.ended().await?;
            one.crash();
            one.when(|_| Action::Serve);
            one.start(settings()).await?;
            let again = one.client().await?.ask(sent).await?;
            if store {
                assert_eq!(again.code(), "conflict");
                assert_eq!(again.latest()["a"], at(2, 2));
            } else {
                assert_eq!(again.code(), "ok");
            }
            Ok(())
        })?;
    }
    Ok(())
}

/// Told to stop, a Jet answers what it had taken and ends its channels.
#[test]
fn a_jet_told_to_stop_finishes_what_it_took() -> Result<()> {
    with_servers(async |_, mut one, _two| {
        one.start(settings()).await?;
        let (mut client, mut idle) = (one.client().await?, one.client().await?);
        assert_eq!(idle.ask(request(&[("b", 0, 0, &[])])).await?.code(), "ok");
        one.when(|held| {
            if is_event(held) {
                Action::Hold
            } else {
                Action::Serve
            }
        });
        client.send(request(&[("a", 0, 0, &[1])])).await?;
        let last = one.held().await;
        one.process().stop.send_replace(true);
        assert!(
            idle.answer().await?.is_none(),
            "an idle channel stayed open"
        );
        last.serve();
        assert_eq!(client.answer().await?.unwrap().code(), "ok");
        assert!(client.answer().await?.is_none());
        one.ended().await
    })
}

/// Channels that wait for room in the queue learn of the stop too, rather than being cut
/// off by it later.
#[test]
fn a_busy_jet_told_to_stop_ends_every_channel() -> Result<()> {
    with_servers(async |_, mut one, _two| {
        one.start(settings()).await?;
        let mut clients = vec![];
        for _ in 0..16 {
            let mut client = one.client().await?;
            client.ask(request(&[("a", 0, 0, &[])])).await?;
            clients.push(client);
        }
        one.when(|held| match is_event(held) {
            true => Action::Hold,
            false => Action::Serve,
        });
        let mut channels = tokio::task::JoinSet::new();
        for mut client in clients {
            channels.spawn(async move {
                for _ in 0..8 {
                    // Fails once the Jet takes no more.
                    if client.send(request(&[("a", 0, 0, &[1])])).await.is_err() {
                        break;
                    }
                }
                while client.answer().await?.is_some() {}
                Ok::<_, anyhow::Error>(())
            });
        }
        let route = one.process().route.clone();
        until(
            "a full queue",
            || matches!(&route.current().role, Role::Leading(reign) if reign.queue.capacity() == 0),
        )
        .await?;
        // Let channels reach it.
        tokio::time::sleep(Duration::from_millis(50)).await;
        one.process().stop.send_replace(true);
        one.when(|_| Action::Serve);
        loop {
            tokio::select! {
                Some(held) = one.held.recv() => drop(held.serve()),
                ended = channels.join_next() => match ended {
                    Some(ended) => ended??,
                    None => break,
                },
            }
        }
        one.ended().await
    })
}

type Events = Vec<Vec<u8>>;
/// How many events there are up to each BulkOrder's last, and that one's id.
type Ends = Vec<(usize, Vec<u8>)>;

/// A Flow's archived events, from Milestone one to the first gap, read as `docs/` has
/// clients do.
fn archived(fake: &Fake, flow: &str) -> Result<Events> {
    Ok(bulk_orders(fake, flow)?.0)
}
/// The same, and where each BulkOrder ends.
fn bulk_orders(fake: &Fake, flow: &str) -> Result<(Events, Ends)> {
    let mut found: Events = vec![];
    let mut ends = vec![];
    let (mut coordinate, mut crc32c) = (0, 0);
    // Complemented Milestones sort latest first.
    for (key, object) in fake.store().objects.iter().rev() {
        let Some((id, _)) = key.strip_prefix(FLOWS).and_then(|key| key.split_once('/')) else {
            continue;
        };
        let Some(at) = key.find("/analogue/").filter(|_| id == flow) else {
            continue;
        };
        let order = analogue::Order::from_key(&key[..at + "/analogue/".len()], key)?;
        if order.lowest != (found.len() + 1).into() {
            break;
        }
        let (index, footer) = analogue::footer(&object.bytes)?;
        assert!(object.checked, "no Content-MD5 for {key}");
        assert_eq!(
            (index.order(), &index.coordinate),
            (order, &coordinate.into())
        );
        assert_eq!(analogue::manifest_start(key)?, footer.start);
        // Every delta leaves its Flow at this, and a BulkOrder ends with one.
        let last = &index.order().highest - 1u8;
        assert_eq!(index.strength_at(&last), Some(STRENGTH), "{key}");
        let after = checksum::append(crc32c, &object.bytes[..footer.start]);
        let meta: BTreeMap<_, _> = object.meta.iter().cloned().collect();
        assert_eq!(meta["x-amz-meta-coordinate"], coordinate.to_string());
        assert_eq!(meta["x-amz-meta-base-crc32c"], checksum::format(crc32c));
        assert_eq!(meta["x-amz-meta-crc32c"], checksum::format(after));
        for n in 0..index.ends.len() {
            found.push(object.bytes[index.boundary(n)..index.ends[n]].to_vec());
        }
        let update = &meta[analogue::UPDATE_HEADER];
        let digits = (0..update.len()).step_by(2);
        let update = digits.map(|at| u8::from_str_radix(&update[at..at + 2], 16));
        ends.push((found.len(), update.collect::<Result<_, _>>()?));
        (coordinate, crc32c) = (coordinate + footer.start, after);
    }
    Ok((found, ends))
}

/// What an event of the Jet's appends to each Flow, after which Milestone.
fn appended(fake: &Fake, milestone: u64) -> Result<Option<Vec<(String, BigUint, Events)>>> {
    let key = timeline::key(Reservoir::Jet, &milestone.into())?;
    let store = fake.store();
    let Some(object) = store.objects.get(&key) else {
        return Ok(None);
    };
    let event::Entry::Wal { deltas, .. } = event::decode_entry(&object.bytes)? else {
        bail!("not a journaled edit");
    };
    let appends = deltas.iter().flat_map(|(_, request)| request.appends());
    Ok(Some(
        appends
            .map(|(flow, at, events)| {
                let events = events.map(|event| event.bytes.to_vec());
                (flow.clone(), at.milestone.clone(), events.collect())
            })
            .collect(),
    ))
}

/// Check that a client with only the bucket finds exactly these events of each Flow,
/// without any event of the Jet's that a backup covers.
fn check_readable(fake: &Fake, flows: &BTreeMap<&str, Vec<u64>>) -> Result<()> {
    let covered = covered(fake).first().copied().unwrap_or(0);
    for (flow, events) in flows {
        let (mut found, ends) = bulk_orders(fake, flow)?;
        for (count, update) in ends {
            assert_eq!(update, id(events[count - 1]), "event {count} of {flow}");
        }
        for milestone in covered + 1.. {
            let Some(appends) = appended(fake, milestone)? else {
                break;
            };
            for (_, at, events) in appends.into_iter().filter(|(name, ..)| name == flow) {
                let at = usize::try_from(at)?;
                assert!(at <= found.len(), "events of {flow} missing");
                let known = found.len() - at;
                found.extend(events.into_iter().skip(known));
            }
        }
        let expected: Vec<_> = events.iter().map(|&n| event(n)).collect();
        assert!(found == expected, "{} events of {flow}", found.len());
    }
    Ok(())
}

/// Flows whose BulkOrders lack an event that this event's `commitkernel` covers.
fn unarchived_by(fake: &Fake, bytes: &[u8]) -> Result<Vec<String>> {
    let event::Entry::Wal { kernels, .. } = event::decode_entry(bytes)? else {
        bail!("not a journaled edit");
    };
    let mut needed = BTreeMap::<String, usize>::new();
    for kernel in kernels {
        for milestone in 1..=kernel.graph.milestone.parse()? {
            for (flow, _, events) in appended(fake, milestone)?.context("no event")? {
                *needed.entry(flow).or_default() += events.len();
            }
        }
    }
    let mut missing = vec![];
    for (flow, needed) in needed {
        let found = archived(fake, &flow)?.len();
        if found < needed {
            missing.push(format!("{flow}: {found} of {needed}"));
        }
    }
    Ok(missing)
}

/// Flow BulkOrders in the bucket, and their ETags.
fn orders(fake: &Fake) -> BTreeMap<String, String> {
    let store = fake.store();
    let found = store.objects.iter().filter(|(key, _)| is_order(key));
    found.map(|(k, o)| (k.clone(), o.etag.clone())).collect()
}
fn is_order(key: &str) -> bool {
    key.starts_with(FLOWS) && key.contains("/analogue/")
}

/// Check that the published index names every BulkOrder there is, and the ETag of each
/// it calls complete. Returns how many it does not.
async fn check_index(bucket: &Bucket, fake: &Fake) -> Result<usize> {
    let state = timeline::recover(&Site::new(bucket, Reservoir::Jet)).await?;
    let mut found = orders(fake);
    let mut unfinished = 0;
    for planned in state.bulk_orders()? {
        let row = state.flow(&planned.flow)?.context("no Flow")?;
        let prefix = flow_orders::prefix(&planned.flow, &row.revision);
        let manifest = &planned.manifest;
        let order = manifest.order();
        let key = order.key(&prefix, manifest.length(), &manifest.coordinate)?;
        let etag = found.remove(&key);
        if planned.etag.is_empty() {
            unfinished += 1;
        } else {
            assert_eq!(Some(planned.etag), etag, "{key}");
        }
    }
    assert_eq!(found, BTreeMap::new(), "BulkOrders that no row names");
    Ok(unfinished)
}

/// The Milestone that each backup covers, latest first.
pub(crate) fn covered(fake: &Fake) -> Vec<u64> {
    let prefix = Reservoir::Jet.epilogue();
    let store = fake.store();
    let backups = store.objects.iter().filter(|(k, _)| k.starts_with(&prefix));
    let milestone = |(name, value): &(String, String)| {
        (name == "x-amz-meta-milestone").then(|| value.parse().unwrap())
    };
    // PromotionSigns have none.
    backups
        .filter_map(|(_, object)| object.meta.iter().find_map(milestone))
        .collect()
}
fn anchors(fake: &Fake) -> usize {
    covered(fake).len()
}
pub(crate) async fn until(what: &str, mut done: impl FnMut() -> bool) -> Result<()> {
    let waited = timeout(PATIENCE, async {
        while !done() {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    });
    waited.await.with_context(|| format!("no {what}"))
}
pub(crate) fn backing_up() -> Settings {
    Settings {
        backup_interval: Duration::from_millis(10),
        ..settings()
    }
}

/// Crash a backup at its write `step`, before it lands or after. The next server must
/// finish it. Returns whether the backup finished first.
fn crash_backup(step: usize, lands: bool) -> Result<bool> {
    let mut finished = false;
    with_servers(async |fake, mut one, _two| {
        one.start(settings()).await?;
        let mut client = one.client().await?;
        for sent in [
            request(&[("a", 0, 0, &[1, 2]), ("b", 0, 0, &[])]),
            request(&[("a", 2, 2, &[3]), ("b", 0, 0, &[10])]),
        ] {
            assert_eq!(client.ask(sent).await?.code(), "ok");
        }
        one.crash();

        let sent = BTreeMap::from([("a", vec![1, 2, 3]), ("b", vec![10])]);
        let mut writes = 0;
        let (uploads, uploaded) = watch::channel(0);
        one.when(move |held| {
            writes += usize::from(held.kind == Kind::PutNew);
            uploads.send_modify(|uploads| *uploads += usize::from(is_order(&held.key)));
            if held.kind == Kind::PutNew && writes == step + 1 {
                Action::Hold
            } else {
                Action::Serve
            }
        });
        // The first of `a`'s BulkOrders takes two events.
        let backing_up = || Settings {
            analogue: analogue::Config {
                target_bytes: event(1).len() + 1,
                ..settings().analogue
            },
            ..backing_up()
        };
        one.start(backing_up()).await?;
        let crashed = tokio::select! {
            held = one.held.recv() => held,
            done = until("anchor", || anchors(&fake) > 0) => { done?; None }
        };
        if crashed.as_ref().is_some_and(is_event) {
            // Nothing is uploaded that an unpublished event would plan.
            let before = *uploaded.borrow();
            tokio::time::sleep(Duration::from_millis(100)).await;
            assert_eq!(*uploaded.borrow(), before);
        }
        match crashed {
            Some(held) if lands => drop(held.land().await),
            Some(_) => {}
            None => finished = true,
        }
        one.crash();
        one.when(|_| Action::Serve);
        check_readable(&fake, &sent)?;
        check_index(&one.bucket, &fake).await?;
        let before = orders(&fake);
        one.start(backing_up()).await?;
        until("anchor", || anchors(&fake) > 0).await?;
        check_readable(&fake, &sent)?;
        let after = orders(&fake);
        assert_eq!(after.len(), 3);
        assert!(
            before
                .iter()
                .all(|(key, etag)| after.get(key) == Some(etag))
        );

        // Later backups continue each Flow's BulkOrders, also after a restart.
        let anchored = anchors(&fake);
        let more = request(&[("a", 3, 3, &[4, 5]), ("b", 1, 10, &[])]);
        assert_eq!(one.client().await?.ask(more).await?.code(), "ok");
        until("BulkOrder", || archived(&fake, "a").unwrap().len() == 5).await?;
        until("later anchor", || anchors(&fake) > anchored).await?;
        one.crash();
        assert_eq!(check_index(&one.bucket, &fake).await?, 0);
        check_readable(
            &fake,
            &BTreeMap::from([("a", vec![1, 2, 3, 4, 5]), ("b", vec![10])]),
        )
    })?;
    Ok(finished)
}

/// A backup survives a crash at any of its writes. BulkOrders are indexed before they
/// are uploaded, and uploaded before `commitkernel` covers their events.
#[test]
fn backups_archive_events_before_they_commit() -> Result<()> {
    const WIDTH: usize = 4;
    for first in (0..).step_by(WIDTH) {
        let finished = std::thread::scope(|scope| {
            let cases = (first..first + WIDTH).flat_map(|step| [(step, false), (step, true)]);
            let cases: Vec<_> = cases
                .map(|(step, lands)| {
                    let case = scope.spawn(move || crash_backup(step, lands));
                    (step, lands, case)
                })
                .collect();
            let mut finished = None;
            for (step, lands, case) in cases {
                let case = case.join().expect("case panicked");
                if case.with_context(|| format!("write {step}, lands: {lands}"))? {
                    finished = finished.or(Some(step));
                }
            }
            Ok::<_, anyhow::Error>(finished)
        })?;
        if let Some(writes) = finished {
            assert!(writes > 8, "the backup made only {writes} writes");
            return Ok(());
        }
    }
    unreachable!()
}

/// A BulkOrder that exists already must hold the same events, or the backup waits.
#[test]
fn backups_never_accept_another_bulk_order_as_their_own() -> Result<()> {
    with_servers(async |fake, mut one, _two| {
        one.start(settings()).await?;
        let sent = request(&[("a", 0, 0, &[1, 2])]);
        assert_eq!(one.client().await?.ask(sent).await?.code(), "ok");
        one.crash();
        // It lands with its metadata and footer, but holds something else when checked.
        let (tries, tried) = watch::channel(0);
        let store = fake.clone();
        one.when(move |held| {
            if !is_order(&held.key) {
                return Action::Serve;
            }
            if held.kind == Kind::PutNew {
                tries.send_modify(|tries| *tries += 1);
                return Action::Fail { store: true };
            }
            let mut store = store.store();
            let held = store.objects.get_mut(&held.key).unwrap();
            // The last byte of the first event's message.
            held.bytes[16 + 16] = 99;
            Action::Serve
        });
        one.start(backing_up()).await?;
        until("retry", || *tried.borrow() > 2).await?;
        assert_eq!(anchors(&fake), 0);
        Ok(())
    })
}

/// Without any backup, events reach a BulkOrder: soon once their Flow has enough of them,
/// and in the end however few they are.
#[test]
fn events_reach_bulk_orders_between_backups() -> Result<()> {
    with_servers(async |fake, mut one, _two| {
        let waiting = |flow_order_max_age| Settings {
            analogue: analogue::Config {
                target_bytes: event(80).len() * 3,
                ..settings().analogue
            },
            flow_order_max_age,
            ..settings()
        };
        one.start(waiting(PATIENCE * 100)).await?;
        let mut client = one.client().await?;
        // One delta that no BulkOrder splits, though it is longer than two.
        let long: Vec<u64> = (80..88).collect();
        let sent = request(&[("a", 0, 0, &long), ("b", 0, 0, &[1])]);
        assert_eq!(client.ask(sent).await?.code(), "ok");
        until("BulkOrder", || orders(&fake).len() == 1).await?;
        assert_eq!(archived(&fake, "a")?.len(), long.len());
        let sent = request(&[("a", 8, 87, &[2])]);
        assert_eq!(client.ask(sent).await?.code(), "ok");
        one.crash();
        assert_eq!(orders(&fake).len(), 1);

        one.start(waiting(Duration::from_millis(20))).await?;
        until("the rest", || orders(&fake).len() == 3).await?;
        let sent = request(&[("b", 1, 1, &[3])]);
        assert_eq!(one.client().await?.ask(sent).await?.code(), "ok");
        until("a later one", || orders(&fake).len() == 4).await?;
        one.crash();
        assert_eq!(anchors(&fake), 0);
        let all = BTreeMap::from([("a", [long, vec![2]].concat()), ("b", vec![1, 3])]);
        check_readable(&fake, &all)?;
        check_index(&one.bucket, &fake).await?;
        // The bucket alone tells what each event left its Flow at.
        let index = timeline::recover(&Site::new(&one.bucket, Reservoir::Jet)).await?;
        for (flow, raised, count) in [("a", 8, 9u64), ("b", 1, 2)] {
            let revision = index.flow(flow)?.context("no Flow")?.revision;
            for n in 1..=count + 2 {
                let at = n.into();
                let found = flow_orders::strength_at(&one.bucket, flow, &revision, &at).await?;
                let expected = if n < raised { &[] } else { STRENGTH };
                let expected = (n <= count).then_some(expected);
                assert_eq!(found.as_deref(), expected, "event {n} of {flow}");
            }
        }
        Ok(())
    })
}

/// A server that starts after another crashed finishes its BulkOrder, whether that was
/// planned, uploaded or recorded.
#[test]
fn restarts_finish_bulk_orders_between_backups() -> Result<()> {
    let crash = |step: usize, lands: bool| {
        with_servers(async |fake, mut one, _two| {
            one.start(settings()).await?;
            let sent = request(&[("a", 0, 0, &[1, 2])]);
            assert_eq!(one.client().await?.ask(sent).await?.code(), "ok");
            one.crash();
            let hurried = || Settings {
                flow_order_max_age: Duration::from_millis(20),
                ..settings()
            };
            let mut writes = 0;
            one.when(move |held| {
                writes += usize::from(held.kind == Kind::PutNew);
                if held.kind == Kind::PutNew && writes == step + 1 {
                    Action::Hold
                } else {
                    Action::Serve
                }
            });
            one.start(hurried()).await?;
            let held = one.held().await;
            assert_eq!(is_order(&held.key), step == 1, "{}", held.key);
            if lands {
                drop(held.land().await);
            }
            one.crash();
            one.when(|_| Action::Serve);
            one.start(hurried()).await?;
            // The request's, and those that plan the BulkOrder and record it.
            let events = Reservoir::Jet.timeline();
            let events = || {
                let store = fake.store();
                let keys = store.objects.keys();
                keys.filter(|key| key.starts_with(&events)).count()
            };
            until("a recorded BulkOrder", || events() == 3).await?;
            one.crash();
            assert_eq!(orders(&fake).len(), 1);
            assert_eq!(check_index(&one.bucket, &fake).await?, 0);
            check_readable(&fake, &BTreeMap::from([("a", vec![1, 2])]))
        })
        .with_context(|| format!("write {step}, lands: {lands}"))
    };
    std::thread::scope(|scope| {
        let cases = (0..3).flat_map(|step| [(step, false), (step, true)]);
        let cases = cases.map(|(step, lands)| scope.spawn(move || crash(step, lands)));
        let cases: Vec<_> = cases.collect();
        let mut cases = cases.into_iter();
        cases.try_for_each(|case| case.join().expect("case panicked"))
    })
}

/// The Jet's own BulkOrders are made of what its server has on disk.
#[test]
fn the_analogue_needs_no_event_from_s3() -> Result<()> {
    with_servers(async |fake, mut one, _two| {
        let archiving = analogue::Config {
            target_bytes: 1,
            max_age: Duration::from_millis(20),
        };
        one.start(Settings {
            analogue: archiving,
            ..settings()
        })
        .await?;
        let mut client = one.client().await?;
        for n in 0..3 {
            let sent = request(&[("a", n, n, &[n + 1])]);
            assert_eq!(client.ask(sent).await?.code(), "ok");
        }
        // The events that are archived, each Milestone's once.
        let archived = || {
            let mut found = BTreeMap::new();
            for (key, object) in &fake.store().objects {
                let Ok(order) = analogue::Order::from_key(&Reservoir::Jet.analogue(), key) else {
                    continue;
                };
                assert!(object.checked, "no Content-MD5 for {key}");
                let index = analogue::decode(&object.bytes, &order).unwrap();
                for n in 0..index.ends.len() {
                    let event = object.bytes[index.boundary(n)..index.ends[n]].to_vec();
                    assert!(found.insert(&order.lowest + n, event).is_none());
                }
            }
            found
        };
        until("BulkOrders", || archived().len() == 3).await?;
        for (milestone, bytes) in archived() {
            let key = timeline::key(Reservoir::Jet, &milestone)?;
            let store = fake.store();
            assert_eq!(event::trim_margins(&store.objects[&key].bytes)?, bytes);
        }
        let events = Reservoir::Jet.timeline();
        let got = fake.store().got.clone();
        assert!(!got.iter().any(|key| key.starts_with(&events)), "{got:?}");
        Ok(())
    })
}

/// Backups wait for every BulkOrder, though clients do not; what was planned keeps its
/// place while later events arrive.
#[test]
fn backups_wait_for_every_bulk_order() -> Result<()> {
    with_servers(async |fake, mut one, _two| {
        let (tries, tried) = watch::channel(0);
        one.when(move |held| {
            if held.kind == Kind::PutNew && held.key.starts_with("userspace/flows/a/") {
                tries.send_modify(|tries| *tries += 1);
                Action::Fail { store: false }
            } else {
                Action::Serve
            }
        });
        one.start(backing_up()).await?;
        let mut client = one.client().await?;
        let sent = request(&[("a", 0, 0, &[1, 2, 3]), ("b", 0, 0, &[4])]);
        assert_eq!(client.ask(sent).await?.code(), "ok");
        until("tries", || *tried.borrow() > 1).await?;
        let sent = request(&[("a", 3, 3, &[5]), ("b", 1, 4, &[6])]);
        assert_eq!(client.ask(sent).await?.code(), "ok");
        let before = *tried.borrow();
        until("later tries", || *tried.borrow() > before + 1).await?;
        assert_eq!(anchors(&fake), 0);
        let all = BTreeMap::from([("a", vec![1, 2, 3, 5]), ("b", vec![4, 6])]);
        check_readable(&fake, &all)?;

        one.when(|_| Action::Serve);
        until("anchor", || anchors(&fake) > 0).await?;
        until("BulkOrders", || archived(&fake, "a").unwrap().len() == 4).await?;
        // It had every event on disk.
        let events = Reservoir::Jet.timeline();
        let got = fake.store().got.clone();
        assert!(!got.iter().any(|key| key.starts_with(&events)), "{got:?}");
        one.crash();
        check_readable(&fake, &all)?;
        check_index(&one.bucket, &fake).await?;
        let first = orders(&fake).into_keys().rfind(|key| key.contains("/a/"));
        let first = first.context("no BulkOrder")?;
        let at = first.find("/analogue/").unwrap() + "/analogue/".len();
        let order = analogue::Order::from_key(&first[..at], &first)?;
        assert_eq!((order.lowest, order.highest), (1u8.into(), 4u8.into()));
        Ok(())
    })
}
