//! The RSocket endpoint end to end: clients over TCP, and what their events come to in an
//! in-process S3 whose requests the test decides.
use super::*;
use crate::fake_s3::{Fake, Gate, Held, Kind};
use axum::{body::to_bytes, http::Request as WebRequest};
use base64::Engine;
use basinsync::{
    analogue, checksum,
    deltaflow::{Append, Leases, Position, encode},
    envbuf,
};
use basinsync_rsocket::socket::NoResponder;
use std::{collections::BTreeMap, sync::Mutex};
use tokio::runtime::Runtime;
use tower::ServiceExt;

pub(crate) const PATIENCE: Duration = Duration::from_secs(20);
const BASIN: &str = "kernelspace/basin/";
const EVENTS: &str = "kernelspace/basin/timeline/";
const FLOWS: &str = "userspace/flows/";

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

fn is_event(held: &Held) -> bool {
    held.kind == Kind::PutNew && held.key.starts_with(EVENTS)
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
        archive: analogue::Config {
            target_bytes: 1 << 20,
            max_age: Duration::ZERO,
        },
        status_probe_max_age: Duration::from_secs(3600),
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
        positive(&self.timelines["basin"].milestone)
    }
}

fn positive(lexidecimal: &str) -> BigUint {
    let decoded = basinsync::lexidecimal::decode(lexidecimal).unwrap();
    decoded.to_biguint().unwrap()
}

pub(crate) struct Client {
    pub(crate) socket: RSocket,
    channel: Option<(Sender, Receiver)>,
}
impl Client {
    pub(crate) async fn connect(address: SocketAddr) -> Result<Self> {
        let setup = Setup::default();
        let url = format!("ws://{address}/api/v0/rsocket");
        let limits = Limits::default();
        let socket = websocket::connect(&url, &setup, limits, NoResponder).await?;
        Ok(Self {
            socket,
            channel: None,
        })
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
/// What every delta leaves its Flow at, and the only leases that it relies on.
pub(crate) const STRENGTH: &[u8] = b"strength";
fn leases() -> Leases {
    Leases {
        min: STRENGTH.into(),
        max: STRENGTH.into(),
    }
}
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
                strength: STRENGTH.into(),
                leases: (!events.is_empty()).then(leases),
            };
            (flow.to_owned(), append)
        })
        .collect();
    encode(&appends).unwrap()
}

/// The only origin whose pages may connect.
pub(crate) const LISTED: &str = "https://app.example";

/// A server that runs what the binary does, in a runtime of its own, so that a crash drops
/// every task.
pub(crate) struct Server {
    pub(crate) fake: Arc<Fake>,
    pub(crate) name: String,
    policy: Arc<Mutex<Policy>>,
    inspect: Inspector,
    held: mpsc::UnboundedReceiver<Held>,
    pub(crate) settings: Settings,
    process: Option<Process>,
}
/// Sees each request that is to be decided.
type Inspector = Arc<Mutex<Box<dyn FnMut(&Held) + Send>>>;
pub(crate) struct Process {
    runtime: Runtime,
    pub(crate) running: Running,
    address: SocketAddr,
}

impl Server {
    fn new(fake: &Arc<Fake>, (name, mut gate): Gate) -> Self {
        let policy: Arc<Mutex<Policy>> = Arc::new(Mutex::new(Box::new(|_| Action::Serve)));
        let (hold, held) = mpsc::unbounded_channel();
        let decide = policy.clone();
        let inspect: Inspector = Arc::new(Mutex::new(Box::new(|_| {})));
        let inspector = inspect.clone();
        tokio::spawn(async move {
            while let Some(request) = gate.recv().await {
                (inspector.lock().unwrap())(&request);
                let action = (decide.lock().unwrap())(&request);
                match action {
                    Action::Serve => drop(request.serve()),
                    Action::Fail { store } => drop(request.fail(store)),
                    Action::Hold => drop(hold.send(request)),
                }
            }
        });
        Self {
            fake: fake.clone(),
            name,
            policy,
            inspect,
            held,
            settings: settings(),
            process: None,
        }
    }
    pub(crate) fn when(&self, policy: impl FnMut(&Held) -> Action + Send + 'static) {
        *self.policy.lock().unwrap() = Box::new(policy);
    }
    /// See every request, whatever is decided of it.
    pub(crate) fn inspect(&self, inspect: impl FnMut(&Held) + Send + 'static) {
        *self.inspect.lock().unwrap() = Box::new(inspect);
    }
    pub(crate) fn serve(&self) {
        self.when(|_| Action::Serve);
    }
    pub(crate) fn hold_events(&self) {
        self.when(|held| match is_event(held) {
            true => Action::Hold,
            false => Action::Serve,
        });
    }
    pub(crate) async fn held(&mut self) -> Held {
        let held = timeout(PATIENCE, self.next_held()).await;
        held.expect("no request to hold")
    }
    /// Everything that is held by now.
    pub(crate) fn all_held(&mut self) -> Vec<Held> {
        std::iter::from_fn(|| self.held.try_recv().ok()).collect()
    }
    pub(crate) fn bucket(&self) -> Bucket {
        self.fake.bucket(&self.name)
    }
    /// The same, however long that takes, beside something else that ends.
    pub(crate) async fn next_held(&mut self) -> Held {
        self.held.recv().await.unwrap()
    }

    pub(crate) async fn start(&mut self) -> Result<()> {
        let runtime = tokio::runtime::Builder::new_multi_thread()
            .worker_threads(2)
            .enable_all()
            .build()?;
        let bucket = Box::new(self.bucket());
        let settings = self.settings.clone();
        let started = runtime.spawn(async move {
            let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await?;
            let address = listener.local_addr()?;
            let recorder = metrics_exporter_prometheus::PrometheusBuilder::new().build_recorder();
            let plan = Plan {
                recovery: Default::default(),
                heap_limits: Default::default(),
                settings,
                origins: Arc::new([LISTED.into()]),
                metrics: recorder.handle(),
            };
            let running = crate::start(bucket, plan).await?;
            tokio::spawn(axum::serve(listener, running.router.clone()).into_future());
            Ok::<_, anyhow::Error>((running, address))
        });
        let started = async { timeout(PATIENCE, started).await?? }.await;
        let (running, address) = match started {
            Ok(started) => started,
            Err(error) => {
                // Dropping it here would panic, and hide why.
                runtime.shutdown_background();
                return Err(error);
            }
        };
        self.process = Some(Process {
            runtime,
            running,
            address,
        });
        Ok(())
    }
    /// Start with other settings.
    pub(crate) async fn start_with(&mut self, settings: Settings) -> Result<()> {
        self.settings = settings;
        self.start().await
    }
    pub(crate) fn process(&self) -> &Process {
        self.process.as_ref().expect("server not running")
    }
    pub(crate) fn crash(&mut self) {
        if let Some(process) = self.process.take() {
            process.runtime.shutdown_background();
        }
        while self.held.try_recv().is_ok() {}
    }
    /// Stop as when told to.
    pub(crate) async fn stop(&mut self) -> Result<()> {
        let process = self.process.take().context("not running")?;
        let drained = timeout(PATIENCE, process.running.drain()).await;
        process.runtime.shutdown_background();
        drained?
    }
    pub(crate) fn milestone(&self) -> BigUint {
        let published = &self.process().running.app.published;
        published.borrow().milestone().clone()
    }

    /// Ask the API, as a task that outlives this server's process.
    pub(crate) fn ask(
        &self,
        method: &str,
        target: &str,
        kind: &str,
        body: Vec<u8>,
    ) -> tokio::task::JoinHandle<Result<(u16, serde_json::Value)>> {
        let request = WebRequest::builder()
            .method(method)
            .uri(target)
            .header("content-type", kind);
        let request = request.body(Body::from(body)).unwrap();
        let router = self.process().running.router.clone();
        tokio::spawn(async move {
            // Some stay open while other servers start and work.
            let Ok(response) = timeout(PATIENCE * 3, router.oneshot(request)).await?;
            let status = response.status().as_u16();
            let body = to_bytes(response.into_body(), usize::MAX).await?;
            Ok((status, serde_json::from_slice(&body).unwrap_or_default()))
        })
    }
    /// Create `flow` by its first commit.
    pub(crate) fn commit(
        &self,
        flow: &str,
    ) -> tokio::task::JoinHandle<Result<(u16, serde_json::Value)>> {
        self.commit_blob(flow, &format!("blob of {flow}"))
    }
    fn commit_blob(
        &self,
        flow: &str,
        blob: &str,
    ) -> tokio::task::JoinHandle<Result<(u16, serde_json::Value)>> {
        self.commit_covering(flow, 1, blob, 0)
    }
    pub(crate) fn commit_covering(
        &self,
        flow: &str,
        viewpoint: u64,
        blob: &str,
        covers: u64,
    ) -> tokio::task::JoinHandle<Result<(u16, serde_json::Value)>> {
        let digest = base64::prelude::BASE64_STANDARD.encode(Sha384::digest(blob));
        let details = serde_json::json!({
            "flow": flow, "viewpoint": format!("0x{viewpoint:x}"), "edges": [],
            "sha384": format!("0%{digest}"), "covers": format!("0x{covers:x}"),
        });
        let part = |name, body: &str| {
            format!("--X\r\ncontent-disposition: form-data; name=\"{name}\"\r\n\r\n{body}\r\n")
        };
        let body = part("details", &details.to_string()) + &part("blob", blob) + "--X--\r\n";
        let kind = "multipart/form-data; boundary=X";
        self.ask("PUT", "/api/v0/epilogue", kind, body.into())
    }
    pub(crate) async fn commits(&self, flow: &str) -> Result<()> {
        let (status, body) = self.commit(flow).await??;
        anyhow::ensure!(status == 201, "{} on {flow}: {status} {body}", self.name);
        Ok(())
    }
    pub(crate) fn status(
        &self,
        flow: &str,
    ) -> tokio::task::JoinHandle<Result<(u16, serde_json::Value)>> {
        let target = format!("/api/v0/epilogue/status?flow={flow}");
        self.ask("GET", &target, "", vec![])
    }
    pub(crate) async fn client(&self) -> Result<Client> {
        Client::connect(self.process().address).await
    }
}
impl Drop for Server {
    fn drop(&mut self) {
        self.crash();
    }
}

/// Commit to a Flow as some other server.
pub(crate) async fn commit(bucket: &Bucket, flow: &str) -> Result<()> {
    let state = timeline::recover(bucket).await?;
    let prefix = state.prefix();
    let marker = Marker {
        covers: "0".into(),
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
    prepared.publish(bucket, &prefix).await?;
    Ok(())
}

/// Reserve a node for a Flow as some other server.
async fn reserve(bucket: &Bucket, flow: &str) -> Result<()> {
    let state = timeline::recover(bucket).await?;
    let prefix = state.prefix();
    let node = serde_json::json!({ "roots": [0], "auth": [0, 0, "0*"], "length": 0, "edges": [] });
    let stage = serde_json::json!([0, "stage", { "flow": flow, "viewpoint": "0x1" }]);
    let request = serde_json::json!({ "retainers": [stage], "nodes": [node] }).to_string();
    let request = basinsync::heap::Request::parse(request.as_bytes(), &Default::default()).unwrap();
    let (prepared, _) = state.into_stager().prepare_heap(&request)?;
    prepared.unwrap().publish(bucket, &prefix).await?;
    Ok(())
}

/// Two servers, and one S3 that has Flows `a` and `b`, where the test decides requests on
/// what the servers write but nodes.
pub(crate) fn with_servers<F: Future<Output = Result<()>>>(
    test: impl FnOnce(Arc<Fake>, Server, Server) -> F,
) -> Result<()> {
    let runtime = Runtime::new()?;
    let (fake, mut gates) = Fake::start(&runtime, &[BASIN, FLOWS], &["one", "two"]);
    let fake = Arc::new(fake);
    runtime.block_on(async {
        let [one, two] = ["one", "two"].map(|name| Server::new(&fake, gates.remove(name).unwrap()));
        for flow in ["a", "b"] {
            commit(&two.bucket(), flow).await?;
        }
        let unarchived = Arc::<Mutex<Vec<String>>>::default();
        for server in [&one, &two] {
            let (fake, unarchived) = (fake.clone(), unarchived.clone());
            server.inspect(move |held| {
                if is_event(held) {
                    let missing = unarchived_by(&fake, &held.body).unwrap();
                    unarchived.lock().unwrap().extend(missing);
                }
            });
        }
        test(fake.clone(), one, two).await?;
        assert_eq!(*unarchived.lock().unwrap(), Vec::<String>::new());
        Ok(())
    })
}

/// A client need not await replies: each request sees those before it, whether
/// accepted or not, and one that fails changes nothing and leaves the channel open.
#[test]
fn pipelined_requests_are_answered_in_order() -> Result<()> {
    with_servers(async |_, mut one, _two| {
        one.start().await?;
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
        one.start().await?;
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
            leases: Some(leases()),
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
        one.start().await?;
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
        one.start().await?;
        two.start().await?;
        let (mut first, mut second) = (one.client().await?, two.client().await?);
        let created = request(&[("c", 0, 0, &[1])]);
        assert_eq!(first.ask(created.clone()).await?.code(), "flow_not_found");
        reserve(&two.bucket(), "c").await?;
        assert_eq!(first.ask(created).await?.code(), "ok");

        // Nothing told the second server; null feeds alone create no event to prove it.
        let stale = second.ask(request(&[("c", 0, 0, &[])])).await?;
        assert_eq!(stale.code(), "conflict");
        assert_eq!(stale.latest()["c"], at(1, 1));
        assert_eq!(second.ask(request(&[("c", 1, 1, &[])])).await?.code(), "ok");

        // The first server's event lands, and before it hears so the second
        // appends another, and a third creates a Flow. Null feeds that follow must see all.
        one.hold_events();
        first.send(request(&[("c", 1, 1, &[2])])).await?;
        let landed = one.held().await.land().await;
        assert_eq!(
            second.ask(request(&[("c", 2, 2, &[3])])).await?.code(),
            "ok"
        );
        reserve(&two.bucket(), "d").await?;
        first.send(request(&[("c", 2, 2, &[])])).await?;
        first.send(request(&[("d", 0, 0, &[])])).await?;
        // Give a server that would answer early the time to.
        tokio::time::sleep(Duration::from_millis(200)).await;
        drop(landed);
        assert_eq!(first.answer().await?.unwrap().code(), "ok");
        let behind = first.answer().await?.unwrap();
        assert_eq!(behind.code(), "conflict");
        assert_eq!(behind.latest()["c"], at(3, 3));
        assert_eq!(first.answer().await?.unwrap().code(), "ok");
        Ok(())
    })
}

/// A server that loses a race answers `stopped`, and closes.
#[test]
fn a_server_that_loses_a_race_stops() -> Result<()> {
    with_servers(async |_, mut one, mut two| {
        one.start().await?;
        two.start().await?;
        let (mut first, mut second) = (one.client().await?, two.client().await?);
        let mut idle = one.client().await?;
        assert_eq!(idle.ask(request(&[("b", 0, 0, &[])])).await?.code(), "ok");

        one.hold_events();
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
        timeout(PATIENCE, one.process().running.failed()).await?;
        assert!(one.stop().await.is_err(), "nothing failed");
        timeout(PATIENCE, first.socket.closed()).await?.ok();
        timeout(PATIENCE, idle.socket.closed()).await?.ok();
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
            one.start().await?;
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
            one.crash();
            one.serve();
            one.start().await?;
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

/// Told to stop, a server answers what it had taken and ends its channels.
#[test]
fn a_server_told_to_stop_finishes_what_it_took() -> Result<()> {
    with_servers(async |_, mut one, _two| {
        one.start().await?;
        let (mut client, mut idle) = (one.client().await?, one.client().await?);
        assert_eq!(idle.ask(request(&[("b", 0, 0, &[])])).await?.code(), "ok");
        one.hold_events();
        client.send(request(&[("a", 0, 0, &[1])])).await?;
        let last = one.held().await;
        let clients = async {
            assert!(
                idle.answer().await?.is_none(),
                "an idle channel stayed open"
            );
            last.serve();
            assert_eq!(client.answer().await?.unwrap().code(), "ok");
            assert!(client.answer().await?.is_none());
            anyhow::Ok(())
        };
        let (stopped, answered) = tokio::join!(one.stop(), clients);
        stopped.and(answered)
    })
}

/// Channels that wait for room in the queue learn of the stop too, rather than being cut
/// off by it later.
#[test]
fn a_busy_server_told_to_stop_ends_every_channel() -> Result<()> {
    with_servers(async |_, mut one, _two| {
        one.start().await?;
        let mut clients = vec![];
        for _ in 0..16 {
            let mut client = one.client().await?;
            client.ask(request(&[("a", 0, 0, &[])])).await?;
            clients.push(client);
        }
        one.hold_events();
        let mut channels = tokio::task::JoinSet::new();
        for mut client in clients {
            channels.spawn(async move {
                for _ in 0..8 {
                    // Fails once the server takes no more.
                    if client.send(request(&[("a", 0, 0, &[1])])).await.is_err() {
                        break;
                    }
                }
                while client.answer().await?.is_some() {}
                Ok::<_, anyhow::Error>(())
            });
        }
        let queue = one.process().running.app.queue.clone();
        until("a full queue", || queue.capacity() == 0).await?;
        // Let channels reach it.
        tokio::time::sleep(Duration::from_millis(50)).await;
        let held = one.held().await;
        one.serve();
        let rest = one.all_held();
        let clients = async {
            for held in [held].into_iter().chain(rest) {
                held.serve();
            }
            while let Some(ended) = channels.join_next().await {
                ended??;
            }
            anyhow::Ok(())
        };
        let (stopped, answered) = tokio::join!(one.stop(), clients);
        stopped.and(answered)
    })
}

pub(crate) type Events = Vec<Vec<u8>>;
/// How many events there are up to each BulkOrder's last, and that one's id.
pub(crate) type Ends = Vec<(usize, Vec<u8>)>;

/// A Flow's archived events, from Milestone one to the first gap, read as `docs/` has
/// clients do.
fn archived(fake: &Fake, flow: &str) -> Result<Events> {
    Ok(bulk_orders(fake, flow, vec![])?.0)
}
/// The same, and where each BulkOrder ends. The events of `found` may have none.
pub(crate) fn bulk_orders(fake: &Fake, flow: &str, mut found: Events) -> Result<(Events, Ends)> {
    let mut ends = vec![];
    let gone = found.concat();
    let (mut coordinate, mut crc32c) = (gone.len(), checksum::append(0, &gone));
    let gone = found.len().into();
    // Complemented Milestones sort latest first.
    for (key, object) in fake.store().objects.iter().rev() {
        let Some((id, _)) = key.strip_prefix(FLOWS).and_then(|key| key.split_once('/')) else {
            continue;
        };
        let Some(at) = key.find("/analogue/").filter(|_| id == flow) else {
            continue;
        };
        let order = analogue::Order::from_key(&key[..at + "/analogue/".len()], key)?;
        if order.lowest <= gone {
            continue;
        }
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

/// What an event appends to each Flow, after which Milestone.
fn appended(fake: &Fake, milestone: u64) -> Result<Option<Vec<(String, BigUint, Events)>>> {
    let key = timeline::key(&milestone.into())?;
    let store = fake.store();
    let Some(object) = store.objects.get(&key) else {
        return Ok(None);
    };
    let event::Entry::Wal { commands, .. } = event::decode_entry(&object.bytes)? else {
        bail!("not a journaled edit");
    };
    let requests = commands.iter().filter_map(|(_, command)| match command {
        event::Command::Deltaflow(request) => Some(request),
        event::Command::Commit(_) => None,
    });
    let appends = requests.flat_map(Request::appends);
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
/// without any event that a backup covers.
fn check_readable(fake: &Fake, flows: &BTreeMap<&str, Vec<u64>>) -> Result<()> {
    let covered = covered(fake).first().copied().unwrap_or(0);
    for (flow, events) in flows {
        let (mut found, ends) = bulk_orders(fake, flow, vec![])?;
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

/// What lacks an event that this event's `commitkernel` covers: Flows by their BulkOrders, and
/// the Basin by its own, if it has any.
fn unarchived_by(fake: &Fake, bytes: &[u8]) -> Result<Vec<String>> {
    let event::Entry::Wal { kernels, .. } = event::decode_entry(bytes)? else {
        bail!("not a journaled edit");
    };
    let mut needed = BTreeMap::<String, usize>::new();
    let mut covered = 0u64;
    for kernel in kernels {
        covered = kernel.graph.milestone.parse()?;
        for milestone in 1..=covered {
            for (flow, _, events) in appended(fake, milestone)?.context("no event")? {
                *needed.entry(flow).or_default() += events.len();
            }
        }
    }
    let mut missing = vec![];
    let own = analogue(fake)?;
    if covered > 0 && !own.is_empty() && !own.contains_key(&covered.into()) {
        missing.push(format!("the Basin: {} of {covered}", own.len()));
    }
    for (flow, needed) in needed {
        let found = archived(fake, &flow)?.len();
        if found < needed {
            missing.push(format!("{flow}: {found} of {needed}"));
        }
    }
    Ok(missing)
}

/// Flow BulkOrders in the bucket, and their ETags.
pub(crate) fn orders(fake: &Fake) -> BTreeMap<String, String> {
    let store = fake.store();
    let found = store.objects.iter().filter(|(key, _)| is_order(key));
    found.map(|(k, o)| (k.clone(), o.etag.clone())).collect()
}
pub(crate) fn is_order(key: &str) -> bool {
    key.starts_with(FLOWS) && key.contains("/analogue/")
}

/// Check that the published index names every BulkOrder there is, and the ETag of each
/// it calls complete. Returns how many it does not.
async fn check_index(bucket: &Bucket, fake: &Fake) -> Result<usize> {
    let state = timeline::recover(bucket).await?;
    let mut found = orders(fake);
    let mut unfinished = 0;
    for planned in state.bulk_orders()? {
        let revision = state.flow_revision(&planned.flow)?.context("no Flow")?;
        let prefix = flow_orders::prefix(&planned.flow, &revision);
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
    let prefix = "kernelspace/basin/epilogue/";
    let store = fake.store();
    let backups = store.objects.iter().filter(|(k, _)| k.starts_with(prefix));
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
        one.start().await?;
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
            archive: analogue::Config {
                target_bytes: event(1).len() + 1,
                max_age: PATIENCE,
            },
            ..backing_up()
        };
        one.start_with(backing_up()).await?;
        let crashed = tokio::select! {
            held = one.next_held() => Some(held),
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
        one.serve();
        check_readable(&fake, &sent)?;
        check_index(&one.bucket(), &fake).await?;
        let before = orders(&fake);
        one.start_with(backing_up()).await?;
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
        assert_eq!(check_index(&one.bucket(), &fake).await?, 0);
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
        one.start().await?;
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
        one.start_with(backing_up()).await?;
        until("retry", || *tried.borrow() > 2).await?;
        assert_eq!(anchors(&fake), 0);
        Ok(())
    })
}

/// Without any backup, events reach a BulkOrder once their Flow has enough of them.
#[test]
fn events_reach_bulk_orders_between_backups() -> Result<()> {
    with_servers(async |fake, mut one, _two| {
        let mut waiting = settings();
        waiting.archive.target_bytes = event(80).len() * 3;
        one.start_with(waiting).await?;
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
        assert_eq!((orders(&fake).len(), anchors(&fake)), (1, 0));
        let all = BTreeMap::from([("a", [long, vec![2]].concat()), ("b", vec![1])]);
        check_readable(&fake, &all)?;
        check_index(&one.bucket(), &fake).await?;
        Ok(())
    })
}

/// A server that starts after another crashed finishes its BulkOrder, whether that was
/// planned, uploaded or recorded.
#[test]
fn restarts_finish_bulk_orders_between_backups() -> Result<()> {
    let crash = |step: usize, lands: bool| {
        with_servers(async |fake, mut one, _two| {
            one.start().await?;
            let before = usize::try_from(one.milestone())?;
            let sent = request(&[("a", 0, 0, &[1, 2])]);
            assert_eq!(one.client().await?.ask(sent).await?.code(), "ok");
            one.crash();
            let mut writes = 0;
            one.when(move |held| {
                writes += usize::from(held.kind == Kind::PutNew);
                if held.kind == Kind::PutNew && writes == step + 1 {
                    Action::Hold
                } else {
                    Action::Serve
                }
            });
            one.start_with(hurried()).await?;
            let held = one.held().await;
            assert_eq!(is_order(&held.key), step == 1, "{}", held.key);
            if lands {
                drop(held.land().await);
            }
            one.crash();
            one.serve();
            one.start_with(hurried()).await?;
            // The request's, and those that plan the BulkOrder and record it.
            let events = || {
                let store = fake.store();
                let keys = store.objects.keys();
                keys.filter(|key| key.starts_with(EVENTS)).count()
            };
            until("a recorded BulkOrder", || events() == before + 3).await?;
            one.crash();
            assert_eq!(orders(&fake).len(), 1);
            assert_eq!(check_index(&one.bucket(), &fake).await?, 0);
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

/// Settings under which events soon get a BulkOrder.
fn hurried() -> Settings {
    let mut settings = settings();
    settings.archive.target_bytes = 1;
    settings
}

/// The Basin's events that its own BulkOrders have, each Milestone's once.
fn analogue(fake: &Fake) -> Result<BTreeMap<BigUint, Vec<u8>>> {
    let mut found = BTreeMap::new();
    for (key, object) in &fake.store().objects {
        let Ok(order) = analogue::Order::from_key("kernelspace/basin/analogue/", key) else {
            continue;
        };
        assert!(object.checked, "no Content-MD5 for {key}");
        let index = analogue::decode(&object.bytes, &order)?;
        for n in 0..index.ends.len() {
            let event = object.bytes[index.boundary(n)..index.ends[n]].to_vec();
            assert!(found.insert(&order.lowest + n, event).is_none());
        }
    }
    Ok(found)
}
/// Without any backup, the Basin's own BulkOrders come to have every event, however few there
/// are, of what its server has on disk. Those that index them call for no more.
#[test]
fn the_analogue_needs_no_event_from_s3() -> Result<()> {
    with_servers(async |fake, mut one, _two| {
        let mut archiving = settings();
        archiving.archive.max_age = Duration::from_millis(20);
        one.start_with(archiving).await?;
        let mut client = one.client().await?;
        for n in 0..3 {
            let sent = request(&[("a", n, n, &[n + 1])]);
            assert_eq!(client.ask(sent).await?.code(), "ok");
        }
        let last = one.milestone();
        let has_all = || analogue(&fake).unwrap().contains_key(&last);
        until("BulkOrders", has_all).await?;
        let (mut before, mut since) = (last, std::time::Instant::now());
        until("end to them", || {
            let now = one.milestone();
            if now != before {
                (before, since) = (now, std::time::Instant::now());
            }
            since.elapsed() > Duration::from_millis(500)
        })
        .await?;
        for (milestone, bytes) in analogue(&fake)? {
            let key = timeline::key(&milestone)?;
            let store = fake.store();
            assert_eq!(event::trim_margins(&store.objects[&key].bytes)?, bytes);
        }
        check_unread(&fake, 2)
    })
}
/// Check that no server got an event after the first few, which others wrote.
fn check_unread(fake: &Fake, others: u32) -> Result<()> {
    let got = fake.store().got.clone();
    for key in got.iter().filter(|key| key.starts_with(EVENTS)) {
        assert!(timeline::from_key(key)? <= others.into(), "{got:?}");
    }
    Ok(())
}

/// Backups wait for every BulkOrder, though clients do not; what was planned keeps its
/// place while later events arrive.
#[test]
fn backups_wait_for_every_bulk_order() -> Result<()> {
    with_servers(async |fake, mut one, _two| {
        let (tries, tried) = watch::channel(0);
        one.when(move |held| {
            let of_a = held.key.starts_with("userspace/flows/a/") && is_order(&held.key);
            if held.kind == Kind::PutNew && of_a {
                tries.send_modify(|tries| *tries += 1);
                Action::Fail { store: false }
            } else {
                Action::Serve
            }
        });
        one.start_with(backing_up()).await?;
        let mut client = one.client().await?;
        let sent = request(&[("a", 0, 0, &[1, 2, 3]), ("b", 0, 0, &[4])]);
        assert_eq!(client.ask(sent).await?.code(), "ok");
        until("tries", || *tried.borrow() > 1).await?;
        // One may cover only what came before.
        let earlier = anchors(&fake);
        let sent = request(&[("a", 3, 3, &[5]), ("b", 1, 4, &[6])]);
        assert_eq!(client.ask(sent).await?.code(), "ok");
        let before = *tried.borrow();
        until("later tries", || *tried.borrow() > before + 1).await?;
        assert_eq!(anchors(&fake), earlier);
        let all = BTreeMap::from([("a", vec![1, 2, 3, 5]), ("b", vec![4, 6])]);
        check_readable(&fake, &all)?;

        one.serve();
        until("anchor", || anchors(&fake) > earlier).await?;
        until("BulkOrders", || archived(&fake, "a").unwrap().len() == 4).await?;
        // It had every event on disk.
        check_unread(&fake, 2)?;
        one.crash();
        check_readable(&fake, &all)?;
        check_index(&one.bucket(), &fake).await?;
        let first = orders(&fake).into_keys().rfind(|key| key.contains("/a/"));
        let first = first.context("no BulkOrder")?;
        let at = first.find("/analogue/").unwrap() + "/analogue/".len();
        let order = analogue::Order::from_key(&first[..at], &first)?;
        assert_eq!((order.lowest, order.highest), (1u8.into(), 4u8.into()));
        Ok(())
    })
}

/// A browser says which page connects, and only listed ones may.
#[test]
fn unlisted_pages_are_refused() -> Result<()> {
    with_servers(async |_, mut one, _two| {
        one.start().await?;
        for (origins, admitted) in [
            (&[][..], true),
            (&[LISTED], true),
            (&["https://app.example.evil"], false),
            (&["null"], false),
            (&[LISTED, "https://evil.example"], false),
        ] {
            let mut request = HttpRequest::builder()
                .uri("/api/v0/rsocket")
                .header("connection", "upgrade")
                .header("upgrade", "websocket")
                .header("sec-websocket-version", "13")
                .header("sec-websocket-key", "dGhlIHNhbXBsZSBub25jZQ==");
            for origin in origins {
                request = request.header(ORIGIN, *origin);
            }
            let router = one.process().running.router.clone();
            let Ok(response) = router.oneshot(request.body(Body::empty())?).await;
            let expected = if admitted { 101 } else { 403 };
            assert_eq!(response.status().as_u16(), expected, "{origins:?}");
        }
        Ok(())
    })
}
