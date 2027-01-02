//! Servers that follow each other over loopback, sharing an in-process S3 whose
//! every Timeline request the test decides. Each runs what the binary runs, in a
//! runtime of its own, so that a crash drops every task.
use super::*;
use crate::{
    fake_s3::{Fake, Gate, Held, Kind, Object},
    server_rsocket::{
        HELD_BYTES,
        tests::{
            Action, Client, PATIENCE, Policy, at, backing_up, commit, commit_as, id, request,
            settings,
        },
    },
};
use axum::{
    body::{Body, to_bytes},
    http::Request,
};
use base64::Engine;
use basinsync::{
    deltaflow::{Append, encode},
    envbuf, scratch,
};
use std::{
    collections::BTreeMap,
    sync::{
        Mutex,
        atomic::{AtomicUsize, Ordering},
    },
};
use tokio::{runtime::Runtime, time::timeout};
use tower::ServiceExt;

const EVENTS: &str = "kernelspace/basin/timeline/";
/// How long a leader may be out of reach.
const PATIENT: Duration = Duration::from_millis(500);

fn is_event(held: &Held) -> bool {
    held.kind == Kind::PutNew
}

pub(crate) struct Server {
    pub(crate) fake: Arc<Fake>,
    pub(crate) name: String,
    policy: Arc<Mutex<Policy>>,
    inspect: Inspector,
    /// The first administrator's key, if it has one.
    pub(crate) admin: Option<&'static str>,
    /// What its clients present.
    pub(crate) key: Option<String>,
    held: mpsc::UnboundedReceiver<Held>,
    /// Addresses to publish instead of its own.
    pub(crate) advertise: Vec<String>,
    /// Whether it has no endpoint, and so neither follows nor has followers.
    pub(crate) alone: bool,
    timeout: Duration,
    pub(crate) settings: Settings,
    process: Option<Process>,
}
/// Sees each request that is to be decided.
type Inspector = Arc<Mutex<Box<dyn FnMut(&Held) + Send>>>;
pub(crate) struct Process {
    runtime: Runtime,
    pub(crate) running: Running,
    presence: Option<Presence>,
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
            admin: None,
            key: None,
            held,
            advertise: vec![],
            alone: false,
            timeout: PATIENT,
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
    /// No Timeline request reaches the bucket.
    fn cut_off(&self) {
        self.when(|_| Action::Fail { store: false });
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
        let listen = Listen {
            address: "127.0.0.1:0".parse()?,
            advertise: self.advertise.clone(),
            relay: None,
        };
        let (alone, patience, settings) = (self.alone, self.timeout, self.settings.clone());
        let gate = basinsync::auth::Gate::new(self.admin)?;
        let started = runtime.spawn(async move {
            let presence = match alone {
                true => None,
                false => Some(Presence::start(listen, &bucket).await?),
            };
            let peers = presence.as_ref().map(|presence| {
                let peers = Peers {
                    endpoint: presence.endpoint.clone(),
                    timeout: patience,
                    ping: Duration::from_secs(1),
                };
                (presence, peers)
            });
            let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await?;
            let address = listener.local_addr()?;
            let recorder = metrics_exporter_prometheus::PrometheusBuilder::new().build_recorder();
            let plan = Plan {
                gate,
                recovery: Default::default(),
                heap_limits: Default::default(),
                settings,
                origins: Arc::new([LISTED.into()]),
                metrics: recorder.handle(),
            };
            let running = crate::start(bucket, peers, plan).await?;
            tokio::spawn(axum::serve(listener, running.router.clone()).into_future());
            Ok::<_, anyhow::Error>((running, presence, address))
        });
        let started = async { timeout(PATIENCE, started).await?? }.await;
        let (running, presence, address) = match started {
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
            presence,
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
        if let Some(presence) = process.presence {
            timeout(PATIENCE, presence.stop()).await?;
        }
        process.runtime.shutdown_background();
        drained?
    }
    pub(crate) fn leads(&self) -> bool {
        matches!(
            self.process().running.app.route.current().role,
            Role::Leading(_)
        )
    }
    pub(crate) fn follows(&self) -> bool {
        matches!(
            self.process().running.app.route.current().role,
            Role::Following(..)
        )
    }
    /// The endpoint that this server follows.
    fn leader(&self) -> Option<String> {
        let term = self.process().running.app.route.current();
        match term.role {
            Role::Following(..) => term.leader(),
            _ => None,
        }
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
        let request = Request::builder()
            .method(method)
            .uri(target)
            .header("content-type", kind);
        let request = match &self.key {
            Some(key) => request.header("authorization", format!("Bearer {key}")),
            None => request,
        };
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
            "leases": null,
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
    async fn has(&self, flow: &str) -> Result<bool> {
        let (status, body) = self.status(flow).await??;
        anyhow::ensure!(status == 200, "status of {flow}: {status} {body}");
        Ok(!body["latest"].is_null())
    }
    async fn healthy(&self) -> Result<bool> {
        Ok(self.ask("GET", "/health", "", vec![]).await??.0 == 200)
    }
    pub(crate) async fn client(&self) -> Result<Client> {
        Ok(Client::present(self.process().address, self.key.as_deref()).await?)
    }
    fn presence(&self) -> &Presence {
        let presence = self.process().presence.as_ref();
        presence.expect("a server without an endpoint")
    }
    fn endpoint(&self) -> String {
        self.presence().name.clone()
    }
    /// Who wrote each event, in order.
    fn writers(&self) -> Vec<String> {
        let store = self.fake.store();
        let events = store.objects.iter().rev();
        events
            .filter(|(key, _)| key.starts_with(EVENTS))
            .map(|(_, object)| object.writer.split('-').next().unwrap().to_owned())
            .collect()
    }
}
impl Drop for Server {
    fn drop(&mut self) {
        self.crash();
    }
}

pub(crate) async fn until(what: &str, mut done: impl FnMut() -> bool) -> Result<()> {
    crate::server_rsocket::tests::until(what, &mut done).await
}

/// The only origin whose pages may connect.
pub(crate) const LISTED: &str = "https://app.example";

/// Three servers, one S3, and Flows `a` and `b` that no server with an endpoint made.
pub(crate) fn with_servers<F: Future<Output = Result<()>>>(
    test: impl FnOnce([Server; 3]) -> F,
) -> Result<()> {
    with_servers_held_at(&[EVENTS], test)
}
/// The same, with requests on keys under these prefixes held.
pub(crate) fn with_servers_held_at<F: Future<Output = Result<()>>>(
    prefixes: &[&str],
    test: impl FnOnce([Server; 3]) -> F,
) -> Result<()> {
    let runtime = Runtime::new()?;
    let names = ["one", "two", "three"];
    let (fake, mut gates) = Fake::start(&runtime, prefixes, &names);
    let fake = Arc::new(fake);
    runtime.block_on(async {
        let servers = names.map(|name| Server::new(&fake, gates.remove(name).unwrap()));
        for flow in ["a", "b"] {
            commit(&fake.bucket(&servers[2].name), flow).await?;
        }
        test(servers).await
    })?;
    // Those killed leave notes, which every server that starts here would read.
    let (folder, endpoint) = (scratch::root()?, fake.endpoint());
    drop(runtime);
    for entry in std::fs::read_dir(folder)? {
        let path = entry?.path();
        let note = std::fs::read_to_string(path.join("endpoint.json")).unwrap_or_default();
        if note.contains(&format!("{endpoint}/")) {
            std::fs::remove_dir_all(path)?;
        }
    }
    Ok(())
}

/// A server that loses a race hands its own clients' requests, in order, to the
/// winner, and none of them learns of it.
#[test]
fn a_lost_race_only_changes_who_answers() -> Result<()> {
    with_servers(async |[mut one, mut two, _]| {
        one.start().await?;
        two.start().await?;
        // Nothing names a leader yet, so both lead.
        until("leaders", || one.leads() && two.leads()).await?;
        two.hold_events();
        let mut client = two.client().await?;
        client.send(request(&[("b", 0, 0, &[1])])).await?;
        // The second of its events may be on the way too, once the first is.
        let held = two.held().await;
        for n in 2..=3 {
            client.send(request(&[("b", n - 1, n - 1, &[n])])).await?;
        }
        let late = two.commit("late");
        one.commits("early").await?;
        let mut other = one.client().await?;
        assert_eq!(other.ask(request(&[("a", 0, 0, &[1])])).await?.code(), "ok");
        two.serve();
        held.serve();
        assert_eq!(late.await??.0, 201);
        for _ in 1..=3 {
            let answer = client.answer().await?.context("channel ended")?;
            assert_eq!(answer.code(), "ok");
        }
        assert!(two.follows() && one.leads());
        // The channel goes on, and conflicts come back whole.
        let stale = client.ask(request(&[("b", 1, 1, &[9])])).await?;
        assert_eq!(
            (stale.code(), stale.milestone() > 0u8.into()),
            ("conflict", true)
        );
        for server in [&one, &two] {
            assert!(server.has("early").await? && server.has("late").await?);
            assert!(!server.has("never").await? && server.healthy().await?);
        }
        assert_eq!(two.ask("GET", "/api/v0/nothing", "", vec![]).await??.0, 404);
        let writers = one.writers();
        assert!(writers.iter().all(|writer| writer != "two"), "{writers:?}");
        Ok(())
    })
}

/// Followers apply what the leader broadcasts without reading it from the bucket.
#[test]
fn followers_keep_up_from_updates_alone() -> Result<()> {
    with_servers(async |[mut one, mut two, _]| {
        one.start().await?;
        one.commits("first").await?;
        // A starting server asks for a leader before it writes.
        two.start().await?;
        until("a follower", || two.follows()).await?;
        until("its state", || two.milestone() == one.milestone()).await?;
        let reads = Arc::new(Mutex::new(0));
        let count = reads.clone();
        two.when(move |_| {
            *count.lock().unwrap() += 1;
            Action::Serve
        });
        for n in 0..5 {
            two.commits(&format!("flow-{n}")).await?;
        }
        until("its state", || two.milestone() == one.milestone()).await?;
        assert_eq!(*reads.lock().unwrap(), 0);
        let mut client = two.client().await?;
        let answer = client.ask(request(&[("flow-4", 0, 0, &[1])])).await?;
        assert_eq!(answer.code(), "ok");
        Ok(())
    })
}

/// Requests a dead leader left unanswered get no false answer, status is asked
/// again, and everything later waits for the next leader.
#[test]
fn a_follower_takes_over_from_a_dead_leader() -> Result<()> {
    with_servers(async |[mut one, mut two, _]| {
        one.start().await?;
        one.commits("first").await?;
        let mut setup = one.client().await?;
        assert_eq!(setup.ask(request(&[("a", 0, 0, &[1])])).await?.code(), "ok");
        two.start().await?;
        until("a follower", || two.follows()).await?;
        one.hold_events();
        let mut client = two.client().await?;
        let cut = two.commit("cut");
        let held = one.held().await;
        client.send(request(&[("a", 1, 1, &[2])])).await?;
        // The leader answers it only after the commit it has not published.
        let status = two.status("first");
        tokio::time::sleep(Duration::from_millis(50)).await;
        one.crash();
        drop(held);
        let (code, body) = cut.await??;
        assert_eq!((code, body["error"].as_str()), (503, Some("stopped")));
        assert_eq!(client.answer().await?.unwrap().code(), "stopped");
        assert!(client.answer().await?.is_none());
        client.renew();
        let next = two.commit("next");
        client.send(request(&[("a", 1, 1, &[2])])).await?;
        assert_eq!((status.await??.0, next.await??.0), (200, 201));
        assert_eq!(client.answer().await?.unwrap().code(), "ok");
        assert!(two.leads() && two.has("next").await? && !two.has("cut").await?);
        Ok(())
    })
}

/// A leader that fails without losing a race ends its followers' channels as its own.
#[test]
fn a_channel_ends_with_its_failed_leader() -> Result<()> {
    with_servers(async |[mut one, mut two, _]| {
        one.start().await?;
        one.commits("first").await?;
        let mut client = one.client().await?;
        assert_eq!(
            client.ask(request(&[("a", 0, 0, &[1])])).await?.code(),
            "ok"
        );
        two.start().await?;
        until("a follower", || two.follows()).await?;
        let mut client = two.client().await?;
        assert_eq!(
            client.ask(request(&[("b", 0, 0, &[1])])).await?.code(),
            "ok"
        );
        let nothing = Object {
            bytes: vec![],
            etag: "\"empty\"".into(),
            meta: vec![],
            writer: String::new(),
            checked: false,
        };
        let key = timeline::key(&(one.milestone() + 1u8))?;
        one.fake.store().objects.insert(key.clone(), nothing);
        client.send(request(&[("a", 1, 1, &[2])])).await?;
        assert_eq!(client.answer().await?.unwrap().code(), "stopped");
        // The follower would fail by it too, and end its channels for that.
        one.fake.store().objects.remove(&key);
        assert!(client.answer().await?.is_none());
        Ok(())
    })
}

/// A leader that is beaten sends its followers to the winner, and so does a follower
/// that is dialled, so that no one connects to any but the leader.
#[test]
fn losers_name_their_successor() -> Result<()> {
    with_servers(async |[mut one, mut two, mut three]| {
        for server in [&mut one, &mut two] {
            server.settings.status_probe_max_age = Duration::ZERO;
        }
        // Long enough not to find out that it is behind.
        three.settings.status_probe_max_age = PATIENCE * 10;
        one.start().await?;
        three.start().await?;
        assert!(three.has("a").await?);
        one.commits("first").await?;
        two.start().await?;
        until("a follower", || two.leader() == Some(one.endpoint())).await?;
        // An event of the third's, which the first finds in its way.
        let mut site = Site::new(&one.fake.bucket(&three.name));
        site.identity = Some(three.presence().identity());
        commit_as(&site, "raced").await?;
        two.when(|held| panic!("asked the bucket for {}", held.key));
        assert!(one.has("a").await?);
        let leader = Some(three.endpoint());
        until("redirection", || {
            one.leader() == leader && two.leader() == leader
        })
        .await?;
        two.serve();
        let (other, address) = stranger(&one).await?;
        let record = EndpointRecord {
            addresses: vec!["127.0.0.1:9".into()],
        };
        let bucket = one.fake.bucket(&one.name);
        record.write(&bucket, &other.id().to_string()).await?;
        let connection = other.connect(address, &alpn()).await?;
        let (mut send, mut recv) = connection.open_bi().await?;
        send.write_all(&Tuple::Subscribe.encode()?).await?;
        let answer = timeout(PATIENCE, Tuple::read(&mut recv)).await??;
        assert_eq!(answer, Some(Tuple::Redirect(leader)));
        // The third finds out now. Wherever that sends them all, they agree once each
        // has written: until then an idle server may think that it leads.
        for (server, flow) in [(&three, "last"), (&one, "later"), (&two, "latest")] {
            server.commits(flow).await?;
        }
        let agreed = || {
            let servers = [&one, &two, &three];
            let leading = servers.iter().find(|s| s.leads()).map(|s| s.endpoint());
            let others = servers.iter().filter(|s| !s.leads());
            leading.is_some()
                && others.clone().count() == 2
                && others.clone().all(|s| s.leader() == leading)
        };
        until("one leader", agreed).await?;
        assert!(two.has("last").await? && two.has("raced").await?);
        Ok(())
    })
}

/// Leadership passes along a chain of crashes, and a returning server follows.
#[test]
fn leaders_succeed_each_other() -> Result<()> {
    with_servers(async |[mut one, mut two, mut three]| {
        one.start().await?;
        one.commits("f0").await?;
        two.start().await?;
        three.start().await?;
        until("followers", || two.follows() && three.follows()).await?;
        one.crash();
        // Until they notice, what they forward has an unknown outcome.
        until("no leader", || !two.follows() && !three.follows()).await?;
        let (left, right) = (two.commit("f1"), three.commit("f2"));
        assert_eq!((left.await??.0, right.await??.0), (201, 201));
        until("one leader", || two.leads() != three.leads()).await?;
        one.start().await?;
        until("a follower", || one.follows()).await?;
        let (mut leader, follower) = match two.leads() {
            true => (two, three),
            false => (three, two),
        };
        until("a follower", || follower.follows()).await?;
        leader.crash();
        until("no leader", || !one.follows() && !follower.follows()).await?;
        let (left, right) = (one.commit("f3"), follower.commit("f4"));
        assert_eq!((left.await??.0, right.await??.0), (201, 201));
        for flow in ["f0", "f1", "f2", "f3", "f4"] {
            assert!(one.has(flow).await? && follower.has(flow).await?, "{flow}");
        }
        Ok(())
    })
}

/// A leader told to stop is succeeded at once, not after the timeout.
#[test]
fn a_leader_that_stops_cleanly_is_succeeded_at_once() -> Result<()> {
    with_servers(async |[mut one, mut two, _]| {
        two.timeout = PATIENCE * 10;
        one.start().await?;
        one.commits("first").await?;
        two.start().await?;
        until("a follower", || two.follows()).await?;
        let endpoint = EndpointRecord::key(&one.endpoint());
        assert!(one.fake.store().objects.contains_key(&endpoint));
        let mut first = true;
        one.when(
            move |held| match is_event(held) && std::mem::take(&mut first) {
                true => Action::Hold,
                false => Action::Serve,
            },
        );
        // Fill its pipeline, so that it also has requests it took but not prepared.
        let mut taken = vec![two.commit("taken-0")];
        let held = one.held().await;
        for flow in ["taken-1", "taken-2", "taken-3"] {
            taken.push(two.commit(flow));
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
        // While it drains, it answers what it took and leaves the rest to the next.
        let meanwhile = async {
            tokio::time::sleep(Duration::from_millis(200)).await;
            let late = two.commit("late");
            tokio::time::sleep(Duration::from_millis(200)).await;
            held.serve();
            late.await
        };
        let (stopped, late) = tokio::join!(one.stop(), meanwhile);
        stopped?;
        assert_eq!(late??.0, 201);
        for taken in taken {
            assert_eq!(taken.await??.0, 201);
        }
        assert!(!two.fake.store().objects.contains_key(&endpoint));
        assert!(two.leads());
        Ok(())
    })
}

/// A server that another took for dead, wrongly, makes itself known again.
#[test]
fn a_running_server_restores_its_endpoint() -> Result<()> {
    with_servers(async |[mut one, mut two, _]| {
        // So the second would not lead, however long it looked for the first.
        two.timeout = PATIENCE * 10;
        one.start().await?;
        one.commits("first").await?;
        let endpoint = EndpointRecord::key(&one.endpoint());
        let written = || Some(one.fake.store().objects.get(&endpoint)?.bytes.clone());
        let known = written();
        assert!(known.is_some());
        // Providers may not charge for a check that finds nothing new.
        until("a check", || {
            one.fake.store().unmodified.contains(&endpoint)
        })
        .await?;
        for _ in 0..2 {
            one.fake.store().objects.remove(&endpoint);
            until("the endpoint again", || written() == known).await?;
        }
        two.start().await?;
        until("a follower", || two.follows()).await?;
        assert!(one.leads());
        Ok(())
    })
}

/// A write that landed though its answer was lost is the leader's own.
#[test]
fn an_uncertain_write_is_repeated_until_it_is_known() -> Result<()> {
    with_servers(async |[mut one, mut two, _]| {
        // Longer than the writes fail, so the followers stay.
        one.timeout = PATIENCE;
        one.start().await?;
        one.commits("first").await?;
        two.start().await?;
        until("a follower", || two.follows()).await?;
        for store in [true, false] {
            let mut failures = 3;
            one.when(move |held| {
                if is_event(held) && failures > 0 {
                    failures -= 1;
                    return Action::Fail {
                        store: store && failures == 2,
                    };
                }
                Action::Serve
            });
            let flow = format!("stored-{store}");
            let commit = two.commit(&flow);
            if !store {
                let mut unhealthy = false;
                while !commit.is_finished() {
                    unhealthy |= !one.healthy().await?;
                    tokio::time::sleep(Duration::from_millis(5)).await;
                }
                assert!(unhealthy);
            }
            assert_eq!(commit.await??.0, 201);
            assert!(one.leads() && one.healthy().await? && one.has(&flow).await?);
        }
        Ok(())
    })
}

/// A leader that cannot write lets go of its followers, one of which leads. What
/// the first held is then applied once, by the second.
#[test]
fn a_leader_without_its_bucket_is_replaced() -> Result<()> {
    with_servers(async |[mut one, mut two, _]| {
        one.start().await?;
        one.commits("first").await?;
        two.start().await?;
        until("a follower", || two.follows()).await?;
        one.cut_off();
        let stuck = one.commit("stuck");
        until("a new leader", || two.leads()).await?;
        two.commits("next").await?;
        assert!(!one.healthy().await? && !stuck.is_finished());
        one.serve();
        assert_eq!(stuck.await??.0, 201);
        assert!(one.follows() && two.has("stuck").await? && one.healthy().await?);
        let writers = one.writers();
        assert_eq!(writers[3..], ["two", "two"], "{writers:?}");
        Ok(())
    })
}

/// Servers that reach the bucket but not each other pass the lead between them, and
/// lose nothing.
#[test]
fn servers_that_cannot_meet_still_take_turns() -> Result<()> {
    const WRITES: usize = 64;
    with_servers(async |[mut one, mut two, _]| {
        for server in [&mut one, &mut two] {
            // Let no server that has lost the lead unawares answer from its own state.
            server.settings.status_probe_max_age = Duration::ZERO;
            // Each turn's writes share the batch that finds the lead lost.
            server.settings.batch_max = WRITES;
            server.settings.batch_wait = Duration::from_millis(20);
        }
        // A port that nothing answers.
        one.advertise = vec!["127.0.0.1:9".into()];
        two.advertise = one.advertise.clone();
        one.start().await?;
        two.start().await?;
        for n in 0..4 {
            let server = if n % 2 == 0 { &one } else { &two };
            let writes: Vec<_> = (0..WRITES)
                .map(|write| server.commit(&format!("f{n}-{write}")))
                .collect();
            for write in writes {
                let (status, body) = write.await??;
                anyhow::ensure!(status == 201, "turn {n}: {status} {body}");
            }
        }
        for n in 0..4 {
            assert!(one.has(&format!("f{n}-0")).await?);
        }
        Ok(())
    })
}

/// Whatever updates omit or garble comes from the bucket instead.
#[test]
fn a_follower_never_trusts_a_broken_update() -> Result<()> {
    with_servers(async |[one, two, _]| {
        let site = |server: &Server| {
            let mut site = Site::new(&server.fake.bucket(&server.name));
            site.identity = Some(Identity {
                endpoint: server.name.clone(),
                health: Arc::default(),
            });
            site
        };
        let state = timeline::recover(&site(&two)).await?;
        let station = Station::new(
            site(&two),
            settings(),
            Default::default(),
            watch::Sender::new(None),
            &state,
            None,
        );
        let mut published = station.published();
        let mut tracker = Tracker::start(&station, Some(state));
        let bucket = one.fake.bucket(&one.name);
        let mut events = vec![];
        for flow in ["c", "d", "e", "f"] {
            commit(&bucket, flow).await?;
            let milestone = BigUint::from(3 + events.len());
            let key = timeline::key(&milestone)?;
            events.push(one.fake.store().objects[&key].bytes.clone());
        }
        let update = |milestone: u8, event: &[u8]| Update {
            milestone: milestone.into(),
            event: event.into(),
        };
        // Another event's bytes, an event after a gap, and one seen before.
        for (sent, reached) in [
            (update(3, &events[1]), 6u8),
            (update(6, b"not an event"), 6),
            (update(3, &events[0]), 6),
        ] {
            tracker.updates.send(sent).await?;
            let arrived = published.wait_for(|p| *p.milestone() == reached.into());
            timeout(PATIENCE, arrived).await??;
        }
        let state = timeout(PATIENCE, tracker.finish()).await??;
        let recovered = timeline::recover(&site(&one)).await?;
        assert!(state.prefix() == recovered.prefix());
        for flow in ["c", "d", "e", "f"] {
            assert_eq!(state.flow_revision(flow)?, recovered.flow_revision(flow)?);
        }
        // What the leader is known to have, though no update brought it.
        let mut tracker = Tracker::start(&station, Some(state));
        commit(&bucket, "g").await?;
        reach(&tracker.reached, 7u8.into());
        let arrived = published.wait_for(|p| *p.milestone() == 7u8.into());
        timeout(PATIENCE, arrived).await??;
        // It publishes even that of which it has not heard, if it is asked to.
        commit(&bucket, "h").await?;
        let (reply, done) = oneshot::channel();
        tracker.asks.send(reply).await?;
        timeout(PATIENCE, done).await??;
        assert_eq!(*published.borrow().milestone(), 8u8.into());
        let state = tracker.finish().await?;
        assert!(state.flow_revision("g")?.is_some() && state.flow_revision("h")?.is_some());
        Ok(())
    })
}

/// An endpoint that is no server's, and where to reach `server`.
pub(crate) async fn stranger(server: &Server) -> Result<(iroh::Endpoint, EndpointAddr)> {
    let stranger = iroh::Endpoint::builder(presets::Minimal)
        .relay_mode(RelayMode::Disabled)
        .clear_ip_transports()
        .bind_addr("127.0.0.1:0".parse::<SocketAddr>()?)?
        .bind()
        .await?;
    let name = server.endpoint();
    let bucket = server.fake.bucket(&server.name);
    let record = EndpointRecord::read(&bucket, &name).await?;
    let addresses = record.context("no record")?.addresses;
    let addresses = addresses.iter().map(|a| transport(a).unwrap());
    let address = EndpointAddr::from_parts(EndpointId::from_str(&name)?, addresses);
    Ok((stranger, address))
}

/// A follower that stops reading costs the leader nothing, and later finds the
/// newest events after a gap.
#[test]
fn a_leader_waits_for_no_follower() -> Result<()> {
    with_servers(async |[mut one, _, _]| {
        one.start().await?;
        let (follower, address) = stranger(&one).await?;
        let record = EndpointRecord {
            addresses: vec!["127.0.0.1:9".into()],
        };
        let bucket = one.fake.bucket(&one.name);
        record.write(&bucket, &follower.id().to_string()).await?;
        let connection = follower.connect(address, &alpn()).await?;
        let (mut send, mut updates) = connection.open_bi().await?;
        send.write_all(&Tuple::Subscribe.encode()?).await?;
        let blob = "x".repeat(4 << 20);
        for n in 0..24 {
            let (status, _) = one.commit_blob(&format!("f{n}"), &blob).await??;
            assert_eq!(status, 201);
        }
        let mut seen: Vec<BigUint> = vec![];
        while seen.last() != Some(&one.milestone()) {
            match timeout(PATIENCE, Tuple::read(&mut updates)).await?? {
                Some(Tuple::Subscribed(milestone)) => seen.push(milestone),
                Some(Tuple::Update { milestone, .. }) => seen.push(milestone),
                other => bail!("unexpected {other:?}"),
            }
        }
        assert!(seen.is_sorted_by(|a, b| a < b));
        // It must have missed some, or this shows nothing.
        assert!(seen.len() < 24, "{seen:?}");
        Ok(())
    })
}

/// A client may keep more unanswered through a follower than either server buffers.
#[test]
fn long_pipelines_pass_through_followers() -> Result<()> {
    with_servers(async |[mut one, mut two, _]| {
        one.start().await?;
        one.commits("first").await?;
        let mut client = one.client().await?;
        assert_eq!(
            client.ask(request(&[("a", 0, 0, &[1])])).await?.code(),
            "ok"
        );
        two.start().await?;
        until("a follower", || two.follows()).await?;
        let mut client = two.client().await?;
        for n in 1..=300 {
            client.send(request(&[("b", n - 1, n - 1, &[n])])).await?;
        }
        for n in 1..=300 {
            let answer = client.answer().await?.context("channel ended")?;
            assert_eq!(answer.code(), "ok", "request {n}");
        }
        assert!(one.leads() && two.follows());
        Ok(())
    })
}

/// What followers forward fills the same memory as the leader's own clients.
#[test]
fn forwarded_requests_count_as_the_leaders_own() -> Result<()> {
    const BIG: usize = 1 << 20;
    with_servers(async |[mut one, mut two, _]| {
        one.start().await?;
        one.commits("first").await?;
        let mut client = one.client().await?;
        let first = client.ask(request(&[("a", 0, 0, &[1])])).await?;
        assert_eq!(first.code(), "ok");
        two.start().await?;
        until("a follower", || two.follows()).await?;
        let endpoint = one.process().running.app.rsocket.endpoint.clone();
        let memory = endpoint.memory.clone();
        // Nor are they read without room.
        let full = endpoint.body(HELD_BYTES).await?;
        let mut waiting = two.status("first");
        let early = timeout(Duration::from_millis(300), &mut waiting).await;
        assert!(early.is_err(), "read without room");
        drop(full);
        assert_eq!(waiting.await??.0, 200);
        one.hold_events();
        let mut client = two.client().await?;
        // A refusal waits for what comes before it.
        let late = one.commit("late");
        let held = one.held().await;
        for n in 1..=3 {
            let big = envbuf::nest(&envbuf::wrap(&vec![0; BIG])?)?;
            let append = Append {
                at: at(n - 1, n - 1),
                update: id(n),
                events: vec![big],
                ..Default::default()
            };
            client
                .send(encode(&BTreeMap::from([("nowhere".into(), append)]))?)
                .await?;
        }
        until("requests held", || memory.held() >= 3 * BIG).await?;
        one.serve();
        held.serve();
        assert_eq!(late.await??.0, 201);
        for _ in 1..=3 {
            let answer = client.answer().await?.context("channel ended")?;
            assert_eq!(answer.code(), "flow_not_found");
        }
        until("requests dropped", || memory.held() == 0).await
    })
}

/// Only an endpoint that the bucket knows is served, and only by the API.
#[test]
fn strangers_are_refused() -> Result<()> {
    with_servers(async |[mut one, _, _]| {
        one.start().await?;
        let bucket = one.fake.bucket(&one.name);
        let (stranger, address) = stranger(&one).await?;
        let ask = async |message: Tuple| -> Result<Option<Tuple>> {
            let connection = stranger.connect(address.clone(), &alpn()).await?;
            let (mut send, mut recv) = connection.open_bi().await?;
            send.write_all(&message.encode()?).await?;
            timeout(PATIENCE, Tuple::read(&mut recv)).await?
        };
        let forward = |target: &str| {
            Tuple::Forward(basinsync::follower::Request {
                method: "GET".into(),
                target: target.into(),
                content_type: None,
                body: vec![],
                key: None,
            })
        };
        assert!(ask(Tuple::Subscribe).await.is_err());
        let record = EndpointRecord {
            addresses: vec!["127.0.0.1:9".into()],
        };
        record.write(&bucket, &stranger.id().to_string()).await?;
        assert_eq!(
            ask(Tuple::Subscribe).await?,
            Some(Tuple::Subscribed(2u8.into()))
        );
        let status = ask(forward("/api/v0/epilogue/status?flow=a")).await?;
        assert!(matches!(status, Some(Tuple::Forwarded(Some(r))) if r.status == 200));
        assert!(!matches!(ask(forward("/metrics")).await, Ok(Some(_))));
        Ok(())
    })
}

/// Strangers cost few requests, however often they connect, and keep out nobody whom the
/// bucket had before.
#[test]
fn strangers_cost_little() -> Result<()> {
    with_servers_held_at(&["kernelspace/endpoints/"], async |[mut one, _, _]| {
        one.start().await?;
        let (follower, address) = stranger(&one).await?;
        let (other, _) = stranger(&one).await?;
        let record = EndpointRecord {
            addresses: vec!["127.0.0.1:9".into()],
        };
        let known = follower.id().to_string();
        record.write(&one.fake.bucket(&one.name), &known).await?;
        let served = async |endpoint: &iroh::Endpoint| -> Result<bool> {
            let connection = endpoint.connect(address.clone(), &alpn()).await?;
            let (mut send, mut recv) = connection.open_bi().await?;
            send.write_all(&Tuple::Subscribe.encode()?).await?;
            let answer = timeout(PATIENCE, Tuple::read(&mut recv)).await?;
            Ok(matches!(answer, Ok(Some(Tuple::Subscribed(_)))))
        };
        assert!(served(&follower).await?);
        let asked = Arc::new(AtomicUsize::new(0));
        let (asks, id) = (asked.clone(), other.id().to_string());
        one.inspect(move |held| {
            if held.key.ends_with(&id) {
                asks.fetch_add(1, Ordering::Relaxed);
            }
        });
        let began = std::time::Instant::now();
        for _ in 0..4 * STRANGERS {
            assert!(!served(&other).await.unwrap_or(false));
        }
        let most = STRANGERS * (1 + began.elapsed().as_secs() as usize);
        let asked = asked.load(Ordering::Relaxed);
        assert!((1..=most).contains(&asked), "{asked} requests");
        assert!(served(&follower).await?);
        Ok(())
    })
}

/// A new leader finishes the backups of the last one.
#[test]
fn backups_go_on_under_the_next_leader() -> Result<()> {
    with_servers(async |[mut one, mut two, _]| {
        two.settings = backing_up();
        let anchors = |server: &Server| {
            let prefix = "kernelspace/basin/epilogue/";
            let store = server.fake.store();
            store
                .objects
                .keys()
                .filter(|k| k.starts_with(prefix))
                .count()
        };
        one.start().await?;
        one.commits("first").await?;
        two.start().await?;
        until("a follower", || two.follows()).await?;
        one.crash();
        // What the last leader left is backed up before anything new is written.
        until("a backup", || anchors(&two) > 0).await?;
        let before = anchors(&two);
        two.commits("next").await?;
        until("another backup", || anchors(&two) > before).await?;
        Ok(())
    })
}
