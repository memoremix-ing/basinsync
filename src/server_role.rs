//! Who decides a Reservoir's requests: this server, or the leader it follows.
//!
//! A `Station` alternates between terms. While it leads, a `Worker` prepares and
//! publishes; when that loses a race, the station finds the winner, forwards to it,
//! and tracks its updates until it can lead again.
use super::{server_pipeline::Work, *};
use basinsync::{
    follower::{Claim, EndpointRecord, Identity, Lost, Message as Tuple, Persistence, author},
    object_read::{self, Unreachable},
};
use iroh::{
    EndpointAddr, EndpointId, RelayMode, RelayUrl, TransportAddr,
    endpoint::{Connection, QuicTransportConfig, RecvStream, SendStream, VarInt, presets},
};
use num_bigint::BigUint;
use std::{collections::BTreeMap, str::FromStr};
use tokio::{
    sync::broadcast,
    task::{JoinHandle, JoinSet},
    time::Instant,
};

#[cfg(test)]
pub(crate) mod tests;

/// Followers connected at once, to each Reservoir.
const FOLLOWERS: usize = 64;
/// Events a leader keeps for followers that are behind, and a follower while it
/// recovers. Whatever they miss is in the bucket.
const BROADCAST: usize = 16;
const COLLECTED: usize = 64;
/// How long a connection may be silent.
const IDLE: Duration = Duration::from_secs(5);
/// How long to wait for a leader's answer, once a server has nothing better to do.
const DIAL: Duration = Duration::from_secs(2);
const REDIAL: Duration = Duration::from_millis(250);
/// How many servers in a row may send a follower on before it waits.
const REDIRECTS: usize = 3;
/// How often to check that this server's endpoint object is there.
const PRESENT: Duration = Duration::from_secs(if cfg!(test) { 1 } else { 30 });
/// How long followers may take to leave a server that has stopped leading.
const LEAVING: Duration = Duration::from_secs(10);
/// How long to wait to lead after a leader that stopped cleanly, at most.
const SUCCESSION: Duration = Duration::from_secs(1);

/// Up to `limit`, so that servers rarely act together.
fn some_of(limit: Duration) -> Duration {
    let share = uuid::Uuid::new_v4().as_u128() as u32;
    limit.mul_f64(f64::from(share) / f64::from(u32::MAX))
}

/// An event, just published.
#[derive(Clone)]
pub struct Update {
    pub milestone: BigUint,
    pub event: Arc<[u8]>,
}

/// Asks for the revisions of those Flows that exist, after catching up.
pub struct Lookup {
    pub flows: Vec<String>,
    pub reply: oneshot::Sender<BTreeMap<String, uuid::Uuid>>,
}

/// One term of leadership.
pub struct Reign<W> {
    pub queue: mpsc::Sender<W>,
    lost: watch::Receiver<Option<Lost>>,
}
impl<W> Reign<W> {
    /// Whether this term ended in a lost race, so that nothing it left unanswered or
    /// answered `stopped` was or will be written.
    pub fn lost(&self) -> bool {
        self.lost.borrow().is_some()
    }
}

pub enum Role<W> {
    Leading(Reign<W>),
    Following(Arc<Link>, mpsc::Sender<Lookup>),
    /// Between leaders.
    Seeking(mpsc::Sender<Lookup>),
    Stopped,
}
pub struct Term<W> {
    pub number: u64,
    pub role: Role<W>,
}

impl<W> Term<W> {
    /// The endpoint that leads instead of this server, if it knows.
    fn leader(&self) -> Option<String> {
        match &self.role {
            Role::Leading(reign) => reign.lost.borrow().as_ref()?.leader.clone(),
            Role::Following(link, _) => Some(link.connection.remote_id().to_string()),
            _ => None,
        }
    }
    /// The term after the last.
    pub fn stopped() -> Arc<Self> {
        Arc::new(Self {
            number: u64::MAX,
            role: Role::Stopped,
        })
    }
}
impl Term<Message> {
    /// Where this server decides requests, if it does.
    pub fn queue(&self) -> Result<&mpsc::Sender<Message>, Failure> {
        match &self.role {
            Role::Leading(reign) => Ok(&reign.queue),
            _ => Err(stopped()),
        }
    }
}

/// Where requests go, now and next.
pub struct Route<W>(watch::Receiver<Arc<Term<W>>>);
impl<W> Clone for Route<W> {
    fn clone(&self) -> Self {
        Self(self.0.clone())
    }
}
impl<W> Route<W> {
    pub fn current(&self) -> Arc<Term<W>> {
        self.0.borrow().clone()
    }
    /// The first term after `after` that settles requests.
    pub async fn next(&self, after: Option<u64>) -> Arc<Term<W>> {
        let mut terms = self.0.clone();
        let found = terms
            .wait_for(|term| {
                !matches!(term.role, Role::Seeking(_))
                    && after.is_none_or(|after| term.number > after)
            })
            .await;
        match found {
            Ok(term) => term.clone(),
            Err(_) => Term::stopped(),
        }
    }
    /// Wait until `number` is over.
    pub async fn after(&self, number: u64) {
        let _ = self.0.clone().wait_for(|term| term.number > number).await;
    }
}

impl<W: Work> Route<W> {
    /// The revisions of those of `flows` that exist, once whoever has this
    /// Reservoir's state has caught up, and published that here.
    pub async fn look_up(&self, flows: Vec<String>) -> Result<BTreeMap<String, uuid::Uuid>> {
        loop {
            let term = self.current();
            let (reply, revisions) = oneshot::channel();
            let lookup = Lookup {
                flows: flows.clone(),
                reply,
            };
            // A request that is not taken drops its reply, as one left unanswered does.
            match &term.role {
                Role::Leading(reign) => drop(reign.queue.send(W::lookup(lookup)).await),
                Role::Following(_, lookups) | Role::Seeking(lookups) => {
                    drop(lookups.send(lookup).await);
                }
                Role::Stopped => bail!("the {} stopped", W::NAME),
            }
            if let Ok(revisions) = revisions.await {
                return Ok(revisions);
            }
            let number = term.number;
            drop(term);
            self.after(number).await;
        }
    }
}

/// A connection to a leader. It closes once its follower and every request sent on
/// it are done with it.
pub struct Link {
    connection: Connection,
}
impl Drop for Link {
    fn drop(&mut self) {
        self.connection.close(VarInt::from_u32(0), b"done");
    }
}
pub enum Forwarded {
    Answered(basinsync::follower::Response),
    /// It was not and will not be applied, and the link is or will soon be over.
    Unapplied,
    /// It may have been applied. `over`: the link is.
    Unknown {
        over: bool,
    },
}
impl Link {
    pub fn over(&self) -> bool {
        self.connection.close_reason().is_some()
    }
    pub async fn forward(&self, request: basinsync::follower::Request) -> Forwarded {
        let unsent = || match self.over() {
            true => Forwarded::Unapplied,
            false => Forwarded::Unknown { over: false },
        };
        let Ok(message) = Tuple::Forward(request).encode() else {
            return Forwarded::Unknown { over: false };
        };
        let Ok((mut send, mut recv)) = self.connection.open_bi().await else {
            return unsent();
        };
        // A leader cannot act on part of a message.
        if send.write_all(&message).await.is_err() {
            return unsent();
        }
        let _ = send.finish();
        match Tuple::read(&mut recv).await {
            Ok(Some(Tuple::Forwarded(Some(response)))) => Forwarded::Answered(response),
            Ok(Some(Tuple::Forwarded(None))) => Forwarded::Unapplied,
            _ => Forwarded::Unknown { over: self.over() },
        }
    }
    pub async fn open(&self) -> Result<(SendStream, RecvStream)> {
        Ok(self.connection.open_bi().await?)
    }
}

/// What a server needs to follow and be followed.
#[derive(Clone)]
pub struct Peers {
    pub endpoint: iroh::Endpoint,
    /// How long a leader may be out of reach.
    pub timeout: Duration,
    /// How long a starting server waits for one.
    pub ping: Duration,
}

impl Peers {
    pub fn from_env(presence: &Presence) -> Result<Self> {
        let duration = |name: &str, default: u64| -> Result<Duration> {
            let millis = match env::var(name) {
                Ok(millis) => millis.parse().with_context(|| name.to_owned())?,
                Err(_) => default,
            };
            anyhow::ensure!(millis > 0, "{name} must be positive");
            Ok(Duration::from_millis(millis))
        };
        Ok(Self {
            endpoint: presence.endpoint.clone(),
            timeout: duration("BASINSYNC_LEADER_TIMEOUT_MS", 10_000)?,
            ping: duration("BASINSYNC_LEADER_PING_MS", 500)?,
        })
    }
}

pub(crate) fn alpn(reservoir: Reservoir) -> Vec<u8> {
    format!("{}/{}/0", event::NAMESPACE, reservoir.name()).into_bytes()
}

/// Where and how to listen for followers.
pub struct Listen {
    pub address: SocketAddr,
    /// Addresses to publish instead of those the endpoint finds.
    pub advertise: Vec<String>,
    pub relay: Option<RelayUrl>,
}
impl Listen {
    /// `None` without `BASINSYNC_IROH_LISTEN`.
    pub fn from_env() -> Result<Option<Self>> {
        let Ok(address) = env::var("BASINSYNC_IROH_LISTEN") else {
            return Ok(None);
        };
        let advertise: Vec<_> = env::var("BASINSYNC_IROH_ADVERTISE")
            .unwrap_or_default()
            .split(',')
            .map(|address| address.trim().to_owned())
            .filter(|address| !address.is_empty())
            .collect();
        for address in &advertise {
            transport(address).context("BASINSYNC_IROH_ADVERTISE")?;
        }
        Ok(Some(Self {
            address: address.parse().context("BASINSYNC_IROH_LISTEN")?,
            advertise,
            relay: match env::var("BASINSYNC_IROH_RELAY") {
                Ok(relay) => Some(relay.parse().context("BASINSYNC_IROH_RELAY")?),
                Err(_) => None,
            },
        }))
    }
}

fn transport(address: &str) -> Result<TransportAddr> {
    Ok(match address.parse::<SocketAddr>() {
        Ok(address) => TransportAddr::Ip(address),
        Err(_) => TransportAddr::Relay(address.parse().context("invalid endpoint address")?),
    })
}

/// This process's endpoint, and the object that says where it is.
pub struct Presence {
    pub endpoint: iroh::Endpoint,
    name: String,
    bucket: Box<Bucket>,
    claim: Claim,
    upkeep: JoinHandle<()>,
}
impl Presence {
    pub async fn start(listen: Listen, bucket: &Bucket) -> Result<Self> {
        let silence = IDLE.try_into().context("idle timeout")?;
        let transport = QuicTransportConfig::builder()
            .max_idle_timeout(Some(silence))
            .default_path_max_idle_timeout(IDLE)
            .keep_alive_interval(IDLE / 5)
            .default_path_keep_alive_interval(IDLE / 5)
            // One for each Jet channel and each request.
            .max_concurrent_bidi_streams(VarInt::from_u32(4096))
            .build();
        // Endpoints find each other through the bucket, so use no lookup service.
        let endpoint = iroh::Endpoint::builder(presets::Minimal)
            .relay_mode(match &listen.relay {
                Some(relay) => RelayMode::custom([relay.clone()]),
                None => RelayMode::Disabled,
            })
            .alpns([Reservoir::Basin, Reservoir::Jet].map(alpn).to_vec())
            .transport_config(transport)
            .clear_ip_transports()
            .bind_addr(listen.address)?
            .bind()
            .await
            .context("bind the iroh endpoint")?;
        let name = endpoint.id().to_string();
        let found = {
            let endpoint = endpoint.clone();
            move || {
                let mut addresses = listen.advertise.clone();
                if addresses.is_empty() {
                    let bound = endpoint.bound_sockets();
                    addresses = if listen.address.ip().is_unspecified() {
                        let own = endpoint.addr();
                        own.ip_addrs().map(ToString::to_string).collect()
                    } else {
                        bound.iter().map(ToString::to_string).collect()
                    };
                    addresses.extend(listen.relay.iter().map(ToString::to_string));
                }
                EndpointRecord { addresses }
            }
        };
        // An endpoint on every interface takes a moment to learn its addresses.
        let mut record = found();
        for _ in 0..50 {
            if !record.addresses.is_empty() {
                break;
            }
            tokio::time::sleep(Duration::from_millis(100)).await;
            record = found();
        }
        anyhow::ensure!(
            !record.addresses.is_empty(),
            "no address to publish; set BASINSYNC_IROH_ADVERTISE"
        );
        let claim = Claim::new(bucket, &name)?;
        record.write(bucket, &name).await?;
        tracing::info!(endpoint = %name, addresses = ?record.addresses, "iroh endpoint ready");
        let upkeep = tokio::spawn({
            let (bucket, name) = (bucket.clone(), name.clone());
            async move {
                let key = EndpointRecord::key(&name);
                let (mut checked, mut seen) = (Instant::now(), None);
                let mut there = true;
                loop {
                    tokio::time::sleep(Duration::from_secs(1)).await;
                    // Another server may have taken this one for dead.
                    if there && checked.elapsed() >= PRESENT {
                        checked = Instant::now();
                        match object_read::remains(&bucket, &key, &mut seen).await {
                            Ok(true) => {}
                            Ok(false) => {
                                tracing::warn!(endpoint = %name, "endpoint object was deleted");
                                there = false;
                            }
                            Err(error) => tracing::warn!(%error, "endpoint object unchecked"),
                        }
                    }
                    let mut now = found();
                    if now.addresses.is_empty() {
                        now = record.clone();
                    }
                    if there && now == record {
                        continue;
                    }
                    match now.write(&bucket, &name).await {
                        Ok(()) => (record, there) = (now, true),
                        Err(error) => tracing::warn!(%error, "endpoint addresses will retry"),
                    }
                }
            }
        });
        Ok(Self {
            endpoint,
            name,
            bucket: Box::new(bucket.clone()),
            claim,
            upkeep,
        })
    }
    /// What one Reservoir's events and health go by.
    pub fn identity(&self) -> Identity {
        Identity {
            endpoint: self.name.clone(),
            health: Arc::default(),
        }
    }
    pub async fn stop(self) {
        self.upkeep.abort();
        if let Err(error) = self.claim.settle(&self.bucket).await {
            tracing::warn!(%error, "endpoint object remains");
        }
        self.endpoint.close().await;
    }
}

/// A connection to a leader, its updates, and what it had published before them.
type Subscription = (Arc<Link>, RecvStream, BigUint);

enum Dialled {
    Linked(Subscription),
    /// It does not lead, and says who does if it knows.
    Redirected(Option<String>),
    /// It gave no answer.
    Silent,
    /// Its server stopped cleanly, or is known to have died.
    Gone,
}

fn behind(reservoir: Reservoir, milestones: BigUint) {
    let milestones = u32::try_from(milestones).unwrap_or(u32::MAX);
    metrics::gauge!("basinsync_behind_milestones", "reservoir" => reservoir.name())
        .set(f64::from(milestones));
}

/// One Reservoir, through all its terms.
pub struct Station<W: Work> {
    bucket: Site,
    settings: Settings,
    context: W::Context,
    recovery: basinsync::recovery::Config,
    snapshots: watch::Sender<Option<timeline::Snapshot>>,
    published: watch::Sender<timeline::Prefix>,
    capacity: usize,
    peers: Option<Peers>,
    terms: watch::Sender<Arc<Term<W>>>,
    updates: broadcast::Sender<Update>,
}

impl<W: Work> Station<W> {
    pub fn new(
        bucket: Site,
        settings: Settings,
        context: W::Context,
        snapshots: watch::Sender<Option<timeline::Snapshot>>,
        state: &timeline::State,
        peers: Option<Peers>,
    ) -> Self {
        let (lookups, _) = mpsc::channel(1);
        Self {
            capacity: (settings.batch_max * PIPELINE_BATCHES).max(32),
            bucket,
            settings,
            context,
            recovery: state.recovery.clone(),
            snapshots,
            published: watch::Sender::new(state.prefix()),
            peers,
            terms: watch::Sender::new(Arc::new(Term {
                number: 0,
                role: Role::Seeking(lookups),
            })),
            updates: broadcast::Sender::new(BROADCAST),
        }
    }
    pub fn route(&self) -> Route<W> {
        Route(self.terms.subscribe())
    }
    pub fn published(&self) -> watch::Receiver<timeline::Prefix> {
        self.published.subscribe()
    }
    pub fn report(&self) -> Report {
        let health = self.bucket.identity.as_ref().map(|i| i.health.clone());
        let route = self.route();
        Box::new(move || {
            let troubled = health.as_ref().is_some_and(|h| h.troubled().is_some());
            let role = &route.current().role;
            !troubled && matches!(role, Role::Leading(_) | Role::Following(..))
        })
    }
    fn behind(&self, milestones: BigUint) {
        behind(self.bucket.reservoir, milestones);
    }
    /// What followers connect to.
    pub fn post(&self) -> Post<W> {
        Post {
            bucket: self.bucket.clone(),
            route: self.route(),
            published: self.published(),
            updates: self.updates.clone(),
            timeout: (self.peers.as_ref()).map_or(Duration::MAX, |peers| peers.timeout),
            places: Arc::new(Semaphore::new(FOLLOWERS)),
        }
    }
    fn assume(&self, role: Role<W>) {
        let name = self.bucket.reservoir.name();
        let leading = matches!(role, Role::Leading(_));
        metrics::gauge!("basinsync_leading", "reservoir" => name).set(f64::from(leading));
        self.terms.send_modify(|term| {
            *term = Arc::new(Term {
                number: term.number + 1,
                role,
            })
        });
    }

    /// Lead or follow until told to stop, or until something fails for good.
    pub async fn run(self, state: timeline::State, stop: watch::Receiver<bool>) -> Result<()> {
        let result = self.terms(state, stop).await;
        self.assume(Role::Stopped);
        result
    }
    async fn terms(&self, state: timeline::State, mut stop: watch::Receiver<bool>) -> Result<()> {
        let name = self.bucket.reservoir.name();
        let mut link = match &self.peers {
            Some(peers) => self.ping(peers, &state).await,
            None => None,
        };
        let mut state = Some(state);
        let mut told = None;
        // A lost term's worker, which may take a while to finish its last S3 requests.
        let mut leaving = None;
        loop {
            if link.is_none()
                && let Some(state) = state.take()
            {
                tracing::info!(reservoir = name, milestone = %state.milestone, "leading");
                ended(&mut leaving).await?;
                let Some(lost) = self.lead(state, stop.clone(), &mut leaving).await? else {
                    return Ok(());
                };
                told = lost.leader;
                tracing::warn!(reservoir = name, "lost a race");
            }
            let peers = self.peers.as_ref().context("lost without peers")?;
            match self
                .follow(peers, state.take(), link.take(), told.take(), &mut stop)
                .await?
            {
                Some(ready) => state = Some(ready),
                None => return ended(&mut leaving).await,
            }
        }
    }

    /// Returns the lost race that ended the term, if one did.
    async fn lead(
        &self,
        state: timeline::State,
        stop: watch::Receiver<bool>,
        leaving: &mut Option<JoinHandle<Result<()>>>,
    ) -> Result<Option<Lost>> {
        let (queue, receiver) = mpsc::channel(self.capacity);
        let (losing, mut lost) = watch::channel(None::<Lost>);
        self.behind(BigUint::ZERO);
        self.published.send_replace(state.prefix());
        let worker = Worker {
            maintenance: queue.clone(),
            context: self.context.clone(),
            snapshots: self.snapshots.clone(),
            bucket: self.bucket.clone(),
            state,
            settings: self.settings.clone(),
            lost: losing.clone(),
            updates: self.updates.clone(),
        };
        self.assume(Role::Leading(Reign {
            queue,
            lost: lost.clone(),
        }));
        // `losing` stays with the worker.
        drop(losing);
        let ending = lost.clone();
        let mut job = tokio::spawn(worker.run(receiver, self.published.clone(), stop));
        tokio::select! {
            ended = &mut job => {
                ended.context("worker panicked")??;
                return Ok(ending.borrow().clone());
            }
            // A worker that ends also drops its side, which means nothing.
            true = async { lost.wait_for(Option::is_some).await.is_ok() } => {}
        }
        *leaving = Some(job);
        Ok(ending.borrow().clone())
    }

    /// Ask the server that wrote the latest event whether it leads.
    async fn ping(&self, peers: &Peers, state: &timeline::State) -> Option<Subscription> {
        if state.milestone == BigUint::ZERO {
            return None;
        }
        let found = async {
            let key = timeline::key(self.bucket.reservoir, &state.milestone)?;
            let Some(endpoint) = author(&self.bucket, &key).await? else {
                return Ok(None);
            };
            Ok(match self.dial(peers, &endpoint, peers.ping).await? {
                Dialled::Linked(subscription) => Some(subscription),
                _ => None,
            })
        };
        found.await.unwrap_or_else(|error: anyhow::Error| {
            tracing::warn!(error = format!("{error:#}"), "no leader found");
            None
        })
    }

    async fn dial(&self, peers: &Peers, endpoint: &str, within: Duration) -> Result<Dialled> {
        let found = match EndpointId::from_str(endpoint) {
            Ok(id) => (EndpointRecord::read(&self.bucket, endpoint).await)
                .map(|record| record.map(|record| (id, record))),
            Err(error) => Err(error.into()),
        };
        let (id, record) = match found {
            Ok(Some(found)) => found,
            Ok(None) => return Ok(Dialled::Gone),
            Err(error) if error.is::<Unreachable>() => return Err(error),
            Err(error) => {
                tracing::warn!(%endpoint, error = format!("{error:#}"), "invalid endpoint");
                return Ok(Dialled::Silent);
            }
        };
        let addresses = record.addresses.iter().filter_map(|a| transport(a).ok());
        let address = EndpointAddr::from_parts(id, addresses);
        let connect = async {
            let connection = (peers.endpoint)
                .connect(address, &alpn(self.bucket.reservoir))
                .await?;
            let link = Link { connection };
            let (mut send, mut updates) = link.open().await?;
            send.write_all(&Tuple::Subscribe.encode()?).await?;
            let _ = send.finish();
            match Tuple::read(&mut updates).await? {
                Some(Tuple::Subscribed(milestone)) => {
                    tracing::info!(reservoir = self.bucket.reservoir.name(), %endpoint, %milestone, "following");
                    Ok(Dialled::Linked((Arc::new(link), updates, milestone)))
                }
                Some(Tuple::Redirect(leader)) => Ok(Dialled::Redirected(leader)),
                _ => bail!("the server refused"),
            }
        };
        match tokio::time::timeout(within, connect).await {
            Ok(Ok(dialled)) => Ok(dialled),
            Ok(Err(error)) => {
                let error: anyhow::Error = error;
                tracing::debug!(%endpoint, error = format!("{error:#}"), "no leader there");
                Ok(Dialled::Silent)
            }
            Err(_) => Ok(Dialled::Silent),
        }
    }

    /// The latest event's Milestone and endpoint. `seed` exists.
    async fn latest(&self, seed: &BigUint) -> Result<(BigUint, Option<String>)> {
        let bucket = &self.bucket;
        bucket
            .persist(|| async move {
                let latest = timeline::last_existing(seed.clone(), |milestone| async move {
                    timeline::exists(bucket, &milestone).await
                })
                .await?;
                let key = timeline::key(bucket.reservoir, &latest)?;
                Ok((latest, author(bucket, &key).await?))
            })
            .await
    }

    /// Follow whoever leads until no one can be reached, and return a state ready to
    /// lead from, or `None` if told to stop. Without a `state`, rebuild it. Begin with
    /// the endpoint it was `told` of, before asking the bucket.
    async fn follow(
        &self,
        peers: &Peers,
        state: Option<timeline::State>,
        mut link: Option<Subscription>,
        mut told: Option<String>,
        stop: &mut watch::Receiver<bool>,
    ) -> Result<Option<timeline::State>> {
        let own = &self
            .bucket
            .identity
            .as_ref()
            .context("peers without identity")?
            .endpoint;
        // The Milestone after the last one published here exists: losing showed it.
        let mut latest = match &state {
            Some(state) => state.milestone.clone(),
            None => self.published.borrow().milestone() + 1u8,
        };
        let mut tracker = Tracker::start(self, state);
        let mut since = Instant::now();
        let mut patience = peers.timeout + some_of(peers.timeout);
        let succession = some_of(SUCCESSION);
        let mut redirects = 0;
        if link.is_none() {
            self.assume(Role::Seeking(tracker.lookups.clone()));
        }
        loop {
            if let Some((found, mut updates, milestone)) = link.take() {
                reach(&tracker.reached, milestone);
                self.assume(Role::Following(found.clone(), tracker.lookups.clone()));
                let Tracker {
                    updates: collected,
                    reached,
                    job,
                    ..
                } = &mut tracker;
                let ended = async {
                    loop {
                        let (milestone, event) = match Tuple::read(&mut updates).await {
                            Ok(Some(Tuple::Update { milestone, event })) => (milestone, event),
                            Ok(Some(Tuple::Redirect(leader))) => return leader,
                            _ => return None,
                        };
                        // One that does not fit is read from the bucket later.
                        let latest = milestone.clone();
                        let _ = collected.try_send(Update { milestone, event });
                        reach(reached, latest);
                    }
                };
                told = tokio::select! {
                    leader = ended => leader,
                    _ = stop.wait_for(|stop| *stop) => return Ok(None),
                    failed = job => {
                        failed.context("tracking panicked")??;
                        bail!("tracking ended early");
                    }
                };
                tracing::warn!(
                    reservoir = self.bucket.reservoir.name(),
                    successor = told,
                    "the leader left or was lost"
                );
                self.assume(Role::Seeking(tracker.lookups.clone()));
                since = Instant::now();
                patience = peers.timeout + some_of(peers.timeout);
            }
            // Only the leader is of use, so go where the last server said it is.
            let hint = told
                .take()
                .filter(|leader| leader != own && redirects < REDIRECTS);
            if let Some(endpoint) = hint {
                redirects += 1;
                let dial = self.bucket.persist(|| self.dial(peers, &endpoint, DIAL));
                let dialled = tokio::select! {
                    dialled = dial => dialled?,
                    _ = stop.wait_for(|stop| *stop) => return Ok(None),
                };
                match dialled {
                    Dialled::Linked(subscription) => link = Some(subscription),
                    Dialled::Redirected(leader) => told = leader,
                    // The bucket knows better.
                    Dialled::Silent | Dialled::Gone => {}
                }
                continue;
            }
            let seek = async {
                let (newest, author) = self.latest(&latest).await?;
                let dialled = match &author {
                    Some(endpoint) if endpoint != own => {
                        self.bucket
                            .persist(|| self.dial(peers, endpoint, DIAL))
                            .await?
                    }
                    _ => Dialled::Silent,
                };
                Ok::<_, anyhow::Error>((newest, dialled))
            };
            let (newest, dialled) = tokio::select! {
                found = seek => found?,
                _ = stop.wait_for(|stop| *stop) => return Ok(None),
            };
            if newest != latest {
                // Someone leads, or did just now.
                latest = newest;
                since = Instant::now();
            }
            let patience = match dialled {
                Dialled::Linked(subscription) => {
                    link = Some(subscription);
                    continue;
                }
                Dialled::Redirected(leader) => {
                    told = leader;
                    patience
                }
                Dialled::Silent => patience,
                Dialled::Gone => patience.min(succession),
            };
            if told.is_some() && redirects < REDIRECTS {
                continue;
            }
            redirects = 0;
            if since.elapsed() < patience {
                tokio::select! {
                    () = tokio::time::sleep(REDIAL.min(patience)) => continue,
                    _ = stop.wait_for(|stop| *stop) => return Ok(None),
                }
            }
            let state = tokio::select! {
                state = tracker.finish() => state?,
                _ = stop.wait_for(|stop| *stop) => return Ok(None),
            };
            if state.milestone == latest {
                return Ok(Some(state));
            }
            latest = state.milestone.clone();
            since = Instant::now();
            tracker = Tracker::start(self, Some(state));
            self.assume(Role::Seeking(tracker.lookups.clone()));
        }
    }
}

/// Wait for a lost term's worker, if there is one.
async fn ended(leaving: &mut Option<JoinHandle<Result<()>>>) -> Result<()> {
    match leaving.take() {
        Some(job) => job.await.context("worker panicked")?,
        None => Ok(()),
    }
}

fn reach(reached: &watch::Sender<BigUint>, milestone: BigUint) {
    reached.send_if_modified(|reached| {
        let later = milestone > *reached;
        if later {
            *reached = milestone;
        }
        later
    });
}

/// Keeps a follower's state current.
struct Tracker {
    /// The latest Milestone the leader is known to have published.
    reached: watch::Sender<BigUint>,
    updates: mpsc::Sender<Update>,
    lookups: mpsc::Sender<Lookup>,
    finish: Option<oneshot::Sender<()>>,
    job: JoinHandle<Result<timeline::State>>,
}
impl Drop for Tracker {
    fn drop(&mut self) {
        self.job.abort();
    }
}
impl Tracker {
    fn start<W: Work>(station: &Station<W>, state: Option<timeline::State>) -> Self {
        let (updates, collected) = mpsc::channel(COLLECTED);
        let (lookups, asked) = mpsc::channel(32);
        let (finish, finished) = oneshot::channel();
        let (reached, target) = watch::channel(BigUint::ZERO);
        let bucket = station.bucket.clone();
        let recovery = station.recovery.clone();
        let sources = Sources {
            published: station.published.clone(),
            snapshots: station.snapshots.clone(),
            updates: collected,
            reached: target,
            lookups: asked,
            finish: finished,
        };
        let job = tokio::spawn(async move {
            let state = match state {
                Some(state) => state,
                None => {
                    bucket
                        .persist(|| timeline::recover_with(&bucket, recovery.clone()))
                        .await?
                }
            };
            track(bucket, state, sources).await
        });
        Self {
            reached,
            updates,
            lookups,
            finish: Some(finish),
            job,
        }
    }
    /// The state, caught up with the bucket.
    async fn finish(&mut self) -> Result<timeline::State> {
        self.finish.take();
        (&mut self.job).await.context("tracking panicked")?
    }
}

async fn catch_up(bucket: &Site, state: &mut timeline::State) -> Result<()> {
    let mut persistence = Persistence::default();
    loop {
        match (
            timeline::refresh_if_advanced(bucket, state).await,
            &bucket.identity,
        ) {
            (Err(error), Some(identity)) if error.is::<Unreachable>() => {
                persistence.wait(&identity.health, &error).await;
            }
            (result, _) => return result,
        }
    }
}

struct Sources {
    published: watch::Sender<timeline::Prefix>,
    snapshots: watch::Sender<Option<timeline::Snapshot>>,
    updates: mpsc::Receiver<Update>,
    reached: watch::Receiver<BigUint>,
    lookups: mpsc::Receiver<Lookup>,
    finish: oneshot::Receiver<()>,
}

async fn track(
    bucket: Site,
    mut state: timeline::State,
    sources: Sources,
) -> Result<timeline::State> {
    let Sources {
        published,
        snapshots,
        mut updates,
        mut reached,
        mut lookups,
        mut finish,
    } = sources;
    let publish = |state: &mut timeline::State| {
        published.send_replace(state.prefix());
        snapshots.send_replace(state.snapshot()?);
        Ok::<_, anyhow::Error>(())
    };
    loop {
        publish(&mut state)?;
        let ahead = reached.borrow().clone();
        behind(
            bucket.reservoir,
            ahead.max(state.milestone.clone()) - &state.milestone,
        );
        let current = state.milestone.clone();
        tokio::select! {
            biased;
            _ = &mut finish => {
                catch_up(&bucket, &mut state).await?;
                publish(&mut state)?;
                return Ok(state);
            }
            Some(lookup) = lookups.recv() => {
                catch_up(&bucket, &mut state).await?;
                publish(&mut state)?;
                let mut found = BTreeMap::new();
                for flow in lookup.flows {
                    if let Some(revision) = state.flow_revision(&flow)? {
                        found.insert(flow, revision);
                    }
                }
                let _ = lookup.reply.send(found);
            }
            Some(update) = updates.recv() => {
                // One missed before it is read from the bucket, as `reached` tells.
                if update.milestone != &state.milestone + 1u8 {
                    continue;
                }
                let applied;
                (state, applied) = tokio::task::spawn_blocking(move || {
                    let applied = state.apply_entry(update.milestone, &update.event);
                    (state, applied)
                })
                .await
                .context("applying an update panicked")?;
                if let Err(error) = applied {
                    tracing::warn!(error = format!("{error:#}"), "update refused");
                    catch_up(&bucket, &mut state).await?;
                }
            }
            // Last, so only what no update brought is read from the bucket.
            true = async { reached.wait_for(|reached| *reached > current).await.is_ok() } => {
                catch_up(&bucket, &mut state).await?;
            }
        }
    }
}

/// Where a Reservoir's followers connect.
pub struct Post<W> {
    bucket: Site,
    route: Route<W>,
    published: watch::Receiver<timeline::Prefix>,
    updates: broadcast::Sender<Update>,
    timeout: Duration,
    places: Arc<Semaphore>,
}
impl<W> Clone for Post<W> {
    fn clone(&self) -> Self {
        Self {
            bucket: self.bucket.clone(),
            route: self.route.clone(),
            published: self.published.clone(),
            updates: self.updates.clone(),
            timeout: self.timeout,
            places: self.places.clone(),
        }
    }
}

/// Decides what followers forward.
pub(crate) trait Desk: Clone + Send + Sync + 'static {
    type Work: Work;
    /// Serve a stream that `first` opened, while `term` lasts.
    fn serve(
        &self,
        term: Arc<Term<Self::Work>>,
        first: Tuple,
        send: SendStream,
        recv: RecvStream,
    ) -> impl Future<Output = Result<()>> + Send;
}

impl<W: Work> Post<W> {
    /// Whether this server is too long in trouble to serve followers.
    fn failing(&self) -> bool {
        let health = self.bucket.identity.as_ref().map(|i| &i.health);
        health
            .and_then(|health| health.troubled())
            .is_some_and(|troubled| troubled >= self.timeout)
    }

    async fn updates(&self, term: &Term<W>, mut send: SendStream) -> Result<()> {
        let mut updates = self.updates.subscribe();
        let milestone = self.published.borrow().milestone().clone();
        send.write_all(&Tuple::Subscribed(milestone).encode()?)
            .await?;
        let over = self.route.after(term.number);
        tokio::pin!(over);
        loop {
            let update = tokio::select! {
                biased;
                () = &mut over => break,
                update = updates.recv() => update,
            };
            let Update { milestone, event } = match update {
                Ok(update) => update,
                Err(broadcast::error::RecvError::Lagged(_)) => continue,
                Err(broadcast::error::RecvError::Closed) => break,
            };
            let update = Tuple::Update { milestone, event };
            send.write_all(&update.encode()?).await?;
        }
        let successor = Tuple::Redirect(term.leader());
        send.write_all(&successor.encode()?).await?;
        send.finish()?;
        Ok(())
    }

    async fn attend<D: Desk<Work = W>>(self, connection: Connection, desk: D) -> Result<()> {
        let _place = self.places.try_acquire().context("too many followers")?;
        let follower = connection.remote_id().to_string();
        anyhow::ensure!(!self.failing(), "unhealthy for too long");
        anyhow::ensure!(
            EndpointRecord::exists(&self.bucket, &follower).await?,
            "a stranger's endpoint"
        );
        let term = self.route.current();
        if !matches!(term.role, Role::Leading(_)) {
            let _ = tokio::time::timeout(DIAL, redirect(&connection, term.leader())).await;
            return Ok(());
        }
        let name = self.bucket.reservoir.name();
        tracing::info!(reservoir = name, %follower, "followed");
        let followers = metrics::gauge!("basinsync_followers", "reservoir" => name);
        followers.increment(1.);
        let mut streams = JoinSet::new();
        let mut leave = None;
        let mut ticks = tokio::time::interval(Duration::from_secs(1).min(self.timeout));
        let over = self.route.after(term.number);
        tokio::pin!(over);
        loop {
            tokio::select! {
                stream = connection.accept_bi() => {
                    let Ok((send, mut recv)) = stream else { break };
                    let (post, term, desk) = (self.clone(), term.clone(), desk.clone());
                    streams.spawn(async move {
                        match Tuple::read(&mut recv).await? {
                            Some(Tuple::Subscribe) => post.updates(&term, send).await,
                            Some(first) => desk.serve(term, first, send, recv).await,
                            None => Ok(()),
                        }
                    });
                }
                Some(ended) = streams.join_next() => match ended {
                    Ok(Ok(())) => {}
                    Ok(Err(error)) => tracing::debug!(%error, "follower stream ended"),
                    Err(error) => tracing::error!(%error, "follower stream panicked"),
                },
                // The follower closes the connection once it has every answer.
                () = &mut over, if leave.is_none() => leave = Some(Instant::now() + LEAVING),
                _ = ticks.tick() => {
                    if self.failing() || leave.is_some_and(|leave| Instant::now() >= leave) {
                        break;
                    }
                }
            }
        }
        followers.decrement(1.);
        connection.close(VarInt::from_u32(0), b"not leading");
        Ok(())
    }
}

/// Tell a server that dialled one that does not lead who does.
async fn redirect(connection: &Connection, leader: Option<String>) -> Result<()> {
    let (mut send, mut recv) = connection.accept_bi().await?;
    anyhow::ensure!(Tuple::read(&mut recv).await? == Some(Tuple::Subscribe));
    send.write_all(&Tuple::Redirect(leader).encode()?).await?;
    send.finish()?;
    // The other side closes once it has read that.
    connection.closed().await;
    Ok(())
}

/// Accept followers of both Reservoirs until told to stop, then let them leave.
pub async fn receive<B: Desk, J: Desk>(
    endpoint: iroh::Endpoint,
    basin: (Post<B::Work>, B),
    jet: (Post<J::Work>, J),
    mut stop: watch::Receiver<bool>,
) {
    let mut followers = JoinSet::new();
    loop {
        let incoming = tokio::select! {
            incoming = endpoint.accept() => incoming,
            _ = stop.wait_for(|stop| *stop) => None,
            Some(_) = followers.join_next() => continue,
        };
        let Some(incoming) = incoming else { break };
        let (basin, jet) = (basin.clone(), jet.clone());
        followers.spawn(async move {
            let attend = async {
                let connection = tokio::time::timeout(DIAL, incoming.accept()?)
                    .await
                    .context("no handshake in time")??;
                if connection.alpn() == alpn(Reservoir::Basin) {
                    basin.0.attend(connection, basin.1).await
                } else {
                    jet.0.attend(connection, jet.1).await
                }
            };
            if let Err(error) = attend.await {
                tracing::debug!(error = format!("{error:#}"), "follower refused");
            }
        });
    }
    while followers.join_next().await.is_some() {}
}

/// Reports whether a Reservoir can settle its requests now.
pub type Report = Box<dyn Fn() -> bool + Send + Sync>;
