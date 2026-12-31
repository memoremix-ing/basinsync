//! Gives events BulkOrders: those of Flows in the Analogues of their own, and the Basin's.
//!
//! Each is indexed by a published event before it is uploaded, and once more when its object
//! is there. So whoever takes over finishes it, and never plans the same events again.
use crate::{
    analogue::{self, Config, Sealed},
    flow_orders::{self, Source, Waiting},
    kernel::{self, orders},
    timeline::Snapshot,
};
use anyhow::{Context, Result};
use num_bigint::BigUint;
use s3::Bucket;
use std::{
    collections::{BTreeSet, VecDeque},
    sync::{Arc, Mutex},
    time::{Duration, Instant},
};
use tokio::{
    sync::{Notify, mpsc},
    task::JoinSet,
};
use turso_core::Connection;

/// BulkOrders that one event plans or completes, and events in the Flows' that it plans.
const CHANGES: usize = 1024;
const PLANNED: usize = 65536;
const UPLOADS: usize = 16;

/// What one event changes in the indexes.
#[derive(Clone, Debug)]
pub enum Change {
    Plan {
        flows: Vec<flow_orders::Planned>,
        basin: Vec<orders::Planned>,
    },
    /// The ETag of each, after its lowest Milestone, and its Flow if it is of one.
    Complete {
        flows: Vec<(String, BigUint, String)>,
        basin: Vec<(BigUint, String)>,
    },
}

/// Apply the part of a change that is about Flows, which `default.turso` indexes.
pub(crate) fn apply(conn: &Arc<Connection>, change: &Change) -> Result<()> {
    match change {
        Change::Plan { flows, .. } => flows.iter().try_for_each(|planned| planned.insert(conn)),
        Change::Complete { flows, .. } => {
            (flows.iter()).try_for_each(|done| flow_orders::complete(conn, done))
        }
    }
}

/// A BulkOrder that may be uploaded once the index has it.
struct Ready {
    /// The Flow that it is of, unless it is of the Basin.
    flow: Option<String>,
    prefix: String,
    sealed: Sealed,
}
impl Ready {
    fn basin(sealed: Sealed) -> Self {
        Self {
            flow: None,
            prefix: analogue::PREFIX.into(),
            sealed,
        }
    }
    fn flow(source: &Source, flow: &str, sealed: Sealed) -> Result<Self> {
        Ok(Self {
            flow: Some(flow.into()),
            prefix: flow_orders::prefix(flow, &source.revision(flow)?),
            sealed,
        })
    }
    /// What it adds to a manifest's row.
    fn events(&self) -> usize {
        match self.flow {
            Some(_) => self.sealed.index.ends.len(),
            None => 1,
        }
    }
    /// Create it, or find it there, and return its ETag.
    async fn upload(self, bucket: Bucket) -> Result<(Option<String>, BigUint, String)> {
        let create = analogue::create(&bucket, &self.prefix, &self.sealed);
        let etag = crate::observability::measured("publish", "analogue", create).await?;
        Ok((self.flow, self.sealed.index.lowest, etag))
    }
}

/// Has the indexes change, and waits until that is published.
async fn publish(queue: &mpsc::Sender<kernel::Request>, change: Change) -> Result<()> {
    crate::backup::internal(queue, kernel::Operation::Orders(change)).await?;
    Ok(())
}
fn plan(ready: &[Ready]) -> Change {
    let (mut flows, mut basin) = (vec![], vec![]);
    for Ready { flow, sealed, .. } in ready {
        match flow {
            Some(flow) => flows.push(flow_orders::Planned::of(flow, sealed)),
            None => basin.push(orders::Planned::of(sealed)),
        }
    }
    Change::Plan { flows, basin }
}
/// Upload BulkOrders that the published index has, and record their ETags.
async fn upload(
    bucket: &Bucket,
    queue: &mpsc::Sender<kernel::Request>,
    ready: Vec<Ready>,
) -> Result<()> {
    let mut uploads = JoinSet::new();
    let (mut flows, mut basin) = (vec![], vec![]);
    let mut ready = ready.into_iter();
    loop {
        while uploads.len() < UPLOADS
            && let Some(next) = ready.next()
        {
            uploads.spawn(next.upload(bucket.clone()));
        }
        let Some(done) = uploads.join_next().await else {
            break;
        };
        match done?? {
            (Some(flow), lowest, etag) => flows.push((flow, lowest, etag)),
            (None, lowest, etag) => basin.push((lowest, etag)),
        }
    }
    publish(queue, Change::Complete { flows, basin }).await
}

/// What a pass is to give BulkOrders to.
#[derive(Default)]
pub struct Wanted {
    /// These Flows, or if none are given, all.
    pub flows: Option<BTreeSet<String>>,
    /// Whether to do so for the Basin.
    pub basin: bool,
}

/// Give what a snapshot has BulkOrders of up to `target` bytes and a request. Finish any that
/// were left. No other server's or task's changes to the indexes may be under way.
pub async fn archive(
    bucket: &Bucket,
    snapshot: &Snapshot,
    queue: &mpsc::Sender<kernel::Request>,
    target: usize,
    wanted: Wanted,
) -> Result<()> {
    let source = Arc::new(Source::of(snapshot)?);
    let kernel = snapshot.kernel_view.as_ref();
    let kernel = kernel.context("no kernel.turso")?.connect()?;
    let (from, index) = (source.clone(), kernel.clone());
    let left = tokio::task::spawn_blocking(move || {
        anyhow::Ok((
            VecDeque::from(flow_orders::unfinished(&from.index)?),
            VecDeque::from(orders::unfinished(&index)?),
        ))
    });
    let (mut flows, mut basin) = left.await??;
    while !flows.is_empty() || !basin.is_empty() {
        let some_of_basin: Vec<_> = basin.drain(..basin.len().min(CHANGES)).collect();
        let room = CHANGES - some_of_basin.len();
        let some_of_flows: Vec<_> = flows.drain(..flows.len().min(room)).collect();
        let from = source.clone();
        let again = tokio::task::spawn_blocking(move || {
            let basin = some_of_basin.iter();
            let basin = basin.map(|row| Ok(Ready::basin(orders::again(&from.spool, row)?)));
            let flows = some_of_flows.iter();
            let flows = flows.map(|row| Ready::flow(&from, &row.flow, from.again(row)?));
            basin.chain(flows).collect::<Result<Vec<_>>>()
        });
        upload(bucket, queue, again.await??).await?;
    }

    // The latest backup has every event before it, whether or not a BulkOrder does.
    let latest = crate::epilogue::latest_checkpoint(bucket).await?;
    let (from, prefix) = (source.clone(), snapshot.prefix.clone());
    let first = tokio::task::spawn_blocking(move || {
        let mut ready = VecDeque::new();
        if wanted.basin {
            let start = orders::start(&kernel, latest.as_ref())?;
            let planned = orders::plan(&from.spool, start, &prefix, target)?;
            ready.extend(planned.into_iter().map(Ready::basin));
        }
        let flows = wanted.flows.map_or_else(|| from.feeds.flows(), Ok)?;
        anyhow::Ok((flows.into_iter(), ready))
    });
    let (mut flows, mut planned) = first.await??;
    loop {
        // Read enough for the next event.
        let from = source.clone();
        let read = tokio::task::spawn_blocking(move || {
            let mut events: usize = planned.iter().map(Ready::events).sum();
            while planned.len() < CHANGES
                && events < PLANNED
                && let Some(flow) = flows.next()
            {
                for sealed in from.plan(&flow, target)? {
                    let ready = Ready::flow(&from, &flow, sealed)?;
                    events += ready.events();
                    planned.push_back(ready);
                }
            }
            anyhow::Ok((flows, planned))
        });
        (flows, planned) = read.await??;
        let (mut ready, mut events) = (vec![], 0);
        while ready.len() < CHANGES
            && events < PLANNED
            && let Some(next) = planned.pop_front()
        {
            events += next.events();
            ready.push(next);
        }
        if ready.is_empty() {
            return Ok(());
        }
        publish(queue, plan(&ready)).await?;
        upload(bucket, queue, ready).await?;
    }
}

/// How often to look for events that are due, unless they may wait for less than that.
const LOOK: Duration = Duration::from_secs(1);

/// Flows whose events are to have BulkOrders at once.
#[derive(Default)]
pub struct Demand {
    flows: Mutex<BTreeSet<String>>,
    pub(crate) bell: Notify,
}
impl Demand {
    pub fn add(&self, flow: &str) {
        self.flows.lock().unwrap().insert(flow.into());
        self.bell.notify_one();
    }
}

/// Gives events BulkOrders between backups.
pub struct Upkeep {
    pub config: Config,
    pub demand: Arc<Demand>,
    waiting: Waiting,
    /// Where the Basin's BulkOrders end, and since when it has had client's events after.
    since: Option<(BigUint, Instant)>,
    /// Whether some may have been planned and not finished.
    unfinished: bool,
}
impl Upkeep {
    pub fn new(config: Config) -> Self {
        Self {
            config,
            demand: Arc::default(),
            waiting: Waiting::default(),
            since: None,
            unfinished: true,
        }
    }
    /// Whether the Basin is to have any.
    pub fn basin(&self) -> bool {
        !self.config.max_age.is_zero()
    }
    pub fn period(&self) -> Duration {
        match self.basin() {
            true => (self.config.max_age / 4).clamp(Duration::from_millis(10), LOOK),
            false => LOOK,
        }
    }
    /// Look at everything again, as whoever archived last may have left some of it.
    pub fn again(&mut self) {
        self.waiting.again();
        self.unfinished = true;
    }
    /// Whether the Basin has events enough, or old enough, for a BulkOrder.
    fn basin_is_due(&mut self, snapshot: &Snapshot, now: Instant) -> Result<bool> {
        if !self.basin() {
            return Ok(false);
        }
        let kernel = snapshot.kernel_view.as_ref();
        let kernel = kernel.context("no kernel.turso")?.connect()?;
        let end = orders::start(&kernel, None)?;
        let covered = kernel::covered(&kernel)?.unwrap_or_default();
        // A backup may have every event before it without any.
        let large = end.milestone >= covered
            && *snapshot.prefix.coordinate() >= end.coordinate + self.config.target_bytes;
        let last = end.milestone.max(covered);
        // Events that only keep the indexes call for none.
        if snapshot.activity <= last {
            self.since = None;
            return Ok(false);
        }
        let (at, since) = self.since.get_or_insert((last.clone(), now));
        if *at != last {
            (*at, *since) = (last, now);
        }
        Ok(large || now.duration_since(*since) >= self.config.max_age)
    }
    /// The same as for `archive`.
    pub async fn run(
        &mut self,
        bucket: &Bucket,
        snapshot: &Snapshot,
        queue: &mpsc::Sender<kernel::Request>,
    ) -> Result<()> {
        let target = self.config.target_bytes;
        let basin = self.basin_is_due(snapshot, Instant::now())?;
        let (mut waiting, from) = (std::mem::take(&mut self.waiting), snapshot.clone());
        let (waiting, due) = tokio::task::spawn_blocking(move || {
            let due = waiting.due(&from, target);
            (waiting, due)
        })
        .await?;
        self.waiting = waiting;
        let mut due = due?;
        due.append(&mut self.demand.flows.lock().unwrap());
        if !basin && due.is_empty() && !self.unfinished {
            return Ok(());
        }
        let flows = Some(due);
        if let Err(error) = archive(bucket, snapshot, queue, target, Wanted { flows, basin }).await
        {
            self.again();
            return Err(error);
        }
        self.unfinished = false;
        Ok(())
    }
}
