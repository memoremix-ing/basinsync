use super::*;
use crate::{
    server_auth::{self, Seat},
    server_role::{Lookup, Update},
};
use basinsync::{
    auth::Gate,
    follower::{Lost, author},
    object_read::Retrying,
};
use std::collections::BTreeMap;
use tokio::sync::broadcast;

/// Test-only progress reports for the pipeline's model-based tests, which
/// wait until the server can make no progress without them.
#[cfg(test)]
mod progress {
    use std::{
        collections::BTreeMap,
        sync::{Mutex, OnceLock},
    };
    #[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
    pub(super) enum Phase {
        #[default]
        Working,
        /// Waiting for a message.
        Waiting,
        /// The preparer waits for a batch slot.
        Slot,
        /// The preparer holds a slot and waits for the test to close a batch.
        Gate,
    }
    #[derive(Clone, Debug, Default)]
    pub(super) struct Progress {
        /// Messages the preparer received.
        pub taken: usize,
        pub preparer: Phase,
        /// Publications the preparer sent.
        pub sent: usize,
        /// Publications the publisher received.
        pub received: usize,
        pub publisher: Phase,
        /// Each commit batch's blobs, or `None` for a backup's `commitkernel`,
        /// in the order the preparer closed them.
        pub batches: Vec<Option<Vec<Vec<u8>>>>,
        /// Batches the test lets the preparer close, if it gates them.
        pub gate: Option<std::sync::Arc<tokio::sync::Semaphore>>,
        /// Kernel requests sent to the preparer, and those answered, counted
        /// before the answer is sent.
        pub kernel: usize,
        pub answered: usize,
        /// Times the backup worker waited for a pass.
        pub backup_waits: usize,
        /// Whether publication stopped.
        pub halted: Option<tokio::sync::watch::Receiver<bool>>,
    }

    static PROGRESS: OnceLock<Mutex<BTreeMap<String, Progress>>> = OnceLock::new();
    fn all() -> std::sync::MutexGuard<'static, BTreeMap<String, Progress>> {
        PROGRESS.get_or_init(Default::default).lock().unwrap()
    }
    pub(super) fn update(bucket: &str, report: impl FnOnce(&mut Progress)) {
        report(all().entry(bucket.to_owned()).or_default());
    }
    pub(super) fn read(bucket: &str) -> Progress {
        all().get(bucket).cloned().unwrap_or_default()
    }
    pub(super) fn reset(bucket: &str) {
        all().remove(bucket);
    }
    /// Hold this bucket's preparer before it closes each batch.
    pub(super) fn gate(bucket: &str) {
        update(bucket, |p| {
            p.gate = Some(std::sync::Arc::new(tokio::sync::Semaphore::new(0)))
        });
    }
    /// Let the preparer close one batch. It counts as working from now.
    pub(super) fn open(bucket: &str) {
        update(bucket, |p| {
            if let Some(gate) = &p.gate {
                p.preparer = Phase::Working;
                gate.add_permits(1);
            }
        });
    }
    /// Wait for the test, unless publication stops, as a closed slot would.
    pub(super) async fn close(bucket: &str, mut halted: tokio::sync::watch::Receiver<bool>) {
        let Some(gate) = read(bucket).gate else {
            return;
        };
        update(bucket, |p| p.preparer = Phase::Gate);
        tokio::select! {
            permit = gate.acquire() => permit.unwrap().forget(),
            _ = halted.wait_for(|halted| *halted) => {}
        }
        update(bucket, |p| p.preparer = Phase::Working);
    }
}
macro_rules! progress {
    ($bucket:expr, $report:expr) => {
        #[cfg(test)]
        progress::update(&$bucket.name(), $report);
    };
}
#[cfg(test)]
mod mbt;
fn submission_outcome<T>(
    result: &std::result::Result<T, Failure>,
    published: bool,
) -> &'static str {
    if !published {
        return "failed";
    }
    match result {
        Ok(_) => "ok",
        Err(Failure::Error(status, _)) if status.is_server_error() => "failed",
        Err(_) => "rejected",
    }
}

/// One Reservoir's requests, for the pipeline that both share.
pub(super) trait Work: Sized + Send + 'static {
    type Reply: Answer;
    /// What preparation needs besides the Reservoir's own state.
    type Context: Clone + Send + 'static;
    const NAME: &str;
    fn lookup(lookup: Lookup) -> Self;
    fn kernel(request: basinsync::kernel::Request) -> Self;
    fn barrier(reply: oneshot::Sender<Result<()>>) -> Self;
    /// Its size, if it can share a batch.
    fn batched(&self) -> Option<usize>;
    /// Answer that publication stopped.
    fn reject(self, prefix: &timeline::Prefix);
    /// Prepare queued requests until the queue closes.
    fn prepare(
        preparation: &mut Preparation<Self>,
        queue: &mut mpsc::Receiver<Self>,
    ) -> impl Future<Output = Result<()>> + Send;
    /// Start the Reservoir's own background work, if it has any.
    fn upkeep(upkeep: Upkeep<Self>) -> Option<tokio::task::JoinHandle<()>> {
        let _ = upkeep;
        None
    }
}

/// What a Reservoir's own background work may use while its server leads.
pub(super) struct Upkeep<W: Work> {
    bucket: Site,
    context: W::Context,
    published: watch::Receiver<timeline::Prefix>,
    snapshots: watch::Receiver<Option<timeline::Snapshot>>,
    queue: mpsc::Sender<W>,
    config: CleanupConfig,
    halted: watch::Receiver<bool>,
    shutdown: watch::Receiver<bool>,
}

/// A reply that waits for its batch's publication.
pub(super) trait Answer: Send + 'static {
    fn kernel(channel: oneshot::Sender<Result<Viewpoint>>, viewpoint: Viewpoint) -> Self;
    fn finish(self, published: bool, prefix: &timeline::Prefix);
    #[cfg(test)]
    fn is_kernel(&self) -> bool;
    /// Whether it accepts a client's request.
    fn accepts(&self) -> bool;
}

pub(super) fn answer_kernel(
    channel: oneshot::Sender<Result<Viewpoint>>,
    viewpoint: Viewpoint,
    published: bool,
) {
    let _ = channel.send(if published {
        Ok(viewpoint)
    } else {
        Err(anyhow::anyhow!("publication stopped"))
    });
}

pub(super) struct CommitReply {
    trace: obs::Submission,
    channel: oneshot::Sender<ApiReply<Position>>,
    result: Result<Position, Failure>,
    _admission: OwnedSemaphorePermit,
}
pub(super) enum Reply {
    Kernel {
        channel: oneshot::Sender<Result<Viewpoint>>,
        viewpoint: Viewpoint,
    },
    Cleanup(oneshot::Sender<Result<()>>),
    Commit(CommitReply),
    Reserve {
        trace: obs::Submission,
        channel: oneshot::Sender<ApiReply<heap::Outcome>>,
        result: Result<heap::Outcome, Failure>,
        _admission: OwnedSemaphorePermit,
    },
    Auth {
        trace: obs::Submission,
        channel: oneshot::Sender<ApiReply<server_auth::Acted>>,
        result: Result<server_auth::Acted, Failure>,
    },
}
impl Answer for Reply {
    fn kernel(channel: oneshot::Sender<Result<Viewpoint>>, viewpoint: Viewpoint) -> Self {
        Self::Kernel { channel, viewpoint }
    }
    #[cfg(test)]
    fn is_kernel(&self) -> bool {
        matches!(self, Self::Kernel { .. })
    }
    fn accepts(&self) -> bool {
        matches!(
            self,
            Self::Commit(CommitReply { result: Ok(_), .. }) | Self::Reserve { result: Ok(_), .. }
        )
    }
    fn finish(self, published: bool, prefix: &timeline::Prefix) {
        match self {
            Reply::Kernel { channel, viewpoint } => answer_kernel(channel, viewpoint, published),
            Reply::Cleanup(reply) => {
                let _ = reply.send(if published {
                    Ok(())
                } else {
                    Err(anyhow::anyhow!("publication stopped"))
                });
            }
            Reply::Commit(reply) => {
                let result = if published {
                    reply.result
                } else {
                    Err(stopped())
                };
                reply.trace.finish(
                    submission_outcome(&result, published),
                    prefix.milestone(),
                    !reply.channel.is_closed(),
                );
                let _ = reply.channel.send(observed(result, prefix));
            }
            Reply::Reserve {
                trace,
                channel,
                result,
                _admission,
            } => {
                let result = if published { result } else { Err(stopped()) };
                trace.finish(
                    submission_outcome(&result, published),
                    prefix.milestone(),
                    !channel.is_closed(),
                );
                let _ = channel.send(observed(result, prefix));
            }
            Reply::Auth {
                trace,
                channel,
                result,
            } => {
                let result = if published { result } else { Err(stopped()) };
                trace.finish(
                    submission_outcome(&result, published),
                    prefix.milestone(),
                    !channel.is_closed(),
                );
                let _ = channel.send(observed(result, prefix));
            }
        }
    }
}

pub(super) struct Batch<R> {
    pub trace: obs::BatchTrace,
    pub prepared: Option<timeline::Prepared>,
    pub prefix: timeline::Prefix,
    pub replies: Vec<R>,
    pub _permit: OwnedSemaphorePermit,
}
impl<R: Answer> Batch<R> {
    fn finish(mut self, published: bool, prefix: &timeline::Prefix) {
        self.trace.finish(published);
        for reply in self.replies {
            reply.finish(published, prefix);
        }
    }
}
pub(super) enum Publication<R> {
    Batch(Batch<R>),
    Barrier(oneshot::Sender<Result<timeline::Prefix>>),
    Refresh(
        timeline::Prefix,
        Option<timeline::Snapshot>,
        oneshot::Sender<Result<timeline::Prefix>>,
    ),
}
impl<R: Answer> Publication<R> {
    fn reject(self, prefix: &timeline::Prefix) {
        match self {
            Self::Batch(batch) => batch.finish(false, prefix),
            Self::Barrier(reply) | Self::Refresh(_, _, reply) => {
                let _ = reply.send(Err(anyhow::anyhow!("publication stopped")));
            }
        }
    }
}

#[derive(Clone)]
struct Stop {
    signal: watch::Sender<bool>,
    batches: Arc<Semaphore>,
    lost: watch::Sender<Option<Lost>>,
}
impl Stop {
    /// Say why, before anything is answered `stopped`.
    fn because(&self, error: &anyhow::Error) {
        if let Some(lost) = error.downcast_ref::<Lost>() {
            self.lost.send_replace(Some(lost.clone()));
        }
    }
    fn stop(&self) {
        self.signal.send_replace(true);
        self.batches.close();
    }
}
impl Drop for Stop {
    fn drop(&mut self) {
        self.stop();
    }
}

/// Who hears of each publication.
struct Outlets {
    backups: watch::Sender<Option<timeline::Snapshot>>,
    orders: Option<mpsc::Sender<basinsync::analogue::DurableEvent>>,
    updates: broadcast::Sender<Update>,
}

async fn publish<R: Answer>(
    bucket: Site,
    mut queue: mpsc::Receiver<Publication<R>>,
    published: watch::Sender<timeline::Prefix>,
    stop: Stop,
    mut halted: watch::Receiver<bool>,
    outlets: Outlets,
) -> Result<()> {
    let Outlets {
        backups,
        orders,
        updates,
    } = outlets;
    let mut prefix = published.borrow().clone();
    let result = async {
        loop {
            progress!(bucket, |p| p.publisher = progress::Phase::Waiting);
            let message = tokio::select! {
                biased;
                _ = halted.changed() => bail!("preparation stopped"),
                message = queue.recv() => message,
            };
            let Some(message) = message else { return Ok(()); };
            progress!(bucket, |p| {
                p.received += 1;
                p.publisher = progress::Phase::Working;
            });
            if *halted.borrow() {
                message.reject(&prefix);
                bail!("preparation stopped");
            }
            match message {
                Publication::Batch(mut batch) => {
                    let span=batch.trace.span.clone();
                    async {
                    batch.trace.publishing();
                    let snapshot = batch.prepared.as_ref().and_then(|p| p.snapshot());
                    let mut update = None;
                    let next = match batch.prepared.take() {
                        Some(prepared) => match obs::measured("publish", bucket.reservoir.operation("timeline", "jet_timeline"), prepared.publish_with_bytes(&bucket, &prefix)).await {
                            Ok((next, bytes)) => {
                                if bucket.identity.is_some() {
                                    update = Some(Update { milestone: next.milestone().clone(), event: bytes.as_slice().into() });
                                }
                                if let Some(orders) = &orders {
                                    let _ = orders.try_send(basinsync::analogue::DurableEvent { milestone: next.milestone().clone(), bytes });
                                }
                                next
                            },
                            Err(error) => {
                                stop.because(&error);
                                batch.finish(false, &prefix);
                                return Err(error);
                            }
                        },
                        None => prefix.clone(),
                    };
                    anyhow::ensure!(next == batch.prefix, "prepared batch prefix mismatch");
                    let advanced = next != prefix;
                    prefix = next;
                    published.send_replace(prefix.clone());
                    // Only now, so whoever subscribes and then reads the prefix misses nothing.
                    if let Some(update) = update {
                        let _ = updates.send(update);
                    }
                    if let Some(snapshot) = snapshot {
                        backups.send_replace(Some(snapshot));
                    }
                    if advanced {
                        metrics::gauge!("basinsync_last_success_timestamp_seconds", "operation"=>bucket.reservoir.operation("timeline", "jet_timeline")).set(time::OffsetDateTime::now_utc().unix_timestamp() as f64);
                        tracing::info!(milestone=%prefix.milestone(), requests=batch.replies.iter().filter(|r| r.accepts()).count(), "put of success");
                    }
                    progress!(bucket, |p| p.answered += batch
                        .replies
                        .iter()
                        .filter(|r| r.is_kernel())
                        .count());
                    batch.finish(true, &prefix);
                    Ok::<_, anyhow::Error>(())
                    }.instrument(span).await?;
                }
                Publication::Barrier(reply) => {
                    let _ = reply.send(Ok(prefix.clone()));
                }
                Publication::Refresh(next, snapshot, reply) => {
                    anyhow::ensure!(next.milestone() >= prefix.milestone() && (next.milestone() != prefix.milestone() || next == prefix), "refreshed prefix disagrees with publication");
                    prefix = next;
                    published.send_replace(prefix.clone());
                    if let Some(snapshot) = snapshot {
                        backups.send_replace(Some(snapshot));
                    }
                    let _ = reply.send(Ok(prefix.clone()));
                }
            }
        }
    }.await;
    if let Err(error) = &result {
        tracing::error!(%error, "publication stopped");
        stop.stop();
        queue.close();
        while let Ok(message) = queue.try_recv() {
            message.reject(&prefix);
        }
    }
    result
}

pub(super) struct Preparation<W: Work> {
    pub bucket: Site,
    pub stager: Option<timeline::Stager>,
    pub context: W::Context,
    output: mpsc::Sender<Publication<W::Reply>>,
    published: watch::Receiver<timeline::Prefix>,
    halted: watch::Receiver<bool>,
    shutdown: watch::Receiver<bool>,
    draining: bool,
    batches: Arc<Semaphore>,
    pub batch_max: usize,
    pub batch_wait: Duration,
    status_probe_max_age: Duration,
    last_probe: Option<tokio::time::Instant>,
    lost: watch::Sender<Option<Lost>>,
}
impl<W: Work> Preparation<W> {
    pub async fn next(&mut self, queue: &mut mpsc::Receiver<W>) -> Result<Option<W>> {
        anyhow::ensure!(!*self.halted.borrow(), "publication stopped");
        if *self.shutdown.borrow() && !self.draining {
            self.draining = true;
            queue.close();
        }
        loop {
            tokio::select! {
                biased;
                _ = self.halted.changed() => bail!("publication stopped"),
                _ = self.shutdown.changed(), if !self.draining => {
                    self.draining = true;
                    queue.close();
                },
                message = queue.recv() => return Ok(message),
            }
        }
    }
    /// Fill a batch from the queue, and return the message that ended it, if any.
    pub async fn collect(
        &mut self,
        queue: &mut mpsc::Receiver<W>,
        first: W,
    ) -> Result<(Vec<W>, Option<W>)> {
        let mut total = first.batched().unwrap_or(0);
        let mut batch = vec![first];
        let deadline = tokio::time::Instant::now() + self.batch_wait;
        while batch.len() < self.batch_max {
            anyhow::ensure!(!*self.halted.borrow(), "publication stopped");
            let message = match queue.try_recv() {
                Ok(message) => Some(message),
                Err(mpsc::error::TryRecvError::Disconnected) => None,
                Err(mpsc::error::TryRecvError::Empty) => {
                    tokio::time::timeout_at(deadline, self.next(queue))
                        .await
                        .unwrap_or(Ok(None))?
                }
            };
            let Some(message) = message else { break };
            progress!(self.bucket, |p| p.taken += 1);
            match message.batched() {
                Some(size) if total + size <= MAX_BODY => {
                    total += size;
                    batch.push(message);
                }
                _ => return Ok((batch, Some(message))),
            }
        }
        Ok((batch, None))
    }
    /// Wait for a place in the pipeline.
    pub async fn slot(&self) -> Result<OwnedSemaphorePermit> {
        self.batches
            .clone()
            .acquire_owned()
            .await
            .context("publication stopped")
    }
    pub async fn send(&mut self, publication: Publication<W::Reply>) -> Result<()> {
        anyhow::ensure!(!*self.halted.borrow(), "publication stopped");
        self.output
            .send(publication)
            .await
            .map_err(|_| anyhow::anyhow!("publication stopped"))?;
        progress!(self.bucket, |p| p.sent += 1);
        Ok(())
    }
    /// The published state, which nothing prepared is ahead of. Unless a recent
    /// probe will do, it includes what other servers had published by now.
    pub async fn refreshed(&mut self, before_write: bool) -> Result<timeline::State> {
        let (reply, complete) = oneshot::channel();
        self.send(Publication::Barrier(reply)).await?;
        let prefix = complete.await.context("publication barrier stopped")??;
        let mut basin = self
            .stager
            .take()
            .context("missing preparation state")?
            .into_settled(&prefix)?;
        // Count freshness from before the IO, so a slow probe cannot extend it.
        let started = tokio::time::Instant::now();
        // Writes always probe; status reuses a fresh probe.
        if before_write
            || self
                .last_probe
                .is_none_or(|last| started.duration_since(last) >= self.status_probe_max_age)
        {
            if self.bucket.identity.is_some() {
                // Another server's event here is a lost race.
                let next = &basin.milestone + 1u8;
                let taken = self
                    .bucket
                    .persist(|| timeline::exists(&self.bucket, &next))
                    .await?;
                if taken {
                    let key = timeline::key(self.bucket.reservoir, &next)?;
                    let leader = self.bucket.persist(|| author(&self.bucket, &key)).await?;
                    let lost = Lost { leader };
                    // Before returning, which drops the requests at hand.
                    self.lost.send_replace(Some(lost.clone()));
                    return Err(lost.into());
                }
            } else {
                timeline::refresh_if_advanced(&self.bucket, &mut basin).await?;
            }
            self.last_probe = Some(started);
        }
        let (reply, complete) = oneshot::channel();
        let snapshot = basin.snapshot()?;
        self.send(Publication::Refresh(basin.prefix(), snapshot, reply))
            .await?;
        anyhow::ensure!(
            complete.await.context("publication refresh stopped")?? == basin.prefix(),
            "refresh acknowledgement mismatch"
        );
        Ok(basin)
    }
    /// Whether everything prepared is published.
    pub fn settled(&self) -> Result<bool> {
        let stager = self.stager.as_ref().context("missing preparation state")?;
        Ok(stager.prefix() == *self.published.borrow())
    }
    /// Catch up, then say which of the Flows exist.
    pub async fn look_up(&mut self, lookup: Lookup) -> Result<()> {
        let state = self.refreshed(true).await?;
        let mut revisions = BTreeMap::new();
        for flow in lookup.flows {
            if let Some(revision) = state.flow_revision(&flow)? {
                revisions.insert(flow, revision);
            }
        }
        self.stager = Some(state.into_stager());
        let _ = lookup.reply.send(revisions);
        Ok(())
    }
    pub async fn write_stager(&mut self) -> Result<timeline::Stager> {
        if self.settled()? {
            let basin = self.refreshed(true).await?;
            self.stager = Some(basin.into_stager());
        }
        self.stager.take().context("missing preparation state")
    }
    /// Answer once everything prepared so far is published.
    pub async fn barrier(&mut self, reply: oneshot::Sender<Result<()>>) -> Result<()> {
        let (barrier, complete) = oneshot::channel();
        self.output
            .send(Publication::Barrier(barrier))
            .await
            .map_err(|_| anyhow::anyhow!("publication stopped"))?;
        let result = complete
            .await
            .context("backup barrier stopped")
            .and_then(|r| r)
            .map(|_| ());
        let _ = reply.send(result);
        Ok(())
    }
    /// Publish a KernelSpace operation in an event of its own.
    pub async fn kernel(&mut self, request: basinsync::kernel::Request) -> Result<()> {
        #[cfg(test)]
        let backup = matches!(
            request.operation,
            basinsync::kernel::Operation::Commit { .. }
        );
        let permit = self
            .batches
            .clone()
            .acquire_owned()
            .await
            .context("publication stopped")?;
        let mut stager = self.write_stager().await?;
        let operation = self.bucket.reservoir.operation("kernel", "jet_kernel");
        #[cfg(test)]
        let name = self.bucket.name();
        let (stager, batch) = tokio::task::spawn_blocking(move || {
            let mut trace = obs::BatchTrace::new(operation);
            trace.span.follows_from(request.span.id());
            let _entered = trace.span.clone().entered();
            match stager.prepare_kernel(request.operation) {
                Ok((prepared, viewpoint)) => {
                    trace.prepared(stager.prefix().milestone());
                    let batch = Batch {
                        trace,
                        prefix: stager.prefix(),
                        prepared: Some(prepared),
                        replies: vec![W::Reply::kernel(request.reply, viewpoint)],
                        _permit: permit,
                    };
                    Ok((stager, Some(batch)))
                }
                Err(error) => {
                    trace.finish(false);
                    #[cfg(test)]
                    progress::update(&name, |p| p.answered += 1);
                    let _ = request.reply.send(Err(error));
                    anyhow::ensure!(!stager.poisoned(), "database group restoration failed");
                    Ok((stager, None))
                }
            }
        })
        .await
        .context("kernel preparation panicked")??;
        self.stager = Some(stager);
        if let Some(batch) = batch {
            #[cfg(test)]
            if backup {
                progress::update(&self.bucket.name(), |p| p.batches.push(None));
            }
            self.output
                .send(Publication::Batch(batch))
                .await
                .map_err(|_| anyhow::anyhow!("publication stopped"))?;
            progress!(self.bucket, |p| p.sent += 1);
        }
        Ok(())
    }
}
impl Preparation<Message> {
    async fn auth(&mut self, request: server_auth::Queued) -> Result<()> {
        let permit = self.slot().await?;
        let beside = self.context.beside(&self.bucket).await?;
        let mut stager = self.write_stager().await?;
        let gate = self.context.gate.clone();
        let (stager, batch) = tokio::task::spawn_blocking(move || {
            let mut trace = obs::BatchTrace::new("auth");
            let _entered = trace.span.clone().entered();
            let server_auth::Queued {
                key,
                act,
                reply,
                trace: mut submission,
            } = request;
            submission.assigned(&trace);
            let (prepared, result) = server_auth::prepare(&mut stager, &gate, beside, (key, act));
            anyhow::ensure!(!stager.poisoned(), "database group restoration failed");
            trace.prepared(stager.prefix().milestone());
            let batch = Batch {
                trace,
                prefix: stager.prefix(),
                prepared,
                replies: vec![Reply::Auth {
                    trace: submission,
                    channel: reply,
                    result,
                }],
                _permit: permit,
            };
            Ok((stager, batch))
        })
        .await
        .context("auth preparation panicked")??;
        self.stager = Some(stager);
        self.send(Publication::Batch(batch)).await
    }
    /// Put in effect the changes through `through`, which the Jet has.
    async fn confirm(&mut self, through: u64, milestone: String) -> Result<()> {
        let auth = |stager: &timeline::Stager| stager.auth().effect.number;
        if through <= auth(self.stager.as_ref().context("missing preparation state")?) {
            return Ok(());
        }
        let permit = self.slot().await?;
        let mut stager = self.write_stager().await?;
        let (stager, batch) = tokio::task::spawn_blocking(move || {
            let mut trace = obs::BatchTrace::new("auth");
            let _entered = trace.span.clone().entered();
            let prepared = (through > auth(&stager))
                .then(|| stager.prepare_intents(&[], Some((through, &milestone))))
                .transpose();
            let prepared = prepared.unwrap_or_else(|error| {
                trace.preparation_failed();
                tracing::error!(error = format!("{error:#}"), "confirmation failed");
                None
            });
            anyhow::ensure!(!stager.poisoned(), "database group restoration failed");
            trace.prepared(stager.prefix().milestone());
            let batch = Batch {
                trace,
                prefix: stager.prefix(),
                prepared,
                replies: vec![],
                _permit: permit,
            };
            Ok((stager, batch))
        })
        .await
        .context("confirmation panicked")??;
        self.stager = Some(stager);
        self.send(Publication::Batch(batch)).await
    }
    async fn run(&mut self, queue: &mut mpsc::Receiver<Message>) -> Result<()> {
        let mut pending = None;
        loop {
            anyhow::ensure!(!*self.halted.borrow(), "publication stopped");
            if *self.shutdown.borrow() && !self.draining {
                self.draining = true;
                queue.close();
            }
            let message = match pending.take() {
                Some(message) => Some(message),
                None => {
                    progress!(self.bucket, |p| p.preparer = progress::Phase::Waiting);
                    self.next(queue).await.inspect(|_| {
                        progress!(self.bucket, |p| {
                            p.taken += 1;
                            p.preparer = progress::Phase::Working;
                        });
                    })?
                }
            };
            let Some(message) = message else {
                return Ok(());
            };
            let span = match &message {
                Message::Commit(c) => c.trace.span.clone(),
                Message::Reserve(r) => r.trace.span.clone(),
                Message::Status { span, .. } => span.clone(),
                Message::Kernel(request) => request.span.clone(),
                Message::Auth(request) => request.trace.span.clone(),
                _ => tracing::Span::none(),
            };
            async {
                match message {
                    Message::BackupBarrier(reply) => self.barrier(reply).await?,
                    Message::Kernel(request) => self.kernel(request).await?,
                    Message::Revisions(lookup) => self.look_up(lookup).await?,
                    Message::Auth(request) => self.auth(request).await?,
                    Message::Confirm { through, milestone } => {
                        self.confirm(through, milestone).await?;
                    }
                    Message::InspectCommit { mut request, reply } => {
                        let mut stager = self.write_stager().await?;
                        let (stager, request) = tokio::task::spawn_blocking(move || {
                            stager.inspect_children(&request.marker.edges, &mut request.proofs)?;
                            Ok::<_, anyhow::Error>((stager, request))
                        })
                        .await
                        .context("marker inspection panicked")??;
                        self.stager = Some(stager);
                        let _ = reply.send(Ok(request));
                    }
                    Message::Promote { command, reply } => {
                        let permit = self.slot().await?;
                        let mut stager = self.write_stager().await?;
                        let (stager, batch) = tokio::task::spawn_blocking(move || {
                            let trace = obs::BatchTrace::new("promotion");
                            let _entered = trace.span.clone().entered();
                            let result = stager.prepare_promotion(command);
                            maintenance_batch(stager, result, reply, permit, trace)
                        })
                        .await
                        .context("promotion preparation panicked")??;
                        self.stager = Some(stager);
                        self.output
                            .send(Publication::Batch(batch))
                            .await
                            .map_err(|_| anyhow::anyhow!("publication stopped"))?;
                    }
                    Message::InspectHeap { mut request, reply } => {
                        let mut stager = self.write_stager().await?;
                        let (stager, request) = tokio::task::spawn_blocking(move || {
                            stager.inspect_heap(&mut request)?;
                            Ok::<_, anyhow::Error>((stager, request))
                        })
                        .await
                        .context("heap inspection panicked")??;
                        self.stager = Some(stager);
                        let _ = reply.send(Ok(request));
                    }
                    Message::Cleanup { command, reply } => {
                        let permit = self.slot().await?;
                        let mut stager = self.write_stager().await?;
                        let (stager, batch) = tokio::task::spawn_blocking(move || {
                            let trace = obs::BatchTrace::new("cleanup");
                            let _entered = trace.span.clone().entered();
                            let result = stager.prepare_cleanup(command);
                            maintenance_batch(stager, result, reply, permit, trace)
                        })
                        .await
                        .context("cleanup preparation panicked")??;
                        self.stager = Some(stager);
                        self.output
                            .send(Publication::Batch(batch))
                            .await
                            .map_err(|_| anyhow::anyhow!("publication stopped"))?;
                    }
                    Message::Reserve(reservation) => {
                        let permit = self.slot().await?;
                        let stager = self.write_stager().await?;
                        let gate = self.context.gate.clone();
                        let (stager, batch) = tokio::task::spawn_blocking(move || {
                            prepare_reservation(stager, &gate, reservation, permit)
                        })
                        .await
                        .context("reservation preparation panicked")??;
                        self.stager = Some(stager);
                        anyhow::ensure!(!*self.halted.borrow(), "publication stopped");
                        self.output
                            .send(Publication::Batch(batch))
                            .await
                            .map_err(|_| anyhow::anyhow!("publication stopped"))?;
                    }
                    Message::Status {
                        key, flow, reply, ..
                    } => {
                        let object = format!("flow:{flow}");
                        let gate = self.context.gate.clone();
                        let decide = |basin: &timeline::State| {
                            gate.decide(&basin.auth, key.as_ref(), [("reader", object.as_str())])
                        };
                        let mut basin = self.refreshed(false).await?;
                        if decide(&basin).is_err() {
                            // Refuse only by what no other server is past.
                            self.stager = Some(basin.into_stager());
                            basin = self.refreshed(true).await?;
                        }
                        if let Err(refusal) = decide(&basin) {
                            let response = observed(Err(refusal.into()), &basin.prefix());
                            self.stager = Some(basin.into_stager());
                            let _ = reply.send(response);
                            return Ok(());
                        }
                        let latest = if let Some(viewpoint) = basin.latest(&flow)? {
                            let revision = basin
                                .flow_revision(&flow)?
                                .context("missing Flow revision")?;
                            let mut location = basin.location(&flow, &viewpoint)?;
                            // Only retained image-edit fixtures lack an indexed location.
                            if location.is_none() {
                                let mut milestone = basin.milestone.clone();
                                while milestone > 0u8.into() {
                                    let bytes = basinsync::object_read::if_present(&self.bucket)?
                                        .get_retrying(timeline::key(
                                            self.bucket.reservoir,
                                            &milestone,
                                        )?)
                                        .await?;
                                    anyhow::ensure!(
                                        bytes.status_code() == 200,
                                        "missing historical marker event"
                                    );
                                    if let Some(range) = event::blob_ranges(bytes.as_slice())?
                                        .into_iter()
                                        .find(|r| r.flow == flow && r.viewpoint == viewpoint)
                                    {
                                        location = Some(basinsync::turso::Location {
                                            upstream: milestone,
                                            offset: range.offset,
                                            length: range.length,
                                            sha384: range.sha384,
                                        });
                                        break;
                                    }
                                    milestone -= 1u8;
                                }
                            }
                            let location = location.context("missing committed marker location")?;
                            let access = if location.length == 0 {
                                None
                            } else if self
                                .bucket
                                .persist(|| {
                                    basinsync::epilogue::matches_marker(
                                        &self.bucket,
                                        &flow,
                                        &revision,
                                        &viewpoint,
                                        &location,
                                    )
                                })
                                .await?
                            {
                                Some(
                                    basinsync::range_get::presign(
                                        &self.bucket,
                                        &basinsync::epilogue::flow_key(
                                            &flow, &revision, &viewpoint,
                                        )?,
                                        8,
                                        location.length,
                                    )
                                    .await?,
                                )
                            } else {
                                Some(
                                    basinsync::range_get::presign(
                                        &self.bucket,
                                        &timeline::key(self.bucket.reservoir, &location.upstream)?,
                                        location.offset,
                                        location.length,
                                    )
                                    .await?,
                                )
                            };
                            Some(LatestMarker {
                                viewpoint,
                                length: location.length,
                                access,
                            })
                        } else {
                            None
                        };
                        let response = observed(Ok(EpilogueStatus { latest }), &basin.prefix());
                        self.stager = Some(basin.into_stager());
                        let _ = reply.send(response);
                    }
                    Message::Commit(first) => {
                        progress!(self.bucket, |p| p.preparer = progress::Phase::Slot);
                        let permit = self.slot().await?;
                        progress!(self.bucket, |p| p.preparer = progress::Phase::Working);
                        #[cfg(test)]
                        progress::close(&self.bucket.name(), self.halted.clone()).await;
                        let batch;
                        (batch, pending) = self.collect(queue, Message::Commit(first)).await?;
                        let batch: Vec<_> = batch
                            .into_iter()
                            .filter_map(|message| match message {
                                Message::Commit(commit) => Some(commit),
                                _ => None,
                            })
                            .collect();
                        progress!(self.bucket, |p| p.batches.push(Some(
                            batch
                                .iter()
                                .map(|c| c.request.marker.blob.clone())
                                .collect()
                        )));
                        let stager = self.write_stager().await?;
                        let gate = self.context.gate.clone();
                        let (stager, batch) = tokio::task::spawn_blocking(move || {
                            prepare(stager, &gate, batch, permit)
                        })
                        .await
                        .context("preparation task panicked")??;
                        self.stager = Some(stager);
                        anyhow::ensure!(!*self.halted.borrow(), "publication stopped");
                        self.output
                            .send(Publication::Batch(batch))
                            .await
                            .map_err(|_| anyhow::anyhow!("publication stopped"))?;
                        progress!(self.bucket, |p| p.sent += 1);
                    }
                }
                Ok::<_, anyhow::Error>(())
            }
            .instrument(span)
            .await?;
        }
    }
}

fn maintenance_batch(
    stager: timeline::Stager,
    result: Result<Option<timeline::Prepared>>,
    reply: oneshot::Sender<Result<()>>,
    permit: OwnedSemaphorePermit,
    mut trace: obs::BatchTrace,
) -> Result<(timeline::Stager, Batch<Reply>)> {
    if result.is_err() {
        trace.preparation_failed();
    }
    let (prepared, replies) = match result {
        Ok(prepared) => (prepared, vec![Reply::Cleanup(reply)]),
        Err(error) => {
            let _ = reply.send(Err(error));
            anyhow::ensure!(!stager.poisoned(), "database group restoration failed");
            (None, vec![])
        }
    };
    trace.prepared(stager.prefix().milestone());
    let batch = Batch {
        trace,
        prefix: stager.prefix(),
        prepared,
        replies,
        _permit: permit,
    };
    Ok((stager, batch))
}

fn prepare(
    mut stager: timeline::Stager,
    gate: &Gate,
    mut requests: Vec<QueuedCommit>,
    permit: OwnedSemaphorePermit,
) -> Result<(timeline::Stager, Batch<Reply>)> {
    let mut trace = obs::BatchTrace::new("commit");
    let _entered = trace.span.clone().entered();
    for request in &mut requests {
        request.trace.assigned(&trace);
    }
    let mut expected = BTreeMap::<String, Viewpoint>::new();
    let mut commands = Vec::new();
    let mut replies = Vec::new();
    for queued in requests {
        let Commit {
            flow,
            mut marker,
            viewpoint,
            proofs,
        } = queued.request;
        let object = format!("flow:{flow}");
        let needs = [("writer", object.as_str())];
        let refusal = gate.decide(stager.auth(), queued.key.as_ref(), needs);
        let next = match expected.get(&flow) {
            Some(next) => next.clone(),
            None => stager.expected(&flow)?,
        };
        let result = if let Err(refusal) = refusal {
            Err(refusal.into())
        } else if viewpoint != next {
            Err(Failure::Mismatch(ViewpointMismatch {
                next: Position { viewpoint: next },
            }))
        } else if let Some(error) = stager.check_children(&marker.edges, &proofs)? {
            Err(Failure::new(
                StatusCode::UNPROCESSABLE_ENTITY,
                error.code,
                error.message,
            ))
        } else {
            marker.verified = proofs
                .into_iter()
                .filter_map(|(id, p)| p.ok().map(|p| (id, p)))
                .collect();
            expected.insert(flow.clone(), viewpoint.next());
            commands.push(event::FlowCommand {
                markers: BTreeMap::from([(flow, marker)]),
            });
            Ok(Position { viewpoint })
        };
        replies.push(Reply::Commit(CommitReply {
            trace: queued.trace,
            channel: queued.reply,
            result,
            _admission: queued.admission,
        }));
    }
    let prepared = if commands.is_empty() {
        None
    } else {
        match stager.prepare(commands) {
            Ok(prepared) => Some(prepared),
            Err(error) => {
                trace.preparation_failed();
                anyhow::ensure!(!stager.poisoned(), "database group restoration failed");
                for reply in &mut replies {
                    if let Reply::Commit(reply) = reply
                        && reply.result.is_ok()
                    {
                        reply.result = Err(Failure::new(
                            StatusCode::INTERNAL_SERVER_ERROR,
                            "transaction_failed",
                            &error,
                        ));
                    }
                }
                None
            }
        }
    };
    let prefix = stager.prefix();
    trace.prepared(prefix.milestone());
    if prepared.is_some() {
        tracing::debug!(milestone=%prefix.milestone(), "batch prepared");
    } else {
        tracing::debug!(milestone=%prefix.milestone(), "batch rejected");
    }
    Ok((
        stager,
        Batch {
            trace,
            prepared,
            prefix,
            replies,
            _permit: permit,
        },
    ))
}

fn prepare_reservation(
    mut stager: timeline::Stager,
    gate: &Gate,
    mut reservation: QueuedReservation,
    permit: OwnedSemaphorePermit,
) -> Result<(timeline::Stager, Batch<Reply>)> {
    let mut trace = obs::BatchTrace::new("reserve");
    let _entered = trace.span.clone().entered();
    reservation.trace.assigned(&trace);
    let expected = stager.expected(&reservation.request.flow)?;
    let object = format!("flow:{}", reservation.request.flow);
    let needs = [("writer", object.as_str())];
    let refusal = gate.decide(stager.auth(), reservation.key.as_ref(), needs);
    // Only a Flow without a committed marker expects Viewpoint zero.
    let (prepared, result) = if let Err(refusal) = refusal {
        (None, Err(refusal.into()))
    } else if expected == Viewpoint::zero() {
        (
            None,
            Err(Failure::new(
                StatusCode::NOT_FOUND,
                "flow_not_found",
                "commit the Flow before reserving nodes",
            )),
        )
    } else if reservation.request.viewpoint != expected {
        (
            None,
            Err(Failure::Mismatch(ViewpointMismatch {
                next: Position {
                    viewpoint: expected,
                },
            })),
        )
    } else {
        match stager.prepare_heap(&reservation.request) {
            Ok((prepared, outcome)) => (prepared, Ok(outcome)),
            Err(error) => {
                trace.preparation_failed();
                anyhow::ensure!(!stager.poisoned(), "database group restoration failed");
                (
                    None,
                    Err(Failure::new(
                        StatusCode::INTERNAL_SERVER_ERROR,
                        "transaction_failed",
                        error,
                    )),
                )
            }
        }
    };
    let prefix = stager.prefix();
    trace.prepared(prefix.milestone());
    Ok((
        stager,
        Batch {
            trace,
            prepared,
            prefix,
            replies: vec![Reply::Reserve {
                trace: reservation.trace,
                channel: reservation.reply,
                result,
                _admission: reservation.admission,
            }],
            _permit: permit,
        },
    ))
}

impl Work for Message {
    type Reply = Reply;
    type Context = Seat;
    const NAME: &str = "Basin";
    fn lookup(lookup: Lookup) -> Self {
        Self::Revisions(lookup)
    }
    fn kernel(request: basinsync::kernel::Request) -> Self {
        Self::Kernel(request)
    }
    fn barrier(reply: oneshot::Sender<Result<()>>) -> Self {
        Self::BackupBarrier(reply)
    }
    fn batched(&self) -> Option<usize> {
        match self {
            Self::Commit(commit) => Some(commit.size()),
            _ => None,
        }
    }
    fn reject(self, prefix: &timeline::Prefix) {
        Message::reject(self, prefix)
    }
    async fn prepare(
        preparation: &mut Preparation<Self>,
        queue: &mut mpsc::Receiver<Self>,
    ) -> Result<()> {
        preparation.run(queue).await
    }
    fn upkeep(upkeep: Upkeep<Self>) -> Option<tokio::task::JoinHandle<()>> {
        let Upkeep {
            bucket,
            context,
            published,
            snapshots,
            queue,
            config,
            halted,
            shutdown,
        } = upkeep;
        let (mut failed, mut leaving) = (halted.clone(), shutdown.clone());
        let changes = server_auth::see_through(
            context,
            bucket.clone(),
            published,
            snapshots.clone(),
            queue.clone(),
        );
        Some(tokio::spawn(async move {
            let changes = async {
                tokio::select! {
                    () = changes => {}
                    _ = failed.wait_for(|failed| *failed) => {}
                    _ = leaving.wait_for(|leaving| *leaving) => {}
                }
            };
            let cleanup = async {
                if !config.interval.is_zero() {
                    cleanup_loop(bucket, snapshots, queue, config, halted, shutdown).await;
                }
            };
            tokio::join!(changes, cleanup);
        }))
    }
}

impl<W: Work> Worker<W> {
    pub(super) async fn run(
        mut self,
        mut queue: mpsc::Receiver<W>,
        published: watch::Sender<timeline::Prefix>,
        shutdown: watch::Receiver<bool>,
    ) -> Result<()> {
        self.state.open_writers()?;
        let (orders, events) = mpsc::channel(2);
        let analogue_enabled = !self.settings.analogue.max_age.is_zero();
        let coverage = basinsync::analogue::Coverage::default();
        let analogue_job = analogue_enabled.then(|| {
            tokio::spawn(basinsync::analogue::run(
                self.bucket.clone(),
                published.subscribe(),
                self.settings.analogue.clone(),
                events,
                coverage.clone(),
            ))
        });
        let targets = self.snapshots;
        targets.send_replace(self.state.snapshot()?);
        let snapshots = targets.subscribe();
        let (kernel_queue, mut kernel_requests) = mpsc::channel::<basinsync::kernel::Request>(2);
        let maintenance = self.maintenance.clone();
        #[cfg(test)]
        let name = self.bucket.name();
        let kernel_prefix = published.subscribe();
        let kernel_bridge = tokio::spawn(async move {
            while let Some(request) = kernel_requests.recv().await {
                #[cfg(test)]
                progress::update(&name, |p| p.kernel += 1);
                if let Err(error) = maintenance.send(W::kernel(request)).await {
                    error.0.reject(&kernel_prefix.borrow());
                }
            }
        });
        let (backup_stop, backup_shutdown) = watch::channel(false);
        let backup_on_shutdown = self.settings.backup_on_shutdown;
        let backup_job = if !self.settings.backup_interval.is_zero() || backup_on_shutdown {
            Some(tokio::spawn(basinsync::backup::run(
                self.bucket.clone(),
                snapshots.clone(),
                basinsync::backup::Cadence {
                    interval: self.settings.backup_interval,
                    bytes: self.settings.backup_bytes.clone(),
                    gets: self.settings.backup_gets.clone(),
                    coverage,
                },
                kernel_queue,
                backup_shutdown,
                backup_on_shutdown,
                basinsync::kernel::promotion::Limits {
                    tasks: self.settings.cleanup.tasks,
                    nodes: self.settings.cleanup.marking,
                    concurrency: self.settings.cleanup.concurrency,
                },
                self.settings.analogue.target_bytes,
            )))
        } else {
            drop(kernel_queue);
            None
        };
        let (output, receiver) = mpsc::channel(PIPELINE_BATCHES - 1);
        let published_rx = published.subscribe();
        let (signal, halted) = watch::channel(false);
        #[cfg(test)]
        progress::update(&self.bucket.name(), |p| p.halted = Some(halted.clone()));
        let telemetry = tokio::spawn(obs::sample_loop(
            self.bucket.reservoir,
            snapshots.clone(),
            shutdown.clone(),
            halted.clone(),
        ));
        let batches = Arc::new(Semaphore::new(PIPELINE_BATCHES));
        let stop = Stop {
            signal,
            batches: batches.clone(),
            lost: self.lost.clone(),
        };
        // An invalid entry found by any task stops publication as a lost race does.
        let mut invalid = basinsync::sequence::invalid_entries(&self.bucket);
        let invalid_stop = stop.clone();
        let invalid_watch = tokio::spawn(async move {
            if invalid.wait_for(Option::is_some).await.is_ok() {
                invalid_stop.stop();
            }
            std::future::pending::<()>().await;
        });
        let invalid_bucket = self.bucket.clone();
        let publisher = tokio::spawn(publish(
            self.bucket.clone(),
            receiver,
            published,
            stop.clone(),
            halted.clone(),
            Outlets {
                backups: targets,
                orders: analogue_enabled.then_some(orders),
                updates: self.updates,
            },
        ));
        let coordination_queue = self.maintenance.clone();
        let cleanup_job = W::upkeep(Upkeep {
            bucket: self.bucket.clone(),
            context: self.context.clone(),
            published: published_rx.clone(),
            snapshots,
            queue: self.maintenance,
            config: self.settings.cleanup,
            halted: halted.clone(),
            shutdown: shutdown.clone(),
        });
        let (drain, preparation_shutdown) = watch::channel(false);
        let mut external_shutdown = shutdown.clone();
        let mut failed = halted.clone();
        let maintenance = coordination_queue;
        let coordinator = tokio::spawn(async move {
            if !*external_shutdown.borrow() && !*failed.borrow() {
                tokio::select! { _=external_shutdown.changed()=>{}, _=failed.changed()=>{} }
            }
            if backup_on_shutdown && backup_job.is_some() && !*failed.borrow() {
                let (reply, complete) = oneshot::channel();
                if maintenance.send(W::barrier(reply)).await.is_ok() {
                    let _ = complete.await;
                }
            }
            backup_stop.send_replace(true);
            let backup = if let Some(job) = backup_job {
                job.await.context("backup task panicked")
            } else {
                Ok(())
            };
            drain.send_replace(true);
            backup
        });
        let mut preparation = Preparation::<W> {
            bucket: self.bucket,
            stager: Some(self.state.into_stager()),
            context: self.context,
            output,
            published: published_rx,
            halted,
            shutdown: preparation_shutdown,
            draining: false,
            batches,
            batch_max: self.settings.batch_max,
            batch_wait: self.settings.batch_wait,
            status_probe_max_age: self.settings.status_probe_max_age,
            last_probe: None,
            lost: self.lost.clone(),
        };
        let result = W::prepare(&mut preparation, &mut queue).await;
        if let Err(error) = &result {
            tracing::error!(%error, "preparation stopped");
            stop.stop();
            queue.close();
            while let Ok(message) = queue.try_recv() {
                message.reject(&preparation.published.borrow());
            }
        }
        drop(preparation);
        let publication = publisher
            .await
            .context("publication task panicked")
            .and_then(|r| r);
        let cleanup_result = if let Some(job) = cleanup_job {
            job.await.context("cleanup task panicked")
        } else {
            Ok(())
        };
        let backup_result = coordinator.await.context("shutdown coordinator panicked")?;
        telemetry.await.context("telemetry sampler panicked")?;
        cleanup_result?;
        backup_result?;
        kernel_bridge
            .await
            .context("kernel request bridge panicked")?;
        if let Some(job) = analogue_job {
            job.await.context("Analogue worker panicked")?;
        }
        invalid_watch.abort();
        if let Some(key) = basinsync::sequence::invalid_entries(&invalid_bucket)
            .borrow()
            .clone()
        {
            anyhow::bail!("stopped at a zero-byte invalid entry: {key}");
        }
        if self.lost.borrow().is_some() {
            return Ok(());
        }
        result.and(publication)
    }
}

#[derive(Clone)]
pub(super) struct CleanupConfig {
    pub interval: Duration,
    pub tasks: usize,
    pub edges: usize,
    pub nodes: usize,
    pub concurrency: usize,
    pub marking: usize,
}
async fn maintenance(queue: &mpsc::Sender<Message>, command: cleanup::Command) -> Result<()> {
    let slot = queue.try_reserve().context("request queue busy")?;
    let (reply, complete) = oneshot::channel();
    slot.send(Message::Cleanup { command, reply });
    complete.await.context("cleanup publication stopped")?
}
async fn promote_maintenance(
    queue: &mpsc::Sender<Message>,
    command: basinsync::promotion::Command,
) -> Result<()> {
    let slot = queue.try_reserve().context("request queue busy")?;
    let (reply, complete) = oneshot::channel();
    slot.send(Message::Promote { command, reply });
    complete.await.context("promotion publication stopped")?
}
async fn cleanup_loop(
    bucket: Site,
    snapshots: watch::Receiver<Option<timeline::Snapshot>>,
    queue: mpsc::Sender<Message>,
    config: CleanupConfig,
    mut halted: watch::Receiver<bool>,
    mut shutdown: watch::Receiver<bool>,
) {
    loop {
        if *halted.borrow() || *shutdown.borrow() {
            return;
        }
        tokio::select! { _ = halted.changed() => return, _ = shutdown.changed() => return, _ = tokio::time::sleep(config.interval) => {} }
        let Some(snapshot) = snapshots.borrow().clone() else {
            continue;
        };
        let tasks = config.tasks;
        let nodes = config.nodes;
        let cycle = async {
            let work = tokio::task::spawn_blocking(move || cleanup::scan(&snapshot, tasks, nodes))
                .await
                .context("cleanup scan panicked")??;
            if !work.tasks.is_empty() {
                maintenance(
                    &queue,
                    cleanup::Command {
                        tasks: work.tasks,
                        erased: vec![],
                        detaching: vec![],
                        freed_at: cleanup::now()?,
                        edge_limit: config.edges,
                    },
                )
                .await?;
            }
            if !work.detaching.is_empty() {
                maintenance(
                    &queue,
                    cleanup::Command {
                        tasks: vec![],
                        erased: vec![],
                        detaching: work.detaching,
                        freed_at: cleanup::now()?,
                        edge_limit: config.edges,
                    },
                )
                .await?;
            }
            let erased = cleanup::erase(&bucket, work.freed, config.concurrency).await;
            if !erased.is_empty() {
                maintenance(
                    &queue,
                    cleanup::Command {
                        tasks: vec![],
                        erased,
                        detaching: vec![],
                        freed_at: cleanup::now()?,
                        edge_limit: config.edges,
                    },
                )
                .await?;
            }
            let Some(snapshot) = snapshots.borrow().clone() else {
                return Ok(());
            };
            let marking = config.marking;
            let work = tokio::task::spawn_blocking(move || {
                basinsync::promotion::scan(&snapshot, tasks, marking)
            })
            .await
            .context("marking scan panicked")??;
            if !work.marking.marked.is_empty() {
                promote_maintenance(&queue, work.marking).await?;
            }
            let promoted =
                basinsync::promotion::promote(&bucket, work.promote, config.concurrency).await;
            if !promoted.is_empty() {
                promote_maintenance(
                    &queue,
                    basinsync::promotion::Command {
                        promoted,
                        at: cleanup::now()?,
                        ..Default::default()
                    },
                )
                .await?;
            }
            let signed =
                basinsync::promotion::confirm_signs(&bucket, work.ready, config.concurrency).await;
            if !signed.is_empty() {
                promote_maintenance(
                    &queue,
                    basinsync::promotion::Command {
                        signed,
                        at: cleanup::now()?,
                        ..Default::default()
                    },
                )
                .await?;
            }
            Ok::<_, anyhow::Error>(())
        };
        // Finish the current phase (including S3 cleanup) rather than dropping it.
        if let Err(error) = obs::measured("cleanup", "userspace", cycle).await {
            tracing::warn!(%error,"cleanup deferred");
        }
    }
}
