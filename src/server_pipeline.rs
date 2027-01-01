use super::*;
use crate::{
    server_compaction::{Rounds, Swept},
    server_role::Update,
    server_rsocket::{Answered, unknown_outcome},
};
use basinsync::{
    archive,
    batch::{Draft, Refusal, Verdict},
    deltaflow::{Code, Outcome},
    follower::{Lost, author},
    kernel::{Operation as Kernel, compaction::Step::Ask},
    object_read::Retrying,
};
use std::collections::BTreeSet;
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
#[cfg(test)]
pub(crate) use mbt::backup_waits;
#[cfg(test)]
mod tests;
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

fn answer_kernel(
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

/// Answer a deltaflow, whose `outcome` stands if `published`.
fn answer_deltaflow(
    trace: obs::Submission,
    channel: oneshot::Sender<Answered>,
    outcome: Outcome,
    published: bool,
    prefix: &timeline::Prefix,
) {
    let outcome = if published {
        outcome
    } else {
        unknown_outcome()
    };
    let result = match outcome.code() {
        None => "ok",
        Some(Code::Internal | Code::Stopped) => "failed",
        Some(_) => "rejected",
    };
    trace.finish(result, prefix.milestone(), !channel.is_closed());
    let _ = channel.send((outcome, prefix.milestone().clone()));
}

/// A reply that waits for its batch's publication.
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
    Deltaflow {
        trace: obs::Submission,
        channel: oneshot::Sender<Answered>,
        outcome: Outcome,
    },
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
    Compact {
        trace: obs::Submission,
        channel: oneshot::Sender<ApiReply<server_compaction::Compacting>>,
        result: Result<server_compaction::Compacting, Failure>,
    },
    CompactKernel {
        trace: obs::Submission,
        channel: oneshot::Sender<ApiReply<server_kernel::Compacting>>,
        result: Result<server_kernel::Compacting, Failure>,
    },
    Branch {
        trace: obs::Submission,
        channel: oneshot::Sender<ApiReply<server_branching::Answer>>,
        result: Result<server_branching::Answer, Failure>,
    },
}
/// Answer a request once it is known whether its batch was published.
fn settle<T>(
    trace: obs::Submission,
    channel: oneshot::Sender<ApiReply<T>>,
    result: Result<T, Failure>,
    published: bool,
    prefix: &timeline::Prefix,
) {
    let result = if published { result } else { Err(stopped()) };
    trace.finish(
        submission_outcome(&result, published),
        prefix.milestone(),
        !channel.is_closed(),
    );
    let _ = channel.send(observed(result, prefix));
}
/// How the answer to one request goes with its batch.
type Answers<T> = fn(obs::Submission, oneshot::Sender<ApiReply<T>>, Result<T, Failure>) -> Reply;

impl Reply {
    #[cfg(test)]
    fn is_kernel(&self) -> bool {
        matches!(self, Self::Kernel { .. })
    }
    /// Whether it accepts a client's request.
    fn accepts(&self) -> bool {
        matches!(
            self,
            Self::Commit(CommitReply { result: Ok(_), .. })
                | Self::Reserve { result: Ok(_), .. }
                | Self::Deltaflow {
                    outcome: Outcome::Success,
                    ..
                }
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
                settle(reply.trace, reply.channel, reply.result, published, prefix);
            }
            Reply::Deltaflow {
                trace,
                channel,
                outcome,
            } => answer_deltaflow(trace, channel, outcome, published, prefix),
            Reply::Reserve {
                trace,
                channel,
                result,
                _admission,
            } => settle(trace, channel, result, published, prefix),
            Reply::Auth {
                trace,
                channel,
                result,
            } => settle(trace, channel, result, published, prefix),
            Reply::Compact {
                trace,
                channel,
                result,
            } => settle(trace, channel, result, published, prefix),
            Reply::CompactKernel {
                trace,
                channel,
                result,
            } => settle(trace, channel, result, published, prefix),
            Reply::Branch {
                trace,
                channel,
                result,
            } => settle(trace, channel, result, published, prefix),
        }
    }
}

struct Batch {
    trace: obs::BatchTrace,
    prepared: Option<timeline::Prepared>,
    prefix: timeline::Prefix,
    replies: Vec<Reply>,
    _permit: OwnedSemaphorePermit,
}
impl Batch {
    fn finish(mut self, published: bool, prefix: &timeline::Prefix) {
        self.trace.finish(published);
        for reply in self.replies {
            reply.finish(published, prefix);
        }
    }
}
enum Publication {
    Batch(Batch),
    Barrier(oneshot::Sender<Result<timeline::Prefix>>),
    Refresh(
        timeline::Prefix,
        Option<timeline::Snapshot>,
        oneshot::Sender<Result<timeline::Prefix>>,
    ),
}
impl Publication {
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
    updates: broadcast::Sender<Update>,
}

async fn publish(
    bucket: Site,
    mut queue: mpsc::Receiver<Publication>,
    published: watch::Sender<timeline::Prefix>,
    stop: Stop,
    mut halted: watch::Receiver<bool>,
    outlets: Outlets,
) -> Result<()> {
    let Outlets { backups, updates } = outlets;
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
                    let snapshot = batch.prepared.as_ref().map(|p| p.snapshot());
                    let mut update = None;
                    let next = match batch.prepared.take() {
                        Some(prepared) => match obs::measured("publish", "timeline", prepared.publish_with_bytes(&bucket, &prefix)).await {
                            Ok((next, bytes)) => {
                                if bucket.identity.is_some() {
                                    update = Some(Update { milestone: next.milestone().clone(), event: bytes.as_slice().into() });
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
                        metrics::gauge!("basinsync_last_success_timestamp_seconds", "operation"=>"timeline").set(time::OffsetDateTime::now_utc().unix_timestamp() as f64);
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

struct Preparation {
    bucket: Site,
    stager: Option<timeline::Stager>,
    gate: Gate,
    output: mpsc::Sender<Publication>,
    published: watch::Receiver<timeline::Prefix>,
    halted: watch::Receiver<bool>,
    shutdown: watch::Receiver<bool>,
    draining: bool,
    batches: Arc<Semaphore>,
    batch_max: usize,
    batch_wait: Duration,
    status_probe_max_age: Duration,
    recheck: Duration,
    last_probe: Option<tokio::time::Instant>,
    lost: watch::Sender<Option<Lost>>,
}
impl Preparation {
    async fn next(&mut self, queue: &mut mpsc::Receiver<Message>) -> Result<Option<Message>> {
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
    async fn collect(
        &mut self,
        queue: &mut mpsc::Receiver<Message>,
        first: Message,
    ) -> Result<(Vec<Message>, Option<Message>)> {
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
    async fn slot(&self) -> Result<OwnedSemaphorePermit> {
        self.batches
            .clone()
            .acquire_owned()
            .await
            .context("publication stopped")
    }
    async fn send(&mut self, publication: Publication) -> Result<()> {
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
    async fn refreshed(&mut self, before_write: bool) -> Result<timeline::State> {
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
                    let key = timeline::key(&next)?;
                    let author = self.bucket.persist(|| author(&self.bucket, &key)).await?;
                    // All that this one ever tried to write is published.
                    let lost = Lost {
                        leader: author.endpoint,
                        unknown: false,
                    };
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
    fn settled(&self) -> Result<bool> {
        let stager = self.stager.as_ref().context("missing preparation state")?;
        Ok(stager.prefix() == *self.published.borrow())
    }
    async fn write_stager(&mut self) -> Result<timeline::Stager> {
        if self.settled()? {
            let basin = self.refreshed(true).await?;
            self.stager = Some(basin.into_stager());
        }
        self.stager.take().context("missing preparation state")
    }
    /// The same, once nothing is unpublished, so that it has probed since the request that it
    /// is for arrived. Without an event to prove it, only that shows that no other server is
    /// ahead.
    async fn probed_stager(&mut self) -> Result<timeline::Stager> {
        Ok(self.refreshed(true).await?.into_stager())
    }
    /// See to it that whoever is refused is so by the latest grants.
    async fn check(
        &mut self,
        key: Option<&Presented>,
        needs: BTreeSet<(&'static str, String)>,
    ) -> Result<()> {
        if !self.settled()? {
            let stager = self.stager.as_ref().context("missing preparation state")?;
            let needs = (needs.iter()).map(|(relation, object)| (*relation, object.as_str()));
            if self.gate.decide(stager.auth(), key, needs).is_err() {
                self.stager = Some(self.probed_stager().await?);
            }
        }
        Ok(())
    }
    /// Answer once everything prepared so far is published.
    async fn barrier(&mut self, reply: oneshot::Sender<Result<()>>) -> Result<()> {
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
    async fn kernel(&mut self, request: basinsync::kernel::Request) -> Result<()> {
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
        // Another request may have asked for as much.
        if let Kernel::Compact(Ask { milestone }) = &request.operation
            && stager.compacted()?.requested >= *milestone
        {
            self.stager = Some(stager);
            progress!(self.bucket, |p| p.answered += 1);
            let _ = request.reply.send(Ok(Viewpoint::default()));
            return Ok(());
        }
        let operation = "kernel";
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
                        replies: vec![Reply::Kernel {
                            channel: request.reply,
                            viewpoint,
                        }],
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
    /// Decide commits and deltaflows in turn, and do what is accepted in one event.
    async fn write(&mut self, mut batch: Vec<Message>, permit: OwnedSemaphorePermit) -> Result<()> {
        let trace = obs::BatchTrace::new("write");
        for message in &mut batch {
            match message {
                Message::Commit(commit) => commit.trace.assigned(&trace),
                Message::Deltaflow(deltaflow) => deltaflow.trace.assigned(&trace),
                _ => bail!("not for a batch"),
            }
        }
        for message in &mut batch {
            if let Message::Commit(commit) = message {
                let needs = [("writer", format!("flow:{}", commit.request.flow))];
                self.check(commit.key.as_ref(), needs.into()).await?;
            }
        }
        // `write_stager` probes whenever nothing is unpublished. What a commit conflicts with
        // may be stale otherwise, but no answer to a deltaflow is.
        let deltaflow = |message: &Message| matches!(message, Message::Deltaflow(_));
        let mut fresh = self.settled()? || !batch.iter().any(deltaflow);
        let mut stager = self.write_stager().await?;
        let mut turn = (batch, trace, permit);
        let batch = loop {
            let gate = self.gate.clone();
            let (mut batch, trace, permit) = turn;
            let done;
            (stager, done) = tokio::task::spawn_blocking(move || {
                let _entered = trace.span.clone().entered();
                let (draft, decided) = decide(&mut stager, &gate, &mut batch);
                // Without an event to prove it, only a probe since these requests arrived
                // shows that no other server is ahead.
                if draft.commands().is_empty() && !fresh {
                    return Ok((stager, Err((batch, trace, permit))));
                }
                let batch = prepare(&mut stager, (batch, decided, draft), trace, permit)?;
                Ok::<_, anyhow::Error>((stager, Ok(batch)))
            })
            .await
            .context("preparation task panicked")??;
            turn = match done {
                Ok(batch) => break batch,
                Err(again) => again,
            };
            self.stager = Some(stager);
            stager = self.refreshed(true).await?.into_stager();
            fresh = true;
        };
        self.stager = Some(stager);
        self.send(Publication::Batch(batch)).await
    }
    async fn auth(&mut self, request: server_auth::Queued) -> Result<()> {
        let permit = self.slot().await?;
        let mut stager = self.probed_stager().await?;
        let gate = self.gate.clone();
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
            let (prepared, result) = server_auth::prepare(&mut stager, &gate, (key, act));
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
    /// What `look` finds in the published state, after a probe if `probe`. A refusal rests
    /// only on one that no other server is past.
    async fn look<T: Send + 'static>(
        &mut self,
        mut probe: bool,
        mut look: impl FnMut(&timeline::State) -> Result<Result<T, Failure>> + Send + 'static,
    ) -> Result<(timeline::State, Result<T, Failure>)> {
        loop {
            let basin = self.refreshed(probe).await?;
            let found;
            let basin = tokio::task::spawn_blocking(move || {
                let found = look(&basin);
                (basin, look, found)
            });
            let basin = {
                let (basin, again, result) = basin.await.context("a look panicked")?;
                (look, found) = (again, result?);
                basin
            };
            if probe || found.is_ok() {
                return Ok((basin, found));
            }
            self.stager = Some(basin.into_stager());
            probe = true;
        }
    }
    /// Publish what `change` prepares, if anything, and say so.
    async fn maintain(
        &mut self,
        operation: &'static str,
        reply: oneshot::Sender<Result<()>>,
        change: impl FnOnce(&mut timeline::Stager) -> Result<Option<timeline::Prepared>>
        + Send
        + 'static,
    ) -> Result<()> {
        let permit = self.slot().await?;
        let mut stager = self.write_stager().await?;
        let (stager, batch) = tokio::task::spawn_blocking(move || {
            let trace = obs::BatchTrace::new(operation);
            let _entered = trace.span.clone().entered();
            let result = change(&mut stager);
            maintenance_batch(stager, result, reply, permit, trace)
        })
        .await
        .with_context(|| format!("{operation} preparation panicked"))??;
        self.stager = Some(stager);
        self.output
            .send(Publication::Batch(batch))
            .await
            .map_err(|_| anyhow::anyhow!("publication stopped"))
    }
    /// Decide a request on its own, and publish what it changes.
    async fn decide<T: Send + 'static>(
        &mut self,
        operation: &'static str,
        decide: impl FnOnce(&mut timeline::Stager) -> server_compaction::Decided<T> + Send + 'static,
        answer: Answers<T>,
    ) -> Result<()> {
        let permit = self.slot().await?;
        let mut stager = self.probed_stager().await?;
        let (stager, batch) = tokio::task::spawn_blocking(move || {
            let mut trace = obs::BatchTrace::new(operation);
            let _entered = trace.span.clone().entered();
            let mut decided = decide(&mut stager);
            decided.trace.assigned(&trace);
            anyhow::ensure!(!stager.poisoned(), "database group restoration failed");
            trace.prepared(stager.prefix().milestone());
            let batch = Batch {
                trace,
                prefix: stager.prefix(),
                prepared: decided.prepared,
                replies: vec![answer(decided.trace, decided.reply, decided.result)],
                _permit: permit,
            };
            Ok((stager, batch))
        })
        .await
        .with_context(|| format!("{operation} preparation panicked"))??;
        self.stager = Some(stager);
        self.send(Publication::Batch(batch)).await
    }
    /// Journal a request to compact a Flow, or say how far that has come.
    async fn compact(&mut self, request: server_compaction::Queued) -> Result<()> {
        let (gate, recheck) = (self.gate.clone(), self.recheck);
        if !request.writes() {
            let (key, flow) = request.needs();
            let look = move |basin: &timeline::State| {
                server_compaction::look(&gate, key.as_ref(), &flow, basin)
            };
            let (basin, found) = self.look(false, look).await?;
            request.answer(found, &basin.prefix());
            self.stager = Some(basin.into_stager());
            return Ok(());
        }
        let decide = move |stager: &mut timeline::Stager| {
            server_compaction::decide(stager, &gate, request, recheck)
        };
        let answer = |trace, channel, result| Reply::Compact {
            trace,
            channel,
            result,
        };
        self.decide("compaction", decide, answer).await
    }
    /// Journal a request to compact the Basin, or say how far that has come.
    async fn compact_kernel(&mut self, request: server_kernel::Queued) -> Result<()> {
        let gate = self.gate.clone();
        if !request.writes() {
            let key = request.key();
            let look = move |basin: &timeline::State| {
                let needs = [("admin", basinsync::auth::DATASHED)];
                Ok(match gate.decide(&basin.auth, key.as_ref(), needs) {
                    Ok(()) => Ok(basin.compacted()?),
                    Err(refusal) => Err(refusal.into()),
                })
            };
            let (basin, found) = self.look(false, look).await?;
            request.answer(found, &basin.prefix());
            self.stager = Some(basin.into_stager());
            return Ok(());
        }
        let decide = move |stager: &mut timeline::Stager| request.decide(stager, &gate);
        let answer = |trace, channel, result| Reply::CompactKernel {
            trace,
            channel,
            result,
        };
        self.decide("kernel_compaction", decide, answer).await
    }
    /// Make a branch, or say what there is.
    async fn branch(&mut self, request: server_branching::Queued) -> Result<()> {
        let gate = self.gate.clone();
        if request.writes() {
            let decide = move |stager: &mut timeline::Stager| request.decide(stager, &gate);
            let answer = |trace, channel, result| Reply::Branch {
                trace,
                channel,
                result,
            };
            return self.decide("branching", decide, answer).await;
        }
        let request = Arc::new(request);
        let asked = request.clone();
        let look = move |basin: &timeline::State| asked.look(&gate, basin);
        let (basin, found) = self.look(true, look).await?;
        let request = Arc::into_inner(request).context("a look goes on")?;
        request.answer(found, &basin.prefix());
        self.stager = Some(basin.into_stager());
        Ok(())
    }
    /// Say what a Flow's status is, or where one of its markers is.
    async fn status(
        &mut self,
        key: Option<Presented>,
        flow: String,
        viewpoint: Option<Viewpoint>,
    ) -> Result<ApiReply<EpilogueStatus>> {
        let gate = self.gate.clone();
        let (wanted, asked) = (flow.clone(), viewpoint.clone());
        let look = move |basin: &timeline::State| {
            let object = format!("flow:{wanted}");
            let needs = [("reader", object.as_str())];
            if let Err(refusal) = gate.decide(&basin.auth, key.as_ref(), needs) {
                return Ok(Err(refusal.into()));
            }
            Ok(match &asked {
                Some(viewpoint) => missing(basin, &wanted, viewpoint)?.map_or(Ok(()), Err),
                None => Ok(()),
            })
        };
        let (basin, found) = self.look(false, look).await?;
        let result = match (found, viewpoint) {
            (Err(failure), _) => Err(failure),
            (Ok(()), Some(viewpoint)) => {
                let marker = self.marker(&basin, &flow, viewpoint).await?;
                Ok(EpilogueStatus::Marker { marker })
            }
            (Ok(()), None) => {
                let latest = match basin.latest(&flow)? {
                    Some(latest) => Some(self.marker(&basin, &flow, latest).await?),
                    None => None,
                };
                let origin = basin.origin(&flow)?.map(Into::into);
                Ok(EpilogueStatus::Status { latest, origin })
            }
        };
        let response = observed(result, &basin.prefix());
        self.stager = Some(basin.into_stager());
        Ok(response)
    }
    /// Whether a key may read some Flow, and nothing more.
    async fn admit(&mut self, key: Option<Presented>) -> Result<ApiReply<()>> {
        let gate = self.gate.clone();
        let look = move |basin: &timeline::State| {
            let decided = gate.reads(&basin.auth, key.as_ref());
            Ok(decided.map_err(Into::into))
        };
        let (basin, decided) = self.look(false, look).await?;
        let response = observed(decided, &basin.prefix());
        self.stager = Some(basin.into_stager());
        Ok(response)
    }
    /// Where a client can read a marker, or why it cannot.
    async fn marker(
        &self,
        basin: &timeline::State,
        flow: &str,
        viewpoint: Viewpoint,
    ) -> Result<ShownMarker> {
        let revision = basin
            .flow_revision(flow)?
            .context("missing Flow revision")?;
        let mut location = basin.location(flow, &viewpoint)?;
        // Only retained image-edit fixtures lack an indexed location.
        if location.is_none() {
            let mut milestone = basin.milestone.clone();
            while milestone > 0u8.into() {
                let bytes = basinsync::object_read::if_present(&self.bucket)?
                    .get_retrying(timeline::key(&milestone)?)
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
                        covers: range.covers,
                        leases: range.leases,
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
                    flow,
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
                    &basinsync::epilogue::flow_key(flow, &revision, &viewpoint)?,
                    8,
                    location.length,
                )
                .await?,
            )
        } else {
            Some(
                basinsync::range_get::presign(
                    &self.bucket,
                    &timeline::key(&location.upstream)?,
                    location.offset,
                    location.length,
                )
                .await?,
            )
        };
        Ok(ShownMarker {
            viewpoint,
            covers: location.covers,
            length: location.length,
            access,
        })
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
                Message::Deltaflow(d) => d.trace.span.clone(),
                Message::Reserve(r) => r.trace.span.clone(),
                Message::Status { span, .. } | Message::Admit { span, .. } => span.clone(),
                Message::Kernel(request) => request.span.clone(),
                Message::Auth(request) => request.trace.span.clone(),
                Message::Compactions(request) => request.span(),
                Message::Branches(request) => request.span(),
                Message::Kernels(request) => request.span(),
                _ => tracing::Span::none(),
            };
            async {
                match message {
                    Message::BackupBarrier(reply) => self.barrier(reply).await?,
                    Message::Kernel(request) => self.kernel(request).await?,
                    Message::CatchUp(reply) => {
                        let basin = self.refreshed(true).await?;
                        self.stager = Some(basin.into_stager());
                        let _ = reply.send(());
                    }
                    Message::Auth(request) => self.auth(request).await?,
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
                        let change =
                            move |stager: &mut timeline::Stager| stager.prepare_promotion(command);
                        self.maintain("promotion", reply, change).await?;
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
                        let change =
                            move |stager: &mut timeline::Stager| stager.prepare_cleanup(command);
                        self.maintain("cleanup", reply, change).await?;
                    }
                    Message::Compaction { command, reply } => {
                        let change = move |stager: &mut timeline::Stager| {
                            stager.prepare_compaction(&command)
                        };
                        self.maintain("compaction", reply, change).await?;
                    }
                    Message::Compactions(request) => self.compact(request).await?,
                    Message::Reserve(reservation) => {
                        let permit = self.slot().await?;
                        let needs = reservation.needs();
                        self.check(reservation.key.as_ref(), needs).await?;
                        let stager = self.write_stager().await?;
                        let gate = self.gate.clone();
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
                    Message::Branches(request) => self.branch(request).await?,
                    Message::Kernels(request) => self.compact_kernel(request).await?,
                    Message::Status {
                        key,
                        flow,
                        viewpoint,
                        reply,
                        ..
                    } => {
                        let _ = reply.send(self.status(key, flow, viewpoint).await?);
                    }
                    Message::Admit { key, reply, .. } => {
                        let _ = reply.send(self.admit(key).await?);
                    }
                    first @ (Message::Commit(_) | Message::Deltaflow(_)) => {
                        progress!(self.bucket, |p| p.preparer = progress::Phase::Slot);
                        let permit = self.slot().await?;
                        progress!(self.bucket, |p| p.preparer = progress::Phase::Working);
                        #[cfg(test)]
                        progress::close(&self.bucket.name(), self.halted.clone()).await;
                        let batch;
                        (batch, pending) = self.collect(queue, first).await?;
                        progress!(self.bucket, |p| p.batches.push(Some(
                            batch
                                .iter()
                                .filter_map(|message| match message {
                                    Message::Commit(c) => Some(c.request.marker.blob.clone()),
                                    _ => None,
                                })
                                .collect()
                        )));
                        self.write(batch, permit).await?;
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
) -> Result<(timeline::Stager, Batch)> {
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

/// Why a Flow has no marker at a Viewpoint, if so.
fn missing(basin: &timeline::State, flow: &str, viewpoint: &Viewpoint) -> Result<Option<Failure>> {
    let compacted = *viewpoint < basin.compaction(flow)?.viewpoint;
    let (error, message) = if compacted && !basin.keeps(flow, viewpoint)? {
        ("compacted", "the Flow is compacted past that marker")
    } else if viewpoint.is_none() || basin.latest(flow)?.is_none_or(|latest| latest < *viewpoint) {
        ("marker_not_found", "the Flow has no such marker yet")
    } else {
        return Ok(None);
    };
    Ok(Some(Failure::new(StatusCode::NOT_FOUND, error, message)))
}

/// What one request of a batch comes to, if the batch is published.
enum Decided {
    Commit(Result<Position, Failure>),
    Deltaflow(Outcome),
}
impl Decided {
    /// Whether it rests on what the batch does.
    fn depends(&self) -> bool {
        match self {
            Self::Commit(result) => !matches!(result, Err(Failure::Error(..))),
            Self::Deltaflow(outcome) => !matches!(outcome, Outcome::Failure(..)),
        }
    }
    fn fail(&mut self, error: &anyhow::Error) {
        *self = match self {
            Self::Commit(_) => Self::Commit(Err(unprepared(error))),
            Self::Deltaflow(_) => {
                Self::Deltaflow(Outcome::Failure(Code::Internal, format!("{error:#}")))
            }
        };
    }
}

/// Decide a batch, each request against what those before it leave.
fn decide(
    stager: &mut timeline::Stager,
    gate: &Gate,
    batch: &mut [Message],
) -> (Draft, Vec<Decided>) {
    let mut draft = Draft::default();
    let decided = batch.iter_mut().map(|message| match message {
        Message::Commit(queued) => {
            let decided = decide_commit(stager, gate, queued, &mut draft);
            Decided::Commit(decided.unwrap_or_else(|error| Err(unprepared(&error))))
        }
        Message::Deltaflow(queued) => {
            let decided = decide_deltaflow(stager, gate, queued, &mut draft);
            Decided::Deltaflow(
                decided
                    .unwrap_or_else(|error| Outcome::Failure(Code::Internal, format!("{error:#}"))),
            )
        }
        _ => unreachable!("not for a batch"),
    });
    let decided = decided.collect();
    (draft, decided)
}
fn decide_commit(
    stager: &mut timeline::Stager,
    gate: &Gate,
    queued: &mut QueuedCommit,
    draft: &mut Draft,
) -> Result<Result<Position, Failure>> {
    let Commit {
        flow,
        marker,
        viewpoint,
        stated,
        proofs,
        covers,
    } = &mut queued.request;
    let object = format!("flow:{flow}");
    let needs = [("writer", object.as_str())];
    if let Err(refusal) = gate.decide(stager.auth(), queued.key.as_ref(), needs) {
        return Ok(Err(refusal.into()));
    }
    let relied = (&*covers, marker.leases.as_ref());
    if let Some(refusal) = draft.refuse(flow, viewpoint, relied, stager)? {
        return Ok(Err(refusal.into()));
    }
    if let Some(error) = stager.check_children(&marker.edges, stated, proofs)? {
        let status = StatusCode::UNPROCESSABLE_ENTITY;
        return Ok(Err(Failure::new(status, error.code, error.message)));
    }
    let proofs = std::mem::take(proofs).into_iter();
    marker.verified = proofs.filter_map(|(id, p)| Some((id, p.ok()?))).collect();
    // It is not decided again: a batch that has a command is published or fails.
    let marker = std::mem::take(marker);
    let command = event::FlowCommand {
        markers: [(flow.clone(), marker)].into(),
    };
    draft.commit(command, stager)?;
    Ok(Ok(Position {
        viewpoint: viewpoint.clone(),
    }))
}
fn decide_deltaflow(
    stager: &timeline::Stager,
    gate: &Gate,
    queued: &server_rsocket::Queued,
    draft: &mut Draft,
) -> Result<Outcome> {
    let flows: Vec<_> = (queued.request.flows())
        .map(|flow| format!("flow:{flow}"))
        .collect();
    let needs = flows.iter().map(|flow| ("appender", flow.as_str()));
    if let Err(refusal) = gate.decide(stager.auth(), queued.key.as_ref(), needs) {
        let message = refusal.message().into();
        return Ok(Outcome::Failure(refusal.into(), message));
    }
    Ok(match draft.append(queued.request.clone(), stager)? {
        Verdict::Accepted => Outcome::Success,
        Verdict::Missing(flow) => Outcome::Failure(
            Code::FlowNotFound,
            format!("commit to Flow {flow:?}, or reserve nodes for it, before appending to it"),
        ),
        Verdict::Conflict(latest) => Outcome::Conflict(latest),
    })
}

/// Do what a batch's requests are accepted for.
fn prepare(
    stager: &mut timeline::Stager,
    (batch, mut decided, draft): (Vec<Message>, Vec<Decided>, Draft),
    mut trace: obs::BatchTrace,
    permit: OwnedSemaphorePermit,
) -> Result<Batch> {
    let mut prepared = None;
    if !draft.commands().is_empty() {
        match stager.prepare_batch(&draft) {
            Ok(event) => prepared = Some(event),
            Err(error) => {
                trace.preparation_failed();
                anyhow::ensure!(!stager.poisoned(), "database group restoration failed");
                let resting = decided.iter_mut().filter(|decided| decided.depends());
                resting.for_each(|decided| decided.fail(&error));
            }
        }
    }
    let prefix = stager.prefix();
    trace.prepared(prefix.milestone());
    let outcome = if prepared.is_some() {
        "prepared"
    } else {
        "rejected"
    };
    tracing::debug!(milestone=%prefix.milestone(), outcome, "batch decided");
    let replies = batch.into_iter().zip(decided);
    let replies = replies.filter_map(|(message, decided)| match (message, decided) {
        (Message::Commit(queued), Decided::Commit(result)) => Some(Reply::Commit(CommitReply {
            trace: queued.trace,
            channel: queued.reply,
            result,
            _admission: queued.admission,
        })),
        (Message::Deltaflow(queued), Decided::Deltaflow(outcome)) => Some(Reply::Deltaflow {
            trace: queued.trace,
            channel: queued.reply,
            outcome,
        }),
        _ => None,
    });
    Ok(Batch {
        trace,
        prepared,
        prefix,
        replies: replies.collect(),
        _permit: permit,
    })
}

impl From<Refusal> for Failure {
    fn from(refusal: Refusal) -> Self {
        let error = |error, message: &str| ApiError {
            error,
            message: message.into(),
        };
        match refusal {
            Refusal::Viewpoint { next } => Self::Mismatch(ViewpointMismatch {
                next: Position { viewpoint: next },
            }),
            Refusal::Less { covers } => Self::Covers(CoversTooLow {
                error: error("covers_too_low", "covers less than the marker before"),
                covers,
            }),
            Refusal::More { latest } => Self::Beyond(MilestoneTooHigh {
                error: error("covers_too_high", "the Flow has no such event to cover"),
                latest,
            }),
            Refusal::Weak { strength } => Self::Weak(LeaseTooWeak {
                error: error(
                    "lease_too_weak",
                    "the Flow, at what the marker covers, is stronger than a lease",
                ),
                strength,
            }),
        }
    }
}

fn prepare_reservation(
    mut stager: timeline::Stager,
    gate: &Gate,
    mut reservation: QueuedReservation,
    permit: OwnedSemaphorePermit,
) -> Result<(timeline::Stager, Batch)> {
    let mut trace = obs::BatchTrace::new("reserve");
    let _entered = trace.span.clone().entered();
    reservation.trace.assigned(&trace);
    let needs = reservation.needs();
    let needs = (needs.iter()).map(|(relation, object)| (*relation, object.as_str()));
    let refusal = gate.decide(stager.auth(), reservation.key.as_ref(), needs);
    let (prepared, result) = if let Err(refusal) = refusal {
        (None, Err(refusal.into()))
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

impl Message {
    /// Its size, if it can share a batch.
    fn batched(&self) -> Option<usize> {
        match self {
            Self::Commit(commit) => Some(commit.size()),
            Self::Deltaflow(queued) => Some(queued.request.bytes().len()),
            _ => None,
        }
    }
}

/// Compact Flows, and sweep and mark what their markers let go of, until told to stop.
async fn upkeep(
    rounds: Rounds,
    mut halted: watch::Receiver<bool>,
    mut shutdown: watch::Receiver<bool>,
) {
    if rounds.config.interval.is_zero() {
        return;
    }
    let swept = Arc::new(Swept::default());
    let cleanup = cleanup_loop(
        rounds.bucket.clone(),
        rounds.snapshots.clone(),
        rounds.queue.clone(),
        rounds.config,
        swept.clone(),
        halted.clone(),
        shutdown.clone(),
    );
    let compactions = async {
        tokio::select! {
            () = rounds.run(swept) => {}
            _ = halted.wait_for(|halted| *halted) => {}
            _ = shutdown.wait_for(|leaving| *leaving) => {}
        }
    };
    tokio::join!(compactions, cleanup);
}

/// Back up, and tell whoever can stop the server if its rows turn out to be damaged.
async fn tell(
    backups: impl Future<Output = Result<()>>,
    damage: watch::Sender<bool>,
) -> Result<()> {
    let ended = backups.await;
    damage.send_replace(ended.is_err());
    ended
}

impl Worker {
    pub(super) async fn run(
        mut self,
        mut queue: mpsc::Receiver<Message>,
        published: watch::Sender<timeline::Prefix>,
        shutdown: watch::Receiver<bool>,
    ) -> Result<()> {
        self.state.open()?;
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
                if let Err(error) = maintenance.send(Message::Kernel(request)).await {
                    error.0.reject(&kernel_prefix.borrow());
                }
            }
        });
        let (backup_stop, backup_shutdown) = watch::channel(false);
        let backup_on_shutdown = self.settings.backup_on_shutdown;
        let orders = archive::Upkeep::new(self.settings.archive.clone());
        let archiving = orders.demand.clone();
        let (demand, demanded) = watch::channel(num_bigint::BigUint::ZERO);
        let rounds = basinsync::kernel::compaction::Rounds {
            bucket: Bucket::clone(&self.bucket),
            snapshots: snapshots.clone(),
            queue: kernel_queue.clone(),
            demand,
            look: KERNEL_LOOK,
            recheck: self.settings.cleanup.recheck,
        };
        let (damage, mut damaged) = watch::channel(false);
        let backup_job = tokio::spawn({
            let mut leaving = backup_shutdown.clone();
            let backups = basinsync::backup::run(
                Bucket::clone(&self.bucket),
                snapshots.clone(),
                basinsync::backup::Cadence {
                    interval: self.settings.backup_interval,
                    bytes: self.settings.backup_bytes.clone(),
                    gets: self.settings.backup_gets.clone(),
                },
                kernel_queue,
                backup_shutdown,
                demanded,
                backup_on_shutdown,
                basinsync::kernel::promotion::Limits {
                    tasks: self.settings.cleanup.tasks,
                    nodes: self.settings.cleanup.marking,
                    concurrency: self.settings.cleanup.concurrency,
                },
                orders,
            );
            async move {
                let backups = tell(backups, damage);
                // Whoever leads next takes up a round from where it is left.
                let compactions = async {
                    tokio::select! {
                        () = rounds.run() => {}
                        _ = leaving.wait_for(|leaving| *leaving) => {}
                    }
                };
                tokio::join!(backups, compactions).0
            }
        });
        let (output, receiver) = mpsc::channel(PIPELINE_BATCHES - 1);
        let published_rx = published.subscribe();
        let (signal, halted) = watch::channel(false);
        #[cfg(test)]
        progress::update(&self.bucket.name(), |p| p.halted = Some(halted.clone()));
        let telemetry = tokio::spawn(obs::sample_loop(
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
        // An invalid entry found by any task stops publication as a lost race does, and so does
        // a backup that finds this server's own rows damaged.
        let mut invalid = basinsync::sequence::invalid_entries(&self.bucket);
        let watch_stop = stop.clone();
        let invalid_watch = tokio::spawn(async move {
            tokio::select! {
                Ok(_) = invalid.wait_for(Option::is_some) => watch_stop.stop(),
                Ok(_) = damaged.wait_for(|damaged| *damaged) => watch_stop.stop(),
                else => {}
            }
            // To drop it would stop too.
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
                updates: self.updates,
            },
        ));
        let coordination_queue = self.maintenance.clone();
        let rounds = Rounds {
            bucket: self.bucket.clone(),
            snapshots,
            queue: self.maintenance,
            demand: archiving,
            config: self.settings.cleanup,
        };
        let cleanup_job = tokio::spawn(upkeep(rounds, halted.clone(), shutdown.clone()));
        let (drain, preparation_shutdown) = watch::channel(false);
        let mut external_shutdown = shutdown.clone();
        let mut failed = halted.clone();
        let maintenance = coordination_queue;
        let coordinator = tokio::spawn(async move {
            if !*external_shutdown.borrow() && !*failed.borrow() {
                tokio::select! { _=external_shutdown.changed()=>{}, _=failed.changed()=>{} }
            }
            if backup_on_shutdown && !*failed.borrow() {
                let (reply, complete) = oneshot::channel();
                if maintenance
                    .send(Message::BackupBarrier(reply))
                    .await
                    .is_ok()
                {
                    let _ = complete.await;
                }
            }
            backup_stop.send_replace(true);
            let backup = backup_job.await.context("backup task panicked");
            drain.send_replace(true);
            backup
        });
        let mut preparation = Preparation {
            bucket: self.bucket,
            stager: Some(self.state.into_stager()),
            gate: self.gate,
            output,
            published: published_rx,
            halted,
            shutdown: preparation_shutdown,
            draining: false,
            batches,
            batch_max: self.settings.batch_max,
            batch_wait: self.settings.batch_wait,
            status_probe_max_age: self.settings.status_probe_max_age,
            recheck: self.settings.cleanup.recheck,
            last_probe: None,
            lost: self.lost.clone(),
        };
        let result = preparation.run(&mut queue).await;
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
        let cleanup_result = cleanup_job.await.context("cleanup task panicked");
        let backup_result = coordinator.await.context("shutdown coordinator panicked")?;
        telemetry.await.context("telemetry sampler panicked")?;
        cleanup_result?;
        backup_result??;
        kernel_bridge
            .await
            .context("kernel request bridge panicked")?;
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

/// How often to look whether the Basin is to be compacted.
const KERNEL_LOOK: Duration = Duration::from_millis(if cfg!(test) { 50 } else { 1000 });

#[derive(Clone, Copy)]
pub(super) struct CleanupConfig {
    pub interval: Duration,
    pub tasks: usize,
    pub edges: usize,
    pub nodes: usize,
    pub concurrency: usize,
    pub marking: usize,
    /// How long after a Flow is compacted to look for late uploads once more.
    pub recheck: Duration,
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
    swept: Arc<Swept>,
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
                let tasks = work.tasks.clone();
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
                if let Some(snapshot) = snapshots.borrow().clone() {
                    swept.add(basinsync::compaction::swept(&snapshot, &tasks)?);
                }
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
