//! A coalescing background consumer: give Flows what a Reservoir carries for them,
//! then back it up.
use crate::object_read::Retrying;
use crate::{
    epilogue, event, flow_orders,
    lexidecimal::Viewpoint,
    reservoir::Site,
    timeline::{self, Snapshot},
    turso,
};
use anyhow::{Context, Result, ensure};
use num_bigint::BigUint;
use std::time::Duration;
use tokio::sync::watch;

/// Copy every Flow marker through this immutable, durable snapshot of the Basin.
async fn replicate_flows(bucket: &Site, snapshot: &Snapshot) -> Result<()> {
    let previous = epilogue::latest_checkpoint(bucket).await?;
    let mut milestone = previous
        .as_ref()
        .map_or_else(|| 0u8.into(), |cp| cp.milestone.clone());
    if milestone >= *snapshot.prefix.milestone() {
        return Ok(());
    }
    let conn = snapshot.view.connect()?;
    let mut parent = previous.as_ref().map(|cp| cp.digest.clone());
    while milestone < *snapshot.prefix.milestone() {
        let next = &milestone + 1u8;
        let response = crate::object_read::if_present(bucket)?
            .get_retrying(timeline::key(bucket.reservoir, &next)?)
            .await?;
        ensure!(
            response.status_code() == 200,
            "replication Timeline GET returned HTTP {}",
            response.status_code()
        );
        let bytes = response.as_slice();
        let commands = match event::decode_entry(bytes)? {
            event::Entry::Legacy(command) => vec![event::FlowCommand {
                markers: command.markers,
            }],
            event::Entry::Wal { commands, edit, .. } => {
                edit.validate_version()?;
                edit.physical
                    .validate_binding(&milestone, parent.as_deref())?;
                commands
            }
        };
        let mut flows = std::collections::BTreeMap::<String, Vec<event::Marker>>::new();
        for command in commands {
            for (flow, marker) in command.markers {
                flows.entry(flow).or_default().push(marker);
            }
        }
        let mut copies = tokio::task::JoinSet::new();
        for (flow, markers) in flows {
            let revision = turso::flow_revision(&conn, &flow)?.context("missing Flow revision")?;
            if copies.len() == 8 {
                let copy = copies.join_next().await.context("missing Flow copy")?;
                copy??;
            }
            let bucket = bucket.clone();
            copies.spawn(async move {
                for marker in markers {
                    epilogue::replicate(&bucket, &flow, &revision, &marker).await?;
                }
                Ok::<_, anyhow::Error>(())
            });
        }
        while let Some(copy) = copies.join_next().await {
            copy??;
        }
        milestone = next;
        parent = Some(event::entry_digest(bytes)?);
    }
    ensure!(
        parent.as_deref() == snapshot.prefix.digest(),
        "backup prefix disagrees with Timeline"
    );
    Ok(())
}

pub(crate) async fn internal(
    queue: &tokio::sync::mpsc::Sender<crate::kernel::Request>,
    operation: crate::kernel::Operation,
) -> Result<Viewpoint> {
    let (reply, complete) = tokio::sync::oneshot::channel();
    queue
        .try_send(crate::kernel::Request {
            operation,
            reply,
            span: tracing::Span::current(),
        })
        .map_err(|_| anyhow::anyhow!("backup request queue busy or closed"))?;
    complete.await.context("backup handler stopped")?
}

async fn publish_roots(
    bucket: &Site,
    snapshot: &Snapshot,
    cache: &mut crate::kernel::roots::Cache,
) -> Result<()> {
    let Some(view) = &snapshot.kernel_view else {
        return Ok(());
    };
    let view = view.clone();
    let commits = tokio::task::spawn_blocking(move || crate::kernel::committed(&view)).await??;
    let latest = epilogue::latest_checkpoint(bucket).await?;
    for index in commits {
        let viewpoint = index.viewpoint.clone();
        if latest.as_ref().is_some_and(|cp| cp.viewpoint >= viewpoint) {
            continue;
        }
        let (command, blob) = cache.load(bucket, &index).await?;
        let cp = command.graph.checkpoint(viewpoint, &blob)?;
        let bytes = crate::envbuf::wrap(&blob)?;
        let key = cp.viewpoint.key(&bucket.reservoir.epilogue())?;
        let result = crate::sequence::put_feed(bucket, &key, &bytes, cp.headers()?).await;
        match result {
            Ok(response) if (200..300).contains(&response.status_code()) => {}
            result => {
                ensure!(
                    crate::sequence::present(bucket, &key).await?,
                    "graph marker not published: {result:?}"
                );
                let existing = crate::object_read::if_present(bucket)?
                    .get_retrying(&key)
                    .await?;
                ensure!(
                    existing.status_code() == 200
                        && crate::envbuf::message(existing.as_slice())? == blob,
                    "conflicting graph marker: {result:?}"
                );
                cp.verify_headers(&existing.headers())?;
            }
        }
        metrics::gauge!("basinsync_last_success_timestamp_seconds", "operation"=>bucket.reservoir.operation("backup", "jet_backup"))
            .set(time::OffsetDateTime::now_utc().unix_timestamp() as f64);
        tracing::info!(viewpoint=%cp.viewpoint.decimal(),milestone=%cp.milestone,"backup graph published");
    }
    Ok(())
}

/// When to back up: every `interval`, once catching up from the latest
/// published backup would need this many bytes or GETs.
#[derive(Clone)]
pub struct Cadence {
    pub interval: Duration,
    pub bytes: BigUint,
    pub gets: BigUint,
    /// BulkOrders a catch-up could fetch instead of single events.
    pub coverage: crate::analogue::Coverage,
}
impl Cadence {
    /// Whether catching up from `previous` to `snapshot` costs enough to back up.
    fn due(&self, previous: Option<&epilogue::Checkpoint>, snapshot: &Snapshot) -> bool {
        let zero = BigUint::from(0u8);
        let (milestone, coordinate) =
            previous.map_or((&zero, &zero), |cp| (&cp.milestone, &cp.coordinate));
        let tail = snapshot.prefix.milestone();
        let end = snapshot.prefix.coordinate();
        let bytes = if end > coordinate {
            end - coordinate
        } else {
            zero.clone()
        };
        let gets = match self.coverage.lock() {
            Ok(chain) => crate::analogue::gets_after(&chain, milestone, tail),
            Err(_) => crate::analogue::gets_after(&[], milestone, tail),
        };
        bytes >= self.bytes || gets >= self.gets
    }
}

#[tracing::instrument(skip_all, name = "backup", fields(reservoir = bucket.reservoir.name()))]
async fn backup_graph(
    bucket: &Site,
    snapshot: &Snapshot,
    queue: &tokio::sync::mpsc::Sender<crate::kernel::Request>,
    cache: &mut crate::kernel::roots::Cache,
    order_bytes: Option<usize>,
    thresholds: Option<&Cadence>,
) -> Result<()> {
    // Complete roots whose Timeline command survived a crash before Epilogue publication.
    publish_roots(bucket, snapshot, cache).await?;
    let previous = epilogue::latest_checkpoint(bucket).await?;
    if previous
        .as_ref()
        .is_some_and(|cp| cp.milestone >= snapshot.activity)
    {
        return Ok(());
    }
    // Recovery can always catch up from the Timeline; back up only once that costs enough.
    if thresholds.is_some_and(|t| !t.due(previous.as_ref(), snapshot)) {
        return Ok(());
    }
    match order_bytes {
        None => replicate_flows(bucket, snapshot).await?,
        Some(target) => flow_orders::archive(bucket, snapshot, queue, target, None).await?,
    }
    let auth = snapshot.auth_view.clone();
    let views = [
        (turso::ID, snapshot.view.clone()),
        (
            crate::kernel::ID,
            snapshot
                .kernel_view
                .clone()
                .context("missing kernel snapshot")?,
        ),
    ];
    let images = tokio::task::spawn_blocking(move || {
        let mut images = std::collections::BTreeMap::new();
        for (id, view) in (views.into_iter()).chain(auth.map(|view| (crate::auth::ID, view))) {
            images.insert(id, view.export()?);
        }
        Ok::<_, anyhow::Error>(images)
    })
    .await??;
    let nodes = images
        .iter()
        .map(|(id, (file, sha384))| {
            Ok((
                (*id).into(),
                crate::kernel::Node::new(file.as_file().metadata()?.len(), sha384.clone()),
            ))
        })
        .collect::<Result<std::collections::BTreeMap<_, _>>>()?;
    let graph = crate::kernel::Graph::new(&snapshot.prefix, nodes)?;
    let viewpoint = internal(queue, crate::kernel::Operation::Reserve(graph.clone())).await?;
    for (id, (file, _)) in &images {
        let node = &graph.databases[*id];
        let mut headers = epilogue::conditional_headers();
        headers.insert("x-amz-meta-sha384", node.sha384.parse()?);
        crate::observability::measured(
            "upload",
            bucket.reservoir.operation("kernelspace", "jet_kernelspace"),
            crate::kernel::upload(bucket, node, file.path(), headers),
        )
        .await?;
    }
    let etags = crate::kernel::verify(bucket, &graph).await?;
    let command = crate::kernel::Commit::new(viewpoint.decimal(), graph)?;
    let blob = command.blob.clone();
    internal(queue, crate::kernel::Operation::Commit { command, etags }).await?;
    cache.remember(blob);
    // The watch target now includes the acknowledged commitkernel event.
    Ok(())
}

/// A test's hold on backup workers, by bucket name.
pub struct Hold {
    /// Starts each pass, in place of the interval, if it gives one.
    pub passes: fn(&str) -> Option<std::sync::Arc<tokio::sync::Notify>>,
    /// Told each time the worker waits for its next pass.
    pub waiting: fn(&str),
}
static HOLD: std::sync::OnceLock<Hold> = std::sync::OnceLock::new();
/// Let a test drive backup passes one at a time.
pub fn hold(hold: Hold) {
    let _ = HOLD.set(hold);
}

/// One active snapshot and one replaceable pending target; errors never gate client acks.
/// `orders` is what keeps a Jet's Flows archived meanwhile.
#[allow(clippy::too_many_arguments)]
pub async fn run(
    bucket: Site,
    mut targets: watch::Receiver<Option<Snapshot>>,
    cadence: Cadence,
    queue: tokio::sync::mpsc::Sender<crate::kernel::Request>,
    mut shutdown: watch::Receiver<bool>,
    backup_on_shutdown: bool,
    promotion: crate::kernel::promotion::Limits,
    mut orders: Option<flow_orders::Upkeep>,
) {
    let interval = cadence.interval;
    let driven = HOLD.get().and_then(|hold| (hold.passes)(&bucket.name()));
    let mut completed: BigUint = 0u8.into();
    let mut cache = crate::kernel::roots::Cache::default();
    // After a restart, publish every root a stopped or crashed server left missing.
    let start = targets.borrow().clone();
    if let Some(snapshot) = start
        && let Err(error) = publish_roots(&bucket, &snapshot, &mut cache).await
    {
        tracing::warn!(%error, "backup graph publication will retry");
    }
    let period = orders.as_ref().map(flow_orders::Upkeep::period);
    let mut look = tokio::time::interval(period.unwrap_or(Duration::from_secs(1)));
    look.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
    loop {
        if let Some(hold) = HOLD.get() {
            (hold.waiting)(&bucket.name());
        }
        let sleep = tokio::time::sleep(interval);
        tokio::pin!(sleep);
        let closing = loop {
            if *shutdown.borrow() {
                break true;
            }
            tokio::select! {
                biased;
                _ = shutdown.changed() => break true,
                _ = &mut sleep, if !interval.is_zero() && driven.is_none() => break false,
                _ = async { if let Some(passes) = &driven { passes.notified().await } }, if driven.is_some() => break false,
                // A test that drives the passes has nothing happen between them.
                _ = look.tick(), if driven.is_none() && orders.is_some() => {
                    let target = targets.borrow().clone();
                    if let (Some(orders), Some(target)) = (&mut orders, target)
                        && let Err(error) = orders.run(&bucket, &target, &queue).await
                    {
                        tracing::warn!(%error, "BulkOrders of Flows will retry");
                    }
                }
                changed = targets.changed() => if changed.is_err() { break true; },
            }
        };
        // Finish active work, but never start an exit-triggered pass unless requested.
        if (closing || *shutdown.borrow()) && !backup_on_shutdown {
            return;
        }
        let target = targets.borrow_and_update().clone();
        let mut failed = false;
        if let Some(snapshot) = target.filter(|s| s.activity > completed) {
            match crate::observability::measured(
                "backup",
                bucket.reservoir.name(),
                // An opted-in final backup runs whatever the Timeline's length.
                backup_graph(
                    &bucket,
                    &snapshot,
                    &queue,
                    &mut cache,
                    orders.as_ref().map(|orders| orders.target),
                    (!closing).then_some(&cadence),
                ),
            )
            .await
            {
                Ok(()) => {
                    completed = snapshot.activity.clone();
                    let target = targets.borrow().clone();
                    if let Some(target) = target
                        && let Err(error) = publish_roots(&bucket, &target, &mut cache).await
                    {
                        completed = 0u8.into();
                        tracing::warn!(%error,"backup graph publication will retry");
                    }
                }
                Err(error) => {
                    failed = true;
                    if let Some(orders) = &mut orders {
                        orders.again();
                    }
                    tracing::warn!(%error, "backup will retry");
                }
            }
        }
        if targets.borrow().is_some()
            && let Err(error) = crate::observability::measured(
                "promotion",
                bucket.reservoir.operation("kernelspace", "jet_kernelspace"),
                crate::kernel::promotion::cycle(&bucket, &targets, &queue, promotion, &mut cache),
            )
            .await
        {
            tracing::warn!(%error,"KernelSpace marking will retry");
        }
        // An opted-in final pass retains the internal handler until it finishes.
        if closing {
            let more = targets
                .borrow()
                .as_ref()
                .is_some_and(|s| s.activity > completed);
            if !more || failed {
                return;
            }
            // A failed final attempt is recoverable from the Timeline; avoid an endless shutdown retry.
            if completed == BigUint::from(0u8) {
                return;
            }
        }
    }
}
