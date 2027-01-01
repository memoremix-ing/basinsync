//! A coalescing background consumer: copy to S3 what the Basin has for Flows, then back it up.
use crate::object_read::Retrying;
use crate::{
    archive::{self, Upkeep, Wanted},
    commits, epilogue, event, kernel,
    lexidecimal::Viewpoint,
    timeline::{self, Snapshot},
    turso::{self, Rows},
};
use anyhow::{Context, Result, ensure};
use num_bigint::BigUint;
use s3::Bucket;
use std::{collections::BTreeMap, time::Duration};
use tokio::sync::watch;

/// The markers that an event has for each Flow.
fn markers(bytes: &[u8]) -> Result<BTreeMap<String, Vec<event::Marker>>> {
    let commands = event::decode_entry(bytes)?.commands.into_iter();
    let commits = commands.filter_map(|(_, command)| match command {
        event::Command::Commit(commit) => Some(commit.markers),
        event::Command::Deltaflow(_) => None,
    });
    let mut flows = BTreeMap::<String, Vec<_>>::new();
    for (flow, marker) in commits.flatten() {
        flows.entry(flow).or_default().push(marker);
    }
    Ok(flows)
}
/// Copy every Flow marker through this immutable, durable snapshot of the Basin, whose events
/// since the latest backup are on disk.
async fn replicate_flows(bucket: &Bucket, snapshot: &Snapshot) -> Result<()> {
    let previous = epilogue::latest_checkpoint(bucket).await?;
    let (mut milestone, mut coordinate) = previous.as_ref().map_or_else(
        || (0u8.into(), 0u8.into()),
        |cp| (cp.milestone.clone(), cp.coordinate.clone()),
    );
    if milestone >= *snapshot.prefix.milestone() {
        return Ok(());
    }
    let rows = Rows::of(snapshot.view.connect()?);
    let mut parent = previous.as_ref().map(|cp| cp.digest.clone());
    while milestone < *snapshot.prefix.milestone() {
        let (spool, start) = (snapshot.spool.clone(), coordinate.clone());
        let read = tokio::task::spawn_blocking(move || {
            let (_, event) = spool.event(&start)?;
            let end = start + event.len();
            anyhow::Ok((markers(&event)?, event::entry_digest(&event)?, end))
        });
        let (markers, digest, end) = read.await??;
        let mut copies = tokio::task::JoinSet::new();
        for (flow, markers) in markers {
            let revision = commits::revision(&rows, &flow)?.context("missing Flow revision")?;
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
        milestone += 1u8;
        coordinate = end;
        parent = Some(digest);
    }
    ensure!(
        parent.as_deref() == snapshot.prefix.digest(),
        "backup prefix disagrees with Timeline"
    );
    Ok(())
}

/// Copy one marker from its event in the Basin.
pub(crate) async fn replicate_marker(
    bucket: &Bucket,
    (flow, revision): (&str, &uuid::Uuid),
    viewpoint: &Viewpoint,
    location: &turso::Location,
) -> Result<()> {
    let key = timeline::key(&location.upstream)?;
    let response = crate::object_read::if_present(bucket)?
        .get_retrying(key)
        .await?;
    ensure!(
        response.status_code() == 200,
        "marker's Timeline GET returned HTTP {}",
        response.status_code()
    );
    let viewpoint = viewpoint.decimal();
    let markers = markers(response.as_slice())?.remove(flow);
    let mut markers = markers.unwrap_or_default().into_iter();
    let marker = markers.find(|marker| marker.viewpoint == viewpoint);
    epilogue::replicate(bucket, flow, revision, &marker.context("no such marker")?).await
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

pub(crate) async fn publish_roots(
    bucket: &Bucket,
    snapshot: &Snapshot,
    cache: &mut crate::kernel::roots::Cache,
) -> Result<()> {
    let view = snapshot.kernel_view.clone();
    let commits = tokio::task::spawn_blocking(move || crate::kernel::committed(&view)).await?;
    // Nothing but these rows was read, so trying again would fail too.
    let commits = commits.context(timeline::Damaged)?;
    let latest = epilogue::latest_checkpoint(bucket).await?;
    for index in commits {
        let viewpoint = index.viewpoint.clone();
        if latest.as_ref().is_some_and(|cp| cp.viewpoint >= viewpoint) {
            continue;
        }
        let (command, blob) = cache.load(bucket, &index).await?;
        let cp = command.graph.checkpoint(viewpoint, &blob)?;
        let bytes = crate::envbuf::wrap(&blob)?;
        let key = cp.viewpoint.key(epilogue::BASIN_PREFIX)?;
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
        metrics::gauge!("basinsync_last_success_timestamp_seconds", "operation"=>"backup")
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
}
impl Cadence {
    /// Whether catching up from `previous` to `snapshot` costs enough to back up.
    fn due(&self, previous: Option<&epilogue::Checkpoint>, snapshot: &Snapshot) -> Result<bool> {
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
        if bytes >= self.bytes {
            return Ok(true);
        }
        // It could fetch these BulkOrders in place of the events that they have.
        let kernel = Rows::of(snapshot.kernel_view.connect()?);
        let orders = kernel::orders::after(&kernel, milestone).context(timeline::Damaged)?;
        let orders = orders.into_iter();
        let orders = orders.filter(|planned| !planned.etag.is_empty());
        let orders: Vec<_> = orders
            .map(|planned| (planned.order.lowest, planned.order.highest))
            .collect();
        Ok(crate::analogue::gets_after(&orders, milestone, tail) >= self.gets)
    }
}

/// What calls for a backup.
#[derive(Clone, Copy)]
pub(crate) enum Urgency<'a> {
    Cadence(&'a Cadence),
    /// The last before shutdown.
    Final,
    /// Something needs one that covers this Milestone.
    Demanded(&'a BigUint),
}

#[tracing::instrument(skip_all, name = "backup")]
pub(crate) async fn backup_graph(
    bucket: &Bucket,
    snapshot: &Snapshot,
    queue: &tokio::sync::mpsc::Sender<crate::kernel::Request>,
    cache: &mut crate::kernel::roots::Cache,
    orders: &Upkeep,
    urgency: Urgency<'_>,
) -> Result<()> {
    // Complete roots whose Timeline command survived a crash before Epilogue publication.
    publish_roots(bucket, snapshot, cache).await?;
    let previous = epilogue::latest_checkpoint(bucket).await?;
    let covered = previous.as_ref().map(|cp| &cp.milestone);
    let enough = match urgency {
        // Recovery can always catch up from the Timeline; back up only once that costs enough.
        Urgency::Cadence(cadence) => {
            covered >= Some(&snapshot.activity) || !cadence.due(previous.as_ref(), snapshot)?
        }
        Urgency::Final => covered >= Some(&snapshot.activity),
        Urgency::Demanded(milestone) => covered >= Some(milestone),
    };
    if enough {
        return Ok(());
    }
    // Whoever loads it has nothing to compare its rows with.
    let counting = snapshot.clone();
    tokio::task::spawn_blocking(move || counting.recount()).await??;
    replicate_flows(bucket, snapshot).await?;
    let wanted = Wanted {
        flows: None,
        basin: orders.basin(),
    };
    archive::archive(bucket, snapshot, queue, orders.config.target_bytes, wanted).await?;
    let auth = snapshot.auth_view.clone();
    let views = [
        (turso::ID, snapshot.view.clone()),
        (crate::kernel::ID, snapshot.kernel_view.clone()),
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
                crate::kernel::Node::new(file.metadata()?.len(), sha384.clone()),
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
            "kernelspace",
            crate::kernel::upload(bucket, node, file, headers),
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

/// Warn of an error that trying again may mend. Returns any other.
fn retriable(error: anyhow::Error, warning: &str) -> Result<()> {
    if error.is::<timeline::Damaged>() {
        return Err(error);
    }
    tracing::warn!(%error, "{warning}");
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
/// `orders` is what keeps events archived meanwhile. `demand` calls for a pass at once, and for
/// a backup if none covers that Milestone. It fails only if the server's rows are `Damaged`.
#[allow(clippy::too_many_arguments)]
pub async fn run(
    bucket: Bucket,
    mut targets: watch::Receiver<Option<Snapshot>>,
    cadence: Cadence,
    queue: tokio::sync::mpsc::Sender<crate::kernel::Request>,
    mut shutdown: watch::Receiver<bool>,
    mut demand: watch::Receiver<BigUint>,
    backup_on_shutdown: bool,
    promotion: crate::kernel::promotion::Limits,
    mut orders: Upkeep,
) -> Result<()> {
    let interval = cadence.interval;
    let driven = HOLD.get().and_then(|hold| (hold.passes)(&bucket.name()));
    let mut completed: BigUint = 0u8.into();
    let mut cache = crate::kernel::roots::Cache::default();
    // After a restart, publish every root a stopped or crashed server left missing.
    let start = targets.borrow().clone();
    if let Some(snapshot) = start
        && let Err(error) = publish_roots(&bucket, &snapshot, &mut cache).await
    {
        retriable(error, "backup graph publication will retry")?;
    }
    let archiving = orders.demand.clone();
    let mut look = tokio::time::interval(orders.period());
    look.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
    loop {
        if let Some(hold) = HOLD.get() {
            (hold.waiting)(&bucket.name());
        }
        let sleep = tokio::time::sleep(interval);
        tokio::pin!(sleep);
        let mut demanded = None;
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
                _ = async {
                    tokio::select! {
                        _ = look.tick() => {}
                        () = archiving.bell.notified() => {}
                    }
                }, if driven.is_none() => {
                    let target = targets.borrow().clone();
                    if let Some(target) = target
                        && let Err(error) = orders.run(&bucket, &target, &queue).await
                    {
                        tracing::warn!(%error, "BulkOrders will retry");
                    }
                }
                Ok(()) = demand.changed() => {
                    demanded = Some(demand.borrow_and_update().clone());
                    break false;
                }
                changed = targets.changed() => if changed.is_err() { break true; },
            }
        };
        // Finish active work, but never start an exit-triggered pass unless requested.
        if (closing || *shutdown.borrow()) && !backup_on_shutdown {
            return Ok(());
        }
        let target = targets.borrow_and_update().clone();
        let mut failed = false;
        let urgency = match &demanded {
            Some(milestone) => Urgency::Demanded(milestone),
            // An opted-in final backup runs whatever the Timeline's length.
            None if closing => Urgency::Final,
            None => Urgency::Cadence(&cadence),
        };
        let wanted = |snapshot: &Snapshot| demanded.is_some() || snapshot.activity > completed;
        if let Some(snapshot) = target.filter(wanted) {
            match crate::observability::measured(
                "backup",
                "basin",
                backup_graph(&bucket, &snapshot, &queue, &mut cache, &orders, urgency),
            )
            .await
            {
                Ok(()) => {
                    if demanded.is_none() {
                        completed = snapshot.activity.clone();
                    }
                    let target = targets.borrow().clone();
                    if let Some(target) = target
                        && let Err(error) = publish_roots(&bucket, &target, &mut cache).await
                    {
                        completed = 0u8.into();
                        retriable(error, "backup graph publication will retry")?;
                    }
                }
                Err(error) => {
                    failed = true;
                    orders.again();
                    retriable(error, "backup will retry")?;
                }
            }
        }
        if targets.borrow().is_some()
            && let Err(error) = crate::observability::measured(
                "promotion",
                "kernelspace",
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
                return Ok(());
            }
            // A failed final attempt is recoverable from the Timeline; avoid an endless shutdown retry.
            if completed == BigUint::from(0u8) {
                return Ok(());
            }
        }
    }
}
