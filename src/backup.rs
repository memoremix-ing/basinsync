//! A coalescing background consumer: copy to S3 what the Basin has for Flows, then back it up.
use crate::object_read::Retrying;
use crate::{
    archive::{self, Upkeep, Wanted},
    commits,
    engine::{Image, Kind},
    epilogue, event, kernel,
    later::{At, Later},
    lexidecimal::Viewpoint,
    rows,
    timeline::{self, Snapshot},
};
use anyhow::{Context, Result, ensure};
use num_bigint::BigUint;
use s3::Bucket;
use std::{
    collections::{BTreeMap, BTreeSet},
    path::{Path, PathBuf},
    time::Duration,
};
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
    let rows = &snapshot.rows;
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
            let revision = commits::revision(rows, &flow)?.context("missing Flow revision")?;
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
    location: &commits::Location,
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
    let rows = snapshot.rows.clone();
    let commits = tokio::task::spawn_blocking(move || crate::kernel::committed(&rows)).await?;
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
    /// How much of an image the changes since may take before a new one is made, in percent.
    pub changes: u64,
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
        let orders = kernel::orders::after(&snapshot.rows, milestone).context(timeline::Damaged)?;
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
    /// Something needs one that covers this Milestone, maybe because what is there can't be read.
    Demanded(&'a BigUint),
}
/// What a server knows of its backups.
pub(crate) struct Past {
    pub cache: kernel::roots::Cache,
    /// The last that it has read all of, or made, so that another can be built on it.
    pub sound: Option<Viewpoint>,
    /// How much of an image the changes since may take before a new one is made, in percent.
    pub most: u64,
}

/// A file that a backup adds to the store.
enum Part {
    Image(Image),
    Later(Later),
}
impl Part {
    fn path(&self) -> PathBuf {
        match self {
            Self::Image(image) => image.path(),
            Self::Later(later) => later.path(),
        }
    }
}
/// A node for a file, and its MD5 as a header has it.
async fn node(path: &Path) -> Result<(kernel::Node, String)> {
    let (length, sha384, md5) = crate::object_read::digest(path).await?;
    Ok((kernel::Node::new(length, sha384), md5))
}
/// How many changed rows a file has at once, so that few of their keys wait in memory.
const TOUCHED: usize = if cfg!(test) { 4 } else { 1 << 16 };
/// Every row that events changed from a coordinate until this snapshot, unless one changed a schema or they take
/// more than `most` bytes.
fn recent(snapshot: &Snapshot, mut from: BigUint, most: u64) -> Result<Option<Vec<Later>>> {
    let (prefix, mut keys, mut files) = (&snapshot.prefix, BTreeSet::<At>::new(), vec![]);
    let mut bytes = 0;
    while from < *prefix.coordinate() {
        let (_, event) = snapshot.spool.event(&from)?;
        from += event.len();
        let rows = event::decode_entry(&event)?.rows;
        let Some(some) = rows::touched(&rows, prefix.summary().schemas())? else {
            return Ok(None);
        };
        keys.extend(some);
        if keys.len() >= TOUCHED || from == *prefix.coordinate() {
            let some = std::mem::take(&mut keys).into_iter().map(Ok);
            let file = Later::of(&snapshot.rows, some)?;
            bytes += std::fs::metadata(file.path())?.len();
            if bytes > most {
                return Ok(None);
            }
            files.push(file);
        }
    }
    Ok(Some(files))
}
/// How many of the changes before stay as they are when `new` bytes of them are added, which the others are merged
/// with. So at most three are of about one length, and each length is at least that of those after.
fn kept(before: &[u64], new: u64) -> usize {
    let size = |length: u64| (length >> 12).max(1).ilog(4);
    let (mut kept, mut length) = (before.len(), new);
    loop {
        while kept > 0 && size(before[kept - 1]) < size(length) {
            kept -= 1;
            length += before[kept];
        }
        let alike = before[..kept].iter().rev();
        let alike = alike.take_while(|one| size(**one) == size(length)).count();
        if alike < 3 {
            return kept;
        }
        length += before[kept - alike..kept].iter().sum::<u64>();
        kept -= alike;
    }
}
/// A backup that has `base` and what changed since, or none if a whole image is the better one.
async fn changes(
    bucket: &Bucket,
    snapshot: &Snapshot,
    base: kernel::Graph,
    most: u64,
) -> Result<Option<(kernel::Graph, Part, String)>> {
    let before = base.changes.iter().map(|changed| changed.node.length);
    let before: Vec<_> = before.collect();
    let room = u128::from(base.image.node.length) * u128::from(most) / 100;
    let room = u64::try_from(room)?.checked_sub(before.iter().sum());
    let Some(room) = room.filter(|room| *room > 0) else {
        return Ok(None);
    };
    let (of, from) = (snapshot.clone(), base.coordinate.parse()?);
    let new = tokio::task::spawn_blocking(move || {
        // A new image counts every row too.
        of.recount()?;
        recent(&of, from, room)
    });
    let Some(mut new) = new.await?? else {
        return Ok(None);
    };
    let lengths = new
        .iter()
        .map(|file| Ok(std::fs::metadata(file.path())?.len()));
    let length = lengths.sum::<Result<u64>>()?;
    if length == 0 {
        return Ok(None);
    }
    let mut changes = base.changes;
    let merged = changes.split_off(kept(&before, length));
    if !merged.is_empty() {
        let nodes = merged.iter().map(|changed| &changed.node);
        match kernel::changes_in(bucket, nodes).await {
            Err(error) if error.is::<kernel::CorruptImage>() => {
                tracing::error!("the backup before is damaged, so this one is an image");
                return Ok(None);
            }
            files => new.extend(files?),
        }
    }
    let new = match <[_; 1]>::try_from(new) {
        Ok([new]) => new,
        Err(files) => {
            let rows = snapshot.rows.clone();
            let merge = move || Later::of(&rows, Later::touched(&files));
            tokio::task::spawn_blocking(merge).await??
        }
    };
    let (node, md5) = node(&new.path()).await?;
    let milestone = snapshot.prefix.milestone().to_string();
    changes.push(kernel::Changed { milestone, node });
    let graph = kernel::Graph::new(snapshot, base.image, changes)?;
    Ok(Some((graph, Part::Later(new), md5)))
}
/// What a backup is made of, with the file of what is new of that, and the file's MD5.
async fn make(
    bucket: &Bucket,
    snapshot: &Snapshot,
    past: &mut Past,
    urgency: Urgency<'_>,
) -> Result<(kernel::Graph, Part, String)> {
    let latest = kernel::latest(&snapshot.rows).context(timeline::Damaged)?;
    let latest = latest.filter(|latest| past.sound.as_ref() == Some(&latest.viewpoint));
    if let (Some(latest), Urgency::Cadence(_) | Urgency::Final) = (latest, urgency) {
        let base = past.cache.load(bucket, &latest).await?.0.graph;
        if base.image.engine == Kind::chosen()?.format()
            && let Some(made) = changes(bucket, snapshot, base, past.most).await?
        {
            return Ok(made);
        }
    }
    let writing = snapshot.clone();
    let image = tokio::task::spawn_blocking(move || writing.image()).await??;
    let (node, md5) = node(&image.path()).await?;
    let graph = kernel::Graph::whole(snapshot, image.kind(), node)?;
    Ok((graph, Part::Image(image), md5))
}

#[tracing::instrument(skip_all, name = "backup")]
pub(crate) async fn backup_graph(
    bucket: &Bucket,
    snapshot: &Snapshot,
    queue: &tokio::sync::mpsc::Sender<crate::kernel::Request>,
    past: &mut Past,
    orders: &Upkeep,
    urgency: Urgency<'_>,
) -> Result<()> {
    // Complete roots whose Timeline command survived a crash before Epilogue publication.
    publish_roots(bucket, snapshot, &mut past.cache).await?;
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
    replicate_flows(bucket, snapshot).await?;
    let wanted = Wanted {
        flows: None,
        basin: orders.basin(),
    };
    archive::archive(bucket, snapshot, queue, orders.config.target_bytes, wanted).await?;
    let (graph, part, md5) = make(bucket, snapshot, past, urgency).await?;
    let viewpoint = internal(queue, kernel::Operation::Reserve(graph.clone())).await?;
    let node = graph.newest();
    let mut headers = epilogue::conditional_headers();
    headers.insert("x-amz-meta-sha384", node.sha384.parse()?);
    headers.insert("content-md5", md5.parse()?);
    crate::observability::measured(
        "upload",
        "kernelspace",
        kernel::upload(bucket, node, &part.path(), headers),
    )
    .await?;
    let etag = kernel::verify(bucket, node).await?;
    let command = crate::kernel::Commit::new(viewpoint.decimal(), graph)?;
    let blob = command.blob.clone();
    internal(queue, crate::kernel::Operation::Commit { command, etag }).await?;
    past.cache.remember(blob);
    past.sound = Some(viewpoint);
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
/// a backup if none covers that Milestone. `loaded` is the backup that the server began with.
/// It fails only if the server's rows are `Damaged`.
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
    loaded: Option<Viewpoint>,
) -> Result<()> {
    let interval = cadence.interval;
    let driven = HOLD.get().and_then(|hold| (hold.passes)(&bucket.name()));
    let mut completed: BigUint = 0u8.into();
    let mut past = Past {
        cache: Default::default(),
        sound: loaded,
        most: cadence.changes,
    };
    // After a restart, publish every root a stopped or crashed server left missing.
    let start = targets.borrow().clone();
    if let Some(snapshot) = start
        && let Err(error) = publish_roots(&bucket, &snapshot, &mut past.cache).await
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
                backup_graph(&bucket, &snapshot, &queue, &mut past, &orders, urgency),
            )
            .await
            {
                Ok(()) => {
                    if demanded.is_none() {
                        completed = snapshot.activity.clone();
                    }
                    let target = targets.borrow().clone();
                    if let Some(target) = target
                        && let Err(error) = publish_roots(&bucket, &target, &mut past.cache).await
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
                crate::kernel::promotion::cycle(
                    &bucket,
                    &targets,
                    &queue,
                    promotion,
                    &mut past.cache,
                ),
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

/// As whoever loads a backup has it, that has the image of an earlier one, if it can.
#[cfg(test)]
pub(crate) fn load_over(
    earlier: &Snapshot,
    snapshot: &Snapshot,
) -> Result<Option<timeline::State>> {
    let from = earlier.prefix.coordinate();
    let Some(files) = recent(snapshot, from.clone(), u64::MAX)? else {
        return Ok(None);
    };
    // With room for one byte less, there is none for these.
    let lengths = files.iter();
    let lengths = lengths.map(|file| Ok(std::fs::metadata(file.path())?.len()));
    if let Some(less) = lengths.sum::<Result<u64>>()?.checked_sub(1) {
        ensure!(recent(snapshot, from.clone(), less)?.is_none());
    }
    let image = earlier.image()?;
    let node = || kernel::Node::new(1 << 14, event::digest(b"a file"));
    let mut graph = kernel::Graph::whole(snapshot, image.kind(), node())?;
    graph.image.milestone = earlier.prefix.milestone().to_string();
    graph.changes = vec![kernel::Changed {
        milestone: graph.milestone.clone(),
        node: node(),
    }];
    graph.validate()?;
    timeline::State::load(image, &files, &graph).map(Some)
}

#[cfg(test)]
mod tests {
    use super::*;
    use proptest::{collection::vec, prelude::*};

    proptest! {
        #![proptest_config(ProptestConfig::with_cases(std::env::var("PROPTEST_CASES").ok().and_then(|c| c.parse().ok()).unwrap_or(256)))]
        /// However long a Basin is backed up, a backup has few files, and what is merged is seldom written again.
        #[test]
        fn a_backup_has_few_files(new in (13..25u32).prop_flat_map(|bits| vec(1 << 12..=1u64 << bits, 1..400))) {
            let (mut files, mut written) = (vec![], 0);
            for &length in &new {
                let some = files.split_off(kept(&files, length));
                files.push(some.iter().sum::<u64>() + length);
                written += files.last().unwrap();
                let total = files.iter().sum::<u64>();
                // Each four times as many bytes allow three files more.
                let most = 3 * (2 + (total >> 12).max(1).ilog(4));
                prop_assert!(files.len() <= most as usize, "{files:?}");
            }
            let total = new.iter().sum::<u64>();
            prop_assert_eq!(files.iter().sum::<u64>(), total);
            prop_assert!(2 * written <= total * u64::from(3 + 2 * (total >> 12).ilog(4)), "{written} of {total}");
        }
    }
}
