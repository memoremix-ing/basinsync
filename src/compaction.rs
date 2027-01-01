//! Compacting Flows: what the Basin keeps of it, and what each round does to S3.
use crate::{
    analogue::{self, Order},
    backup,
    deltaflow::Leases,
    epilogue, erasure, flow_orders,
    lexidecimal::Viewpoint,
    object_read,
    timeline::Snapshot,
    turso::{self, compaction as rows},
};
use anyhow::{Context, Result, ensure};
use num_bigint::BigUint;
use s3::Bucket;
use std::{
    collections::{BTreeMap, BTreeSet},
    sync::Arc,
    time::Duration,
};
use tokio::task::JoinSet;
use turso_core::Connection;
use uuid::Uuid;

/// How far a Flow's compaction has come. Zero stands for none.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct Progress {
    /// What was last asked for, or `viewpoint` if nothing is left to do.
    pub requested: Viewpoint,
    /// What rounds have begun for.
    pub viewpoint: Viewpoint,
    /// The last of those for which nothing was left to erase.
    pub finished: Viewpoint,
    /// How many ranges before `viewpoint` are kept for branches.
    pub kept: usize,
}

/// A Flow's events after one Milestone and through another.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Span {
    pub after: BigUint,
    pub through: BigUint,
}
impl Span {
    pub fn ends(&self) -> (&BigUint, &BigUint) {
        (&self.after, &self.through)
    }
}
/// What a round leaves for branches: a marker, and the events until what the next covers.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Kept {
    /// Zero for the events before the first marker's.
    pub viewpoint: Viewpoint,
    pub span: Span,
    /// The leases that the marker and those events rely on, if any does.
    pub band: Option<Leases>,
}
/// What is to go of a Flow: the markers from `viewpoint` until another, and the events between.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Erasure {
    pub viewpoint: Viewpoint,
    pub until: Viewpoint,
    pub span: Span,
}

/// One change to a Flow's compaction, which has an event of its own.
#[derive(Clone, Debug)]
pub enum Step {
    Ask {
        viewpoint: Viewpoint,
        /// When to look for late uploads, if there is nothing else to do.
        recheck: String,
    },
    /// Begin a round, before anything is deleted.
    Begin {
        viewpoint: Viewpoint,
        floor: Vec<u8>,
        kept: Vec<Kept>,
        recheck: String,
    },
    /// Let go of the events of the erasure that begins at this Viewpoint.
    Cut {
        erasure: Viewpoint,
        /// What is left of the BulkOrders that have others too.
        trimmed: Vec<flow_orders::Planned>,
    },
    /// Release some of the leases that nothing relies on any more.
    Leases,
    /// Release some of what an erasure's markers through this one retain. They are tombstones.
    Markers {
        erasure: Viewpoint,
        through: Viewpoint,
    },
    Done {
        erasure: Viewpoint,
        recheck: String,
    },
    /// Forget a task that was due when it says, and only to look for late uploads.
    Forget {
        prioritized: String,
    },
}
#[derive(Clone, Debug)]
pub struct Command {
    pub flow: String,
    pub step: Step,
    pub at: String,
    pub edge_limit: usize,
}

/// A time as the Basin's tables have it, which is this long from now.
pub fn after(wait: Duration) -> Result<String> {
    let at = time::OffsetDateTime::now_utc() + wait;
    Ok(at.format(&time::format_description::well_known::Rfc3339)?)
}

/// Up to `limit` of the Flows for which something is due, that are `wanted`.
pub fn due(
    snapshot: &Snapshot,
    limit: usize,
    wanted: impl Fn(&str) -> bool,
) -> Result<Vec<String>> {
    let now = after(Duration::ZERO)?;
    rows::due(&snapshot.view.connect()?, &now, limit, wanted)
}

/// What there is to do for a Flow.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Work {
    pub revision: Uuid,
    /// What a round is asked for that has not begun.
    pub round: Option<Viewpoint>,
    pub erasure: Option<Erasure>,
    /// When it was due to look for late uploads, if that has come.
    pub recheck: Option<String>,
}
pub fn work(snapshot: &Snapshot, flow: &str) -> Result<Work> {
    let conn = snapshot.view.connect()?;
    let revision = turso::flow_revision(&conn, flow)?;
    let now = after(Duration::ZERO)?;
    Ok(Work {
        revision: revision.context("a compaction of no Flow")?,
        round: rows::round(&conn, flow)?,
        erasure: erasure::erasures(&turso::Rows::of(conn.clone()), flow)?
            .into_iter()
            .next(),
        recheck: rows::recheck(&conn, flow)?.filter(|due| *due <= now),
    })
}

/// Flows of these sweeping tasks that are over, if they have been compacted.
pub fn swept(snapshot: &Snapshot, tasks: &[crate::cleanup::Task]) -> Result<BTreeSet<String>> {
    let conn = snapshot.view.connect()?;
    let mut swept = BTreeSet::new();
    for task in tasks {
        if !rows::progress(&conn, &task.flow)?.viewpoint.is_none()
            && !turso::sweeping_task(&conn, task)?
        {
            swept.insert(task.flow.clone());
        }
    }
    Ok(swept)
}

/// Whether a round can begin.
pub enum Ready {
    Begin(Step),
    /// Not before these events have BulkOrders.
    Unarchived,
    Waiting,
}
/// Make ready for the round that is asked for.
pub async fn prepare(
    bucket: &Bucket,
    snapshot: &Snapshot,
    flow: &str,
    (revision, viewpoint): (&Uuid, &Viewpoint),
    recheck: String,
) -> Result<Ready> {
    let conn = snapshot.view.connect()?;
    if rows::unsettled(&conn, flow, viewpoint)? {
        return Ok(Ready::Waiting);
    }
    let location = turso::location(&conn, flow, viewpoint)?;
    let location =
        location.with_context(|| format!("no marker {} of Flow {flow:?}", viewpoint.decimal()))?;
    if !flow_orders::archived(&turso::Rows::of(conn.clone()), flow, &location.covers)? {
        return Ok(Ready::Unarchived);
    }
    if !epilogue::matches_marker(bucket, flow, revision, viewpoint, &location).await? {
        backup::replicate_marker(bucket, (flow, revision), viewpoint, &location).await?;
    }
    Ok(Ready::Begin(begin(&conn, flow, viewpoint, recheck)?))
}
/// The step that begins a round, all of whose events have BulkOrders.
pub(crate) fn begin(
    conn: &Arc<Connection>,
    flow: &str,
    viewpoint: &Viewpoint,
    recheck: String,
) -> Result<Step> {
    let last = rows::progress(conn, flow)?.viewpoint;
    let covers = rows::covers(conn, flow, viewpoint)?;
    let floor = match covers > rows::covers(conn, flow, &last)? {
        true => flow_orders::strength_at(&turso::Rows::of(conn.clone()), flow, &covers)?,
        false => turso::floor(conn, flow)?.unwrap_or_default(),
    };
    let kept = rows::locked(conn, flow, (&last, viewpoint))?.into_iter();
    let kept = kept.map(|(viewpoint, span)| {
        let (_, left) = rows::covered(conn, flow, &viewpoint)?;
        let events = flow_orders::band(
            &turso::Rows::of(conn.clone()),
            flow,
            &span.after,
            &span.through,
        )?;
        let band = [left, events].into_iter().flatten().reduce(Leases::with);
        Ok(Kept {
            viewpoint,
            span,
            band,
        })
    });
    Ok(Step::Begin {
        viewpoint: viewpoint.clone(),
        floor,
        kept: kept.collect::<Result<_>>()?,
        recheck,
    })
}

/// Upload what the BulkOrders of an erasure's events have of others, for the step that lets
/// go of them. `None` if the index has already.
pub async fn trim(
    bucket: &Bucket,
    snapshot: &Snapshot,
    place: (&str, &Uuid),
    erasure: &Erasure,
) -> Result<Option<Step>> {
    let trimmed = flow_orders::trim(bucket, snapshot, place, erasure.span.ends()).await?;
    Ok(trimmed.map(|trimmed| Step::Cut {
        erasure: erasure.viewpoint.clone(),
        trimmed,
    }))
}
/// The oldest markers that an erasure still has, and whether a lease can be released.
pub fn left(
    snapshot: &Snapshot,
    flow: &str,
    erasure: &Erasure,
    markers: usize,
) -> Result<(Vec<Viewpoint>, bool)> {
    let rows = turso::Rows::of(snapshot.view.connect()?);
    let markers = erasure::markers(&rows, flow, erasure, markers)?;
    Ok((markers, !erasure::releasable(&rows, flow, 1)?.is_empty()))
}

/// Replace a marker with a tombstone, and only then delete its sign.
pub async fn retire(
    bucket: &Bucket,
    flow: &str,
    revision: &Uuid,
    viewpoint: &Viewpoint,
) -> Result<()> {
    epilogue::retire(bucket, &epilogue::flow_key(flow, revision, viewpoint)?).await?;
    let sign = epilogue::flow_promotion_key(flow, revision, viewpoint)?;
    object_read::delete(bucket, &sign).await
}

/// DELETEs under way at once, and keys that a LIST gives.
const DELETES: usize = 16;
const LISTED: usize = 1000;

/// Delete the BulkOrders of a Flow that have erased events, from the one that ends at `through`
/// or has it, to the first that ends at `after`. Returns how many there were.
pub async fn delete_orders(
    bucket: &Bucket,
    snapshot: impl Fn() -> Result<Snapshot>,
    (flow, revision): (&str, &Uuid),
    span: &Span,
) -> Result<usize> {
    let prefix = flow_orders::prefix(flow, revision);
    delete_orders_in(bucket, &prefix, span, unwanted(snapshot, flow)).await
}
/// Look once for BulkOrders of erased events that came back, and delete them.
pub async fn delete_late(
    bucket: &Bucket,
    snapshot: impl Fn() -> Result<Snapshot>,
    (flow, revision): (&str, &Uuid),
) -> Result<usize> {
    let compacted = flow_orders::compacted(&turso::Rows::of(snapshot()?.view.connect()?), flow)?;
    let span = Span {
        after: BigUint::ZERO,
        through: compacted.milestone,
    };
    if span.through == BigUint::ZERO {
        return Ok(0);
    }
    let prefix = flow_orders::prefix(flow, revision);
    delete_orders_in(bucket, &prefix, &span, unwanted(snapshot, flow)).await
}
/// Leaves those of some BulkOrders that nothing can need again, as they have an erased event.
/// Another may have no row yet: what is to be left of a BulkOrder is uploaded before its row is
/// published, maybe by a leader after this one.
fn unwanted(
    snapshot: impl Fn() -> Result<Snapshot>,
    flow: &str,
) -> impl Fn(&mut BTreeMap<String, Order>) -> Result<()> {
    move |found| {
        let conn = snapshot()?.view.connect()?;
        let mut wanted = vec![];
        for (key, order) in found.iter() {
            if !flow_orders::has_erased(&turso::Rows::of(conn.clone()), flow, order)? {
                wanted.push(key.clone());
            }
        }
        found.retain(|key, _| !wanted.contains(key));
        Ok(())
    }
}
/// Delete the BulkOrders that begin in a span, or before it and end in it, from any Analogue,
/// whose keys start with `prefix`. `unwanted` takes out those to leave.
pub(crate) async fn delete_orders_in(
    bucket: &Bucket,
    prefix: &str,
    span: &Span,
    unwanted: impl Fn(&mut BTreeMap<String, Order>) -> Result<()>,
) -> Result<usize> {
    // Those that begin later sort before it.
    let mut after = analogue::seek(prefix, &span.through);
    let mut deleted = 0;
    loop {
        let (page, status) = object_read::list(bucket, prefix, Some(after), LISTED).await?;
        ensure!(status == 200, "Analogue LIST returned HTTP {status}");
        let Some(last) = page.contents.last() else {
            return Ok(deleted);
        };
        after = last.key.clone();
        let mut found = BTreeMap::new();
        let mut over = false;
        for object in page.contents {
            // Some stores list what is still being uploaded under names of their own.
            let Ok(order) = Order::from_key(prefix, &object.key) else {
                continue;
            };
            ensure!(order.lowest <= span.through, "a LIST out of order");
            if order.highest <= &span.after + 1u8 {
                over = true;
                break;
            }
            found.insert(object.key, order);
        }
        unwanted(&mut found)?;
        deleted += found.len();
        let mut deletes = JoinSet::new();
        for key in found.into_keys() {
            if deletes.len() >= DELETES {
                deletes.join_next().await.context("missing DELETE")???;
            }
            let bucket = bucket.clone();
            deletes.spawn(async move { object_read::delete(&bucket, &key).await });
        }
        while let Some(done) = deletes.join_next().await {
            done??;
        }
        if over {
            return Ok(deleted);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{event, fake_s3::Fake, lexidecimal, sequence::TOMBSTONE};

    fn on_fake<T>(test: impl AsyncFnOnce(&Fake, Bucket) -> Result<T>) -> Result<T> {
        let runtime = tokio::runtime::Runtime::new()?;
        let (fake, gates) = Fake::start(&runtime, &[], &["s"]);
        let bucket = fake.bucket(&gates["s"].0);
        runtime.block_on(test(&fake, bucket))
    }

    /// Whatever backups and promotions still do, or do again, a marker that has been replaced
    /// stays so and has no sign.
    #[test]
    fn a_retired_marker_never_returns() -> Result<()> {
        #[derive(Clone, Copy, Debug, PartialEq)]
        enum Do {
            Copy,
            Sign,
            Retire,
        }
        const ALL: [Do; 3] = [Do::Copy, Do::Sign, Do::Retire];
        let marker = event::Marker {
            leases: None,
            covers: "7".into(),
            context: Default::default(),
            edges: Default::default(),
            verified: Default::default(),
            viewpoint: "1".into(),
            sha384: event::digest(b"marker"),
            blob: b"marker".into(),
        };
        let viewpoint = Viewpoint::first();
        on_fake(async |fake, bucket| {
            for n in 0..81usize {
                let steps: Vec<_> = (0..4).map(|at| ALL[n / 3usize.pow(at) % 3]).collect();
                let revision = Uuid::new_v4();
                let place = ("f", &revision);
                for step in &steps {
                    match step {
                        Do::Copy => epilogue::replicate(&bucket, "f", &revision, &marker).await?,
                        Do::Sign => {
                            let upstream = 3u8.into();
                            epilogue::confirm_flow_sign(&bucket, place, &viewpoint, &upstream)
                                .await?;
                        }
                        Do::Retire => retire(&bucket, "f", &revision, &viewpoint).await?,
                    }
                }
                let retired = steps.contains(&Do::Retire);
                let store = fake.store();
                let found = store
                    .objects
                    .get(&epilogue::flow_key("f", &revision, &viewpoint)?);
                let found = found.map(|object| object.bytes == TOMBSTONE);
                let expected = (retired || steps.contains(&Do::Copy)).then_some(retired);
                assert_eq!(found, expected, "{steps:?}");
                let sign = epilogue::flow_promotion_key("f", &revision, &viewpoint)?;
                let signed = store.objects.contains_key(&sign);
                assert_eq!(signed, !retired && steps.contains(&Do::Sign), "{steps:?}");
            }
            Ok(())
        })
    }

    /// Every BulkOrder with the events to go is deleted, and no other, however many there are.
    #[test]
    fn only_what_has_events_to_go_is_deleted() -> Result<()> {
        let revision = Uuid::nil();
        let prefix = flow_orders::prefix("f", &revision);
        let key = |lowest: u32, highest: u32| {
            let end = |n: u32| lexidecimal::encode(&!num_bigint::BigInt::from(n));
            format!(
                "{prefix}{}/{}/v0/16/{}",
                end(lowest),
                end(highest),
                lowest - 1
            )
        };
        // Some stores list an upload that has not ended.
        let partial = format!("{}.sgwtmp.1", key(1, 9));
        let orders = [(1, 3), (3, 6), (4, 6), (5, 6), (6, 7), (7, 20)];
        let kept = [key(6, 7), key(7, 20)];
        on_fake(async |fake, bucket| {
            let keys = orders.iter().map(|(low, high)| key(*low, *high));
            // More than one LIST finds.
            let many = (0..LISTED as u32).map(|n| key(5, 100 + n));
            for key in keys.chain(many).chain([partial.clone()]) {
                fake.store().place(key, vec![0]);
            }
            // One of them is to stay, and another ends before the first event to go.
            let [after, through] = [2u8, 5].map(BigUint::from);
            let span = Span { after, through };
            let stays = Order {
                lowest: 4u8.into(),
                highest: 6u8.into(),
            };
            let unwanted = |found: &mut BTreeMap<String, Order>| {
                found.retain(|_, order| *order != stays);
                Ok(())
            };
            let deleted = delete_orders_in(&bucket, &prefix, &span, unwanted).await?;
            let left: BTreeSet<_> = fake.store().objects.keys().cloned().collect();
            assert_eq!(deleted, 2 + LISTED);
            let expected = kept.into_iter().chain([key(4, 6), key(1, 3), partial]);
            assert_eq!(left, expected.collect());
            Ok(())
        })
    }
}
