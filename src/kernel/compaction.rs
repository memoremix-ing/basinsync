//! Compacting the Basin: what its `kernel.turso` keeps of it, and the rounds that its
//! leader works through. Every step may be repeated.
use super::*;
use crate::{
    analogue,
    compaction::{Span, delete_orders_in},
    epilogue, object_read,
};
use std::{collections::BTreeSet, sync::Arc, time::Duration};
use tokio::{
    sync::{mpsc, watch},
    task::JoinSet,
    time::Instant,
};

/// How far the Basin's compaction has come, in its own Milestones. Zero stands for none.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct Progress {
    /// The highest that was asked for.
    pub requested: BigUint,
    /// The last that the backup of the last round begun covers.
    pub through: BigUint,
    /// And that of the last round finished.
    pub finished: BigUint,
    /// Which backup covers `through`.
    pub viewpoint: Viewpoint,
    /// When to look for late uploads once more, or empty.
    recheck: String,
}
impl Progress {
    fn begun(&self) -> bool {
        self.through != self.finished
    }
}
pub(crate) fn progress(conn: &Arc<Connection>) -> Result<Progress> {
    let mut found = None;
    turso::rows(
        conn,
        "SELECT requested,through,finished,viewpoint,recheck FROM kernel_compactions WHERE id=1",
        |row| {
            found = Some(Progress {
                requested: row.get::<String>(0)?.parse()?,
                through: row.get::<String>(1)?.parse()?,
                finished: row.get::<String>(2)?.parse()?,
                viewpoint: Viewpoint::parse(&row.get::<String>(3)?)?,
                recheck: row.get(4)?,
            });
            Ok(())
        },
    )?;
    found.context("missing kernel compaction")
}
/// How far a published state's Basin has been compacted.
pub fn reached(snapshot: &timeline::Snapshot) -> Result<Progress> {
    match &snapshot.kernel_view {
        Some(view) => progress(&view.connect()?),
        None => Ok(Progress::default()),
    }
}

/// One change to the Basin's compaction, which has an event of its own.
#[derive(Clone, Debug)]
pub enum Step {
    Ask {
        milestone: BigUint,
    },
    /// Begin a round, before anything is deleted.
    Begin {
        through: BigUint,
        viewpoint: Viewpoint,
    },
    /// Forget the backups through this one, whose roots are tombstones without signs.
    Release {
        through: Viewpoint,
    },
    /// Forget nodes whose objects are deleted.
    Forget {
        nodes: Vec<String>,
    },
    Finish {
        recheck: String,
    },
    /// The last look for late uploads is over.
    Rechecked,
}

pub(crate) fn apply(conn: &Arc<Connection>, step: &Step, upstream: &BigUint) -> Result<()> {
    let now = progress(conn)?;
    let set = |changes: String| -> Result<()> {
        conn.execute(format!(
            "UPDATE kernel_compactions SET {changes} WHERE id=1"
        ))?;
        Ok(())
    };
    match step {
        Step::Ask { milestone } => {
            ensure!(
                milestone < upstream,
                "a request to compact what is not published"
            );
            if *milestone > now.requested {
                set(format!("requested='{milestone}'"))?;
            }
        }
        Step::Begin { through, viewpoint } => {
            let backup = roots::Index::get(conn, viewpoint)?.context("no such backup")?;
            ensure!(
                !now.begun()
                    && now.requested > now.through
                    && *through >= now.requested
                    && backup.covered == *through
                    && !unmarked(conn, viewpoint)?,
                "a round that cannot begin"
            );
            set(format!(
                "through='{through}',viewpoint='{}'",
                viewpoint.decimal()
            ))?;
            orders::forget(conn, through)?;
        }
        Step::Release { through } => {
            ensure!(
                now.begun() && *through < now.viewpoint,
                "a backup that is still needed"
            );
            for backup in before(conn, &through.next(), usize::MAX)? {
                conn.execute(format!(
                    "DELETE FROM kernelspace_edges WHERE retainer={}",
                    q(&retainer("m", &backup))
                ))?;
                conn.execute(format!(
                    "DELETE FROM kernel_commits WHERE viewpoint={}",
                    q(&backup.lexidecimal())
                ))?;
            }
        }
        Step::Forget { nodes } => {
            for node in nodes {
                conn.execute(format!(
                    "DELETE FROM kernelspace_nodes WHERE id={} AND {IDLE}",
                    q(node)
                ))?;
            }
        }
        Step::Finish { recheck } => {
            ensure!(now.begun(), "no round to finish");
            set(format!("finished=through,recheck={}", q(recheck)))?;
        }
        Step::Rechecked => set("recheck=''".into())?,
    }
    Ok(())
}

/// Whether a node has no edge left.
const IDLE: &str = "NOT EXISTS(SELECT 1 FROM kernelspace_edges WHERE node=kernelspace_nodes.id OR retainer=kernelspace_nodes.id)";

/// Whether a marking task is left for this backup or one before it.
fn unmarked(conn: &Arc<Connection>, viewpoint: &Viewpoint) -> Result<bool> {
    let mut found = false;
    turso::rows(
        conn,
        &format!(
            "SELECT 1 FROM marking_tasks WHERE viewpoint<={} LIMIT 1",
            q(&viewpoint.lexidecimal())
        ),
        |_| {
            found = true;
            Ok(())
        },
    )?;
    Ok(found)
}
/// The oldest of the backups before this one.
fn before(conn: &Arc<Connection>, viewpoint: &Viewpoint, limit: usize) -> Result<Vec<Viewpoint>> {
    let mut found = vec![];
    turso::rows(
        conn,
        &format!(
            "SELECT viewpoint,upstream,covered,sha384 FROM kernel_commits WHERE viewpoint<{} ORDER BY viewpoint LIMIT {}",
            q(&viewpoint.lexidecimal()),
            i64::try_from(limit).unwrap_or(i64::MAX)
        ),
        |row| {
            found.push(roots::Index::from_row(row)?.viewpoint);
            Ok(())
        },
    )?;
    Ok(found)
}
/// Nodes with no edge left, after one in order.
fn idle(conn: &Arc<Connection>, after: &str, limit: usize) -> Result<Vec<Node>> {
    let mut found = vec![];
    turso::rows(
        conn,
        &format!(
            "SELECT id,revision,content_length,sha384 FROM kernelspace_nodes WHERE id>{} AND {IDLE} ORDER BY id LIMIT {limit}",
            q(after)
        ),
        |row| {
            found.push(Node {
                id: row.get(0)?,
                revision: row.get(1)?,
                length: u64::try_from(row.get::<i64>(2)?)?,
                sha384: row.get(3)?,
            });
            Ok(())
        },
    )?;
    Ok(found)
}

/// Requests under way at once, and keys that a LIST gives.
const REQUESTS: usize = 32;
const LISTED: usize = 1000;
/// Backups, or nodes, to be done with before that is published.
const SOME: usize = 64;
/// The longest between one demand for a backup, or one try, and the next.
const PATIENCE: Duration = Duration::from_secs(30);

/// Do something with each of these, a few at a time.
async fn each<T, F>(items: impl IntoIterator<Item = T>, work: impl Fn(T) -> F) -> Result<()>
where
    F: Future<Output = Result<()>> + Send + 'static,
{
    let mut running = JoinSet::new();
    for item in items {
        if running.len() >= REQUESTS {
            running.join_next().await.context("missing request")???;
        }
        running.spawn(work(item));
    }
    while let Some(done) = running.join_next().await {
        done??;
    }
    Ok(())
}

/// Replace every event through one Milestone with a tombstone, but for those through an
/// earlier one, which are.
async fn evict(bucket: &Bucket, through: &BigUint, but: &BigUint) -> Result<()> {
    // Later events sort before it.
    let mut after = timeline::key(&(through + 1u8))?;
    loop {
        let (page, status) =
            object_read::list(bucket, timeline::PREFIX, Some(after), LISTED).await?;
        ensure!(status == 200, "Timeline LIST returned HTTP {status}");
        let Some(last) = page.contents.last() else {
            return Ok(());
        };
        after = last.key.clone();
        let (mut events, mut over) = (vec![], false);
        for object in page.contents {
            // Some stores list what is still being uploaded under names of their own.
            let Ok(milestone) = timeline::from_key(&object.key) else {
                continue;
            };
            ensure!(milestone <= *through, "a LIST out of order");
            over |= milestone <= *but;
            // Leave what is no event: a tombstone, or an operator's empty object.
            if !over && object.size >= 16 {
                events.push(object.key);
            }
        }
        each(events, |key| {
            let bucket = bucket.clone();
            async move { epilogue::bury(&bucket, &key).await }
        })
        .await?;
        if over {
            return Ok(());
        }
    }
}

/// What working through the Basin's rounds takes.
pub struct Rounds {
    pub bucket: Bucket,
    pub snapshots: watch::Receiver<Option<timeline::Snapshot>>,
    pub queue: mpsc::Sender<Request>,
    /// Has a backup made that covers this Milestone, if none does, and marking gone on with.
    pub demand: watch::Sender<BigUint>,
    /// How often to look for something to do.
    pub look: Duration,
    /// How long after a round to look for late uploads.
    pub recheck: Duration,
}
/// What was last read, backups that can't be used, and when to demand something again.
struct Search {
    read: Option<(Arc<turso::cow::View>, Progress)>,
    unfit: BTreeSet<Viewpoint>,
    again: Instant,
    pause: Duration,
}
impl Rounds {
    /// Work through what is due until dropped.
    pub async fn run(self) {
        let mut search = self.search();
        let mut wait = self.look;
        loop {
            let work = crate::observability::measured(
                "kernel_compaction",
                "kernelspace",
                self.work(&mut search),
            );
            match work.await {
                Ok(true) => {
                    wait = self.look;
                    continue;
                }
                Ok(false) => wait = self.look,
                Err(error) => {
                    tracing::warn!(error = format!("{error:#}"), "kernel compaction will retry");
                    wait = (wait * 2).min(PATIENCE.max(self.look));
                }
            }
            tokio::time::sleep(wait).await;
        }
    }
    fn search(&self) -> Search {
        Search {
            read: None,
            unfit: BTreeSet::new(),
            again: Instant::now(),
            pause: self.look,
        }
    }
    /// The published state's `kernel.turso`.
    fn state(&self) -> Result<Arc<Connection>> {
        let snapshot = self.snapshots.borrow().clone().context("no state yet")?;
        let view = snapshot.kernel_view.context("missing kernel snapshot")?;
        view.connect()
    }
    async fn take(&self, step: Step) -> Result<()> {
        crate::backup::internal(&self.queue, Operation::Compact(step)).await?;
        Ok(())
    }

    /// Do what is due, if anything. Whether there may be more to do at once.
    async fn work(&self, search: &mut Search) -> Result<bool> {
        let view = (self.snapshots.borrow().as_ref()).and_then(|s| s.kernel_view.clone());
        let Some(view) = view else {
            return Ok(false);
        };
        let now = match &search.read {
            Some((read, progress)) if Arc::ptr_eq(read, &view) => progress.clone(),
            _ => progress(&view.connect()?)?,
        };
        search.read = Some((view, now.clone()));
        if now.begun() {
            self.round(&now).await?;
            return Ok(true);
        }
        if now.requested > now.through {
            return self.begin(&now, search).await;
        }
        if now.recheck.is_empty() || crate::compaction::after(Duration::ZERO)? < now.recheck {
            return Ok(false);
        }
        self.unarchive(&now.through).await?;
        self.erase_nodes(true).await?;
        self.take(Step::Rechecked).await?;
        Ok(true)
    }

    /// Begin a round with the first backup that covers what was asked for and is whole.
    async fn begin(&self, now: &Progress, search: &mut Search) -> Result<bool> {
        let mut demand = |milestone: BigUint| {
            if Instant::now() >= search.again {
                self.demand.send_replace(milestone);
                search.pause = (search.pause * 2).min(PATIENCE);
                search.again = Instant::now() + search.pause;
            }
        };
        let (backup, needed) = {
            let view = self.snapshots.borrow().clone();
            let view = view.and_then(|snapshot| snapshot.kernel_view);
            let backups = committed(&view.context("missing kernel snapshot")?)?;
            let covering = backups.into_iter().filter(|b| b.covered >= now.requested);
            let mut needed = now.requested.clone();
            let mut found = None;
            for backup in covering {
                if !search.unfit.contains(&backup.viewpoint) {
                    found = Some(backup);
                    break;
                }
                needed = backup.covered + 1u8;
            }
            (found, needed)
        };
        let Some(backup) = backup else {
            demand(needed);
            return Ok(false);
        };
        if unmarked(&self.state()?, &backup.viewpoint)? {
            demand(backup.covered);
            return Ok(false);
        }
        if let Err(error) = self.whole(&backup).await {
            if error.is::<object_read::Unreachable>() {
                return Err(error);
            }
            tracing::error!(viewpoint = %backup.viewpoint.decimal(),
                error = format!("{error:#}"), "not compacting to a backup that cannot be read");
            search.unfit.insert(backup.viewpoint);
            return Ok(true);
        }
        self.take(Step::Begin {
            through: backup.covered,
            viewpoint: backup.viewpoint,
        })
        .await?;
        *search = self.search();
        Ok(true)
    }
    /// Read a backup as recovery does.
    async fn whole(&self, backup: &roots::Index) -> Result<()> {
        let root = epilogue::checkpoint_at(&self.bucket, &backup.viewpoint).await?;
        let root = root.context("the backup has no root")?;
        ensure!(
            root.milestone == backup.covered && root.sha384 == backup.sha384,
            "the backup's root is another's"
        );
        root.load(&self.bucket).await?;
        Ok(())
    }

    /// Delete what the backup of a round that has begun replaces.
    async fn round(&self, now: &Progress) -> Result<()> {
        self.unarchive(&now.through).await?;
        evict(&self.bucket, &now.through, &now.finished).await?;
        let prefix = epilogue::BASIN_PREFIX;
        loop {
            let old = before(&self.state()?, &now.viewpoint, SOME)?;
            let Some(last) = old.last() else {
                break;
            };
            for viewpoint in &old {
                epilogue::retire(&self.bucket, &viewpoint.key(prefix)?).await?;
                let sign = epilogue::promotion_key(prefix, viewpoint)?;
                object_read::delete(&self.bucket, &sign).await?;
            }
            let through = last.clone();
            self.take(Step::Release { through }).await?;
        }
        self.erase_nodes(false).await?;
        let recheck = crate::compaction::after(self.recheck)?;
        self.take(Step::Finish { recheck }).await
    }
    /// Delete the BulkOrders that begin at or before `through`.
    async fn unarchive(&self, through: &BigUint) -> Result<()> {
        let span = Span {
            after: BigUint::ZERO,
            through: through.clone(),
        };
        delete_orders_in(&self.bucket, analogue::PREFIX, &span, |_| Ok(())).await?;
        Ok(())
    }
    /// Delete the nodes that nothing retains, and remember them until the last look: a stopped
    /// leader's upload or copy may still bring any of them back.
    async fn erase_nodes(&self, last: bool) -> Result<()> {
        let mut after = String::new();
        loop {
            let nodes = idle(&self.state()?, &after, SOME)?;
            let Some(end) = nodes.last() else {
                return Ok(());
            };
            after = end.id.clone();
            let mut keys = vec![];
            for node in &nodes {
                for generation in [Young, Old] {
                    keys.push(node.key(generation)?);
                }
            }
            each(keys, |key| {
                let bucket = self.bucket.clone();
                async move { object_read::delete(&bucket, &key).await }
            })
            .await?;
            if last {
                let nodes = nodes.into_iter().map(|node| node.id).collect();
                self.take(Step::Forget { nodes }).await?;
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn graph(milestone: u64) -> Graph {
        let digest = "ab".repeat(48);
        let node = || Node::new(turso::PAGE_SIZE as u64, digest.clone());
        Graph {
            version: turso::VERSION.into(),
            milestone: milestone.to_string(),
            coordinate: "4096".into(),
            crc32c: "00000000".into(),
            parent: digest.clone(),
            databases: [turso::ID, ID].map(|id| (id.into(), node())).into(),
        }
    }

    /// Whatever steps are asked for in whatever order, only those of a round that may begin,
    /// and has, are taken, and they keep what its backup and later ones need.
    #[test]
    fn steps_keep_what_a_later_start_needs() -> Result<()> {
        let state = turso::State::genesis_schema(ID, &schema())?.writable()?;
        let conn = state.connection();
        let mut graphs = vec![];
        for (n, covered) in [3, 6, 9, 12].into_iter().enumerate() {
            let graph = graph(covered);
            let viewpoint = next(conn)?;
            reserve(conn, &graph, &viewpoint)?;
            let nodes = graph.databases.values();
            let etags = nodes.map(|node| (node.id.clone(), "e".into())).collect();
            let command = Commit::new(viewpoint.decimal(), graph.clone())?;
            commit(conn, &command, &etags, &(covered + 1).into())?;
            assert_eq!(viewpoint.decimal(), (n + 1).to_string());
            graphs.push(graph);
        }
        let vp = |n: u32| Viewpoint::parse(&n.to_string()).unwrap();
        let take = |step: Step| apply(conn, &step, &20u8.into());
        let ask = |milestone: u32| Step::Ask {
            milestone: milestone.into(),
        };
        let begin = |n: u32, through: u32| Step::Begin {
            through: through.into(),
            viewpoint: vp(n),
        };
        let release = |n: u32| Step::Release { through: vp(n) };
        let finish = || Step::Finish {
            recheck: "later".into(),
        };
        let forget = || {
            let nodes = graphs.iter().flat_map(|graph| graph.databases.values());
            let nodes = nodes.map(|node| node.id.clone()).collect();
            Step::Forget { nodes }
        };
        let kept = || -> Result<(usize, usize)> {
            let mut nodes = 0;
            turso::rows(conn, "SELECT 1 FROM kernelspace_nodes", |_| {
                nodes += 1;
                Ok(())
            })?;
            Ok((before(conn, &vp(9), usize::MAX)?.len(), nodes))
        };

        assert!(take(begin(1, 3)).is_err(), "nobody asked");
        assert!(take(ask(20)).is_err(), "not published");
        take(ask(5))?;
        take(ask(4))?;
        assert_eq!(progress(conn)?.requested, 5u8.into());
        assert!(take(begin(2, 6)).is_err(), "unmarked");
        let marked = |n: u32| {
            let last = q(&vp(n).lexidecimal());
            conn.execute(format!("DELETE FROM marking_tasks WHERE viewpoint={last}"))
        };
        marked(2)?;
        assert!(take(begin(2, 6)).is_err(), "one before is unmarked");
        marked(1)?;
        for (n, through) in [(1, 3), (2, 5), (5, 15)] {
            assert!(take(begin(n, through)).is_err(), "{n} {through}");
        }
        assert!(take(release(1)).is_err() && take(finish()).is_err());
        take(begin(2, 6))?;
        assert!(take(begin(2, 6)).is_err(), "it has begun");
        assert!(take(release(2)).is_err(), "it is needed");
        take(forget())?;
        assert_eq!(kept()?, (4, 8));
        for _ in 0..2 {
            take(release(1))?;
            assert_eq!(idle(conn, "", 9)?.len(), 2);
        }
        for _ in 0..2 {
            take(forget())?;
            assert_eq!(kept()?, (3, 6));
        }
        take(finish())?;
        assert!(take(release(1)).is_err() && take(finish()).is_err());
        take(ask(6))?;
        marked(3)?;
        assert!(take(begin(3, 9)).is_err(), "all that was asked for is done");
        let done = Progress {
            requested: 6u8.into(),
            through: 6u8.into(),
            finished: 6u8.into(),
            viewpoint: vp(2),
            recheck: "later".into(),
        };
        assert_eq!(progress(conn)?, done);
        take(ask(7))?;
        take(begin(3, 9))?;
        take(ask(10))?;
        marked(4)?;
        assert!(take(begin(4, 12)).is_err(), "another has begun");
        assert_eq!(progress(conn)?.finished, 6u8.into());
        take(finish())?;
        take(begin(4, 12))
    }
}
