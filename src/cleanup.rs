use anyhow::{Context, Result, ensure};
use std::{
    collections::HashMap,
    time::{Duration, Instant},
};
use tracing::Instrument;

#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub struct Task {
    pub flow: String,
    pub viewpoint: String,
}
/// A task that is due, and what tells how to go on with it.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Due {
    pub task: Task,
    /// The revision of its Flow.
    pub revision: uuid::Uuid,
    /// The Flow's Milestone that its CommitMarker covers.
    pub covers: Option<num_bigint::BigUint>,
}
/// A step of a sweep.
#[derive(Clone, Debug)]
pub struct Sweep {
    pub task: Task,
    pub then: Then,
}
impl Sweep {
    /// One of a commit that covers no event.
    pub fn ending(task: Task) -> Self {
        let then = Then::End;
        Self { task, then }
    }
}
/// What follows once nothing is staged for the task's Viewpoint.
#[derive(Clone, Debug)]
pub enum Then {
    /// Nothing: its CommitMarker covers no event.
    End,
    /// No BulkOrder has the event that it covers: look again at this time.
    Wait(String),
    /// Raise the Flow's strength to that of the event, and release the weaker leases.
    Raise(Vec<u8>),
}
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Freed {
    pub id: String,
    pub revision: String,
    pub freed: String,
}
#[derive(Clone, Debug)]
pub struct Command {
    pub tasks: Vec<Sweep>,
    pub erased: Vec<Freed>,
    pub detaching: Vec<Freed>,
    pub freed_at: String,
    pub edge_limit: usize,
}
impl Command {
    pub fn validate(&self) -> Result<()> {
        ensure!(
            (1..=4096).contains(&self.edge_limit),
            "invalid cleanup edge limit"
        );
        ensure!(
            [
                !self.tasks.is_empty(),
                !self.erased.is_empty(),
                !self.detaching.is_empty()
            ]
            .into_iter()
            .filter(|phase| *phase)
            .count()
                == 1,
            "expected one cleanup phase"
        );
        ensure!(
            self.tasks.len() <= 4096 && self.erased.len() <= 4096 && self.detaching.len() <= 4096,
            "cleanup batch too large"
        );
        time::OffsetDateTime::parse(
            &self.freed_at,
            &time::format_description::well_known::Rfc3339,
        )?;
        let mut ids = std::collections::BTreeSet::new();
        for Sweep { task, then } in &self.tasks {
            crate::event::valid_flow(&task.flow)?;
            crate::lexidecimal::Viewpoint::parse(&task.viewpoint)?;
            match then {
                Then::End => {}
                Then::Wait(until) => {
                    time::OffsetDateTime::parse(
                        until,
                        &time::format_description::well_known::Rfc3339,
                    )?;
                }
                Then::Raise(strength) => ensure!(
                    strength.len() <= crate::deltaflow::MAX_STRENGTH,
                    "strength exceeds its limit"
                ),
            }
            ensure!(
                ids.insert((&task.flow, &task.viewpoint)),
                "duplicate sweeping task"
            );
        }
        let mut ids = std::collections::BTreeSet::new();
        for node in self.erased.iter().chain(&self.detaching) {
            crate::heap::Node {
                context: Default::default(),
                id: node.id.clone(),
                length: 0,
                edges: Default::default(),
            }
            .validate()?;
            crate::heap::valid_revision(&node.revision)?;
            time::OffsetDateTime::parse(
                &node.freed,
                &time::format_description::well_known::Rfc3339,
            )?;
            ensure!(ids.insert(&node.id), "duplicate erased node");
        }
        Ok(())
    }
}
/// How long tasks have waited for a BulkOrder. Each time that one goes on waiting is an
/// event, so it waits twice as long the next time.
pub struct Waits {
    first: Duration,
    /// Each task's latest wait, and when it began.
    latest: HashMap<Task, (Instant, Duration)>,
}
impl Waits {
    const LONGEST: Duration = Duration::from_secs(3600);

    pub fn new(first: Duration) -> Self {
        Self {
            first: first.min(Self::LONGEST),
            latest: HashMap::new(),
        }
    }
    fn next(&mut self, task: &Task) -> Duration {
        // Forget those that something else ended.
        (self.latest).retain(|_, (began, wait)| began.elapsed() < *wait + Self::LONGEST);
        let wait =
            (self.latest.get(task)).map_or(self.first, |(_, wait)| (*wait * 2).min(Self::LONGEST));
        self.latest.insert(task.clone(), (Instant::now(), wait));
        wait
    }
}

/// What to do for each task, from the BulkOrders in the bucket.
pub async fn decide(
    bucket: &s3::Bucket,
    due: Vec<Due>,
    waits: &mut Waits,
    concurrency: usize,
) -> Result<Vec<Sweep>> {
    use futures_util::{StreamExt, stream};
    let found = due.into_iter().map(
        |Due {
             task,
             revision,
             covers,
         }| async move {
            let Some(covers) = covers else {
                return (task, Some(Then::End));
            };
            let strength = crate::flow_orders::strength_at(bucket, &task.flow, &revision, &covers);
            let strength = strength.await.unwrap_or_else(|error| {
                tracing::warn!(%error, flow = %task.flow, "lookup of a covered event deferred");
                None
            });
            (task, strength.map(Then::Raise))
        },
    );
    let mut found = stream::iter(found).buffered(concurrency.max(1));
    let mut sweeps = vec![];
    while let Some((task, then)) = found.next().await {
        let then = match then {
            Some(then) => {
                waits.latest.remove(&task);
                then
            }
            None => Then::Wait(after(waits.next(&task))?),
        };
        sweeps.push(Sweep { task, then });
    }
    Ok(sweeps)
}
#[derive(Default)]
pub struct Work {
    pub tasks: Vec<Due>,
    pub freed: Vec<Freed>,
    pub detaching: Vec<Freed>,
}
pub fn scan(snapshot: &crate::timeline::Snapshot, tasks: usize, nodes: usize) -> Result<Work> {
    ensure!(
        (1..=4096).contains(&tasks) && (1..=4096).contains(&nodes),
        "invalid cleanup batch limits"
    );
    let conn = snapshot.view.connect()?;
    conn.execute("BEGIN")?;
    let mut work = Work::default();
    let mut due = conn.prepare(format!("SELECT flow,viewpoint,covers FROM sweeping_tasks WHERE prioritized<=?1 ORDER BY prioritized,flow,viewpoint LIMIT {tasks}"))?;
    let first = std::num::NonZeroUsize::new(1).unwrap();
    due.bind_at(first, turso_core::Value::build_text(now()?))?;
    let mut rows: Vec<(Task, String)> = vec![];
    due.run_with_row_callback(|row| {
        let (flow, viewpoint) = (row.get(0)?, row.get(1)?);
        rows.push((Task { flow, viewpoint }, row.get(2)?));
        Ok(())
    })?;
    drop(due);
    for (task, covers) in rows {
        work.tasks.push(Due {
            revision: crate::turso::flow_revision(&conn, &task.flow)?
                .context("sweeping task of no Flow")?,
            covers: (!covers.is_empty()).then(|| covers.parse()).transpose()?,
            task,
        });
    }
    conn.prepare(format!(
        "SELECT id,revision,freed FROM userspace_nodes WHERE freed>'' AND NOT EXISTS(SELECT 1 FROM userspace_edges WHERE node=userspace_nodes.id) AND NOT EXISTS(SELECT 1 FROM userspace_edges WHERE retainer=userspace_nodes.id) ORDER BY freed,id LIMIT {nodes}"
    ))?
    .run_with_row_callback(|row| {
        work.freed.push(Freed {
            id: row.get(0)?,
            revision: row.get(1)?,
            freed: row.get(2)?,
        });
        Ok(())
    })?;
    conn.prepare(format!("SELECT id,revision,freed FROM userspace_nodes WHERE freed>'' AND NOT EXISTS(SELECT 1 FROM userspace_edges WHERE node=userspace_nodes.id) AND EXISTS(SELECT 1 FROM userspace_edges WHERE retainer=userspace_nodes.id) ORDER BY freed,id LIMIT {nodes}"))?
        .run_with_row_callback(|row| { work.detaching.push(Freed {id:row.get(0)?,revision:row.get(1)?,freed:row.get(2)?}); Ok(()) })?;
    conn.execute("COMMIT")?;
    Ok(work)
}
pub fn now() -> Result<String> {
    after(Duration::ZERO)
}
/// The time that long from now, in RFC 3339 with as many digits as any other, so that
/// times sort as text.
pub fn after(delay: Duration) -> Result<String> {
    let format = time::macros::format_description!(
        "[year]-[month]-[day]T[hour]:[minute]:[second].[subsecond digits:9]Z"
    );
    Ok((time::OffsetDateTime::now_utc() + delay).format(format)?)
}
pub async fn erase(bucket: &s3::Bucket, nodes: Vec<Freed>, concurrency: usize) -> Vec<Freed> {
    let mut pending = nodes.into_iter();
    let mut running = tokio::task::JoinSet::new();
    let mut erased = Vec::new();
    loop {
        while running.len() < concurrency.max(1) {
            let Some(node) = pending.next() else {
                break;
            };
            let bucket = bucket.clone();
            running.spawn(
                async move {
                    let key = crate::heap::key(crate::heap::YOUNG, &node.id, &node.revision);
                    let timer = crate::observability::Timer::new("delete", "userspace");
                    let response = bucket.delete_object(key).await;
                    timer.finish(
                        response
                            .as_ref()
                            .is_ok_and(|r| matches!(r.status_code(), 200..=299 | 404)),
                    );
                    match response {
                        Ok(r) if matches!(r.status_code(), 200..=299 | 404) => Some(node),
                        Ok(r) => {
                            tracing::warn!(
                                status = r.status_code(),
                                "young heap deletion deferred"
                            );
                            None
                        }
                        Err(error) => {
                            tracing::warn!(%error, "young heap deletion deferred");
                            None
                        }
                    }
                }
                .in_current_span(),
            );
        }
        let Some(result) = running.join_next().await else {
            break;
        };
        if let Ok(Some(node)) = result {
            erased.push(node);
        }
    }
    erased
}

#[cfg(test)]
mod tests {
    use super::*;

    /// A Milestone that never comes costs an event an hour in the end, and other tasks'
    /// waits are their own.
    #[test]
    fn waits_double_up_to_an_hour() {
        let task = |viewpoint: &str| Task {
            flow: "f".into(),
            viewpoint: viewpoint.into(),
        };
        let mut waits = Waits::new(Duration::from_secs(8));
        let long: Vec<_> = (0..12).map(|_| waits.next(&task("1")).as_secs()).collect();
        assert!(long.is_sorted() && long[0] == 8 && long[1] == 16);
        assert_eq!(long[11], 3600);
        assert_eq!(waits.next(&task("2")).as_secs(), 8);
    }

    /// `scan` compares times as text.
    #[test]
    fn times_sort_as_text() {
        let times = (0..200u64).map(|n| after(Duration::from_millis(n * 50)).unwrap());
        let times: Vec<_> = times.collect();
        assert!(times.is_sorted() && times.iter().all(|time| time.len() == times[0].len()));
    }
}
