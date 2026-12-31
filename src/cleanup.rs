use anyhow::{Result, ensure};
use tracing::Instrument;

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Task {
    pub flow: String,
    pub viewpoint: String,
}
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Freed {
    pub id: String,
    pub revision: String,
    pub freed: String,
    /// Whether it has an object of the old generation.
    pub promoted: bool,
}
#[derive(Clone, Debug)]
pub struct Command {
    pub tasks: Vec<Task>,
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
        for task in &self.tasks {
            crate::event::valid_flow(&task.flow)?;
            crate::lexidecimal::Viewpoint::parse(&task.viewpoint)?;
            ensure!(
                ids.insert((&task.flow, &task.viewpoint)),
                "duplicate sweeping task"
            );
        }
        let mut ids = std::collections::BTreeSet::new();
        for node in self.erased.iter().chain(&self.detaching) {
            crate::heap::node_length(&node.id)?;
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
#[derive(Default)]
pub struct Work {
    pub tasks: Vec<Task>,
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
    conn.prepare(format!("SELECT flow,viewpoint FROM sweeping_tasks ORDER BY prioritized,flow,viewpoint LIMIT {tasks}"))?
        .run_with_row_callback(|row| {
            work.tasks.push(Task { flow: row.get(0)?, viewpoint: row.get(1)? }); Ok(())
        })?;
    conn.prepare(format!(
        "SELECT id,revision,freed,promoted FROM userspace_nodes WHERE freed>'' AND NOT EXISTS(SELECT 1 FROM userspace_edges WHERE node=userspace_nodes.id) AND NOT EXISTS(SELECT 1 FROM userspace_edges WHERE retainer=userspace_nodes.id) ORDER BY freed,id LIMIT {nodes}"
    ))?
    .run_with_row_callback(|row| {
        work.freed.push(Freed {
            id: row.get(0)?,
            revision: row.get(1)?,
            freed: row.get(2)?,
            promoted: !row.get::<&str>(3)?.is_empty(),
        });
        Ok(())
    })?;
    conn.prepare(format!("SELECT id,revision,freed,promoted FROM userspace_nodes WHERE freed>'' AND NOT EXISTS(SELECT 1 FROM userspace_edges WHERE node=userspace_nodes.id) AND EXISTS(SELECT 1 FROM userspace_edges WHERE retainer=userspace_nodes.id) ORDER BY freed,id LIMIT {nodes}"))?
        .run_with_row_callback(|row| { work.detaching.push(Freed {id:row.get(0)?,revision:row.get(1)?,freed:row.get(2)?,promoted:!row.get::<&str>(3)?.is_empty()}); Ok(()) })?;
    conn.execute("COMMIT")?;
    Ok(work)
}
pub fn now() -> Result<String> {
    Ok(time::OffsetDateTime::now_utc().format(&time::format_description::well_known::Rfc3339)?)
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
                    let mut generations = vec![crate::heap::YOUNG];
                    if node.promoted {
                        generations.push(crate::heap::OLD);
                    }
                    for generation in generations {
                        let key = crate::heap::key(generation, &node.id, &node.revision);
                        let deleted = crate::object_read::delete(&bucket, &key);
                        let deleted =
                            crate::observability::measured("delete", "userspace", deleted);
                        if let Err(error) = deleted.await {
                            tracing::warn!(%error, "heap deletion deferred");
                            return None;
                        }
                    }
                    Some(node)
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
