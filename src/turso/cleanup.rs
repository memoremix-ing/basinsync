use super::*;
use crate::cleanup::{Command, Task};

/// What was staged for a Viewpoint is over once that is committed.
pub(super) fn end_staging(conn: &Arc<Connection>, flow: &str, viewpoint: &Viewpoint) -> Result<()> {
    execute(
        conn,
        "DELETE FROM staging_areas WHERE flow=?1 AND viewpoint=?2",
        &[flow, &viewpoint.decimal()],
    )?;
    enqueue_sweeping(conn, flow, viewpoint)
}
fn enqueue_sweeping(conn: &Arc<Connection>, flow: &str, viewpoint: &Viewpoint) -> Result<()> {
    execute(
        conn,
        "INSERT INTO sweeping_tasks(flow,viewpoint) VALUES(?1,?2) ON CONFLICT(flow,viewpoint) DO NOTHING",
        &[flow, &viewpoint.decimal()],
    )
}
pub(super) fn execute(conn: &Arc<Connection>, sql: &str, values: &[&str]) -> Result<()> {
    let mut q = conn.prepare(sql)?;
    for (i, value) in values.iter().enumerate() {
        q.bind_at(
            NonZeroUsize::new(i + 1).unwrap(),
            Value::build_text((*value).to_owned()),
        )?;
    }
    q.run_ignore_rows()?;
    Ok(())
}
pub(super) fn strings(conn: &Arc<Connection>, sql: &str, values: &[&str]) -> Result<Vec<String>> {
    let mut q = conn.prepare(sql)?;
    for (i, value) in values.iter().enumerate() {
        q.bind_at(
            NonZeroUsize::new(i + 1).unwrap(),
            Value::build_text((*value).to_owned()),
        )?;
    }
    let mut out = Vec::new();
    q.run_with_row_callback(|row| {
        out.push(row.get(0)?);
        Ok(())
    })?;
    Ok(out)
}
impl State {
    pub fn sweeping_task(&self, task: &Task) -> Result<bool> {
        Ok(!strings(
            &self.native.conn,
            "SELECT viewpoint FROM sweeping_tasks WHERE flow=?1 AND viewpoint=?2",
            &[&task.flow, &task.viewpoint],
        )?
        .is_empty())
    }
    pub(crate) fn plan_cleanup(&self, mut command: Command) -> Result<Option<Command>> {
        command.validate()?;
        let mut tasks = Vec::new();
        for task in command.tasks {
            if self.sweeping_task(&task)? {
                tasks.push(task);
            }
        }
        command.tasks = tasks;
        let mut erased = Vec::new();
        for node in command.erased {
            if self.heap_node(&node.id)?.is_some_and(|row| {
                row.revision == node.revision && row.freed == node.freed && !row.freed.is_empty()
            }) && self.heap_children(&node.id)?.is_empty()
                && strings(
                    &self.native.conn,
                    "SELECT node FROM userspace_edges WHERE node=?1 LIMIT 1",
                    &[&node.id],
                )?
                .is_empty()
            {
                erased.push(node);
            }
        }
        command.erased = erased;
        let mut detaching = Vec::new();
        for node in command.detaching {
            if self.heap_node(&node.id)?.is_some_and(|row| {
                row.revision == node.revision && row.freed == node.freed && !row.freed.is_empty()
            }) && !self.heap_children(&node.id)?.is_empty()
            {
                detaching.push(node);
            }
        }
        command.detaching = detaching;
        Ok((!command.tasks.is_empty()
            || !command.erased.is_empty()
            || !command.detaching.is_empty())
        .then_some(command))
    }
    pub(crate) fn transact_cleanup(&self, milestone: &str, command: &Command) -> Result<()> {
        command.validate()?;
        let conn = &self.native.conn;
        conn.set_portable_logical_changes_enabled(true);
        conn.execute("BEGIN CONCURRENT")?;
        let mut budget = command.edge_limit;
        for task in &command.tasks {
            if budget == 0 {
                break;
            }
            if !self.sweeping_task(task)? {
                continue;
            }
            let owner = crate::heap::retainer(&task.flow, &Viewpoint::parse(&task.viewpoint)?);
            let nodes = strings(
                conn,
                &format!(
                    "SELECT node FROM userspace_edges WHERE retainer=?1 ORDER BY node LIMIT {budget}"
                ),
                &[&owner],
            )?;
            execute(
                conn,
                "DELETE FROM sweeping_tasks WHERE flow=?1 AND viewpoint=?2",
                &[&task.flow, &task.viewpoint],
            )?;
            budget -= nodes.len();
            for node in nodes {
                execute(
                    conn,
                    "DELETE FROM userspace_edges WHERE node=?1 AND retainer=?2",
                    &[&node, &owner],
                )?;
                execute(
                    conn,
                    "UPDATE userspace_nodes SET freed=?2 WHERE id=?1 AND freed='' AND NOT EXISTS(SELECT 1 FROM userspace_edges WHERE node=?1)",
                    &[&node, &command.freed_at],
                )?;
            }
            if !strings(
                conn,
                "SELECT node FROM userspace_edges WHERE retainer=?1 LIMIT 1",
                &[&owner],
            )?
            .is_empty()
            {
                enqueue_sweeping(conn, &task.flow, &Viewpoint::parse(&task.viewpoint)?)?;
            }
        }
        for parent in &command.detaching {
            if budget == 0 {
                break;
            }
            if !self.heap_node(&parent.id)?.is_some_and(|row| {
                row.revision == parent.revision
                    && row.freed == parent.freed
                    && !row.freed.is_empty()
            }) {
                continue;
            }
            let nodes = strings(
                conn,
                &format!(
                    "SELECT node FROM userspace_edges WHERE retainer=?1 ORDER BY node LIMIT {budget}"
                ),
                &[&parent.id],
            )?;
            budget -= nodes.len();
            for node in nodes {
                execute(
                    conn,
                    "DELETE FROM userspace_edges WHERE node=?1 AND retainer=?2",
                    &[&node, &parent.id],
                )?;
                execute(
                    conn,
                    "UPDATE userspace_nodes SET freed=?2 WHERE id=?1 AND freed='' AND NOT EXISTS(SELECT 1 FROM userspace_edges WHERE node=?1)",
                    &[&node, &command.freed_at],
                )?;
            }
        }
        for node in &command.erased {
            execute(
                conn,
                "DELETE FROM userspace_nodes WHERE id=?1 AND revision=?2 AND freed=?3 AND freed<>'' AND NOT EXISTS(SELECT 1 FROM userspace_edges WHERE node=?1) AND NOT EXISTS(SELECT 1 FROM userspace_edges WHERE retainer=?1)",
                &[&node.id, &node.revision, &node.freed],
            )?;
        }
        execute(
            conn,
            "UPDATE basin SET milestone=?1 WHERE id=1",
            &[milestone],
        )?;
        conn.execute("COMMIT")?;
        Ok(())
    }
    #[cfg(test)]
    pub(crate) fn verify_cleanup(&self, before: Option<&State>, command: &Command) -> Result<()> {
        command.validate()?;
        let before = before.ok_or_else(|| anyhow::anyhow!("cleanup requires prior state"))?;
        ensure!(
            self.flows()? == before.flows()?,
            "cleanup advanced Flow state"
        );
        for node in &command.erased {
            let old = before
                .heap_node(&node.id)?
                .ok_or_else(|| anyhow::anyhow!("erasure of missing node"))?;
            ensure!(
                old.revision == node.revision && old.freed == node.freed && !old.freed.is_empty(),
                "erasure revision mismatch"
            );
            ensure!(self.heap_node(&node.id)?.is_none(), "erased row survived");
        }
        let mut budget = command.edge_limit;
        let mut affected = std::collections::BTreeSet::new();
        for task in &command.tasks {
            ensure!(before.sweeping_task(task)?, "missing sweeping task");
            if budget == 0 {
                break;
            }
            let owner = crate::heap::retainer(&task.flow, &Viewpoint::parse(&task.viewpoint)?);
            let nodes = strings(
                &before.native.conn,
                &format!(
                    "SELECT node FROM userspace_edges WHERE retainer=?1 ORDER BY node LIMIT {budget}"
                ),
                &[&owner],
            )?;
            budget -= nodes.len();
            for node in nodes {
                ensure!(!self.heap_edge(&node, &owner)?, "swept edge survived");
                affected.insert(node);
            }
            let remaining = !strings(
                &self.native.conn,
                "SELECT node FROM userspace_edges WHERE retainer=?1 LIMIT 1",
                &[&owner],
            )?
            .is_empty();
            ensure!(
                self.sweeping_task(task)? == remaining,
                "sweeping task disagrees with remaining edges"
            );
        }
        for parent in &command.detaching {
            if budget == 0 {
                break;
            }
            let old = before
                .heap_node(&parent.id)?
                .ok_or_else(|| anyhow::anyhow!("missing detaching parent"))?;
            ensure!(
                old.revision == parent.revision
                    && old.freed == parent.freed
                    && !old.freed.is_empty(),
                "detaching revision mismatch"
            );
            let nodes = strings(
                &before.native.conn,
                &format!(
                    "SELECT node FROM userspace_edges WHERE retainer=?1 ORDER BY node LIMIT {budget}"
                ),
                &[&parent.id],
            )?;
            budget -= nodes.len();
            for node in nodes {
                ensure!(
                    !self.heap_edge(&node, &parent.id)?,
                    "detached edge survived"
                );
                affected.insert(node);
            }
            ensure!(
                self.heap_node(&parent.id)?.as_ref() == Some(&old),
                "detachment changed parent row"
            );
        }
        for id in affected {
            let mut expected = before
                .heap_node(&id)?
                .ok_or_else(|| anyhow::anyhow!("swept edge has no node"))?;
            ensure!(expected.freed.is_empty(), "retained node already freed");
            if strings(
                &self.native.conn,
                "SELECT node FROM userspace_edges WHERE node=?1 LIMIT 1",
                &[&id],
            )?
            .is_empty()
            {
                expected.freed = command.freed_at.clone();
            }
            ensure!(
                self.heap_node(&id)?.as_ref() == Some(&expected),
                "swept node state mismatch"
            );
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{cleanup, event, heap, timeline};

    fn reserve(flow: &str, nodes: &[u8]) -> heap::Request {
        heap::Request {
            flow: flow.into(),
            viewpoint: Viewpoint::first().next(),
            proofs: BTreeMap::new(),
            nodes: nodes
                .iter()
                .map(|n| {
                    Ok(heap::Node {
                        context: Default::default(),
                        id: heap::node_id(0, 0, &[*n]),
                        length: 1,
                        edges: Default::default(),
                    })
                })
                .collect(),
        }
    }
    fn commit(flow: &str, viewpoint: &str) -> event::FlowCommand {
        event::FlowCommand {
            markers: BTreeMap::from([(
                flow.into(),
                event::Marker {
                    context: Default::default(),
                    edges: Default::default(),
                    verified: Default::default(),
                    viewpoint: viewpoint.into(),
                    sha384: event::digest(&[]),
                    blob: vec![],
                },
            )]),
        }
    }
    fn sweep(tasks: Vec<cleanup::Task>, limit: usize) -> cleanup::Command {
        cleanup::Command {
            tasks,
            erased: vec![],
            detaching: vec![],
            freed_at: cleanup::now().unwrap(),
            edge_limit: limit,
        }
    }
    fn task(flow: &str, viewpoint: &str) -> cleanup::Task {
        cleanup::Task {
            flow: flow.into(),
            viewpoint: viewpoint.into(),
        }
    }
    fn apply(state: &mut timeline::State, prepared: timeline::Prepared) -> Result<()> {
        let event::Entry::Wal { edit, .. } = event::decode_entry(prepared.bytes())? else {
            unreachable!()
        };
        let base = state
            .database
            .as_ref()
            .map(State::image)
            .unwrap_or_else(|| Ok(edit.logical.base.as_ref().unwrap().0.clone()))?;
        let logical = State::ingest_logical(&State::from_image(&base)?, &edit.logical)?;
        state.apply_entry(prepared.milestone().clone(), prepared.bytes())?;
        assert_eq!(state.database.as_ref().unwrap().image()?, logical.image()?);
        Ok(())
    }
    fn initialize(
        writer: &mut timeline::Stager,
        replay: &mut timeline::State,
        flows: &[&str],
    ) -> Result<()> {
        let initial = writer.prepare(flows.iter().map(|f| commit(f, "1")).collect())?;
        apply(replay, initial)?;
        let tasks = flows.iter().map(|f| task(f, "1")).collect();
        apply(replay, writer.prepare_cleanup(sweep(tasks, 1))?.unwrap())
    }
    #[test]
    fn queued_sweeps_are_bounded_retain_shared_nodes_and_survive_replay() -> Result<()> {
        let mut writer = timeline::State::default().into_stager();
        let mut replay = timeline::State::default();
        initialize(&mut writer, &mut replay, &["f", "g"])?;
        let request = reserve("f", &[1, 2, 3]);
        let (prepared, _) = writer.prepare_heap(&request)?;
        apply(&mut replay, prepared.unwrap())?;
        let (prepared, _) = writer.prepare_heap(&reserve("g", &[1]))?;
        apply(&mut replay, prepared.unwrap())?;
        let prepared =
            writer.prepare(vec![commit("f", "2"), commit("f", "3"), commit("g", "2")])?;
        let snapshot = prepared.snapshot().unwrap();
        apply(&mut replay, prepared)?;
        let work = cleanup::scan(&snapshot, 16, 32)?;
        assert_eq!(
            work.tasks.len(),
            3,
            "queue intermediate batched Viewpoints too"
        );
        assert!(work.freed.is_empty());
        apply(
            &mut replay,
            writer
                .prepare_cleanup(sweep(vec![task("f", "2")], 1))?
                .unwrap(),
        )?;
        let db = replay.database.as_ref().unwrap();
        assert!(db.sweeping_task(&task("f", "2"))?);
        let id = &request.nodes[0].as_ref().unwrap().id;
        assert!(
            db.heap_node(id)?.unwrap().freed.is_empty(),
            "another Flow still retains the node"
        );
        let mut last_snapshot = snapshot;
        for _ in 0..4 {
            if let Some(prepared) = writer.prepare_cleanup(sweep(
                vec![task("f", "2"), task("f", "3"), task("g", "2")],
                1,
            ))? {
                last_snapshot = prepared.snapshot().unwrap();
                apply(&mut replay, prepared)?;
            }
        }
        let work = cleanup::scan(&last_snapshot, 16, 32)?;
        assert!(work.tasks.is_empty());
        assert_eq!(work.freed.len(), 3);
        for node in &work.freed {
            assert!(
                !replay
                    .database
                    .as_ref()
                    .unwrap()
                    .heap_node(&node.id)?
                    .unwrap()
                    .freed
                    .is_empty()
            );
        }
        let mut retry = reserve("f", &[1]);
        retry.viewpoint = Viewpoint::parse("4")?;
        let (prepared, outcome) = writer.prepare_heap(&retry)?;
        assert!(prepared.is_none());
        assert_eq!(outcome.errors[&0].code, "node_freed");
        let erased = work.freed.clone();
        let command = cleanup::Command {
            tasks: vec![],
            erased,
            detaching: vec![],
            freed_at: cleanup::now()?,
            edge_limit: 1,
        };
        apply(
            &mut replay,
            writer.prepare_cleanup(command.clone())?.unwrap(),
        )?;
        let (prepared, outcome) = writer.prepare_heap(&retry)?;
        apply(&mut replay, prepared.unwrap())?;
        let current = &outcome.results[&0];
        assert_ne!(
            current.revision,
            work.freed.iter().find(|n| n.id == *id).unwrap().revision
        );
        assert!(
            writer.prepare_cleanup(command)?.is_none(),
            "stale acknowledgments cannot remove the new allocation"
        );
        assert!(replay.database.as_ref().unwrap().heap_node(id)?.is_some());
        Ok(())
    }
    /// Commits that share an event end what was staged for the first of them, and a
    /// commit to one Flow ends nothing of another's.
    #[test]
    fn commits_leave_no_staging_area() -> Result<()> {
        for commits in [&["2"][..], &["2", "3"]] {
            let mut writer = timeline::State::default().into_stager();
            let mut replay = timeline::State::default();
            initialize(&mut writer, &mut replay, &["f", "g"])?;
            for flow in ["f", "g"] {
                let (prepared, _) = writer.prepare_heap(&reserve(flow, &[1]))?;
                apply(&mut replay, prepared.unwrap())?;
            }
            let area = |replay: &timeline::State, flow| {
                replay.database.as_ref().unwrap().staging_area(flow)
            };
            assert_eq!(area(&replay, "f")?.unwrap().viewpoint, "2");
            let other = area(&replay, "g")?;
            let commits = commits.iter().map(|vp| commit("f", vp)).collect();
            apply(&mut replay, writer.prepare(commits)?)?;
            assert_eq!(area(&replay, "f")?, None);
            assert_eq!(area(&replay, "g")?, other);
        }
        Ok(())
    }
    #[test]
    fn cleanup_frames_match_internal_operation_and_preserve_snapshot() -> Result<()> {
        let mut writer = timeline::State::default().into_stager();
        let mut replay = timeline::State::default();
        initialize(&mut writer, &mut replay, &["f"])?;
        let (prepared, _) = writer.prepare_heap(&reserve("f", &[9]))?;
        apply(&mut replay, prepared.unwrap())?;
        let prepared = writer.prepare(vec![commit("f", "2")])?;
        let old_snapshot = prepared.snapshot().unwrap();
        apply(&mut replay, prepared)?;
        let mut command = sweep(vec![task("f", "2")], 1);
        let before = State::from_image(&replay.database.as_ref().unwrap().image()?)?;
        let prepared = writer.prepare_cleanup(command.clone())?.unwrap();
        apply(&mut replay, prepared)?;
        let after = replay.database.as_ref().unwrap();
        after.verify_cleanup(Some(&before), &command)?;
        command.freed_at = "2000-01-01T00:00:00Z".into();
        assert!(after.verify_cleanup(Some(&before), &command).is_err());
        let old_work = cleanup::scan(&old_snapshot, 16, 32)?;
        assert_eq!(old_work.tasks, vec![task("f", "2")]);
        assert!(
            old_work.freed.is_empty(),
            "background readers keep a stable pre-cleanup view"
        );
        Ok(())
    }
}
