use super::*;
use crate::cleanup::{Command, Sweep, Task, Then};
use anyhow::Context;

/// What was staged for a Viewpoint is over once that is committed.
pub(super) fn end_staging(
    conn: &Arc<Connection>,
    flow: &str,
    viewpoint: &str,
    covers: &str,
    now: &str,
) -> Result<()> {
    execute(
        conn,
        "DELETE FROM staging_areas WHERE flow=?1 AND viewpoint=?2",
        &[flow, viewpoint],
    )?;
    execute(
        conn,
        "INSERT INTO sweeping_tasks(flow,viewpoint,covers,prioritized) VALUES(?1,?2,?3,?4) ON CONFLICT(flow,viewpoint) DO NOTHING",
        &[flow, viewpoint, covers, now],
    )
}
/// Delete edges, given as nodes and retainers, and free the nodes that have no other.
fn release(conn: &Arc<Connection>, edges: &[(String, String)], freed_at: &str) -> Result<()> {
    for (node, retainer) in edges {
        execute(
            conn,
            "DELETE FROM userspace_edges WHERE node=?1 AND retainer=?2",
            &[node, retainer],
        )?;
        execute(
            conn,
            "UPDATE userspace_nodes SET freed=?2 WHERE id=?1 AND freed='' AND NOT EXISTS(SELECT 1 FROM userspace_edges WHERE node=?1)",
            &[node, freed_at],
        )?;
    }
    Ok(())
}
/// Up to `limit` edges from a retainer, as nodes and retainers.
fn held(conn: &Arc<Connection>, retainer: &str, limit: usize) -> Result<Vec<(String, String)>> {
    let sql =
        format!("SELECT node FROM userspace_edges WHERE retainer=?1 ORDER BY node LIMIT {limit}");
    let nodes = strings(conn, &sql, &[retainer])?;
    let edges = nodes.into_iter().map(|node| (node, retainer.to_owned()));
    Ok(edges.collect())
}
/// Up to `limit` edges from the leasing windows of a Flow that are weaker than it.
fn weaker(
    conn: &Arc<Connection>,
    flow: &str,
    strength: &[u8],
    limit: usize,
) -> Result<Vec<(String, String)>> {
    let windows = crate::heap::weaker_windows(flow, strength);
    let sql = format!(
        "SELECT node,retainer FROM userspace_edges WHERE retainer>=?1 AND retainer<?2 ORDER BY retainer,node LIMIT {limit}"
    );
    let mut query = conn.prepare(sql)?;
    for (at, bound) in [windows.start, windows.end].into_iter().enumerate() {
        query.bind_at(NonZeroUsize::new(at + 1).unwrap(), Value::build_text(bound))?;
    }
    let mut edges = vec![];
    query.run_with_row_callback(|row| {
        edges.push((row.get(0)?, row.get(1)?));
        Ok(())
    })?;
    Ok(edges)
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
    /// The Milestone that a task's CommitMarker covers, or an empty string, if there is
    /// such a task.
    fn covers(&self, task: &Task) -> Result<Option<String>> {
        let sql = "SELECT covers FROM sweeping_tasks WHERE flow=?1 AND viewpoint=?2";
        let place = [task.flow.as_str(), &task.viewpoint];
        Ok(strings(&self.native.conn, sql, &place)?.pop())
    }
    /// Release what was staged for the task's Viewpoint, and tell whether that is all.
    fn release_staged(&self, task: &Task, freed_at: &str, budget: &mut usize) -> Result<bool> {
        let conn = &self.native.conn;
        let owner = crate::heap::retainer(&task.flow, &Viewpoint::parse(&task.viewpoint)?);
        let edges = held(conn, &owner, *budget)?;
        *budget -= edges.len();
        release(conn, &edges, freed_at)?;
        Ok(held(conn, &owner, 1)?.is_empty())
    }
    /// Release the leases of the Flow's that `strength` passes, and tell whether that is
    /// all and no earlier task waits any more.
    fn release_leased(
        &self,
        task: &Task,
        strength: &[u8],
        freed_at: &str,
        budget: &mut usize,
    ) -> Result<bool> {
        let conn = &self.native.conn;
        let flow = task.flow.as_str();
        let mut current = self.strength(flow)?.context("sweeping task of no Flow")?;
        if *strength > *current {
            current = strength.to_vec();
            let mut raise = conn.prepare("UPDATE flows SET strength=?2 WHERE id=?1")?;
            let values = [
                Value::build_text(flow.to_owned()),
                Value::from_blob(current.clone()),
            ];
            for (at, value) in values.into_iter().enumerate() {
                raise.bind_at(NonZeroUsize::new(at + 1).unwrap(), value)?;
            }
            raise.run_ignore_rows()?;
        }
        let edges = weaker(conn, flow, &current, *budget)?;
        *budget -= edges.len();
        release(conn, &edges, freed_at)?;
        if !weaker(conn, flow, &current, 1)?.is_empty() {
            return Ok(false);
        }
        // An earlier task that covers something has only a BulkOrder left to wait for,
        // which may never come, unless some of what was staged for it is left.
        let sql = format!(
            "SELECT viewpoint FROM sweeping_tasks WHERE flow=?1 AND covers<>'' AND (length(viewpoint)<length(?2) OR (length(viewpoint)=length(?2) AND viewpoint<?2)) LIMIT {}",
            *budget + 1
        );
        let mut earlier = strings(conn, &sql, &[flow, &task.viewpoint])?;
        let ended = earlier.len() <= *budget;
        earlier.truncate(*budget);
        *budget -= earlier.len();
        for viewpoint in earlier {
            let owner = crate::heap::retainer(flow, &Viewpoint::parse(&viewpoint)?);
            let sql = match held(conn, &owner, 1)?.is_empty() {
                true => "DELETE FROM sweeping_tasks WHERE flow=?1 AND viewpoint=?2",
                false => "UPDATE sweeping_tasks SET covers='' WHERE flow=?1 AND viewpoint=?2",
            };
            execute(conn, sql, &[flow, &viewpoint])?;
        }
        Ok(ended)
    }
    pub(crate) fn plan_cleanup(&self, mut command: Command) -> Result<Option<Command>> {
        command.validate()?;
        let mut tasks = Vec::new();
        for sweep in command.tasks {
            if self.sweeping_task(&sweep.task)? {
                tasks.push(sweep);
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
        for sweep in &command.tasks {
            if budget == 0 {
                break;
            }
            let Sweep { task, then } = sweep;
            let Some(covers) = self.covers(task)? else {
                continue;
            };
            let next = match self.release_staged(task, &command.freed_at, &mut budget)? {
                false => Some(&command.freed_at),
                // An earlier step may have ended what it waited for.
                true if covers.is_empty() => None,
                true => match then {
                    Then::End => None,
                    Then::Wait(until) => Some(until),
                    Then::Raise(strength) => {
                        let at = &command.freed_at;
                        let ended = self.release_leased(task, strength, at, &mut budget)?;
                        (!ended).then_some(at)
                    }
                },
            };
            let place = [task.flow.as_str(), &task.viewpoint];
            match next {
                None => execute(
                    conn,
                    "DELETE FROM sweeping_tasks WHERE flow=?1 AND viewpoint=?2",
                    &place,
                )?,
                Some(due) => execute(
                    conn,
                    "UPDATE sweeping_tasks SET prioritized=?3 WHERE flow=?1 AND viewpoint=?2",
                    &[place[0], place[1], due],
                )?,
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
            let edges = held(conn, &parent.id, budget)?;
            budget -= edges.len();
            release(conn, &edges, &command.freed_at)?;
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
    fn edges(&self) -> Result<std::collections::BTreeSet<(String, String)>> {
        let sql = "SELECT node,retainer FROM userspace_edges";
        let mut query = self.native.conn.prepare(sql)?;
        let mut edges = std::collections::BTreeSet::new();
        query.run_with_row_callback(|row| {
            edges.insert((row.get(0)?, row.get(1)?));
            Ok(())
        })?;
        Ok(edges)
    }
    /// That a cleanup did only what it may, and what it did to nodes is right.
    #[cfg(test)]
    pub(crate) fn verify_cleanup(&self, before: Option<&State>, command: &Command) -> Result<()> {
        command.validate()?;
        let before = before.ok_or_else(|| anyhow::anyhow!("cleanup requires prior state"))?;
        ensure!(
            self.flows()? == before.flows()?,
            "cleanup advanced Flow state"
        );
        let mut passed = vec![];
        for flow in before.flows()?.keys() {
            let (old, new) = (before.strength(flow)?, self.strength(flow)?.unwrap());
            let raised = command.tasks.iter().any(|sweep| {
                sweep.task.flow == *flow
                    && matches!(&sweep.then, Then::Raise(strength) if *strength == new)
            });
            ensure!(
                old.as_ref() == Some(&new) || raised && old.unwrap() < new,
                "cleanup changed a Flow's strength to {new:?}"
            );
            passed.push(crate::heap::weaker_windows(flow, &new));
        }
        let (old, new) = (before.edges()?, self.edges()?);
        ensure!(new.is_subset(&old), "cleanup added an edge");
        let gone: Vec<_> = old.difference(&new).collect();
        ensure!(gone.len() <= command.edge_limit, "too many edges released");
        let mut staged = vec![];
        for Sweep { task, .. } in &command.tasks {
            ensure!(before.sweeping_task(task)?, "missing sweeping task");
            let owner = crate::heap::retainer(&task.flow, &Viewpoint::parse(&task.viewpoint)?);
            ensure!(
                self.sweeping_task(task)? || !new.iter().any(|edge| edge.1 == owner),
                "sweeping task ended before its edges"
            );
            staged.push(owner);
        }
        let mut affected = std::collections::BTreeSet::new();
        for (node, retainer) in gone {
            ensure!(
                staged.contains(retainer)
                    || passed.iter().any(|windows| windows.contains(retainer))
                    || command
                        .detaching
                        .iter()
                        .any(|parent| parent.id == *retainer),
                "cleanup released {retainer}"
            );
            affected.insert(node.clone());
        }
        for node in command.erased.iter().chain(&command.detaching) {
            let old = before.heap_node(&node.id)?;
            ensure!(
                old.as_ref().is_some_and(|old| {
                    old.revision == node.revision && old.freed == node.freed
                }) && !node.freed.is_empty(),
                "cleanup of another allocation"
            );
            let kept = command.detaching.contains(node);
            ensure!(
                self.heap_node(&node.id)? == old.filter(|_| kept),
                "wrong row"
            );
        }
        for id in affected {
            let mut expected = before
                .heap_node(&id)?
                .ok_or_else(|| anyhow::anyhow!("swept edge has no node"))?;
            ensure!(expected.freed.is_empty(), "retained node already freed");
            if !new.iter().any(|edge| edge.0 == id) {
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
        let nodes = nodes.iter().map(|n| heap::Node {
            context: Default::default(),
            id: heap::node_id(0, 0, &[*n]),
            length: 1,
            edges: Default::default(),
        });
        let stage = heap::tests::stage(flow, Viewpoint::first().next());
        heap::tests::held(stage, nodes.collect())
    }
    fn commit(flow: &str, viewpoint: &str) -> event::FlowCommand {
        event::FlowCommand {
            markers: BTreeMap::from([(
                flow.into(),
                event::Marker {
                    covers: None,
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
        let tasks = tasks.into_iter().map(Sweep::ending);
        cleanup::Command {
            tasks: tasks.collect(),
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
        let id = &request.nodes[0].as_ref().unwrap().node.id;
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
        retry.retainers = vec![heap::tests::stage("f", Viewpoint::parse("4")?)];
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
    /// A task that a later one ends still releases what was staged for its Viewpoint, and
    /// then waits for no BulkOrder.
    #[test]
    fn ending_a_waiting_task_leaves_nothing_staged() -> Result<()> {
        let mut writer = timeline::State::default().into_stager();
        let mut replay = timeline::State::default();
        initialize(&mut writer, &mut replay, &["f"])?;
        let request = reserve("f", &[1, 2]);
        apply(&mut replay, writer.prepare_heap(&request)?.0.unwrap())?;
        let covering = |viewpoint, covers: &str| {
            let mut command = commit("f", viewpoint);
            command.markers.get_mut("f").unwrap().covers = Some(covers.into());
            command
        };
        let commits = vec![covering("2", "99"), covering("3", "1")];
        apply(&mut replay, writer.prepare(commits)?)?;
        let raise = Sweep {
            task: task("f", "3"),
            then: Then::Raise(vec![1]),
        };
        let wait = Sweep {
            task: task("f", "2"),
            then: Then::Wait(cleanup::after(std::time::Duration::from_secs(3600))?),
        };
        for sweep in [raise, wait.clone(), wait] {
            let command = cleanup::Command {
                tasks: vec![sweep],
                ..self::sweep(vec![], 1)
            };
            apply(&mut replay, writer.prepare_cleanup(command)?.unwrap())?;
        }
        let db = replay.database.as_ref().unwrap();
        assert_eq!(db.heap_counts()?["sweeping_tasks"], 0);
        assert_eq!(db.heap_counts()?["userspace_edges"], 0);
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
        assert_eq!(old_work.tasks.len(), 1);
        assert_eq!(old_work.tasks[0].task, task("f", "2"));
        assert!(
            old_work.freed.is_empty(),
            "background readers keep a stable pre-cleanup view"
        );
        Ok(())
    }
}
