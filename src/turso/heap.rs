//! Reservations as they are in one version of `default.turso`.
use super::*;
use crate::{
    heap::{Command, NodeError, Outcome, Proofs, Request, Stated},
    reservation::{self, HeapNode, StagingArea},
};
use std::collections::BTreeSet;

impl State {
    pub fn heap_node(&self, id: &str) -> Result<Option<HeapNode>> {
        reservation::node(&self.rows(), id)
    }
    pub fn heap_edge(&self, node: &str, retainer: &str) -> Result<bool> {
        reservation::retains(&self.rows(), node, retainer)
    }
    #[cfg(test)]
    pub(crate) fn heap_counts(&self) -> Result<BTreeMap<String, u64>> {
        let mut counts = BTreeMap::new();
        for table in [
            "userspace_nodes",
            "userspace_edges",
            "sweeping_tasks",
            "marking_tasks",
        ] {
            self.native
                .conn
                .prepare(format!("SELECT count(*) FROM {table}"))?
                .run_with_row_callback(|row| {
                    counts.insert(table.into(), row.get::<i64>(0)? as u64);
                    Ok(())
                })?;
        }
        Ok(counts)
    }
    pub fn heap_children(&self, id: &str) -> Result<BTreeSet<String>> {
        reservation::children(&self.rows(), id)
    }
    pub(crate) fn inspect_heap(&self, request: &mut Request) -> Result<()> {
        reservation::inspect(&self.rows(), request)
    }
    pub(crate) fn inspect_children(
        &self,
        edges: &BTreeSet<String>,
        proofs: &mut Proofs,
    ) -> Result<()> {
        reservation::inspect_children(&self.rows(), edges, proofs)
    }
    pub(crate) fn check_children(
        &self,
        edges: &BTreeSet<String>,
        stated: &Stated,
        proofs: &Proofs,
    ) -> Result<Option<NodeError>> {
        reservation::check_children(&self.rows(), edges, stated, proofs)
    }
    /// What is staged for the Flow's next Viewpoint, if anything is.
    pub fn staging_area(&self, flow: &str) -> Result<Option<StagingArea>> {
        reservation::staging_area(&self.rows(), flow)
    }
    pub(crate) fn plan_heap(&self, request: &Request) -> Result<(Option<Command>, Outcome)> {
        reservation::plan(&self.rows(), request, &crate::cleanup::now()?)
    }
    #[cfg(test)]
    pub(crate) fn verify_heap(&self, before: &State, command: &Command) -> Result<()> {
        command.validate()?;
        for (flow, viewpoint) in &command.stages {
            let next = (before.latest(flow)?).map_or_else(Viewpoint::first, |v| v.next());
            ensure!(*viewpoint == next, "heap reservation Viewpoint mismatch");
            ensure!(
                self.latest(flow)? == before.latest(flow)?,
                "heap reservation advanced Flow cursor"
            );
            let area = self.staging_area(flow)?;
            ensure!(
                area.is_some_and(
                    |a| a.viewpoint == viewpoint.decimal() && a.heartbeat == command.reserved
                ),
                "heap reservation left no activity"
            );
        }
        for node in &command.nodes {
            let previous = before.heap_node(&node.id)?;
            let mut expected = previous.unwrap_or_else(|| {
                HeapNode::new(
                    &node.context,
                    node.length,
                    &node.revision,
                    &command.reserved,
                )
            });
            if let Some(child) = command.children.get(&node.id) {
                expected.etag = child.etag.clone();
            }
            ensure!(
                self.heap_children(&node.id)? == node.edges,
                "recovered child set mismatch"
            );
            ensure!(
                expected.length == node.length
                    && expected.context == node.context
                    && expected.revision == node.revision
                    && expected.freed.is_empty(),
                "invalid heap collision"
            );
            ensure!(
                self.heap_node(&node.id)?.as_ref() == Some(&expected),
                "recovered heap node mismatch"
            );
            for retainer in &node.retainers {
                ensure!(
                    self.heap_edge(&node.id, retainer)?,
                    "missing recovered retainer edge"
                );
            }
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    fn reserve(state: &State, command: &Command) -> Result<()> {
        let conn = &state.native.conn;
        conn.execute("BEGIN CONCURRENT")?;
        rows::decide(ID, conn, |draft| reservation::reserve(draft, command))?;
        Ok(conn.execute("COMMIT")?)
    }
    #[test]
    fn reservation_context_is_immutable_before_upload_and_after_recovery() -> Result<()> {
        let seeded = crate::heap::tests::seeded(&["first", "other"])?;
        let state = seeded.database.unwrap();
        let mut first = request("first", b"immutable-context-token", 4);
        first.nodes[0].as_mut().unwrap().node.context =
            crate::heap::canonical_context(&BTreeMap::from([
                ("Kind".into(), "0x-literal".into()),
                ("owner".into(), "alice".into()),
            ]))?;
        let matching = first.nodes[0].as_ref().unwrap().node.clone();
        let mut changed = matching.clone();
        changed.context.insert("owner".into(), "bob".into());
        let rooted = |node: &crate::heap::Node| {
            Ok(crate::heap::Rooted {
                roots: [0].into(),
                node: node.clone(),
                known: false,
                stated: Default::default(),
            })
        };
        first.nodes.extend([rooted(&changed), rooted(&matching)]);
        let (command, result) = state.plan_heap(&first)?;
        assert_eq!(result.results.keys().copied().collect::<Vec<_>>(), [0, 2]);
        assert_eq!(result.errors[&1].code, "context_collision");
        let command = command.unwrap();
        reserve(&state, &command)?;
        state.checkpoint()?;
        let mut mismatch = request("other", b"immutable-context-token", 4);
        mismatch.nodes = vec![rooted(&changed)];
        let reopened = State::at(state.snapshot()?)?;
        for candidate in [&*state, &reopened] {
            let (mutation, result) = candidate.plan_heap(&mismatch)?;
            assert!(mutation.is_none() && result.results.is_empty());
            assert_eq!(result.errors[&0].code, "context_collision");
            assert!(!candidate.heap_edge(&matching.id, &mismatch.retainers[0].key())?);
            assert_eq!(
                candidate.heap_node(&matching.id)?.unwrap().context,
                matching.context
            );
            mismatch.nodes = vec![rooted(&matching)];
            assert!(candidate.plan_heap(&mismatch)?.1.errors.is_empty());
            mismatch.nodes[0].as_mut().unwrap().node.context.clear();
            assert_eq!(
                candidate.plan_heap(&mismatch)?.1.errors[&0].code,
                "context_collision"
            );
            mismatch.nodes[0]
                .as_mut()
                .unwrap()
                .node
                .context
                .insert("owner".into(), "bob".into());
        }
        Ok(())
    }
    fn request(flow: &str, token: &[u8], length: u64) -> Request {
        use base64::Engine;
        Request::parse(serde_json::json!({"retainers":[[0,"stage",{"flow":flow,"viewpoint":"0x2"}]],"nodes":[{"roots":[0],"auth":[0,0,format!("0*{}",base64::engine::general_purpose::URL_SAFE_NO_PAD.encode(token))],"length":length,"edges":[]}]}).to_string().as_bytes(),&crate::heap::Limits::default()).unwrap()
    }
    /// Any reservation shows that a client is at work, but one that changes nothing is
    /// recorded only when none has been for an hour.
    #[test]
    fn repeats_are_recorded_hourly() -> Result<()> {
        let state = crate::heap::tests::seeded(&["f"])?;
        let state = state.database.unwrap();
        let ago = |minutes| {
            let at = time::OffsetDateTime::now_utc() - time::Duration::minutes(minutes);
            at.format(&time::format_description::well_known::Rfc3339)
        };
        let idle = |minutes| -> Result<()> {
            let sql = "UPDATE staging_areas SET opened=?1,heartbeat=?1";
            cleanup::execute(&state.native.conn, sql, &[&ago(minutes)?])
        };
        let staged = request("f", b"node", 4);
        reserve(&state, &state.plan_heap(&staged)?.0.unwrap())?;
        idle(59)?;
        assert!(state.plan_heap(&staged)?.0.is_none());
        idle(61)?;
        let mut refused = request("f", b"node", 4);
        let node = &mut refused.nodes[0].as_mut().unwrap().node;
        node.context.insert("owner".into(), "bob".into());
        assert!(state.plan_heap(&refused)?.0.is_none());
        let before = state.staging_area("f")?.unwrap();
        let repeat = state.plan_heap(&staged)?.0.unwrap();
        reserve(&state, &repeat)?;
        let after = state.staging_area("f")?.unwrap();
        assert_eq!(
            (after.opened, after.heartbeat),
            (before.opened, repeat.reserved)
        );
        assert!(state.plan_heap(&staged)?.0.is_none());
        // One that adds a node is recorded with it, however recent the last.
        idle(1)?;
        let more = state.plan_heap(&request("f", b"another", 4))?.0.unwrap();
        reserve(&state, &more)?;
        assert_eq!(state.staging_area("f")?.unwrap().heartbeat, more.reserved);
        Ok(())
    }
    #[test]
    fn collision_flags_retainer_uniqueness_and_edge_ordering() -> Result<()> {
        let state = crate::heap::tests::seeded(&["f-snow", "f-rain", "g"])?;
        let state = state.database.unwrap();
        let request = request("f-snow", b"node-access-token", 4);
        let (command, outcome) = state.plan_heap(&request)?;
        assert!(outcome.results[&0].write && outcome.results[&0].preview);
        reserve(&state, &command.unwrap())?;
        let id = &request.nodes[0].as_ref().unwrap().node.id;
        let original = state.heap_node(id)?.unwrap();
        // A repeat changes nothing, so it plans no transaction; another Flow adds its staging edge.
        assert!(state.plan_heap(&request)?.0.is_none());
        let elsewhere = super::tests::request("f-rain", b"node-access-token", 4);
        let (command, outcome) = state.plan_heap(&elsewhere)?;
        assert!(outcome.errors.is_empty());
        reserve(&state, &command.unwrap())?;
        assert_eq!(state.heap_node(id)?.unwrap(), original);
        assert!(state.plan_heap(&elsewhere)?.0.is_none());
        // A blob of another length is another node, whoever has the token.
        let longer = super::tests::request("g", b"node-access-token", 5);
        assert_ne!(longer.nodes[0].as_ref().unwrap().node.id, *id);
        let (_, outcome) = state.plan_heap(&longer)?;
        assert!(outcome.errors.is_empty() && outcome.results[&0].write);
        state.native.conn.execute(format!(
            "UPDATE userspace_nodes SET etag='\"etag\"', promoted='not-a-date' WHERE id='{id}'"
        ))?;
        let (_, outcome) = state.plan_heap(&request)?;
        assert!(!outcome.results[&0].write && outcome.results[&0].preview);
        state.native.conn.execute(format!(
            "UPDATE userspace_nodes SET promoted='2026-11-11T00:00:00Z' WHERE id='{id}'"
        ))?;
        let (_, outcome) = state.plan_heap(&request)?;
        assert!(!outcome.results[&0].write && !outcome.results[&0].preview);
        let parent = crate::heap::node_id(1, 0, b"parent", 1);
        state.native.conn.execute(format!(
            "INSERT INTO userspace_edges VALUES('{id}','{parent}')"
        ))?;
        let (command, outcome) = state.plan_heap(&request)?;
        assert!(command.is_none());
        assert!(outcome.errors.is_empty());
        assert!(
            state
                .native
                .conn
                .execute(format!("INSERT INTO userspace_edges VALUES('{id}','{id}')"))
                .is_err()
        );
        Ok(())
    }
}
