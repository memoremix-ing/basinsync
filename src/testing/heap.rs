use super::*;
use crate::{
    heap::{Command, Outcome, Request},
    reservation::{self, HeapNode, StagingArea},
};

impl Rows {
    pub(crate) fn heap_node(&self, id: &str) -> Result<Option<HeapNode>> {
        reservation::node(self, id)
    }
    pub(crate) fn heap_edge(&self, node: &str, retainer: &str) -> Result<bool> {
        reservation::retains(self, node, retainer)
    }
    pub(crate) fn heap_children(&self, id: &str) -> Result<BTreeSet<String>> {
        reservation::children(self, id)
    }
    /// What is staged for the Flow's next Viewpoint, if anything is.
    pub(crate) fn staging_area(&self, flow: &str) -> Result<Option<StagingArea>> {
        reservation::staging_area(self, flow)
    }
    pub(crate) fn plan_heap(&self, request: &Request) -> Result<(Option<Command>, Outcome)> {
        reservation::plan(self, request, &crate::cleanup::now()?)
    }
    pub(crate) fn verify_heap(&self, before: &Rows, command: &Command) -> Result<()> {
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
    /// Those of Flows that each have a marker.
    fn seeded(flows: &[&str]) -> Result<Table> {
        Table::of(&crate::heap::tests::seeded(flows)?.rows())
    }
    fn plan(table: &Table, request: &Request) -> Result<(Option<Command>, Outcome)> {
        table.rows().plan_heap(request)
    }
    fn reserve(table: &Table, command: &Command) -> Result<()> {
        table.decide(|draft| reservation::reserve(draft, command))
    }
    #[test]
    fn reservation_context_is_immutable_before_upload_and_after_recovery() -> Result<()> {
        let state = seeded(&["first", "other"])?;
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
        let (command, result) = plan(&state, &first)?;
        assert_eq!(result.results.keys().copied().collect::<Vec<_>>(), [0, 2]);
        assert_eq!(result.errors[&1].code, "context_collision");
        let command = command.unwrap();
        reserve(&state, &command)?;
        let mut mismatch = request("other", b"immutable-context-token", 4);
        mismatch.nodes = vec![rooted(&changed)];
        // As whoever loads a backup has them.
        let reopened = Table::of(&state.rows())?;
        for candidate in [state, reopened] {
            let (mutation, result) = plan(&candidate, &mismatch)?;
            assert!(mutation.is_none() && result.results.is_empty());
            assert_eq!(result.errors[&0].code, "context_collision");
            assert!(
                !candidate
                    .rows()
                    .heap_edge(&matching.id, &mismatch.retainers[0].key())?
            );
            assert_eq!(
                candidate.rows().heap_node(&matching.id)?.unwrap().context,
                matching.context
            );
            mismatch.nodes = vec![rooted(&matching)];
            assert!(plan(&candidate, &mismatch)?.1.errors.is_empty());
            mismatch.nodes[0].as_mut().unwrap().node.context.clear();
            assert_eq!(
                plan(&candidate, &mismatch)?.1.errors[&0].code,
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
        let state = seeded(&["f"])?;
        let ago = |minutes| {
            let at = time::OffsetDateTime::now_utc() - time::Duration::minutes(minutes);
            at.format(&time::format_description::well_known::Rfc3339)
        };
        let idle = |minutes| -> Result<()> {
            let at = ago(minutes)?;
            state.each("staging_areas", |area| {
                area.set("opened", &at)?;
                area.set("heartbeat", &at)
            })
        };
        let staged = request("f", b"node", 4);
        reserve(&state, &plan(&state, &staged)?.0.unwrap())?;
        idle(59)?;
        assert!(plan(&state, &staged)?.0.is_none());
        idle(61)?;
        let mut refused = request("f", b"node", 4);
        let node = &mut refused.nodes[0].as_mut().unwrap().node;
        node.context.insert("owner".into(), "bob".into());
        assert!(plan(&state, &refused)?.0.is_none());
        let before = state.rows().staging_area("f")?.unwrap();
        let repeat = plan(&state, &staged)?.0.unwrap();
        reserve(&state, &repeat)?;
        let after = state.rows().staging_area("f")?.unwrap();
        assert_eq!(
            (after.opened, after.heartbeat),
            (before.opened, repeat.reserved)
        );
        assert!(plan(&state, &staged)?.0.is_none());
        // One that adds a node is recorded with it, however recent the last.
        idle(1)?;
        let more = plan(&state, &request("f", b"another", 4))?.0.unwrap();
        reserve(&state, &more)?;
        assert_eq!(
            state.rows().staging_area("f")?.unwrap().heartbeat,
            more.reserved
        );
        Ok(())
    }
    #[test]
    fn collision_flags_retainer_uniqueness_and_edge_ordering() -> Result<()> {
        let state = seeded(&["f-snow", "f-rain", "g"])?;
        let request = request("f-snow", b"node-access-token", 4);
        let (command, outcome) = plan(&state, &request)?;
        assert!(outcome.results[&0].write && outcome.results[&0].preview);
        reserve(&state, &command.unwrap())?;
        let id = &request.nodes[0].as_ref().unwrap().node.id;
        let original = state.rows().heap_node(id)?.unwrap();
        // A repeat changes nothing, so it plans no transaction; another Flow adds its staging edge.
        assert!(plan(&state, &request)?.0.is_none());
        let elsewhere = super::tests::request("f-rain", b"node-access-token", 4);
        let (command, outcome) = plan(&state, &elsewhere)?;
        assert!(outcome.errors.is_empty());
        reserve(&state, &command.unwrap())?;
        assert_eq!(state.rows().heap_node(id)?.unwrap(), original);
        assert!(plan(&state, &elsewhere)?.0.is_none());
        // A blob of another length is another node, whoever has the token.
        let longer = super::tests::request("g", b"node-access-token", 5);
        assert_ne!(longer.nodes[0].as_ref().unwrap().node.id, *id);
        let (_, outcome) = plan(&state, &longer)?;
        assert!(outcome.errors.is_empty() && outcome.results[&0].write);
        let promoted = |at: &str| {
            state.each("userspace_nodes", |node| {
                node.set("etag", "\"etag\"")?;
                node.set("promoted", at)
            })
        };
        promoted("not-a-date")?;
        let (_, outcome) = plan(&state, &request)?;
        assert!(!outcome.results[&0].write && outcome.results[&0].preview);
        promoted("2026-11-11T00:00:00Z")?;
        let (_, outcome) = plan(&state, &request)?;
        assert!(!outcome.results[&0].write && !outcome.results[&0].preview);
        let parent = crate::heap::node_id(1, 0, b"parent", 1);
        let retain = |by: &str| state.decide(|draft| reservation::retain(draft, id, by));
        retain(&parent)?;
        let (command, outcome) = plan(&state, &request)?;
        assert!(command.is_none());
        assert!(outcome.errors.is_empty());
        assert!(retain(id).is_err());
        Ok(())
    }
}
