use super::*;
use crate::heap::{
    Allocation, Child, Command, NodeError, Outcome, Position, Refusal, Request, Reserved, Retainer,
    Stated, invalid_root, of_itself,
};

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct HeapNode {
    pub context: BTreeMap<String, String>,
    pub revision: String,
    pub freed: String,
    pub length: u64,
    pub reserved: String,
    pub etag: String,
    pub promoted: String,
    pub marked: String,
    pub promoted_valid: bool,
}

/// How long a repeated reservation may go unrecorded.
const QUIET: time::Duration = time::Duration::HOUR;

/// What is reserved for a Flow's next Viewpoint.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct StagingArea {
    pub viewpoint: String,
    pub opened: String,
    /// When its latest reservation was published.
    pub heartbeat: String,
}

fn date(text: &str) -> Result<time::OffsetDateTime> {
    let format = &time::format_description::well_known::Rfc3339;
    Ok(time::OffsetDateTime::parse(text, format)?)
}

impl State {
    pub fn heap_node(&self, id: &str) -> Result<Option<HeapNode>> {
        let mut query=self.native.conn.prepare("SELECT content_length,reserved,etag,promoted,julianday(promoted) IS NOT NULL,revision,freed,marked,context FROM userspace_nodes WHERE id=?1")?;
        query.bind_at(
            NonZeroUsize::new(1).unwrap(),
            Value::build_text(id.to_owned()),
        )?;
        match ready_step(&*self.native.io, || query.step())? {
            StepResult::Row => {
                let row = query.row().unwrap();
                Ok(Some(HeapNode {
                    context: serde_json::from_str(&row.get::<String>(8)?)?,
                    length: u64::try_from(row.get::<i64>(0)?)?,
                    revision: row.get(5)?,
                    freed: row.get(6)?,
                    marked: row.get(7)?,
                    reserved: row.get(1)?,
                    etag: row.get(2)?,
                    promoted: row.get(3)?,
                    promoted_valid: row.get::<i64>(4)? != 0,
                }))
            }
            StepResult::Done => Ok(None),
            other => anyhow::bail!("unexpected heap lookup: {other:?}"),
        }
    }
    pub fn heap_edge(&self, node: &str, retainer: &str) -> Result<bool> {
        let mut query = self
            .native
            .conn
            .prepare("SELECT 1 FROM userspace_edges WHERE node=?1 AND retainer=?2")?;
        query.bind_at(
            NonZeroUsize::new(1).unwrap(),
            Value::build_text(node.to_owned()),
        )?;
        query.bind_at(
            NonZeroUsize::new(2).unwrap(),
            Value::build_text(retainer.to_owned()),
        )?;
        Ok(matches!(
            ready_step(&*self.native.io, || query.step())?,
            StepResult::Row
        ))
    }
    pub fn heap_counts(&self) -> Result<BTreeMap<String, u64>> {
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
    pub fn heap_children(&self, id: &str) -> Result<std::collections::BTreeSet<String>> {
        let mut query = self
            .native
            .conn
            .prepare("SELECT node FROM userspace_edges WHERE retainer=?1 ORDER BY node")?;
        query.bind_at(
            NonZeroUsize::new(1).unwrap(),
            Value::build_text(id.to_owned()),
        )?;
        let mut children = std::collections::BTreeSet::new();
        query.run_with_row_callback(|row| {
            children.insert(row.get(0)?);
            Ok(())
        })?;
        Ok(children)
    }
    pub(crate) fn inspect_heap(&self, request: &mut Request) -> Result<()> {
        for rooted in request.nodes.iter().filter_map(|n| n.as_ref().ok()) {
            let parent = &rooted.node;
            if rooted.known {
                let itself = [parent.id.clone()].into();
                self.inspect_children(&itself, &mut request.proofs)?;
                continue;
            }
            if self.heap_node(&parent.id)?.is_some() {
                continue;
            }
            self.inspect_children(&parent.edges, &mut request.proofs)?;
        }
        Ok(())
    }
    pub(crate) fn inspect_children(
        &self,
        edges: &std::collections::BTreeSet<String>,
        proofs: &mut crate::heap::Proofs,
    ) -> Result<()> {
        for id in edges {
            if proofs.contains_key(id) {
                continue;
            }
            let proof = match self.heap_node(id)? {
                Some(row) if row.freed.is_empty() => Ok(Child {
                    revision: row.revision,
                    length: row.length,
                    etag: row.etag,
                }),
                Some(_) => Err(NodeError {
                    code: "child_freed",
                    message: "child is awaiting reclamation",
                }),
                None => Err(NodeError {
                    code: "child_unknown",
                    message: "child has no reserved allocation",
                }),
            };
            proofs.insert(id.clone(), proof);
        }
        Ok(())
    }
    /// Whether a node has another allocation than the one that a client was given. One that
    /// has none is for others to refuse.
    fn check_stated(&self, stated: &Stated) -> Result<Option<NodeError>> {
        for (id, revision) in stated {
            if (self.heap_node(id)?).is_some_and(|row| row.revision != *revision) {
                return Ok(Some(NodeError {
                    code: "child_replaced",
                    message: "child has another allocation than its edge's",
                }));
            }
        }
        Ok(None)
    }
    pub(crate) fn check_children(
        &self,
        edges: &std::collections::BTreeSet<String>,
        stated: &Stated,
        proofs: &crate::heap::Proofs,
    ) -> Result<Option<NodeError>> {
        if let Some(error) = self.check_stated(stated)? {
            return Ok(Some(error));
        }
        for id in edges {
            let proof = match proofs.get(id) {
                Some(Ok(p)) => p,
                Some(Err(e)) => return Ok(Some(e.clone())),
                None => {
                    return Ok(Some(NodeError {
                        code: "child_unverified",
                        message: "child object has not been verified",
                    }));
                }
            };
            if !self.heap_node(id)?.is_some_and(|row| {
                row.freed.is_empty()
                    && row.revision == proof.revision
                    && row.length == proof.length
                    && !proof.etag.is_empty()
                    && (row.etag.is_empty() || row.etag == proof.etag)
            }) {
                return Ok(Some(NodeError {
                    code: "child_changed",
                    message: "child allocation changed during verification; retry",
                }));
            }
        }
        Ok(None)
    }
    /// What is staged for the Flow's next Viewpoint, if anything is.
    pub fn staging_area(&self, flow: &str) -> Result<Option<StagingArea>> {
        let mut query = (self.native.conn)
            .prepare("SELECT viewpoint,opened,heartbeat FROM staging_areas WHERE flow=?1")?;
        let first = NonZeroUsize::new(1).unwrap();
        query.bind_at(first, Value::build_text(flow.to_owned()))?;
        let mut area = None;
        query.run_with_row_callback(|row| {
            area = Some(StagingArea {
                viewpoint: row.get(0)?,
                opened: row.get(1)?,
                heartbeat: row.get(2)?,
            });
            Ok(())
        })?;
        Ok(area)
    }
    fn refuse_retainer(&self, retainer: &Retainer) -> Result<Option<Refusal>> {
        Ok(match retainer {
            Retainer::Stage { flow, viewpoint } => {
                let latest = self.latest(flow)?;
                let next = latest.map_or_else(Viewpoint::first, |v| v.next());
                let mismatch = *viewpoint != next;
                mismatch.then_some(Refusal::Viewpoint {
                    next: Position { viewpoint: next },
                })
            }
            Retainer::Lease { flow, strength } => match floor(&self.native.conn, flow)? {
                None => Some(Refusal::Missing {}),
                Some(least) if *strength < least => Some(Refusal::Strength { strength: least }),
                Some(_) => None,
            },
        })
    }

    pub(crate) fn plan_heap(&self, request: &Request) -> Result<(Option<Command>, Outcome)> {
        let reserved = crate::cleanup::now()?;
        let mut outcome = Outcome::default();
        let mut planned = BTreeMap::<String, (HeapNode, std::collections::BTreeSet<String>)>::new();
        let mut nodes = BTreeMap::<String, Allocation>::new();
        let mut children = BTreeMap::new();
        let mut stages = BTreeMap::new();
        for (index, retainer) in request.retainers.iter().enumerate() {
            if let Some(refusal) = self.refuse_retainer(retainer)? {
                outcome.retainers.insert(index, refusal.into());
            }
        }
        // A repeat of a durable reservation changes nothing and publishes no event.
        let mut changed = false;
        for (index, node) in request.nodes.iter().enumerate() {
            let (node, roots, known, stated) = match node {
                Ok(rooted) => (&rooted.node, &rooted.roots, rooted.known, &rooted.stated),
                Err(error) => {
                    outcome.errors.insert(index, error.clone());
                    continue;
                }
            };
            if roots.iter().any(|root| {
                *root >= request.retainers.len() || outcome.retainers.contains_key(root)
            }) {
                outcome.errors.insert(index, invalid_root());
                continue;
            }
            let current = if let Some(current) = planned.get(&node.id) {
                Some(current.clone())
            } else if let Some(row) = self.heap_node(&node.id)? {
                Some((row, self.heap_children(&node.id)?))
            } else {
                None
            };
            let mut verified = BTreeMap::new();
            // One that is only named is as it was reserved.
            let mut node = node.clone();
            let error = if known {
                let itself = [node.id.clone()].into();
                let error = self.check_children(&itself, stated, &request.proofs)?;
                if let (None, Some((row, edges))) = (&error, &current) {
                    (node.context, node.edges) = (row.context.clone(), edges.clone());
                    if let (true, Some(Ok(proof))) =
                        (row.etag.is_empty(), request.proofs.get(&node.id))
                    {
                        verified.insert(node.id.clone(), proof.clone());
                    }
                }
                error.map(of_itself)
            } else if let Some(error) = self.check_stated(stated)? {
                Some(error)
            } else if let Some((row, edges)) = &current {
                if !row.freed.is_empty() {
                    Some(NodeError {
                        code: "node_freed",
                        message: "node is awaiting cleanup; retry after reclamation",
                    })
                } else if *edges != node.edges {
                    Some(NodeError {
                        code: "edges_collision",
                        message: "node already has different children",
                    })
                } else if row.context != node.context {
                    Some(NodeError {
                        code: "context_collision",
                        message: "node already has different context",
                    })
                } else {
                    None
                }
            } else {
                let mut error = None;
                for id in &node.edges {
                    let proof = match request.proofs.get(id) {
                        Some(Ok(proof)) => proof,
                        Some(Err(e)) => {
                            error = Some(e.clone());
                            break;
                        }
                        None => {
                            error = Some(NodeError {
                                code: "child_unverified",
                                message: "child object has not been verified",
                            });
                            break;
                        }
                    };
                    match self.heap_node(id)? {
                        Some(row)
                            if row.freed.is_empty()
                                && row.revision == proof.revision
                                && row.length == proof.length
                                && !proof.etag.is_empty()
                                && (row.etag.is_empty() || row.etag == proof.etag) =>
                        {
                            verified.insert(id.clone(), proof.clone());
                        }
                        _ => {
                            error = Some(NodeError {
                                code: "child_changed",
                                message: "child allocation changed during verification; retry",
                            });
                            break;
                        }
                    }
                }
                error
            };
            if let Some(error) = error {
                outcome.errors.insert(index, error);
                continue;
            }
            changed |= current.is_none() || !verified.is_empty();
            let mut retainers = std::collections::BTreeSet::new();
            for retainer in roots.iter().map(|root| &request.retainers[*root]) {
                let key = retainer.key();
                changed |= !self.heap_edge(&node.id, &key)?;
                retainers.insert(key);
                if let Retainer::Stage { flow, viewpoint } = retainer {
                    stages.insert(flow.clone(), viewpoint.clone());
                }
            }
            let current = current.map(|(row, _)| row).unwrap_or_else(|| HeapNode {
                context: node.context.clone(),
                revision: uuid::Uuid::new_v4().to_string(),
                freed: String::new(),
                length: node.length,
                reserved: reserved.clone(),
                etag: String::new(),
                promoted: String::new(),
                marked: String::new(),
                promoted_valid: false,
            });
            outcome.results.insert(
                index,
                Reserved {
                    context: node.context.clone(),
                    id: node.id.clone(),
                    revision: current.revision.clone(),
                    length: node.length,
                    write: current.etag.is_empty(),
                    preview: !current.promoted_valid,
                },
            );
            let allocation = nodes.entry(node.id.clone()).or_insert_with(|| Allocation {
                context: current.context.clone(),
                id: node.id.clone(),
                length: node.length,
                retainers: Default::default(),
                revision: current.revision.clone(),
                edges: node.edges.clone(),
            });
            allocation.retainers.extend(retainers);
            planned.insert(node.id.clone(), (current, node.edges.clone()));
            children.extend(verified);
        }
        // Except that one now and then shows that a client is still at work.
        for flow in stages.keys() {
            changed |= match self.staging_area(flow)? {
                Some(area) => date(&reserved)? - date(&area.heartbeat)? > QUIET,
                None => true,
            };
        }
        for result in outcome.results.values_mut() {
            if children.contains_key(&result.id) {
                result.write = false;
            }
        }
        let command = changed.then(|| Command {
            stages,
            reserved,
            nodes: nodes.into_values().collect(),
            children,
        });
        Ok((command, outcome))
    }
    pub(super) fn transact_heap(&self, milestone: &str, command: &Command) -> Result<()> {
        command.validate()?;
        let conn = &self.native.conn;
        conn.set_portable_logical_changes_enabled(true);
        conn.execute("BEGIN CONCURRENT")?;
        for (flow, viewpoint) in &command.stages {
            cleanup::execute(
                conn,
                "INSERT INTO flows(id,viewpoint) VALUES(?1,'0') ON CONFLICT(id) DO NOTHING",
                &[flow],
            )?;
            cleanup::execute(
                conn,
                "INSERT INTO staging_areas(flow,viewpoint,opened,heartbeat) VALUES(?1,?2,?3,?3) ON CONFLICT(flow) DO UPDATE SET heartbeat=excluded.heartbeat",
                &[flow, &viewpoint.decimal(), &command.reserved],
            )?;
        }
        for (id, child) in &command.children {
            let row = self
                .heap_node(id)?
                .ok_or_else(|| anyhow::anyhow!("missing verified child"))?;
            ensure!(
                row.revision == child.revision
                    && row.length == child.length
                    && row.freed.is_empty()
                    && !child.etag.is_empty()
                    && (row.etag.is_empty() || row.etag == child.etag),
                "verified child changed before transaction"
            );
            let mut cache = conn.prepare(
                "UPDATE userspace_nodes SET etag=?2 WHERE id=?1 AND revision=?3 AND freed=''",
            )?;
            for (i, value) in [id, &child.etag, &child.revision].into_iter().enumerate() {
                cache.bind_at(
                    NonZeroUsize::new(i + 1).unwrap(),
                    Value::build_text(value.to_owned()),
                )?;
            }
            cache.run_ignore_rows()?;
        }
        for node in &command.nodes {
            if let Some(row) = self.heap_node(&node.id)? {
                ensure!(
                    row.revision == node.revision
                        && row.freed.is_empty()
                        && row.length == node.length
                        && row.context == node.context
                        && self.heap_children(&node.id)? == node.edges,
                    "reserved descriptor changed before transaction"
                );
            }
            let mut insert=conn.prepare("INSERT INTO userspace_nodes(id,content_length,reserved,etag,promoted,revision,context) VALUES(?1,?2,?3,'','',?4,?5) ON CONFLICT(id) DO NOTHING")?;
            for (i, value) in [
                Value::build_text(node.id.clone()),
                Value::from_i64(node.length as i64),
                Value::build_text(command.reserved.clone()),
                Value::build_text(node.revision.clone()),
                Value::build_text(serde_json::to_string(&node.context)?),
            ]
            .into_iter()
            .enumerate()
            {
                insert.bind_at(NonZeroUsize::new(i + 1).unwrap(), value)?;
            }
            insert.run_ignore_rows()?;
            let held = node.retainers.iter().map(|retainer| (&node.id, retainer));
            let children = node.edges.iter().map(|child| (child, &node.id));
            for (node, retainer) in held.chain(children) {
                cleanup::execute(
                    conn,
                    "INSERT INTO userspace_edges(node,retainer) VALUES(?1,?2) ON CONFLICT(node,retainer) DO NOTHING",
                    &[node, retainer],
                )?;
            }
        }
        let mut cursor = conn.prepare("UPDATE basin SET milestone=?1 WHERE id=1")?;
        cursor.bind_at(
            NonZeroUsize::new(1).unwrap(),
            Value::build_text(milestone.to_owned()),
        )?;
        cursor.run_ignore_rows()?;
        drop(cursor);
        conn.execute("COMMIT")?;
        Ok(())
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
            let mut expected = previous.unwrap_or_else(|| HeapNode {
                context: node.context.clone(),
                revision: node.revision.clone(),
                freed: String::new(),
                length: node.length,
                reserved: command.reserved.clone(),
                etag: String::new(),
                promoted: String::new(),
                marked: String::new(),
                promoted_valid: false,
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
    #[test]
    fn reservation_context_is_immutable_before_upload_and_after_recovery() -> Result<()> {
        let seeded = crate::heap::tests::seeded(&["first", "other"])?;
        let (native, store) = seeded.database.unwrap().branch(None)?;
        let state = State { native, view: None };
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
        state.transact_heap("2", &command)?;
        state.native.checkpoint()?;
        store.seal();
        let mut mismatch = request("other", b"immutable-context-token", 4);
        mismatch.nodes = vec![rooted(&changed)];
        let reopened = State::latest_in(&store)?;
        for candidate in [&state, &reopened] {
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
        let state = state.database.unwrap().writable()?;
        let ago = |minutes| {
            let at = time::OffsetDateTime::now_utc() - time::Duration::minutes(minutes);
            at.format(&time::format_description::well_known::Rfc3339)
        };
        let idle = |minutes| -> Result<()> {
            let sql = "UPDATE staging_areas SET opened=?1,heartbeat=?1";
            cleanup::execute(&state.native.conn, sql, &[&ago(minutes)?])
        };
        let staged = request("f", b"node", 4);
        state.transact_heap("2", &state.plan_heap(&staged)?.0.unwrap())?;
        idle(59)?;
        assert!(state.plan_heap(&staged)?.0.is_none());
        idle(61)?;
        let mut refused = request("f", b"node", 4);
        let node = &mut refused.nodes[0].as_mut().unwrap().node;
        node.context.insert("owner".into(), "bob".into());
        assert!(state.plan_heap(&refused)?.0.is_none());
        let before = state.staging_area("f")?.unwrap();
        let repeat = state.plan_heap(&staged)?.0.unwrap();
        state.transact_heap("3", &repeat)?;
        let after = state.staging_area("f")?.unwrap();
        assert_eq!(
            (after.opened, after.heartbeat),
            (before.opened, repeat.reserved)
        );
        assert!(state.plan_heap(&staged)?.0.is_none());
        // One that adds a node is recorded with it, however recent the last.
        idle(1)?;
        let more = state.plan_heap(&request("f", b"another", 4))?.0.unwrap();
        state.transact_heap("4", &more)?;
        assert_eq!(state.staging_area("f")?.unwrap().heartbeat, more.reserved);
        Ok(())
    }
    #[test]
    fn collision_flags_retainer_uniqueness_and_edge_ordering() -> Result<()> {
        let state = crate::heap::tests::seeded(&["f-snow", "f-rain", "g"])?;
        let state = state.database.unwrap().writable()?;
        let request = request("f-snow", b"node-access-token", 4);
        let (command, outcome) = state.plan_heap(&request)?;
        assert!(outcome.results[&0].write && outcome.results[&0].preview);
        state.transact_heap("2", &command.unwrap())?;
        let id = &request.nodes[0].as_ref().unwrap().node.id;
        let original = state.heap_node(id)?.unwrap();
        // A repeat changes nothing, so it plans no transaction; another Flow adds its staging edge.
        assert!(state.plan_heap(&request)?.0.is_none());
        let elsewhere = super::tests::request("f-rain", b"node-access-token", 4);
        let (command, outcome) = state.plan_heap(&elsewhere)?;
        assert!(outcome.errors.is_empty());
        state.transact_heap("3", &command.unwrap())?;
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
