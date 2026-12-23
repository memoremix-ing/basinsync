use crate::{
    event,
    lexidecimal::{self, Viewpoint},
    reservoir::{Reservoir, Site},
};
use anyhow::{Context, Result, ensure};
use num_bigint::{BigInt, BigUint};
use std::{collections::BTreeMap, future::Future};

pub fn key(reservoir: Reservoir, milestone: &BigUint) -> Result<String> {
    key_in(&reservoir.timeline(), milestone)
}
/// Its key in a Timeline whose keys start with `prefix`.
pub fn key_in(prefix: &str, milestone: &BigUint) -> Result<String> {
    ensure!(
        *milestone != BigUint::from(0u8),
        "Milestone zero has no Timeline object"
    );
    let key = format!(
        "{prefix}{}",
        lexidecimal::encode(&!BigInt::from(milestone.clone()))
    );
    ensure!(key.len() <= 1024, "Milestone exceeds S3 key limit");
    Ok(key)
}

pub fn from_key(reservoir: Reservoir, key: &str) -> Result<BigUint> {
    let encoded = key
        .strip_prefix(&reservoir.timeline())
        .context("invalid Timeline prefix")?;
    let milestone = (!lexidecimal::decode(encoded)?)
        .to_biguint()
        .context("Timeline keys must encode complemented positive Milestones")?;
    ensure!(
        self::key(reservoir, &milestone)? == key,
        "invalid Timeline key"
    );
    Ok(milestone)
}

/// A Reservoir's applied state.
#[derive(Default)]
pub struct State {
    pub reservoir: Reservoir,
    pub recovery: crate::recovery::Config,
    pub recovery_stats: crate::recovery::Stats,
    pub milestone: BigUint,
    pub coordinate: BigUint,
    pub crc32c: u32,
    pub database: Option<crate::turso::State>,
    pub kernel_database: Option<crate::turso::State>,
    pub kernel_writer: Option<crate::turso::wal::Writer>,
    pub stopped: bool,
    pub writer: Option<crate::turso::wal::Writer>,
    pub head: Option<String>,
}

impl State {
    pub fn flow_revision(&self, flow: &str) -> Result<Option<uuid::Uuid>> {
        if let Some(writer) = &self.writer {
            ensure!(
                writer.cursor() == &self.milestone,
                "unpublished database state"
            );
            writer.flow_revision(flow)
        } else {
            self.database
                .as_ref()
                .map_or(Ok(None), |db| db.flow_revision(flow))
        }
    }

    fn connection(&self) -> Result<Option<&std::sync::Arc<turso_core::Connection>>> {
        let Some(writer) = &self.writer else {
            return Ok(self.database.as_ref().map(|db| db.connection()));
        };
        ensure!(
            writer.cursor() == &self.milestone,
            "unpublished database state"
        );
        Ok(Some(writer.connection()))
    }
    /// A Flow that this Jet has recorded.
    pub fn flow(&self, flow: &str) -> Result<Option<crate::deltaflow::Row>> {
        self.connection()?
            .map_or(Ok(None), |conn| crate::deltaflow::Row::load(conn, flow))
    }
    /// A Jet's index of its Flows' BulkOrders.
    pub fn bulk_orders(&self) -> Result<Vec<crate::flow_orders::Planned>> {
        self.connection()?
            .map_or(Ok(vec![]), crate::flow_orders::all)
    }

    pub fn latest(&self, flow: &str) -> Result<Option<Viewpoint>> {
        if let Some(writer) = &self.writer {
            ensure!(
                writer.cursor() == &self.milestone,
                "unpublished database state"
            );
            writer.latest(flow)
        } else {
            self.database
                .as_ref()
                .map_or(Ok(None), |db| db.latest(flow))
        }
    }

    pub fn location(
        &self,
        flow: &str,
        viewpoint: &Viewpoint,
    ) -> Result<Option<crate::turso::Location>> {
        if let Some(writer) = &self.writer {
            ensure!(
                writer.cursor() == &self.milestone,
                "unpublished database state"
            );
            writer.location(flow, viewpoint)
        } else {
            self.database
                .as_ref()
                .map_or(Ok(None), |state| state.location(flow, viewpoint))
        }
    }

    pub fn expected(&self, flow: &str) -> Result<Viewpoint> {
        Ok(self
            .latest(flow)?
            .map_or_else(Viewpoint::zero, |v| v.next()))
    }

    fn validate(&self, markers: &BTreeMap<String, event::Marker>) -> Result<()> {
        ensure!(!markers.is_empty(), "empty marker batch");
        for (flow, marker) in markers {
            event::valid_flow(flow)?;
            ensure!(
                marker.validate()? == self.expected(flow)?,
                "Flow {flow:?} Viewpoint gap"
            );
        }
        Ok(())
    }

    pub fn prepare(
        &self,
        markers: BTreeMap<String, event::Marker>,
    ) -> Result<(crate::turso::State, event::CommitFlow)> {
        self.validate(&markers)?;
        let genesis;
        let base = if let Some(database) = &self.database {
            database
        } else {
            genesis = crate::turso::State::genesis(self.reservoir)?;
            &genesis
        };
        let milestone = (&self.milestone + 1u8).to_string();
        let (candidate, edit) = base.stage(&milestone, &markers, self.database.is_none())?;
        let command = event::CommitFlow {
            markers,
            updates: event::Edits {
                turso: BTreeMap::from([(crate::turso::ID.into(), edit)]),
            },
        };
        Ok((candidate, command))
    }

    pub fn apply(&mut self, milestone: BigUint, command: event::CommitFlow) -> Result<()> {
        let candidate = self.legacy_candidate(&milestone, command)?;
        self.database = Some(candidate);
        self.milestone = milestone;
        Ok(())
    }
    fn legacy_candidate(
        &mut self,
        milestone: &BigUint,
        command: event::CommitFlow,
    ) -> Result<crate::turso::State> {
        self.freeze_writer()?;
        ensure!(
            *milestone == &self.milestone + 1u8,
            "Timeline Milestone gap"
        );
        self.validate(&command.markers)?;
        ensure!(
            command.updates.turso.len() == 1,
            "expected one Turso database"
        );
        let edit = command
            .updates
            .turso
            .get(crate::turso::ID)
            .context("missing default.turso edit")?;
        edit.validate_version()?;
        let base = match (&self.database, &edit.logical.base) {
            (None, Some(base)) => {
                let genesis = crate::turso::State::from_image(base.0.clone())?;
                ensure!(
                    genesis.milestone()? == "0" && genesis.flows()?.is_empty(),
                    "invalid initial database state"
                );
                &base.0
            }
            (Some(database), None) => &database.image,
            _ => anyhow::bail!("unexpected genesis image"),
        };
        edit.logical.validated_bytes()?;
        let image = edit.physical.ingest(base)?;
        let candidate = crate::turso::State::from_image(image)?;
        let mut flows = self
            .database
            .as_ref()
            .map(|db| db.flows())
            .transpose()?
            .unwrap_or_default();
        for (flow, marker) in &command.markers {
            flows.insert(flow.clone(), marker.validate()?);
        }
        ensure!(
            candidate.flows()? == flows && candidate.milestone()? == milestone.to_string(),
            "frame state disagrees with command"
        );
        Ok(candidate)
    }
}

pub struct Prepared {
    crc32c_base: u32,
    crc32c: u32,
    bytes: Vec<u8>,
    milestone: BigUint,
    parent: Option<String>,
    digest: String,
    view: Option<std::sync::Arc<crate::turso::cow::View>>,
    kernel_view: Option<std::sync::Arc<crate::turso::cow::View>>,
    activity: BigUint,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Prefix {
    milestone: BigUint,
    coordinate: BigUint,
    crc32c: u32,
    digest: Option<String>,
}
impl Prefix {
    pub fn milestone(&self) -> &BigUint {
        &self.milestone
    }
    pub fn coordinate(&self) -> &BigUint {
        &self.coordinate
    }
    pub fn crc32c(&self) -> u32 {
        self.crc32c
    }
    pub fn digest(&self) -> Option<&str> {
        self.digest.as_deref()
    }
}

#[derive(Clone)]
pub struct Snapshot {
    pub(crate) prefix: Prefix,
    pub(crate) view: std::sync::Arc<crate::turso::cow::View>,
    pub(crate) kernel_view: Option<std::sync::Arc<crate::turso::cow::View>>,
    pub(crate) activity: BigUint,
}

impl Snapshot {
    pub fn flow_revision(&self, flow: &str) -> Result<Option<uuid::Uuid>> {
        crate::turso::flow_revision(&self.view.connect()?, flow)
    }
}
pub struct Stager {
    state: State,
}
impl Stager {
    pub fn prefix(&self) -> Prefix {
        self.state.prefix()
    }
    pub fn expected(&self, flow: &str) -> Result<Viewpoint> {
        self.state.expected(flow)
    }
    pub fn prepare(&mut self, commands: Vec<event::FlowCommand>) -> Result<Prepared> {
        let prepared = self.state.prepare_wal(commands)?;
        self.state.coordinate += event::coordinate_length(&prepared.bytes)?;
        self.state.milestone = prepared.milestone.clone();
        self.state.crc32c = prepared.crc32c;
        self.state.head = Some(prepared.digest.clone());
        Ok(prepared)
    }
    pub fn poisoned(&self) -> bool {
        self.state.stopped
    }
    fn transaction<T>(&mut self, operation: impl FnOnce(&mut Self) -> Result<T>) -> Result<T> {
        ensure!(!self.state.stopped, "database group is poisoned");
        self.state.enable_vfs()?;
        let prefix = self.state.prefix();
        let primary = self.state.writer.as_ref().unwrap().savepoint()?;
        let kernel = self.state.kernel_writer.as_ref().unwrap().savepoint()?;
        match operation(self) {
            Ok(value) => Ok(value),
            Err(error) => {
                self.state.stopped = true;
                // Reopen all participants before swapping either writer. Fresh sidecars discard
                // local SQL commits, partially checkpointed WALs, and engine caches together.
                let primary = crate::turso::wal::Writer::restore(primary)?;
                let kernel = crate::turso::wal::Writer::restore(kernel)?;
                self.state.writer = Some(primary);
                self.state.kernel_writer = Some(kernel);
                self.state.milestone = prefix.milestone;
                self.state.coordinate = prefix.coordinate;
                self.state.crc32c = prefix.crc32c;
                self.state.head = prefix.digest;
                self.state.stopped = false;
                Err(error)
            }
        }
    }
    pub fn prepare_kernel(
        &mut self,
        operation: crate::kernel::Operation,
    ) -> Result<(Prepared, Viewpoint)> {
        self.transaction(|this| {
            let state = &mut this.state;
            let viewpoint =
                crate::kernel::next(state.kernel_writer.as_ref().unwrap().connection())?;
            let mut kernels = vec![];
            let upstream = &state.milestone + 1u8;
            let companion = state.kernel_writer.as_mut().unwrap().transaction(
                &state.milestone,
                state.head.as_deref(),
                |conn| match &operation {
                    crate::kernel::Operation::Promote(change) => {
                        crate::kernel::promotion::apply(conn, change)
                    }
                    crate::kernel::Operation::Reserve(graph) => {
                        ensure!(
                            graph.milestone.parse::<BigUint>()? <= state.milestone,
                            "backup prefix is not durable"
                        );
                        crate::kernel::reserve(conn, graph, &viewpoint)
                    }
                    crate::kernel::Operation::Orders(_) => Ok(()),
                    crate::kernel::Operation::Commit { command, etags } => {
                        ensure!(
                            command.graph.milestone.parse::<BigUint>()? < upstream,
                            "invalid backup prefix"
                        );
                        crate::kernel::commit(conn, command, etags, &upstream)
                    }
                },
            )?;
            let reservoir = state.reservoir;
            let primary = state.writer.as_mut().unwrap().transaction(
                &state.milestone,
                state.head.as_deref(),
                |conn| match &operation {
                    crate::kernel::Operation::Orders(change) => {
                        ensure!(reservoir == Reservoir::Jet, "only a Jet indexes BulkOrders");
                        crate::flow_orders::apply(conn, change)
                    }
                    crate::kernel::Operation::Commit { .. } if reservoir == Reservoir::Jet => {
                        ensure!(
                            crate::flow_orders::unfinished(conn)?.is_empty(),
                            "a backup before its BulkOrders"
                        );
                        Ok(())
                    }
                    _ => Ok(()),
                },
            )?;
            if let crate::kernel::Operation::Commit { command, .. } = operation {
                kernels.push(command);
            }
            let bytes = event::FlowChunks::new(&[])?.finish_group(
                BTreeMap::from([
                    (crate::turso::ID.into(), primary),
                    (crate::kernel::ID.into(), companion),
                ]),
                &kernels,
                &state.coordinate,
            )?;
            let prepared = Prepared {
                crc32c_base: state.crc32c,
                crc32c: crate::checksum::event(state.crc32c, &bytes)?,
                digest: event::entry_digest(&bytes)?,
                bytes,
                milestone: upstream,
                parent: state.head.clone(),
                view: state.writer.as_ref().unwrap().snapshot()?,
                kernel_view: state.kernel_writer.as_ref().unwrap().snapshot()?,
                activity: crate::kernel::activity(
                    state.kernel_writer.as_ref().unwrap().connection(),
                )?,
            };
            state.coordinate += event::coordinate_length(prepared.bytes())?;
            state.milestone = prepared.milestone.clone();
            state.crc32c = prepared.crc32c;
            state.head = Some(prepared.digest.clone());
            Ok((prepared, viewpoint))
        })
    }
    pub fn inspect_heap(&mut self, request: &mut crate::heap::Request) -> Result<()> {
        self.state.enable_vfs()?;
        self.state.writer.as_ref().unwrap().inspect_heap(request)
    }
    pub fn inspect_children(
        &mut self,
        edges: &std::collections::BTreeSet<String>,
        proofs: &mut crate::heap::Proofs,
    ) -> Result<()> {
        self.state.enable_vfs()?;
        self.state
            .writer
            .as_ref()
            .unwrap()
            .inspect_children(edges, proofs)
    }
    pub fn check_children(
        &mut self,
        edges: &std::collections::BTreeSet<String>,
        proofs: &crate::heap::Proofs,
    ) -> Result<Option<crate::heap::NodeError>> {
        self.state.enable_vfs()?;
        self.state
            .writer
            .as_ref()
            .unwrap()
            .check_children(edges, proofs)
    }
    pub fn prepare_promotion(
        &mut self,
        command: crate::promotion::Command,
    ) -> Result<Option<Prepared>> {
        self.transaction(|this| this.prepare_promotion_inner(command))
    }
    fn prepare_promotion_inner(
        &mut self,
        command: crate::promotion::Command,
    ) -> Result<Option<Prepared>> {
        self.state.enable_vfs()?;
        let Some(edit) = self.state.writer.as_mut().unwrap().prepare_promotion(
            &self.state.milestone,
            self.state.head.as_deref(),
            &command,
        )?
        else {
            return Ok(None);
        };
        self.seal(event::FlowChunks::new(&[])?, edit).map(Some)
    }
    pub fn prepare_heap(
        &mut self,
        request: &crate::heap::Request,
    ) -> Result<(Option<Prepared>, crate::heap::Outcome)> {
        self.transaction(|this| this.prepare_heap_inner(request))
    }
    fn prepare_heap_inner(
        &mut self,
        request: &crate::heap::Request,
    ) -> Result<(Option<Prepared>, crate::heap::Outcome)> {
        self.state.enable_vfs()?;
        let (captured, outcome) = self.state.writer.as_mut().unwrap().prepare_heap(
            &self.state.milestone,
            self.state.head.as_deref(),
            request,
        )?;
        let prepared = if let Some((_command, edit)) = captured {
            Some(self.seal(event::FlowChunks::new(&[])?, edit)?)
        } else {
            None
        };
        Ok((prepared, outcome))
    }
    pub fn prepare_cleanup(
        &mut self,
        command: crate::cleanup::Command,
    ) -> Result<Option<Prepared>> {
        self.transaction(|this| this.prepare_cleanup_inner(command))
    }
    fn prepare_cleanup_inner(
        &mut self,
        command: crate::cleanup::Command,
    ) -> Result<Option<Prepared>> {
        self.state.enable_vfs()?;
        let captured = self.state.writer.as_mut().unwrap().prepare_cleanup(
            &self.state.milestone,
            self.state.head.as_deref(),
            command,
        )?;
        let Some((_command, edit)) = captured else {
            return Ok(None);
        };
        self.seal(event::FlowChunks::new(&[])?, edit).map(Some)
    }
    /// Append the requests a draft accepted, in one event.
    pub fn prepare_deltaflow(&mut self, draft: &crate::deltaflow::Draft) -> Result<Prepared> {
        ensure!(
            self.state.reservoir == Reservoir::Jet && !draft.requests().is_empty(),
            "only a Jet journals deltaflow, and never none"
        );
        key(self.state.reservoir, &(&self.state.milestone + 1u8))?;
        self.transaction(|this| {
            let mut chunks = event::FlowChunks::new(&[])?;
            for request in draft.requests() {
                chunks.append_deltaflow(request)?;
            }
            let edit = this.state.writer.as_mut().unwrap().transaction(
                &this.state.milestone,
                this.state.head.as_deref(),
                |conn| draft.store(conn),
            )?;
            this.seal(chunks, edit)
        })
    }
    /// A Flow the Jet has recorded.
    pub fn flow(&mut self, flow: &str) -> Result<Option<crate::deltaflow::Row>> {
        self.state.enable_vfs()?;
        crate::deltaflow::Row::load(self.state.writer.as_ref().unwrap().connection(), flow)
    }
    /// Advance past an event of these commands and this edit.
    fn seal(
        &mut self,
        chunks: event::FlowChunks,
        edit: crate::turso::wal::Edit,
    ) -> Result<Prepared> {
        let bytes = self.state.finish_group(chunks, edit, &[])?;
        let prepared = Prepared {
            crc32c_base: self.state.crc32c,
            crc32c: crate::checksum::event(self.state.crc32c, &bytes)?,
            digest: event::entry_digest(&bytes)?,
            bytes,
            milestone: &self.state.milestone + 1u8,
            parent: self.state.head.clone(),
            view: self.state.writer.as_ref().unwrap().snapshot()?,
            kernel_view: self.state.kernel_writer.as_ref().unwrap().snapshot()?,
            activity: crate::kernel::activity(
                self.state.kernel_writer.as_ref().unwrap().connection(),
            )?,
        };
        self.state.coordinate += event::coordinate_length(&prepared.bytes)?;
        self.state.milestone = prepared.milestone.clone();
        self.state.crc32c = prepared.crc32c;
        self.state.head = Some(prepared.digest.clone());
        Ok(prepared)
    }
    pub fn into_settled(self, published: &Prefix) -> Result<State> {
        ensure!(
            self.prefix() == *published,
            "unpublished preparation remains"
        );
        Ok(self.state)
    }
}

/// Conditional creation plus an HTTP Range for a framed entry's manifest.
pub fn entry_headers(bytes: &[u8], crc32c_base: u32) -> Result<axum::http::HeaderMap> {
    let mut headers = crate::epilogue::conditional_headers();
    crate::checksum::Run {
        before: crc32c_base,
        after: crate::checksum::event(crc32c_base, bytes)?,
    }
    .headers(&mut headers)?;
    if let Some(coordinate) = event::coordinate(bytes)? {
        headers.insert("x-amz-meta-coordinate", coordinate.to_string().parse()?);
    }
    if let Some(range) = event::manifest_range(bytes)? {
        headers.insert(
            "x-amz-meta-manifest-range",
            format!("bytes={}-{}", range.start, range.end - 1).parse()?,
        );
    }
    Ok(headers)
}

impl Prepared {
    /// Conditionally create the event. A server with an identity repeats the PUT
    /// until it knows the outcome, which is `Lost` if the event there is another's.
    async fn create(&self, bucket: &Site) -> Result<()> {
        let key = key(bucket.reservoir, &self.milestone)?;
        let mut headers = entry_headers(&self.bytes, self.crc32c_base)?;
        if let Some(identity) = &bucket.identity {
            headers.insert("x-amz-meta-iroh-endpoint", identity.endpoint.parse()?);
        }
        let mut persistence = crate::follower::Persistence::default();
        loop {
            let response =
                crate::sequence::put_feed(bucket, &key, &self.bytes, headers.clone()).await;
            let status = response.as_ref().map_or(0, |r| r.status_code());
            if (200..300).contains(&status) {
                return Ok(());
            }
            let mut error = match response {
                Ok(_) => anyhow::anyhow!("conditional PUT returned HTTP {status}"),
                Err(error) => error,
            };
            let Some(identity) = &bucket.identity else {
                return Err(error);
            };
            if status == 412 {
                match crate::follower::author(bucket, &key).await {
                    // An earlier attempt wrote it.
                    Ok(author) if author.as_ref() == Some(&identity.endpoint) => return Ok(()),
                    Ok(leader) => return Err(crate::follower::Lost { leader }.into()),
                    Err(unread) => error = unread,
                }
            }
            persistence.wait(&identity.health, &error).await;
        }
    }
    pub fn snapshot(&self) -> Option<Snapshot> {
        self.view.as_ref().map(|view| Snapshot {
            prefix: Prefix {
                milestone: self.milestone.clone(),
                coordinate: event::coordinate(&self.bytes)
                    .expect("prepared coordinate")
                    .expect("coordinate")
                    + event::coordinate_length(&self.bytes).expect("prepared length"),
                crc32c: self.crc32c,
                digest: Some(self.digest.clone()),
            },
            view: view.clone(),
            kernel_view: self.kernel_view.clone(),
            activity: self.activity.clone(),
        })
    }
    pub fn bytes(&self) -> &[u8] {
        &self.bytes
    }
    pub fn milestone(&self) -> &BigUint {
        &self.milestone
    }
    pub async fn publish(self, bucket: &Site, prefix: &Prefix) -> Result<Prefix> {
        Ok(self.publish_with_bytes(bucket, prefix).await?.0)
    }
    pub async fn publish_with_bytes(
        self,
        bucket: &Site,
        prefix: &Prefix,
    ) -> Result<(Prefix, Vec<u8>)> {
        // The conditional PUT is the race guard; the preparer already probed for
        // successors when it last settled.
        ensure!(
            self.milestone == &prefix.milestone + 1u8
                && self.crc32c_base == prefix.crc32c
                && self.parent == prefix.digest
                && event::coordinate(&self.bytes)? == Some(prefix.coordinate.clone()),
            "publication prefix mismatch"
        );
        self.create(bucket).await?;
        let bytes = self.bytes;
        Ok((
            Prefix {
                milestone: self.milestone,
                coordinate: event::coordinate(&bytes)?.context("missing prepared coordinate")?
                    + event::coordinate_length(&bytes)?,
                crc32c: self.crc32c,
                digest: Some(self.digest),
            },
            bytes,
        ))
    }
}
impl State {
    pub fn prefix(&self) -> Prefix {
        Prefix {
            milestone: self.milestone.clone(),
            coordinate: self.coordinate.clone(),
            crc32c: self.crc32c,
            digest: self.head.clone(),
        }
    }
    pub fn enable_vfs(&mut self) -> Result<()> {
        if self.writer.is_none() {
            let genesis;
            let image = if let Some(state) = &self.database {
                &state.image
            } else {
                genesis = crate::turso::State::genesis(self.reservoir)?;
                &genesis.image
            };
            self.writer = Some(crate::turso::wal::Writer::open_disk(image)?);
            self.database = None;
        }
        if self.kernel_writer.is_none() {
            let bootstrap = self.kernel_database.is_none();
            let state = match self.kernel_database.take() {
                Some(state) => state,
                None => crate::turso::State::kernel_genesis(self.reservoir, &self.milestone)?,
            };
            let mut writer =
                crate::turso::wal::Writer::open_disk_named(&state.image, crate::kernel::ID)?;
            if bootstrap {
                writer.bootstrap(&state.image);
            }
            self.kernel_writer = Some(writer);
        }
        Ok(())
    }
    pub fn snapshot(&mut self) -> Result<Option<Snapshot>> {
        if self.milestone == 0u8.into() {
            return Ok(None);
        }
        self.enable_vfs()?;
        ensure!(
            self.writer.as_ref().unwrap().cursor() == &self.milestone,
            "cannot snapshot unpublished database state"
        );
        let kernel_view = self.kernel_writer.as_ref().unwrap().snapshot()?;
        let activity = crate::kernel::activity(self.kernel_writer.as_ref().unwrap().connection())?;
        Ok(self
            .writer
            .as_ref()
            .unwrap()
            .snapshot()?
            .map(|view| Snapshot {
                prefix: self.prefix(),
                view,
                kernel_view,
                activity,
            }))
    }
    pub fn into_stager(self) -> Stager {
        Stager { state: self }
    }
    fn freeze_writer(&mut self) -> Result<()> {
        if let Some(writer) = &self.writer {
            ensure!(
                writer.cursor() == &self.milestone,
                "unpublished database state"
            );
            self.database = if self.milestone == 0u8.into() {
                None
            } else {
                Some(crate::turso::State::from_image(writer.image()?)?)
            };
            self.writer = None;
        }
        if let Some(writer) = &self.kernel_writer {
            ensure!(
                writer.cursor() == &self.milestone,
                "unpublished kernel state"
            );
            self.kernel_database = if writer.bootstrap_pending() {
                None
            } else {
                Some(crate::turso::State::from_image(writer.image()?)?)
            };
            self.kernel_writer = None;
        }
        Ok(())
    }
    pub fn prepare_wal(&mut self, commands: Vec<event::FlowCommand>) -> Result<Prepared> {
        let state = std::mem::take(self);
        let mut stager = Stager { state };
        let result = stager.transaction(|this| this.state.prepare_wal_inner(commands));
        *self = stager.state;
        result
    }
    fn finish_group(
        &mut self,
        chunks: event::FlowChunks,
        edit: crate::turso::wal::Edit,
        kernels: &[crate::kernel::Commit],
    ) -> Result<Vec<u8>> {
        let activity = (&self.milestone + 1u8).to_string();
        let companion = self.kernel_writer.as_mut().unwrap().transaction(
            &self.milestone,
            self.head.as_deref(),
            |conn| {
                conn.execute(format!(
                    "UPDATE kernel_state SET activity='{activity}' WHERE id=1"
                ))?;
                Ok(())
            },
        )?;
        chunks.finish_group(
            BTreeMap::from([
                (crate::turso::ID.into(), edit),
                (crate::kernel::ID.into(), companion),
            ]),
            kernels,
            &self.coordinate,
        )
    }
    fn prepare_wal_inner(&mut self, commands: Vec<event::FlowCommand>) -> Result<Prepared> {
        let milestone = &self.milestone + 1u8;
        key(self.reservoir, &milestone)?;
        ensure!(
            self.milestone == 0u8.into() || self.head.is_some(),
            "missing predecessor event digest"
        );
        self.enable_vfs()?;
        let chunks = event::FlowChunks::new(&commands)?;
        let edit = self.writer.as_mut().unwrap().prepare_with_ranges(
            &self.milestone,
            self.head.as_deref(),
            &commands,
            chunks.ranges(),
        )?;
        let bytes = self.finish_group(chunks, edit, &[])?;
        let digest = event::entry_digest(&bytes)?;
        Ok(Prepared {
            crc32c_base: self.crc32c,
            crc32c: crate::checksum::event(self.crc32c, &bytes)?,
            bytes,
            milestone,
            parent: self.head.clone(),
            digest,
            view: self.writer.as_ref().unwrap().snapshot()?,
            kernel_view: self.kernel_writer.as_ref().unwrap().snapshot()?,
            activity: crate::kernel::activity(self.kernel_writer.as_ref().unwrap().connection())?,
        })
    }
    pub async fn publish(&mut self, bucket: &Site, prepared: Prepared) -> Result<()> {
        let published = prepared.publish(bucket, &self.prefix()).await?;
        self.crc32c = published.crc32c;
        self.coordinate = published.coordinate;
        self.milestone = published.milestone;
        self.head = published.digest;
        Ok(())
    }
    pub fn apply_entry(&mut self, milestone: BigUint, bytes: &[u8]) -> Result<()> {
        ensure!(milestone == &self.milestone + 1u8, "Timeline Milestone gap");
        if let Some(coordinate) = event::coordinate(bytes)? {
            ensure!(
                coordinate == self.coordinate,
                "Timeline byte coordinate gap"
            );
        }
        let crc32c = crate::checksum::event(self.crc32c, bytes)?;
        let enveloped = bytes.starts_with(b"enV");
        let ranges = event::blob_ranges(bytes)?;
        match event::decode_entry(bytes)? {
            event::Entry::Legacy(command) => {
                ensure!(
                    self.reservoir == Reservoir::Basin,
                    "only the Basin has historical events"
                );
                let next = self.legacy_candidate(&milestone, command)?;
                validate_locations(&next, &milestone, &ranges, false)?;
                self.database = Some(next);
                self.milestone = milestone;
            }
            event::Entry::Wal {
                commands,
                edit,
                kernel,
                kernels,
                deltas,
            } => {
                ensure!(
                    match self.reservoir {
                        Reservoir::Basin => deltas.is_empty(),
                        Reservoir::Jet => commands.is_empty() && enveloped,
                    },
                    "another Reservoir's command"
                );
                edit.validate_version()?;
                edit.physical
                    .validate_binding(&self.milestone, self.head.as_deref())?;
                edit.logical.validated_bytes()?;
                self.freeze_writer()?;
                let base = match (&self.database, &edit.logical.base) {
                    (None, Some(base)) if self.milestone == 0u8.into() => &base.0,
                    (Some(state), None) => &state.image,
                    _ => anyhow::bail!("unexpected initial database image"),
                };
                let image = edit
                    .physical
                    .ingest(base, &self.milestone, self.head.as_deref())?;
                if self.database.is_none() {
                    let genesis = crate::turso::State::from_image(base.clone())?;
                    ensure!(
                        genesis.milestone()? == "0"
                            && genesis.owner()? == self.reservoir
                            && genesis.is_empty()?,
                        "invalid initial database state"
                    );
                }
                let mut expected: BTreeMap<String, Viewpoint> = BTreeMap::new();
                for command in commands {
                    for (flow, marker) in command.markers {
                        let previous = match expected.get(&flow) {
                            Some(v) => Some(v.clone()),
                            None => self.latest(&flow)?,
                        };
                        let viewpoint = marker.validate()?;
                        ensure!(
                            viewpoint == previous.map_or_else(Viewpoint::zero, |v| v.next()),
                            "Flow {flow:?} Viewpoint gap"
                        );
                        expected.insert(flow, viewpoint);
                    }
                }
                let next = crate::turso::State::from_image(image)?;
                ensure!(
                    next.milestone()? == milestone.to_string(),
                    "recovered Milestone mismatch"
                );
                crate::deltaflow::Draft::verify(
                    deltas,
                    self.database.as_ref().map(|state| state.connection()),
                    next.connection(),
                )?;
                for (flow, vp) in expected {
                    ensure!(
                        next.latest(&flow)? == Some(vp),
                        "recovered Viewpoint mismatch"
                    );
                }
                validate_locations(&next, &milestone, &ranges, enveloped)?;
                let kernel_next = if let Some(edit) = kernel {
                    edit.validate_version()?;
                    edit.logical.validated_bytes()?;
                    let base = match (&self.kernel_database, &edit.logical.base) {
                        (Some(state), None) => &state.image,
                        (Some(state), Some(base)) if state.image == base.0 => &state.image,
                        (None, Some(base)) => &base.0,
                        _ => anyhow::bail!("unexpected kernel bootstrap"),
                    };
                    let image =
                        edit.physical
                            .ingest(base, &self.milestone, self.head.as_deref())?;
                    let candidate = crate::turso::State::from_image(image)?;
                    ensure!(
                        candidate.milestone()? == milestone.to_string()
                            && candidate.owner()? == self.reservoir,
                        "kernel Milestone mismatch"
                    );
                    for command in &kernels {
                        let vp = Viewpoint::parse(&command.viewpoint)?;
                        let index = crate::kernel::roots::Index::get(candidate.connection(), &vp)?;
                        ensure!(
                            index
                                == Some(crate::kernel::roots::Index::from_command(
                                    command, &milestone
                                )?),
                            "recovered commitkernel mismatch"
                        );
                    }
                    Some(candidate)
                } else {
                    ensure!(
                        self.kernel_database.is_none() && kernels.is_empty(),
                        "missing companion database edit"
                    );
                    None
                };
                self.database = Some(next);
                self.kernel_database = kernel_next;
                self.writer = None;
                self.milestone = milestone;
            }
        }
        self.crc32c = crc32c;
        self.coordinate += event::coordinate_length(bytes)?;
        self.head = Some(event::entry_digest(bytes)?);
        Ok(())
    }
}

fn validate_locations(
    state: &crate::turso::State,
    milestone: &BigUint,
    ranges: &[event::BlobRange],
    required: bool,
) -> Result<()> {
    for range in ranges {
        let stored = state.location(&range.flow, &range.viewpoint)?;
        if required || stored.is_some() {
            ensure!(
                stored
                    == Some(crate::turso::Location {
                        upstream: milestone.clone(),
                        offset: range.offset,
                        length: range.length,
                        sha384: range.sha384.clone()
                    }),
                "recovered marker location disagrees with encoded blob"
            );
        }
    }
    Ok(())
}

// The seed exists. Exponential probes bracket the tail, then binary search
// resolves the last present Milestone without listing the Timeline.
pub async fn last_existing<F, Fut>(seed: BigUint, mut exists: F) -> Result<BigUint>
where
    F: FnMut(BigUint) -> Fut,
    Fut: Future<Output = Result<bool>>,
{
    let mut low = seed.clone();
    let mut step = BigUint::from(1u8);
    let mut high = &seed + &step;
    while exists(high.clone()).await? {
        low = high;
        step <<= 1usize;
        high = &seed + &step;
    }
    while &low + 1u8 < high {
        let mid = (&low + &high) >> 1usize;
        if exists(mid.clone()).await? {
            low = mid;
        } else {
            high = mid;
        }
    }
    Ok(low)
}

pub async fn exists(bucket: &Site, milestone: &BigUint) -> Result<bool> {
    crate::object_read::exists(bucket, &key(bucket.reservoir, milestone)?).await
}

async fn replay(bucket: &Site, state: &mut State, tail: BigUint) -> Result<()> {
    let config = state.recovery.clone();
    let stats = crate::recovery::replay(bucket, state, tail, &config).await?;
    tracing::debug!(?stats, "Timeline recovery downloads complete");
    state.recovery_stats = stats;
    Ok(())
}

pub async fn recover(bucket: &Site) -> Result<State> {
    recover_with(bucket, crate::recovery::Config::default()).await
}

pub async fn recover_with(bucket: &Site, config: crate::recovery::Config) -> Result<State> {
    let mut state = State {
        reservoir: bucket.reservoir,
        recovery: config,
        ..Default::default()
    };
    advance(bucket, &mut state).await?;
    Ok(state)
}

/// Avoid snapshot discovery when a read's settled prefix is still current.
/// Probe the next Milestone first; read the recovery anchor and search for the
/// tail only when another writer has published past this state.
pub async fn refresh_if_advanced(bucket: &Site, state: &mut State) -> Result<()> {
    let next = &state.milestone + 1u8;
    if exists(bucket, &next).await? {
        advance(bucket, state).await?;
    }
    Ok(())
}

async fn advance(bucket: &Site, state: &mut State) -> Result<()> {
    let mut anchor = crate::epilogue::latest_checkpoint(bucket).await?;
    while let Some(checkpoint) = anchor {
        if checkpoint.milestone > state.milestone {
            let loaded = match checkpoint.load(bucket).await {
                Ok(loaded) => loaded,
                // These images are certainly not the ones the root names. An
                // older anchor, or the Timeline alone, recovers the same state
                // while the events it needs remain.
                Err(error) if error.is::<crate::kernel::CorruptImage>() => {
                    tracing::error!(viewpoint = %checkpoint.viewpoint.decimal(),
                        milestone = %checkpoint.milestone, %error, "skipping corrupt backup");
                    anchor = crate::epilogue::checkpoint_before(bucket, Some(&checkpoint)).await?;
                    continue;
                }
                Err(error) => return Err(error),
            };
            let config = state.recovery.clone();
            *state = loaded;
            state.recovery = config;
        } else if checkpoint.milestone == state.milestone {
            ensure!(
                Some(checkpoint.digest.as_str()) == state.head.as_deref()
                    && checkpoint.coordinate == state.coordinate
                    && checkpoint.crc32c == state.crc32c,
                "backup prefix mismatch"
            );
        }
        break;
    }

    let tail = if state.milestone == 0u8.into() {
        // Descending keys list the newest Milestone first.
        let (page, status) =
            crate::object_read::list(bucket, &bucket.reservoir.timeline(), None, 1).await?;
        ensure!(status == 200, "Timeline LIST returned HTTP {status}");
        let Some(object) = page.contents.first() else {
            return Ok(());
        };
        let milestone = from_key(bucket.reservoir, &object.key)?;
        if object.size == 0 {
            return Err(crate::sequence::invalid_entry(bucket, &object.key));
        }
        milestone
    } else {
        // A Basin Epilogue supplies the seed; no Timeline listing is needed.
        last_existing(state.milestone.clone(), |m| async move {
            exists(bucket, &m).await
        })
        .await?
    };
    replay(bucket, state, tail).await?;
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use proptest::prelude::*;

    #[derive(serde::Deserialize)]
    #[serde(rename_all = "camelCase")]
    struct Vectors {
        keys: Vec<(String, String)>,
        invalid_keys: Vec<String>,
    }

    /// Key vectors shared with the TypeScript client.
    #[test]
    fn shared_key_vectors() -> Result<()> {
        let vectors: Vectors =
            serde_json::from_str(include_str!("../tests/vectors/timeline.json"))?;
        for (milestone, expected) in &vectors.keys {
            let milestone: BigUint = milestone.parse()?;
            assert_eq!(&key(Reservoir::Basin, &milestone)?, expected);
            assert_eq!(from_key(Reservoir::Basin, expected)?, milestone);
        }
        for bad in &vectors.invalid_keys {
            assert!(from_key(Reservoir::Basin, bad).is_err(), "{bad}");
        }
        assert!(key(Reservoir::Basin, &0u8.into()).is_err());
        assert!(key(Reservoir::Basin, &(BigUint::from(1u8) << 4096usize)).is_err());
        Ok(())
    }

    proptest! {
        #[test]
        fn arbitrary_precision_keys_roundtrip_and_reverse_order(
            a in prop::collection::vec(any::<u8>(), 0..256),
            b in prop::collection::vec(any::<u8>(), 0..256)
        ) {
            let a = BigUint::from_bytes_be(&a) + 1u8;
            let b = BigUint::from_bytes_be(&b) + 1u8;
            let key = |m| key(Reservoir::Jet, m).unwrap();
            prop_assert_eq!(from_key(Reservoir::Jet, &key(&a)).unwrap(), a.clone());
            prop_assert_eq!(key(&a).cmp(&key(&b)), b.cmp(&a));
        }
    }
    fn marker(viewpoint: &str) -> event::Marker {
        use sha2::{Digest, Sha384};
        event::Marker {
            context: Default::default(),
            edges: Default::default(),
            verified: Default::default(),
            viewpoint: viewpoint.into(),
            sha384: format!("{:x}", Sha384::digest([])),
            blob: vec![],
        }
    }

    #[test]
    fn snapshots_reject_unpublished_preparation() -> Result<()> {
        let mut state = State::default();
        let first = state.prepare_wal(vec![event::FlowCommand {
            markers: BTreeMap::from([("flow".into(), marker("0"))]),
        }])?;
        state.milestone = first.milestone.clone();
        state.head = Some(first.digest.clone());
        assert!(state.snapshot()?.is_some());
        let _unpublished = state.prepare_wal(vec![event::FlowCommand {
            markers: BTreeMap::from([("flow".into(), marker("1"))]),
        }])?;
        assert!(state.snapshot().is_err());
        Ok(())
    }

    #[test]
    fn pinned_backup_prefixes_recover_the_same_physical_state_as_genesis_replay() -> Result<()> {
        let mut producer = State::default().into_stager();
        let mut full = State::default();
        let mut entries = Vec::new();
        let mut checkpoints = Vec::new();
        for n in 0..48u32 {
            let commands = (0..24)
                .map(|i| event::FlowCommand {
                    markers: BTreeMap::from([(
                        format!("flow-{i}-{}", "x".repeat(140)),
                        marker(&n.to_string()),
                    )]),
                })
                .collect();
            let prepared = producer.prepare(commands)?;
            full.apply_entry((n + 1).into(), prepared.bytes())?;
            let snapshot = prepared.snapshot().unwrap();
            if [0, 4, 16, 32, 47].contains(&n) {
                checkpoints.push(snapshot.clone());
            }
            assert_eq!(
                snapshot.view.image()?,
                full.database.as_ref().unwrap().image
            );
            entries.push(prepared.bytes().to_vec());
        }
        // Pins outlive many more checkpoints, with page growth and repeated updates.
        for snapshot in checkpoints {
            let image = snapshot.view.image()?;
            let (file, digest) = snapshot.view.export()?;
            assert_eq!(std::fs::read(file.path())?, image);
            assert_eq!(digest, event::digest(&image));
            let mut recovered = State {
                milestone: snapshot.prefix.milestone.clone(),
                coordinate: snapshot.prefix.coordinate.clone(),
                crc32c: snapshot.prefix.crc32c,
                head: snapshot.prefix.digest.clone(),
                database: Some(crate::turso::State::from_image(image)?),
                kernel_database: Some(crate::turso::State::from_image(
                    snapshot.kernel_view.as_ref().unwrap().image()?,
                )?),
                ..Default::default()
            };
            let start: usize = recovered.milestone.to_string().parse()?;
            for (i, bytes) in entries.iter().enumerate().skip(start) {
                recovered.apply_entry((i + 1).into(), bytes)?;
            }
            assert_eq!(recovered.prefix(), full.prefix());
            assert_eq!(
                recovered.database.as_ref().unwrap().image,
                full.database.as_ref().unwrap().image
            );
        }
        Ok(())
    }

    #[test]
    fn staged_batches_link_before_publication_and_settle_only_at_the_same_prefix() -> Result<()> {
        let committed = State::default().prefix();
        let mut stager = State::default().into_stager();
        let first = stager.prepare(vec![event::FlowCommand {
            markers: BTreeMap::from([("flow".into(), marker("0"))]),
        }])?;
        assert_eq!(stager.expected("flow")?, Viewpoint::parse("1")?);
        let second = stager.prepare(vec![event::FlowCommand {
            markers: BTreeMap::from([("flow".into(), marker("1"))]),
        }])?;
        assert_eq!(second.parent, Some(event::entry_digest(first.bytes())?));
        assert_eq!(second.milestone(), &BigUint::from(2u8));
        let mut recovered = State::default();
        recovered.apply_entry(1u8.into(), first.bytes())?;
        assert_ne!(stager.prefix(), recovered.prefix());
        recovered.apply_entry(2u8.into(), second.bytes())?;
        let settled = stager.into_settled(&recovered.prefix())?;
        assert_eq!(settled.latest("flow")?, Some(Viewpoint::parse("1")?));
        assert!(settled.into_stager().into_settled(&committed).is_err());
        Ok(())
    }

    #[test]
    fn replay_applies_frames_atomically_and_preserves_big_counters() -> Result<()> {
        let mut state = State::default();
        assert!(
            state
                .prepare(BTreeMap::from([
                    ("a".into(), marker("0")),
                    ("b".into(), marker("1"))
                ]))
                .is_err()
        );
        assert!(state.database.is_none());
        let (_, command) = state.prepare(BTreeMap::from([("a".into(), marker("0"))]))?;
        let mut incompatible = command.clone();
        incompatible
            .updates
            .turso
            .get_mut(crate::turso::ID)
            .unwrap()
            .version = "incompatible".into();
        assert!(
            state
                .apply(1u8.into(), incompatible)
                .unwrap_err()
                .to_string()
                .contains("unsupported Turso edit version")
        );
        assert!(state.database.is_none());
        assert_eq!(state.milestone, 0u8.into());
        let mut bad = command.clone();
        bad.updates
            .turso
            .get_mut(crate::turso::ID)
            .unwrap()
            .physical
            .pages[0]
            .data
            .0[0] ^= 1;
        assert!(state.apply(1u8.into(), bad).is_err());
        assert!(state.database.is_none());
        state.apply(1u8.into(), command)?;
        assert_eq!(state.latest("a")?.unwrap().decimal(), "0");
        assert_eq!(state.milestone, 1u8.into());
        Ok(())
    }

    #[tokio::test]
    async fn searches_from_every_seed_and_beyond_machine_precision() {
        for tail in [1u32, 2, 15, 16, 17, 255, 256, 1025] {
            for seed in [1, tail / 2 + 1, tail] {
                let result = last_existing(seed.into(), |m| async move { Ok(m <= tail.into()) })
                    .await
                    .unwrap();
                assert_eq!(result, tail.into());
            }
        }
        let tail = (BigUint::from(1u8) << 1024usize) + 123u8;
        let result = last_existing(&tail - 99u8, |m| {
            let tail = tail.clone();
            async move { Ok(m <= tail) }
        })
        .await
        .unwrap();
        assert_eq!(result, tail);
        assert!(
            last_existing(1u8.into(), |_| async {
                anyhow::bail!("storage unavailable")
            })
            .await
            .is_err()
        );
    }
}

#[cfg(test)]
mod group_tests {
    use super::*;
    fn command(viewpoint: &str) -> event::FlowCommand {
        event::FlowCommand {
            markers: BTreeMap::from([(
                "group".into(),
                event::Marker {
                    context: Default::default(),
                    edges: Default::default(),
                    verified: Default::default(),
                    viewpoint: viewpoint.into(),
                    blob: vec![42],
                    sha384: event::digest(&[42]),
                },
            )]),
        }
    }
    #[test]
    fn partial_local_commits_restore_every_database_without_object_storage() -> Result<()> {
        for (phase, reverse) in (0..4).flat_map(|phase| [(phase, false), (phase, true)]) {
            let mut stager = State::default().into_stager();
            let first = stager.prepare(vec![command("0")])?;
            let prefix = stager.prefix();
            let primary = stager.state.writer.as_ref().unwrap().snapshot()?.unwrap();
            let kernel = stager
                .state
                .kernel_writer
                .as_ref()
                .unwrap()
                .snapshot()?
                .unwrap();
            let a = primary.image()?;
            let b = kernel.image()?;
            let failure: Result<()> = stager.transaction(|this| {
                let s = &mut this.state;
                let (first, second) = if reverse {
                    (
                        s.kernel_writer.as_mut().unwrap(),
                        s.writer.as_mut().unwrap(),
                    )
                } else {
                    (
                        s.writer.as_mut().unwrap(),
                        s.kernel_writer.as_mut().unwrap(),
                    )
                };
                if phase == 0 {
                    first.transaction(&s.milestone, s.head.as_deref(), |conn| {
                        conn.execute("UPDATE basin SET milestone='2'; COMMIT")?;
                        anyhow::bail!("after primary COMMIT, before checkpoint")
                    })?;
                } else {
                    first.transaction(&s.milestone, s.head.as_deref(), |_| Ok(()))?;
                    second.transaction(&s.milestone, s.head.as_deref(), |conn| {
                        if phase == 1 {
                            anyhow::bail!("second transaction rolls back");
                        }
                        if phase == 2 {
                            conn.execute("UPDATE basin SET milestone='2'; COMMIT")?;
                            anyhow::bail!("after second COMMIT, before checkpoint");
                        }
                        Ok(())
                    })?;
                }
                anyhow::bail!("after both checkpoints")
            });
            assert!(failure.is_err());
            assert!(!stager.poisoned());
            assert_eq!(stager.prefix(), prefix);
            assert_eq!(stager.state.writer.as_ref().unwrap().image()?, a);
            assert_eq!(stager.state.kernel_writer.as_ref().unwrap().image()?, b);
            assert_eq!(primary.image()?, a);
            assert_eq!(kernel.image()?, b);
            // The earlier prepared group is preserved; the rejected group consumes no position.
            let second = stager.prepare(vec![command("1")])?;
            let mut recovered = State::default();
            recovered.apply_entry(1u8.into(), first.bytes())?;
            recovered.apply_entry(2u8.into(), second.bytes())?;
            assert_eq!(recovered.latest("group")?.unwrap().decimal(), "1");
            assert_eq!(
                recovered.kernel_database.as_ref().unwrap().image,
                stager.state.kernel_writer.as_ref().unwrap().image()?
            );
        }
        Ok(())
    }
    #[test]
    fn checkpoint_io_failure_restores_the_pair_and_reopens_clean_sidecars() -> Result<()> {
        let mut stager = State::default().into_stager();
        stager.prepare(vec![command("0")])?;
        let prefix = stager.prefix();
        let before = stager.state.writer.as_ref().unwrap().image()?;
        let companion = stager.state.kernel_writer.as_ref().unwrap().image()?;
        let failure:Result<()>=stager.transaction(|this| {
            let state=&mut this.state;
            state.writer.as_ref().unwrap().fail_checkpoint_after(1);
            state.writer.as_mut().unwrap().transaction(&state.milestone,state.head.as_deref(),|conn|{
                for n in 0..500 {conn.execute(format!("INSERT INTO flows VALUES ('growth-{n}-{}','1','00000000-0000-4000-8000-000000000000')","x".repeat(128)))?;}
                Ok(())
            })?;
            Ok(())
        });
        assert!(failure.is_err());
        assert_eq!(stager.prefix(), prefix);
        assert!(!stager.poisoned());
        assert_eq!(stager.state.writer.as_ref().unwrap().image()?, before);
        assert_eq!(
            stager.state.kernel_writer.as_ref().unwrap().image()?,
            companion
        );
        stager.prepare(vec![command("1")])?;
        Ok(())
    }
    #[test]
    fn an_empty_live_observer_can_adopt_the_first_database_group() -> Result<()> {
        let mut observer = State::default();
        observer.enable_vfs()?;
        let first = State::default().into_stager().prepare(vec![command("0")])?;
        observer.apply_entry(1u8.into(), first.bytes())?;
        assert_eq!(observer.latest("group")?.unwrap().decimal(), "0");
        assert_eq!(observer.kernel_database.as_ref().unwrap().milestone()?, "1");
        Ok(())
    }
    #[test]
    fn replay_validates_the_group_before_publishing_either_candidate() -> Result<()> {
        let mut stager = State::default().into_stager();
        let first = stager.prepare(vec![command("0")])?;
        let second = stager.prepare(vec![command("1")])?;
        let mut state = State::default();
        state.apply_entry(1u8.into(), first.bytes())?;
        let prefix = state.prefix();
        let image = state.database.as_ref().unwrap().image.clone();
        let event::Entry::Wal {
            commands,
            edit,
            kernel: Some(mut kernel),
            ..
        } = event::decode_entry(second.bytes())?
        else {
            panic!()
        };
        kernel.version = "invalid".into();
        let bad = event::FlowChunks::new(&commands)?.finish_group(
            BTreeMap::from([
                (crate::turso::ID.into(), *edit),
                (crate::kernel::ID.into(), *kernel),
            ]),
            &[],
            &prefix.coordinate,
        )?;
        assert!(state.apply_entry(2u8.into(), &bad).is_err());
        assert_eq!(state.prefix(), prefix);
        assert_eq!(state.database.as_ref().unwrap().image, image);
        state.apply_entry(2u8.into(), second.bytes())?;
        Ok(())
    }
    #[test]
    fn kernel_reservations_commits_and_both_change_feeds_recover() -> Result<()> {
        let mut stager = State::default().into_stager();
        let first = stager.prepare(vec![command("0")])?;
        let snapshot = first.snapshot().unwrap();
        let graph = crate::kernel::Graph::new(
            &snapshot.prefix,
            BTreeMap::from([
                (
                    crate::turso::ID.into(),
                    crate::kernel::Node::new(
                        snapshot.view.image()?.len() as u64,
                        event::digest(&snapshot.view.image()?),
                    ),
                ),
                (
                    crate::kernel::ID.into(),
                    crate::kernel::Node::new(
                        snapshot.kernel_view.as_ref().unwrap().image()?.len() as u64,
                        event::digest(&snapshot.kernel_view.as_ref().unwrap().image()?),
                    ),
                ),
            ]),
        )?;
        let (reserved, vp) =
            stager.prepare_kernel(crate::kernel::Operation::Reserve(graph.clone()))?;
        let command = crate::kernel::Commit::new(vp.decimal(), graph.clone())?;
        let before = stager.prefix();
        assert!(
            stager
                .prepare_kernel(crate::kernel::Operation::Commit {
                    command: command.clone(),
                    etags: Default::default()
                })
                .is_err()
        );
        assert_eq!(stager.prefix(), before);
        let etags = graph
            .databases
            .values()
            .map(|n| (n.id.clone(), "verified".into()))
            .collect();
        let (committed, _) =
            stager.prepare_kernel(crate::kernel::Operation::Commit { command, etags })?;
        assert_eq!(
            committed.snapshot().unwrap().activity,
            snapshot.activity,
            "backup bookkeeping must not trigger itself"
        );
        let mut recovered = State::default();
        for (i, event) in [&first, &reserved, &committed].into_iter().enumerate() {
            let event::Entry::Wal {
                edit,
                kernel: Some(kernel),
                ..
            } = event::decode_entry(event.bytes())?
            else {
                panic!()
            };
            for (id, edit) in [(crate::turso::ID, edit), (crate::kernel::ID, kernel)] {
                let base = if i == 0 {
                    edit.logical.base.as_ref().unwrap().0.clone()
                } else if id == crate::turso::ID {
                    recovered.database.as_ref().unwrap().image.clone()
                } else {
                    recovered.kernel_database.as_ref().unwrap().image.clone()
                };
                let logical = crate::turso::State::ingest_logical(&base, &edit.logical)?;
                let physical =
                    edit.physical
                        .ingest(&base, &recovered.milestone, recovered.head.as_deref())?;
                assert_eq!(
                    logical.image, physical,
                    "{id}: logical and physical replay diverged"
                );
            }
            recovered.apply_entry((i as u8 + 1).into(), event.bytes())?;
        }
        assert_eq!(
            recovered.kernel_database.as_ref().unwrap().image,
            stager.state.kernel_writer.as_ref().unwrap().image()?
        );
        let commits =
            crate::kernel::committed(&committed.snapshot().unwrap().kernel_view.unwrap())?;
        assert_eq!(commits.len(), 1);
        assert_eq!(commits[0].viewpoint.decimal(), "0");
        let prefix = stager.prefix();
        assert!(
            stager
                .prepare_kernel(crate::kernel::Operation::Reserve(graph))
                .is_err(),
            "a delayed worker must not publish a non-advancing backup at a newer Viewpoint"
        );
        assert_eq!(stager.prefix(), prefix);
        Ok(())
    }
}
