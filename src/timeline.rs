use crate::{
    auth::{self, Change, Directory},
    batch::{Before, Draft},
    branching, event,
    feeds::{self, Index, Recent, Touched},
    follower::{Author, Lost, Site, author},
    lexidecimal::{self, Viewpoint},
    rows::{self, Summary},
    spool::Spool,
    turso::writer::Writer,
};
use anyhow::{Context, Result, ensure};
use num_bigint::{BigInt, BigUint};
use std::{future::Future, sync::Arc};

pub const PREFIX: &str = "kernelspace/basin/timeline/";

pub fn key(milestone: &BigUint) -> Result<String> {
    key_in(PREFIX, milestone)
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

pub fn from_key(key: &str) -> Result<BigUint> {
    let encoded = key
        .strip_prefix(PREFIX)
        .context("invalid Timeline prefix")?;
    let milestone = (!lexidecimal::decode(encoded)?)
        .to_biguint()
        .context("Timeline keys must encode complemented positive Milestones")?;
    ensure!(self::key(&milestone)? == key, "invalid Timeline key");
    Ok(milestone)
}

/// The Basin's applied state.
#[derive(Default)]
pub struct State {
    pub recovery: crate::recovery::Config,
    pub recovery_stats: crate::recovery::Stats,
    pub milestone: BigUint,
    pub coordinate: BigUint,
    pub crc32c: u32,
    /// Absent, as the next is, until something needs it.
    pub database: Option<Writer>,
    pub kernel_database: Option<Writer>,
    /// The digests of all rows, and the schemas that they have.
    pub summary: Summary,
    /// Whether the databases may disagree, after one of them failed.
    pub stopped: bool,
    pub head: Option<String>,
    /// Keys and grants, whose last change may be long before `milestone`.
    pub auth: Arc<Directory>,
    /// Absent until a first change, and last edited by the last.
    pub auth_database: Option<Writer>,
    /// The latest events.
    pub spool: Spool,
    pub touched: Touched,
    pub recent: Recent,
}

impl State {
    pub fn flow_revision(&self, flow: &str) -> Result<Option<uuid::Uuid>> {
        self.settled()?
            .map_or(Ok(None), |database| database.flow_revision(flow))
    }
    /// The database, if it has what is published and no more.
    fn settled(&self) -> Result<Option<&Writer>> {
        ensure!(!self.stopped, "database group is poisoned");
        if let Some(database) = &self.database {
            ensure!(
                database.cursor() == &self.milestone,
                "unpublished database state"
            );
        }
        Ok(self.database.as_ref())
    }
    fn connection(&self) -> Result<Option<&Arc<turso_core::Connection>>> {
        Ok(self.settled()?.map(|database| database.connection()))
    }
    /// Where a Flow's own events end, or `None` if there is no such Flow.
    pub fn flow(&self, flow: &str) -> Result<Option<crate::deltaflow::Row>> {
        self.connection()?.map_or(Ok(None), |conn| {
            crate::deltaflow::Row::load(&crate::turso::Rows::of(conn.clone()), flow)
        })
    }
    /// The index of Flows' BulkOrders.
    pub fn bulk_orders(&self) -> Result<Vec<crate::flow_orders::Planned>> {
        self.connection()?
            .map_or(Ok(vec![]), crate::flow_orders::all)
    }

    pub fn compaction(&self, flow: &str) -> Result<crate::compaction::Progress> {
        self.connection()?.map_or_else(
            || Ok(Default::default()),
            |conn| crate::turso::compaction::progress(conn, flow),
        )
    }

    /// Whether a Flow's marker is kept for a branch, though the Flow is compacted past it.
    pub fn keeps(&self, flow: &str, marker: &Viewpoint) -> Result<bool> {
        let conn = self.connection()?;
        conn.map_or(Ok(false), |conn| {
            crate::turso::compaction::keeps(conn, flow, marker)
        })
    }

    /// How far the Basin itself has been compacted.
    pub fn compacted(&self) -> Result<crate::kernel::compaction::Progress> {
        self.kernel_database.as_ref().map_or_else(
            || Ok(Default::default()),
            |database| crate::kernel::compaction::progress(&database.rows()),
        )
    }
    fn rows<T: Default>(
        &self,
        read: impl FnOnce(&Arc<turso_core::Connection>) -> Result<T>,
    ) -> Result<T> {
        self.connection()?.map_or_else(|| Ok(T::default()), read)
    }
    /// Where a Flow came from, if it is a branch.
    pub fn origin(&self, flow: &str) -> Result<Option<branching::Origin>> {
        self.rows(|conn| crate::turso::branching::origin(conn, flow))
    }
    /// The locks on a Flow, lowest first.
    pub fn flow_locks(
        &self,
        target: &str,
        after: Option<&str>,
        limit: usize,
    ) -> Result<branching::Page<branching::Lock>> {
        self.rows(|conn| crate::turso::branching::locks(conn, target, after, limit))
    }
    /// Branches from the same point as a Flow whose first marker can be used again.
    pub fn peers(
        &self,
        flow: &str,
        after: Option<&str>,
        limit: usize,
        wanted: impl Fn(&str) -> bool,
    ) -> Result<branching::Page<String>> {
        self.rows(|conn| crate::turso::branching::peers(conn, flow, after, limit, wanted))
    }

    pub fn latest(&self, flow: &str) -> Result<Option<Viewpoint>> {
        self.settled()?
            .map_or(Ok(None), |database| database.latest(flow))
    }

    pub fn location(
        &self,
        flow: &str,
        viewpoint: &Viewpoint,
    ) -> Result<Option<crate::turso::Location>> {
        self.settled()?
            .map_or(Ok(None), |database| database.location(flow, viewpoint))
    }

    /// Where the Flow's latest marker is.
    pub fn place(&self, flow: &str) -> Result<event::Place> {
        self.settled()?
            .map_or_else(|| Ok(Default::default()), |database| database.place(flow))
    }

    pub fn expected(&self, flow: &str) -> Result<Viewpoint> {
        Ok(self
            .latest(flow)?
            .map_or_else(Viewpoint::first, |v| v.next()))
    }
}

pub struct Prepared {
    crc32c_base: u32,
    crc32c: u32,
    bytes: Vec<u8>,
    milestone: BigUint,
    parent: Option<String>,
    digest: String,
    view: Arc<crate::turso::cow::View>,
    kernel_view: Arc<crate::turso::cow::View>,
    auth_view: Option<Arc<crate::turso::cow::View>>,
    auth: Arc<Directory>,
    summary: Summary,
    spool: Spool,
    touched: Touched,
    feeds: Index,
    activity: BigUint,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Prefix {
    milestone: BigUint,
    coordinate: BigUint,
    crc32c: u32,
    digest: Option<String>,
    auth: Arc<Directory>,
    summary: Summary,
}
impl Prefix {
    pub fn auth(&self) -> &Arc<Directory> {
        &self.auth
    }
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
    pub(crate) view: Arc<crate::turso::cow::View>,
    pub(crate) kernel_view: Arc<crate::turso::cow::View>,
    pub(crate) auth_view: Option<Arc<crate::turso::cow::View>>,
    pub(crate) spool: Spool,
    pub(crate) touched: Touched,
    pub(crate) feeds: Index,
    pub(crate) activity: BigUint,
}

impl Snapshot {
    pub fn prefix(&self) -> &Prefix {
        &self.prefix
    }
    pub fn flow_revision(&self, flow: &str) -> Result<Option<uuid::Uuid>> {
        crate::turso::flow_revision(&self.view.connect()?, flow)
    }
    /// Count every row anew. Fails as `Damaged` unless they are those that events made.
    pub(crate) fn recount(&self) -> Result<()> {
        let expected = &self.prefix.summary;
        let views = [
            (crate::turso::ID, Some(&self.view)),
            (crate::kernel::ID, Some(&self.kernel_view)),
            (crate::auth::ID, self.auth_view.as_ref()),
        ];
        let mut views = views.into_iter().filter_map(|(id, view)| Some((id, view?)));
        let counted = views.try_fold(Summary::default(), |summary, (id, view)| {
            crate::turso::rows::summarize(summary, id, &view.connect()?)
        });
        match counted.context(Damaged)? == *expected {
            true => Ok(()),
            false => Err(Damaged.into()),
        }
    }
}
/// A server's own rows aren't those that events made, or can't be read. Only recovering
/// makes them right.
#[derive(Clone, Copy, Debug)]
pub struct Damaged;
impl std::fmt::Display for Damaged {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("this server's rows are not those of the Timeline")
    }
}
impl std::error::Error for Damaged {}
pub struct Stager {
    state: State,
}
impl Stager {
    pub fn prefix(&self) -> Prefix {
        self.state.prefix()
    }
    pub fn place(&self, flow: &str) -> Result<event::Place> {
        self.state.place(flow)
    }
    pub fn expected(&self, flow: &str) -> Result<Viewpoint> {
        self.state.expected(flow)
    }
    pub fn flow_revision(&self, flow: &str) -> Result<Option<uuid::Uuid>> {
        self.state.flow_revision(flow)
    }
    /// A Flow's latest Viewpoint, which is zero before its first marker, or `None` if there
    /// is no such Flow.
    pub fn known(&self, flow: &str) -> Result<Option<Viewpoint>> {
        let revision = self.state.flow_revision(flow)?;
        let latest = self.state.latest(flow)?.unwrap_or_default();
        Ok(revision.map(|_| latest))
    }
    pub fn compaction(&self, flow: &str) -> Result<crate::compaction::Progress> {
        self.state.compaction(flow)
    }
    pub fn origin(&self, flow: &str) -> Result<Option<branching::Origin>> {
        self.state.origin(flow)
    }
    pub fn prepare(&mut self, commands: Vec<event::FlowCommand>) -> Result<Prepared> {
        let draft = Draft::commits(commands, &self.state)?;
        self.prepare_batch(&draft)
    }
    /// How far the Basin itself has been compacted, by what is prepared.
    pub fn compacted(&self) -> Result<crate::kernel::compaction::Progress> {
        self.state.compacted()
    }
    pub fn poisoned(&self) -> bool {
        self.state.stopped
    }
    fn transaction<T>(&mut self, operation: impl FnOnce(&mut Self) -> Result<T>) -> Result<T> {
        ensure!(!self.state.stopped, "database group is poisoned");
        self.state.open()?;
        let prefix = self.state.prefix();
        let save = |database: &Option<Writer>| -> Result<_> {
            database.as_ref().map(Writer::savepoint).transpose()
        };
        let saved = [
            save(&self.state.database)?,
            save(&self.state.kernel_database)?,
            save(&self.state.auth_database)?,
        ];
        match operation(self) {
            Ok(value) => Ok(value),
            Err(error) => {
                self.state.stopped = true;
                // Reopen all of them before swapping any. Fresh sidecars discard local SQL commits,
                // partially checkpointed WALs, and engine caches together.
                let restored: Vec<_> = saved
                    .into_iter()
                    .map(|saved| saved.map(Writer::restore).transpose())
                    .collect::<Result<_>>()?;
                let [database, kernel, auth] = restored.try_into().ok().expect("three databases");
                self.state.recent.undo(&prefix.coordinate)?;
                self.state.database = database;
                self.state.kernel_database = kernel;
                self.state.auth_database = auth;
                self.state.auth = prefix.auth;
                self.state.summary = prefix.summary;
                self.state.milestone = prefix.milestone;
                self.state.coordinate = prefix.coordinate;
                self.state.crc32c = prefix.crc32c;
                self.state.head = prefix.digest;
                self.state.stopped = false;
                Err(error)
            }
        }
    }
    /// Change `default.turso` in an event of no command.
    #[cfg(test)]
    pub(crate) fn change(
        &mut self,
        change: impl FnOnce(&Arc<turso_core::Connection>) -> Result<()>,
    ) -> Result<Prepared> {
        self.transaction(|this| {
            let state = &mut this.state;
            let database = state.database.as_mut().unwrap();
            let changes = database.transaction(&state.milestone, change)?;
            this.seal(changes)
        })
    }
    /// Do this, and then fail.
    #[cfg(test)]
    pub(crate) fn fail(&mut self, operation: impl FnOnce(&mut Self) -> Result<()>) -> Result<()> {
        self.transaction(|this| {
            operation(this)?;
            anyhow::bail!("after every write")
        })
    }
    pub fn prepare_kernel(
        &mut self,
        operation: crate::kernel::Operation,
    ) -> Result<(Prepared, Viewpoint)> {
        self.transaction(|this| {
            let state = &mut this.state;
            let kernel = state.kernel_database.as_ref().unwrap();
            let viewpoint = crate::kernel::next(&kernel.rows())?;
            let at = crate::cleanup::now()?;
            let mut kernels = vec![];
            let upstream = &state.milestone + 1u8;
            let kernel = state.kernel_database.as_mut().unwrap();
            let companion = kernel.transaction(&state.milestone, |conn| {
                crate::turso::rows::decide(crate::kernel::ID, conn, |draft| {
                    use crate::kernel::{self, Operation};
                    match &operation {
                        Operation::Promote(change) => kernel::promotion::decide(draft, change),
                        Operation::Compact(step) => {
                            kernel::compaction::decide(draft, step, &upstream)
                        }
                        Operation::Reserve(graph) => {
                            ensure!(
                                graph.milestone.parse::<BigUint>()? <= state.milestone,
                                "backup prefix is not durable"
                            );
                            kernel::reserve(draft, graph, &viewpoint, &at)
                        }
                        Operation::Orders(change) => {
                            kernel::orders::decide(draft, change, &upstream)
                        }
                        Operation::Commit { command, etags } => {
                            ensure!(
                                command.graph.milestone.parse::<BigUint>()? < upstream,
                                "invalid backup prefix"
                            );
                            kernel::commit(draft, command, etags, &upstream, &at)
                        }
                    }
                })
            })?;
            let database = state.database.as_mut().unwrap();
            let mut changes = database.transaction(&state.milestone, |conn| match &operation {
                crate::kernel::Operation::Orders(change) => crate::archive::apply(conn, change),
                crate::kernel::Operation::Commit { .. } => {
                    ensure!(
                        crate::flow_orders::unfinished(conn)?.is_empty(),
                        "a backup before its BulkOrders"
                    );
                    Ok(())
                }
                _ => Ok(()),
            })?;
            if let crate::kernel::Operation::Commit { command, .. } = operation {
                kernels.push(command);
            }
            changes.then(companion)?;
            let rows = state.ingest_rows(changes)?;
            let bytes = event::FlowChunks::new(&[])?.finish(&rows, &kernels, &state.coordinate)?;
            let prepared = this.state.prepared(bytes)?;
            let mut prepared = this.advance(prepared)?;
            this.state.cover(&kernels)?;
            prepared.spool = this.state.spool.clone();
            prepared.feeds = this.state.recent.index();
            Ok((prepared, viewpoint))
        })
    }
    pub fn inspect_heap(&mut self, request: &mut crate::heap::Request) -> Result<()> {
        self.state.open()?;
        self.state.database.as_ref().unwrap().inspect_heap(request)
    }
    pub fn inspect_children(
        &mut self,
        edges: &std::collections::BTreeSet<String>,
        proofs: &mut crate::heap::Proofs,
    ) -> Result<()> {
        self.state.open()?;
        self.state
            .database
            .as_ref()
            .unwrap()
            .inspect_children(edges, proofs)
    }
    pub fn check_children(
        &mut self,
        edges: &std::collections::BTreeSet<String>,
        stated: &crate::heap::Stated,
        proofs: &crate::heap::Proofs,
    ) -> Result<Option<crate::heap::NodeError>> {
        self.state.open()?;
        self.state
            .database
            .as_ref()
            .unwrap()
            .check_children(edges, stated, proofs)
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
        self.state.open()?;
        let database = self.state.database.as_mut().unwrap();
        let changes = database.prepare_promotion(&self.state.milestone, &command)?;
        changes.map(|changes| self.seal(changes)).transpose()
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
        self.state.open()?;
        let database = self.state.database.as_mut().unwrap();
        let (captured, outcome) = database.prepare_heap(&self.state.milestone, request)?;
        let prepared = captured.map(|(_, changes)| self.seal(changes));
        Ok((prepared.transpose()?, outcome))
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
        self.state.open()?;
        let database = self.state.database.as_mut().unwrap();
        let changes = database.prepare_cleanup(&self.state.milestone, command)?;
        changes.map(|changes| self.seal(changes)).transpose()
    }
    /// Take a step of a Flow's compaction, if it has anything to do.
    pub fn prepare_compaction(
        &mut self,
        command: &crate::compaction::Command,
    ) -> Result<Option<Prepared>> {
        use crate::turso::compaction as rows;
        self.transaction(|this| {
            this.state.open()?;
            let database = this.state.database.as_mut().unwrap();
            if !rows::applies(database.connection(), command)? {
                return Ok(None);
            }
            let milestone = &this.state.milestone;
            let changes = database.transaction(milestone, |conn| rows::apply(conn, command))?;
            this.seal(changes).map(Some)
        })
    }
    /// Make a branch, or say why not.
    pub fn prepare_branch(
        &mut self,
        command: &branching::Command,
    ) -> Result<std::result::Result<(Prepared, branching::Made), branching::Refusal>> {
        use crate::turso::branching as rows;
        self.transaction(|this| {
            this.state.open()?;
            let recent = this.state.recent.index();
            let database = this.state.database.as_mut().unwrap();
            let made = match rows::decide(database.connection(), &recent, command)? {
                Ok(made) => made,
                Err(refusal) => return Ok(Err(refusal)),
            };
            let changes = database.transaction(&this.state.milestone, |conn| {
                rows::insert(conn, &command.destination, &made, &command.at)
            })?;
            let prepared = this.seal(changes)?;
            Ok(Ok((prepared, made)))
        })
    }
    /// Do what a draft of clients' commands has, in one event.
    pub fn prepare_batch(&mut self, draft: &Draft) -> Result<Prepared> {
        self.transaction(|this| {
            let prepared = this.state.prepare_draft(draft)?;
            this.advance(prepared)
        })
    }
    pub fn auth(&self) -> &Arc<Directory> {
        &self.state.auth
    }
    /// Change keys and grants, in an event of its own.
    pub fn prepare_change(&mut self, change: &Change) -> Result<Prepared> {
        self.transaction(|this| {
            let state = &mut this.state;
            state.auth.accepts(change)?;
            let database = state.database.as_mut().unwrap();
            let mut changes = database.transaction(&state.milestone, |_| Ok(()))?;
            let database = match &mut state.auth_database {
                Some(database) => database,
                none => none.insert(auth_genesis()?),
            };
            changes.then(database.transaction_at(&state.milestone + 1u8, |conn| {
                crate::turso::rows::decide(auth::ID, conn, |draft| auth::store(draft, change))
            })?)?;
            // However the next changes them.
            state.auth = Arc::new(Directory::open(database.snapshot()?.connect()?)?);
            let mut chunks = event::FlowChunks::new(&[])?;
            chunks.append_change(change)?;
            let bytes = state.finish(chunks, changes)?;
            let prepared = state.prepared(bytes)?;
            this.advance(prepared)
        })
    }
    /// Advance past an event of no command but these changes.
    fn seal(&mut self, changes: rows::Changes) -> Result<Prepared> {
        let bytes = self.state.finish(event::FlowChunks::new(&[])?, changes)?;
        let prepared = self.state.prepared(bytes)?;
        self.advance(prepared)
    }
    /// Advance past an event that the databases already include.
    fn advance(&mut self, prepared: Prepared) -> Result<Prepared> {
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
    let coordinate = event::coordinate(bytes)?;
    headers.insert("x-amz-meta-coordinate", coordinate.to_string().parse()?);
    let range = event::manifest_range(bytes)?;
    headers.insert(
        "x-amz-meta-manifest-range",
        format!("bytes={}-{}", range.start, range.end - 1).parse()?,
    );
    Ok(headers)
}

impl Prepared {
    /// Conditionally create the event. A server with an identity repeats the PUT
    /// until it knows the outcome, which is `Lost` if the event there is another's.
    async fn create(&self, bucket: &Site) -> Result<()> {
        let key = key(&self.milestone)?;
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
                match author(bucket, &key).await {
                    // An earlier attempt wrote it.
                    Ok(author) if author.endpoint.as_ref() == Some(&identity.endpoint) => {
                        return Ok(());
                    }
                    Ok(Author { endpoint, evicted }) => {
                        return Err(Lost {
                            leader: endpoint,
                            unknown: evicted,
                        }
                        .into());
                    }
                    // No later attempt finds anything else there.
                    Err(invalid) if invalid.is::<crate::sequence::InvalidEntry>() => {
                        return Err(invalid);
                    }
                    Err(unread) => error = unread,
                }
            }
            persistence.wait(&identity.health, &error).await;
        }
    }
    pub fn snapshot(&self) -> Snapshot {
        Snapshot {
            prefix: Prefix {
                milestone: self.milestone.clone(),
                coordinate: event::coordinate(&self.bytes).expect("prepared coordinate")
                    + event::coordinate_length(&self.bytes).expect("prepared length"),
                crc32c: self.crc32c,
                digest: Some(self.digest.clone()),
                auth: self.auth.clone(),
                summary: self.summary.clone(),
            },
            view: self.view.clone(),
            kernel_view: self.kernel_view.clone(),
            auth_view: self.auth_view.clone(),
            spool: self.spool.clone(),
            touched: self.touched.clone(),
            feeds: self.feeds.clone(),
            activity: self.activity.clone(),
        }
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
                && event::coordinate(&self.bytes)? == prefix.coordinate,
            "publication prefix mismatch"
        );
        self.create(bucket).await?;
        let bytes = self.bytes;
        Ok((
            Prefix {
                milestone: self.milestone,
                coordinate: event::coordinate(&bytes)? + event::coordinate_length(&bytes)?,
                crc32c: self.crc32c,
                digest: Some(self.digest),
                auth: self.auth,
                summary: self.summary,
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
            auth: self.auth.clone(),
            summary: self.summary.clone(),
        }
    }
    /// See to it that there are databases.
    pub fn open(&mut self) -> Result<()> {
        use crate::{kernel, turso};
        for (database, name, schema) in [
            (&mut self.database, turso::ID, turso::SCHEMA),
            (&mut self.kernel_database, kernel::ID, &kernel::schema()),
        ] {
            if database.is_none() {
                *database = Some(Writer::genesis(name, schema)?);
            }
        }
        Ok(())
    }
    pub fn snapshot(&mut self) -> Result<Option<Snapshot>> {
        if self.milestone == 0u8.into() {
            return Ok(None);
        }
        let database = self.settled()?.context("no database")?;
        let kernel = self.kernel_database.as_ref().context("no database")?;
        let auth = self.auth_database.as_ref();
        Ok(Some(Snapshot {
            prefix: self.prefix(),
            view: database.snapshot()?,
            kernel_view: kernel.snapshot()?,
            auth_view: auth.map(Writer::snapshot).transpose()?,
            // Another event may have been prepared here, and dropped.
            spool: self.spool.until(&self.coordinate),
            touched: self.touched.clone(),
            feeds: self.recent.index(),
            activity: crate::kernel::activity(&kernel.rows())?,
        }))
    }
    pub fn into_stager(self) -> Stager {
        Stager { state: self }
    }
    /// Forget events that these backups cover.
    fn cover(&mut self, backups: &[crate::kernel::Commit]) -> Result<()> {
        if let Some(last) = backups.last() {
            let coordinate = last.graph.coordinate.parse()?;
            self.spool.covered(&coordinate);
            self.recent.covered(&coordinate);
        }
        Ok(())
    }
    /// The next event, of `chunks` and what they change.
    pub(crate) fn finish(
        &mut self,
        chunks: event::FlowChunks,
        mut changes: rows::Changes,
    ) -> Result<Vec<u8>> {
        let activity = (&self.milestone + 1u8).to_string();
        let kernel = self.kernel_database.as_mut().unwrap();
        changes.then(kernel.transaction(&self.milestone, |conn| {
            crate::turso::rows::decide(crate::kernel::ID, conn, |draft| {
                crate::kernel::be_active(draft, &activity)
            })
        })?)?;
        let rows = self.ingest_rows(changes)?;
        chunks.finish(&rows, &[], &self.coordinate)
    }
    /// The next event's `ingestrows`.
    fn ingest_rows(&mut self, changes: rows::Changes) -> Result<Vec<u8>> {
        let after = self.summary.after(&changes)?;
        let event = rows::Event {
            milestone: &self.milestone + 1u8,
            parent: self.head.clone(),
            changes,
        };
        let bytes = event.encode(&after)?;
        self.summary = after;
        Ok(bytes)
    }
    fn prepare_draft(&mut self, draft: &Draft) -> Result<Prepared> {
        ensure!(!draft.commands().is_empty(), "empty command batch");
        let milestone = &self.milestone + 1u8;
        key(&milestone)?;
        ensure!(
            self.milestone == 0u8.into() || self.head.is_some(),
            "missing predecessor event digest"
        );
        self.open()?;
        let mut chunks = event::FlowChunks::new(&[])?;
        let mut starts = vec![];
        for command in draft.commands() {
            starts.push(chunks.append_command(command)?);
        }
        let entries = draft.entries(&self.coordinate, &starts);
        let mut recent = std::mem::take(&mut self.recent);
        let done = beside(&mut recent, &entries, |_| {
            let database = self.database.as_mut().unwrap();
            let changes = database.prepare_batch(&self.milestone, draft, chunks.ranges())?;
            self.finish(chunks, changes)
        });
        self.recent = recent;
        let mut prepared = self.prepared(done?)?;
        let appended = draft.appended().cloned();
        self.touched.put(&milestone, appended.collect());
        prepared.touched = self.touched.clone();
        Ok(prepared)
    }
    /// The next event, with the databases as they are after it.
    fn prepared(&mut self, bytes: Vec<u8>) -> Result<Prepared> {
        let milestone = &self.milestone + 1u8;
        self.spool
            .put(&self.coordinate, event::coordinate_bytes(&bytes)?)?;
        self.touched.put(&milestone, Default::default());
        let kernel = self.kernel_database.as_ref().unwrap();
        let auth = self.auth_database.as_ref();
        let prepared = Prepared {
            crc32c_base: self.crc32c,
            crc32c: crate::checksum::event(self.crc32c, &bytes)?,
            milestone,
            parent: self.head.clone(),
            digest: event::entry_digest(&bytes)?,
            bytes,
            view: self.database.as_ref().unwrap().snapshot()?,
            kernel_view: kernel.snapshot()?,
            auth_view: auth.map(Writer::snapshot).transpose()?,
            spool: self.spool.clone(),
            touched: self.touched.clone(),
            feeds: self.recent.index(),
            auth: self.auth.clone(),
            summary: self.summary.clone(),
            activity: crate::kernel::activity(&kernel.rows())?,
        };
        // That its rows are all that changed takes long to see.
        #[cfg(test)]
        prepared.snapshot().recount().unwrap();
        Ok(prepared)
    }
    /// Replay the next event, or change nothing.
    pub fn apply_entry(&mut self, milestone: BigUint, bytes: &[u8]) -> Result<()> {
        let applied = self.apply_event(milestone, bytes);
        if applied.is_err() {
            self.recent.undo(&self.coordinate)?;
        }
        applied
    }
    fn apply_event(&mut self, milestone: BigUint, bytes: &[u8]) -> Result<()> {
        ensure!(milestone == &self.milestone + 1u8, "Timeline Milestone gap");
        ensure!(
            event::coordinate(bytes)? == self.coordinate,
            "Timeline byte coordinate gap"
        );
        // Whoever prepared an event that isn't published can't go on with another.
        self.settled()?;
        let crc32c = crate::checksum::event(self.crc32c, bytes)?;
        self.spool
            .put(&self.coordinate, event::coordinate_bytes(bytes)?)?;
        let ranges = event::blob_ranges(bytes)?;
        let event::Entry {
            commands,
            kernels,
            change,
            rows,
        } = event::decode_entry(bytes)?;
        let (rows, summary) = rows::Event::decode(&rows, &self.summary)?;
        ensure!(
            rows.milestone == milestone && rows.parent == self.head,
            "rows of another event"
        );
        let (starts, commands): (Vec<_>, _) = commands.into_iter().unzip();
        let draft = Draft::replay(commands, self)?;
        let entries = draft.entries(&self.coordinate, &starts);
        let flows = draft.appended().cloned().collect();
        let checks = Checks {
            milestone: &milestone,
            draft: &draft,
            ranges: &ranges,
            kernels: &kernels,
            change: change.as_ref(),
        };
        let mut recent = std::mem::take(&mut self.recent);
        let done = beside(&mut recent, &entries, |indexed| {
            self.ingest(&rows.changes, checks, indexed)
        });
        self.recent = recent;
        done?;
        self.summary = summary;
        #[cfg(test)]
        assert_eq!(self.count_rows()?, self.summary, "rows that no event has");
        self.milestone = milestone;
        self.crc32c = crc32c;
        self.coordinate += event::coordinate_length(bytes)?;
        self.head = Some(event::entry_digest(bytes)?);
        self.touched.put(&self.milestone, flows);
        self.cover(&kernels)
    }
}

/// What an event says of itself, that its rows have to agree with.
struct Checks<'a> {
    milestone: &'a BigUint,
    draft: &'a Draft,
    ranges: &'a [event::BlobRange],
    kernels: &'a [crate::kernel::Commit],
    change: Option<&'a Change>,
}
impl Checks<'_> {
    /// Check what the event makes of its databases, before anyone else can read it.
    fn hold(&self, databases: &[&mut Writer], auth: &Directory) -> Result<()> {
        self.draft.verify(databases[0])?;
        validate_locations(databases[0], self.milestone, self.ranges)?;
        for command in self.kernels {
            let vp = Viewpoint::parse(&command.viewpoint)?;
            let index = crate::kernel::roots::Index::get(&databases[1].rows(), &vp)?;
            let stated = crate::kernel::roots::Index::from_command(command, self.milestone)?;
            ensure!(index == Some(stated), "recovered commitkernel mismatch");
        }
        if let Some(change) = self.change {
            let after = Directory::open(databases[2].connection().clone())?;
            ensure!(
                after.milestone == *self.milestone && auth.led_to(change, &after)?,
                "recovered auth state mismatch"
            );
        }
        Ok(())
    }
}

impl State {
    /// Change the rows as an event did in each database, or if it doesn't hold in none.
    fn ingest(&mut self, changes: &rows::Changes, checks: Checks, indexed: Indexed) -> Result<()> {
        self.open()?;
        let first = checks.change.is_some() && self.auth_database.is_none();
        if first {
            self.auth_database = Some(auth_genesis()?);
        }
        let done = self.ingest_together(changes, checks, indexed);
        if first && done.is_err() {
            self.auth_database = None;
        }
        done
    }
    fn ingest_together(
        &mut self,
        changes: &rows::Changes,
        checks: Checks,
        indexed: Indexed,
    ) -> Result<()> {
        let auth = self.auth_database.as_mut();
        let mut databases: Vec<_> = [&mut self.database, &mut self.kernel_database]
            .into_iter()
            .flatten()
            .chain(auth.filter(|_| checks.change.is_some()))
            .collect();
        crate::turso::rows::validate(changes, &databases)?;
        let made = (databases.iter())
            .try_for_each(|database| database.follow(checks.milestone, changes))
            .and_then(|()| checks.hold(&databases, &self.auth))
            .and_then(|()| indexed());
        if made.is_err() {
            databases.iter().for_each(|database| database.undo());
            return made;
        }
        // If one can't keep them, another may have.
        self.stopped = true;
        for database in &mut databases {
            database.keep(checks.milestone, changes.rows.len())?;
        }
        if checks.change.is_some() {
            self.auth = Arc::new(Directory::open(databases[2].snapshot()?.connect()?)?);
        }
        self.stopped = false;
        Ok(())
    }
    /// Count every row, as its databases have them.
    pub(crate) fn summarized(mut self) -> Result<Self> {
        self.summary = self.count_rows()?;
        Ok(self)
    }
    fn count_rows(&self) -> Result<Summary> {
        let databases = [&self.database, &self.kernel_database, &self.auth_database];
        let mut summary = Summary::default();
        // One that no event has changed has only what the next will say.
        let known = databases.into_iter().flatten().filter(|it| !it.is_new());
        for it in known {
            summary = crate::turso::rows::summarize(summary, it.name(), it.connection())?;
        }
        Ok(summary)
    }
}

/// What a batch is decided against.
impl Before for State {
    fn place(&self, flow: &str) -> Result<event::Place> {
        self.place(flow)
    }
    fn tail(&self, flow: &str) -> Result<Option<crate::deltaflow::Row>> {
        self.flow(flow)
    }
    fn is_branch(&self, flow: &str) -> Result<bool> {
        Ok(self.origin(flow)?.is_some())
    }
    fn strength(&self, flow: &str, event: &BigUint) -> Result<Vec<u8>> {
        let recent = self.recent.index();
        self.rows(|conn| crate::flow_orders::strength_since(conn, &recent, flow, event))
    }
}
impl Before for Stager {
    fn place(&self, flow: &str) -> Result<event::Place> {
        self.state.place(flow)
    }
    fn tail(&self, flow: &str) -> Result<Option<crate::deltaflow::Row>> {
        self.state.flow(flow)
    }
    fn is_branch(&self, flow: &str) -> Result<bool> {
        Before::is_branch(&self.state, flow)
    }
    fn strength(&self, flow: &str, event: &BigUint) -> Result<Vec<u8>> {
        self.state.strength(flow, event)
    }
}

/// Waits until the index of recent events has the next one.
type Indexed<'a> = &'a mut dyn FnMut() -> Result<()>;
/// Do `main` as `recent` takes `entries`, if any. Either may fail both, so if `main` can't be
/// undone, it has to wait before it ends.
fn beside<T>(
    recent: &mut Recent,
    entries: &[feeds::Entry],
    main: impl FnOnce(Indexed) -> Result<T>,
) -> Result<T> {
    if entries.is_empty() {
        return main(&mut || Ok(()));
    }
    std::thread::scope(|scope| {
        let mut adding = Some(scope.spawn(|| recent.add(entries)));
        let mut indexed = || match adding.take() {
            Some(adding) => adding
                .join()
                .map_err(|_| anyhow::anyhow!("indexing recent events panicked"))?,
            None => Ok(()),
        };
        let done = main(&mut indexed);
        indexed().and(done)
    })
}
fn auth_genesis() -> Result<Writer> {
    Writer::genesis(auth::ID, auth::SCHEMA)
}
fn validate_locations(
    state: &crate::turso::State,
    milestone: &BigUint,
    ranges: &[event::BlobRange],
) -> Result<()> {
    for range in ranges {
        ensure!(
            state.location(&range.flow, &range.viewpoint)?
                == Some(crate::turso::Location {
                    upstream: milestone.clone(),
                    offset: range.offset,
                    length: range.length,
                    sha384: range.sha384.clone(),
                    covers: range.covers.clone(),
                    leases: range.leases.clone(),
                }),
            "recovered marker location disagrees with encoded blob"
        );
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
    crate::object_read::exists(bucket, &key(milestone)?).await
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
        recovery: config,
        ..Default::default()
    };
    advance(bucket, &mut state).await?;
    // Reading every row takes long.
    if cfg!(debug_assertions) {
        assert_eq!(state.count_rows()?, state.summary, "rows that no event has");
    }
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
    // Which backup the last try began from, and what it found gone.
    let mut last = None;
    loop {
        let anchor = crate::epilogue::latest_checkpoint(bucket).await?;
        let from = anchor.as_ref().map(|anchor| anchor.viewpoint.clone());
        // It may have been compacted meanwhile, once a later backup was there.
        if let Some((tried, error)) = last
            && from <= tried
        {
            return Err(error);
        }
        match advance_from(bucket, state, anchor).await {
            Err(error) if error.is::<crate::sequence::Evicted>() => {
                tracing::info!(error = format!("{error:#}"), "looking for a later backup");
                last = Some((from, error));
            }
            result => return result,
        }
    }
}
async fn advance_from(
    bucket: &Site,
    state: &mut State,
    mut anchor: Option<crate::epilogue::Checkpoint>,
) -> Result<()> {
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
        let (page, status) = crate::object_read::list(bucket, PREFIX, None, 1).await?;
        ensure!(status == 200, "Timeline LIST returned HTTP {status}");
        let Some(object) = page.contents.first() else {
            return Ok(());
        };
        let milestone = from_key(&object.key)?;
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

/// A database as a backup of `view` has it.
#[cfg(test)]
fn loaded(view: &Arc<crate::turso::cow::View>) -> Result<Writer> {
    let name = std::path::Path::new(view.path()).file_name().unwrap();
    let name = name.to_str().unwrap();
    Writer::resume(crate::turso::State::named(name, &view.image()?)?)
}

#[cfg(test)]
mod tests {
    use super::*;
    use proptest::prelude::*;
    use std::collections::BTreeMap;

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
            assert_eq!(&key(&milestone)?, expected);
            assert_eq!(from_key(expected)?, milestone);
        }
        for bad in &vectors.invalid_keys {
            assert!(from_key(bad).is_err(), "{bad}");
        }
        assert!(key(&0u8.into()).is_err());
        assert!(key(&(BigUint::from(1u8) << 4096usize)).is_err());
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
            let key = |m| key(m).unwrap();
            prop_assert_eq!(from_key(&key(&a)).unwrap(), a.clone());
            prop_assert_eq!(key(&a).cmp(&key(&b)), b.cmp(&a));
        }
    }
    fn marker(viewpoint: &str) -> event::Marker {
        use sha2::{Digest, Sha384};
        event::Marker {
            leases: None,
            covers: "0".into(),
            context: Default::default(),
            edges: Default::default(),
            verified: Default::default(),
            viewpoint: viewpoint.into(),
            sha384: format!("{:x}", Sha384::digest([])),
            blob: vec![],
        }
    }

    #[test]
    fn pinned_backup_prefixes_recover_the_same_state_as_genesis_replay() -> Result<()> {
        let mut producer = State::default().into_stager();
        let mut full = State::default();
        let mut entries = Vec::new();
        let mut checkpoints = Vec::new();
        for n in 0..48u32 {
            let commands = (0..24)
                .map(|i| event::FlowCommand {
                    markers: BTreeMap::from([(
                        format!("flow-{i}-{}", "x".repeat(140)),
                        marker(&(n + 1).to_string()),
                    )]),
                })
                .collect();
            let prepared = producer.prepare(commands)?;
            full.apply_entry((n + 1).into(), prepared.bytes())?;
            let snapshot = prepared.snapshot();
            if [0, 4, 16, 32, 47].contains(&n) {
                checkpoints.push(snapshot.clone());
            }
            entries.push(prepared.bytes().to_vec());
        }
        // Pins outlive many more checkpoints, with page growth and repeated updates.
        for snapshot in checkpoints {
            let image = snapshot.view.image()?;
            let (mut file, digest) = snapshot.view.export()?;
            let mut exported = vec![];
            std::io::Seek::rewind(&mut file)?;
            std::io::Read::read_to_end(&mut file, &mut exported)?;
            assert_eq!(exported, image);
            assert_eq!(digest, event::digest(&image));
            let mut recovered = State {
                milestone: snapshot.prefix.milestone.clone(),
                coordinate: snapshot.prefix.coordinate.clone(),
                crc32c: snapshot.prefix.crc32c,
                head: snapshot.prefix.digest.clone(),
                database: Some(loaded(&snapshot.view)?),
                kernel_database: Some(loaded(&snapshot.kernel_view)?),
                ..Default::default()
            }
            .summarized()?;
            let start: usize = recovered.milestone.to_string().parse()?;
            for (i, bytes) in entries.iter().enumerate().skip(start) {
                recovered.apply_entry((i + 1).into(), bytes)?;
            }
            assert_eq!(recovered.prefix(), full.prefix());
        }
        Ok(())
    }

    #[test]
    fn a_follower_that_leads_goes_on_in_its_files() -> Result<()> {
        let files = |snapshot: &Snapshot| -> Vec<_> {
            [&snapshot.view, &snapshot.kernel_view]
                .map(|v| v.path().to_owned())
                .into()
        };
        let mut leader = State::default().into_stager();
        let mut follower = State::default();
        let mut seen = std::collections::BTreeSet::new();
        for n in 0..4u32 {
            let event = leader.prepare(vec![event::FlowCommand {
                markers: BTreeMap::from([("flow".into(), marker(&(n + 1).to_string()))]),
            }])?;
            follower.apply_entry((n + 1).into(), event.bytes())?;
            seen.insert(files(&follower.snapshot()?.unwrap()));
        }
        let mut follower = follower.into_stager();
        let next = vec![event::FlowCommand {
            markers: BTreeMap::from([("flow".into(), marker("5"))]),
        }];
        let event = follower.prepare(next)?;
        seen.insert(files(&event.snapshot()));
        assert_eq!(seen.len(), 1, "a database was copied to another file");
        // The former leader follows, then leads again.
        leader.state.apply_entry(5u8.into(), event.bytes())?;
        let event = leader.prepare(vec![event::FlowCommand {
            markers: BTreeMap::from([("flow".into(), marker("6"))]),
        }])?;
        follower.state.apply_entry(6u8.into(), event.bytes())?;
        assert_eq!(leader.prefix(), follower.prefix());
        Ok(())
    }

    #[test]
    fn staged_batches_link_before_publication_and_settle_only_at_the_same_prefix() -> Result<()> {
        let committed = State::default().prefix();
        let mut stager = State::default().into_stager();
        let first = stager.prepare(vec![event::FlowCommand {
            markers: BTreeMap::from([("flow".into(), marker("1"))]),
        }])?;
        assert_eq!(stager.expected("flow")?, Viewpoint::parse("2")?);
        let second = stager.prepare(vec![event::FlowCommand {
            markers: BTreeMap::from([("flow".into(), marker("2"))]),
        }])?;
        assert_eq!(second.parent, Some(event::entry_digest(first.bytes())?));
        assert_eq!(second.milestone(), &BigUint::from(2u8));
        let mut recovered = State::default();
        recovered.apply_entry(1u8.into(), first.bytes())?;
        assert_ne!(stager.prefix(), recovered.prefix());
        recovered.apply_entry(2u8.into(), second.bytes())?;
        let settled = stager.into_settled(&recovered.prefix())?;
        assert_eq!(settled.latest("flow")?, Some(Viewpoint::parse("2")?));
        assert!(settled.into_stager().into_settled(&committed).is_err());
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
    use std::collections::BTreeMap;
    /// A server that repeats uncertain writes gives up at once where nothing can be published.
    #[test]
    fn an_invalid_entry_ends_publication() -> Result<()> {
        let runtime = tokio::runtime::Runtime::new()?;
        // The bucket is remembered as unusable, so no other test may have one of this name.
        let (fake, gates) = crate::fake_s3::Fake::start(&runtime, &[], &["invalid-entry"]);
        let mut site = Site::new(&fake.bucket(&gates["invalid-entry"].0));
        site.identity = Some(crate::follower::Identity {
            endpoint: "a".repeat(64),
            health: Default::default(),
        });
        let state = State::default();
        let prefix = state.prefix();
        let mut stager = state.into_stager();
        let created = crate::batch::tests::create(&mut stager, &["f"])?;
        fake.store().place(key(created.milestone())?, vec![]);
        let published = runtime.block_on(async {
            let publish = created.publish(&site, &prefix);
            tokio::time::timeout(std::time::Duration::from_secs(20), publish).await
        });
        let error = published
            .context("it goes on")?
            .err()
            .context("published")?;
        assert!(error.is::<crate::sequence::InvalidEntry>(), "{error:#}");
        Ok(())
    }
    fn command(viewpoint: &str) -> event::FlowCommand {
        event::FlowCommand {
            markers: BTreeMap::from([(
                "group".into(),
                event::Marker {
                    leases: None,
                    covers: "0".into(),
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
            let first = stager.prepare(vec![command("1")])?;
            let prefix = stager.prefix();
            let primary = stager.state.database.as_ref().unwrap().snapshot()?;
            let kernel = stager.state.kernel_database.as_ref().unwrap().snapshot()?;
            let a = primary.image()?;
            let b = kernel.image()?;
            let failure: Result<()> = stager.transaction(|this| {
                let s = &mut this.state;
                let (first, second) = if reverse {
                    (
                        s.kernel_database.as_mut().unwrap(),
                        s.database.as_mut().unwrap(),
                    )
                } else {
                    (
                        s.database.as_mut().unwrap(),
                        s.kernel_database.as_mut().unwrap(),
                    )
                };
                if phase == 0 {
                    first.transaction(&s.milestone, |conn| {
                        conn.execute("UPDATE basin SET milestone='2'; COMMIT")?;
                        anyhow::bail!("after primary COMMIT, before checkpoint")
                    })?;
                } else {
                    first.transaction(&s.milestone, |_| Ok(()))?;
                    second.transaction(&s.milestone, |conn| {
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
            assert_eq!(stager.state.database.as_ref().unwrap().image()?, a);
            assert_eq!(stager.state.kernel_database.as_ref().unwrap().image()?, b);
            assert_eq!(primary.image()?, a);
            assert_eq!(kernel.image()?, b);
            // The earlier prepared group is preserved; the rejected group consumes no position.
            let second = stager.prepare(vec![command("2")])?;
            let mut recovered = State::default();
            recovered.apply_entry(1u8.into(), first.bytes())?;
            recovered.apply_entry(2u8.into(), second.bytes())?;
            assert_eq!(recovered.latest("group")?.unwrap().decimal(), "2");
            assert_eq!(recovered.prefix(), stager.prefix());
        }
        Ok(())
    }
    #[test]
    fn checkpoint_io_failure_restores_the_pair_and_reopens_clean_sidecars() -> Result<()> {
        let mut stager = State::default().into_stager();
        stager.prepare(vec![command("1")])?;
        let prefix = stager.prefix();
        let before = stager.state.database.as_ref().unwrap().image()?;
        let companion = stager.state.kernel_database.as_ref().unwrap().image()?;
        let failure: Result<()> = stager.transaction(|this| {
            let state = &mut this.state;
            state.database.as_ref().unwrap().fail_checkpoint_after(1);
            state
                .database
                .as_mut()
                .unwrap()
                .transaction(&state.milestone, |conn| {
                    for n in 0..500 {
                        conn.execute(format!(
                            "INSERT INTO flows(id,viewpoint) VALUES ('growth-{n}-{}','1')",
                            "x".repeat(128)
                        ))?;
                    }
                    Ok(())
                })?;
            Ok(())
        });
        let failure = failure.unwrap_err().to_string();
        assert!(failure.contains("injected"), "{failure}");
        assert_eq!(stager.prefix(), prefix);
        assert!(!stager.poisoned());
        assert_eq!(stager.state.database.as_ref().unwrap().image()?, before);
        assert_eq!(
            stager.state.kernel_database.as_ref().unwrap().image()?,
            companion
        );
        stager.prepare(vec![command("2")])?;
        Ok(())
    }
    /// A deltaflow event that is rolled back, or refused by whoever replays it, leaves
    /// none of its Flows' events behind for readers, and the right one still applies.
    #[test]
    fn failed_events_leave_nothing_to_read() -> Result<()> {
        use crate::deltaflow::{Append, Position, Request, encode};
        const FLOW: &str = "flow";
        let event = |n: u8| crate::envbuf::nest(&crate::envbuf::wrap(&[n])?);
        // The Flow's `n`th event, by whoever has those before it, with this content.
        let draft = |stager: &mut Stager, n: u8, content: u8| {
            let at = Position {
                milestone: (n - 1).into(),
                update: vec![n - 1; (n > 1).into()],
            };
            let append = Append {
                at,
                update: vec![content],
                events: vec![event(content)?],
                ..Default::default()
            };
            let request = encode(&BTreeMap::from([(FLOW.into(), append)]))?;
            let mut draft = Draft::default();
            draft.append(Request::decode(request)?, stager)?;
            Ok::<_, anyhow::Error>(draft)
        };
        let recent = |state: &mut State| {
            let snapshot = state.snapshot()?.context("no snapshot")?;
            let mut found = vec![];
            let zero = BigUint::ZERO;
            snapshot
                .feeds
                .walk(&snapshot.spool, FLOW, &zero, usize::MAX, |event| {
                    assert_eq!(event.piece.read()?, event.bytes);
                    found.push(event.update.to_vec());
                    Ok(true)
                })?;
            Ok::<_, anyhow::Error>(found)
        };

        let mut leader = State::default().into_stager();
        let created = crate::batch::tests::create(&mut leader, &[FLOW])?;
        let first = draft(&mut leader, 1, 1)?;
        let first = leader.prepare_batch(&first)?;
        let second = draft(&mut leader, 2, 2)?;
        let failed = leader.fail(|this| this.prepare_batch(&second).map(drop));
        assert!(failed.is_err() && !leader.poisoned());
        assert_eq!(recent(&mut leader.state)?, [[1]]);
        let second = leader.prepare_batch(&second)?;
        assert_eq!(recent(&mut leader.state)?, [[1], [2]]);

        let begun = || {
            let mut state = State::default();
            state.apply_entry(1u8.into(), created.bytes())?;
            state.apply_entry(2u8.into(), first.bytes())?;
            anyhow::Ok(state)
        };
        let mut follower = begun()?;
        // One whose rows record another event than its deltaflow has.
        let other = begun()?;
        let rows = event::decode_entry(second.bytes())?.rows;
        let mut chunks = event::FlowChunks::new(&[])?;
        let another = draft(&mut other.into_stager(), 2, 3)?;
        chunks.append_command(&another.commands()[0])?;
        let bad = chunks.finish(&rows, &[], &follower.coordinate)?;
        assert!(follower.apply_entry(3u8.into(), &bad).is_err());
        assert_eq!(recent(&mut follower)?, [[1]]);
        follower.apply_entry(3u8.into(), second.bytes())?;
        assert_eq!(recent(&mut follower)?, [[1], [2]]);
        Ok(())
    }
    #[test]
    fn an_empty_live_observer_can_adopt_the_first_database_group() -> Result<()> {
        let mut observer = State::default();
        observer.open()?;
        let first = State::default().into_stager().prepare(vec![command("1")])?;
        observer.apply_entry(1u8.into(), first.bytes())?;
        assert_eq!(observer.latest("group")?.unwrap().decimal(), "1");
        assert_eq!(observer.kernel_database.as_ref().unwrap().milestone()?, "1");
        Ok(())
    }
    /// An event that doesn't hold in one database changes none of them, nor how the right one applies.
    #[test]
    fn a_refused_event_changes_no_database() -> Result<()> {
        let mut stager = State::default().into_stager();
        let mut state = State::default();
        let first = stager.prepare(vec![command("1")])?;
        let second = stager.prepare(vec![command("2")])?;
        for (milestone, event) in (1u8..).zip([&first, &second]) {
            let prefix = state.prefix();
            let entry = event::decode_entry(event.bytes())?;
            let (rows, _) = rows::Event::decode(&entry.rows, &state.summary)?;
            // What only `kernel.turso` refuses, after `default.turso` has taken its rows.
            let mut bad = rows.clone();
            let kernel = (20, vec![rows::Value::Int(1)]);
            let (_, new) = bad.changes.rows.remove(&kernel).unwrap();
            let kernel = (20, vec![rows::Value::Int(2)]);
            bad.changes.rows.insert(kernel, (None, new));
            let mut chunks = event::FlowChunks::new(&[])?;
            for (_, command) in &entry.commands {
                chunks.append_command(command)?;
            }
            let bad = bad.encode(&state.summary.after(&bad.changes)?)?;
            let bad = chunks.finish(&bad, &[], &prefix.coordinate)?;
            assert!(state.apply_entry(milestone.into(), &bad).is_err());
            assert_eq!(state.prefix(), prefix);
            assert_eq!(state.count_rows()?, state.summary);
            state.apply_entry(milestone.into(), event.bytes())?;
        }
        assert_eq!(state.prefix(), stager.prefix());
        Ok(())
    }
    /// An event that the index of recent events can't take changes nothing, and can be replayed
    /// again.
    #[test]
    fn an_event_without_its_index_changes_no_database() -> Result<()> {
        use crate::deltaflow::{Append, Request, encode};
        let mut stager = State::default().into_stager();
        let created = crate::batch::tests::create(&mut stager, &["a"])?;
        let mut state = State::default();
        state.apply_entry(1u8.into(), created.bytes())?;
        let append = Append {
            update: b"id".to_vec(),
            events: vec![crate::envbuf::nest(&crate::envbuf::wrap(b"event")?)?],
            ..Default::default()
        };
        let request = Request::decode(encode(&BTreeMap::from([("a".into(), append)]))?)?;
        let mut draft = Draft::default();
        assert_eq!(
            draft.append(request, &stager)?,
            crate::batch::Verdict::Accepted
        );
        let event = stager.prepare_batch(&draft)?;

        let prefix = state.prefix();
        // The index has it already, as it never does.
        let entries = draft.entries(&state.coordinate, &[0]);
        state.recent.add(&entries)?;
        assert!(state.apply_entry(2u8.into(), event.bytes()).is_err());
        assert_eq!(state.prefix(), prefix);
        assert_eq!(state.count_rows()?, state.summary);
        state.apply_entry(2u8.into(), event.bytes())?;
        assert_eq!(state.prefix(), stager.prefix());
        Ok(())
    }
    /// A server's state, but at a later Milestone, and with other rows than its events made.
    fn altered(stager: &Stager, milestone: &BigUint, sql: &str) -> Result<State> {
        let alter = |database: &Option<Writer>, sql: &str| -> Result<Option<Writer>> {
            let mut database = loaded(&database.as_ref().unwrap().snapshot()?)?;
            database.transaction_at(milestone.clone(), |conn| Ok(conn.execute(sql)?))?;
            Ok(Some(database))
        };
        let prefix = stager.prefix();
        Ok(State {
            database: alter(&stager.state.database, sql)?,
            kernel_database: alter(&stager.state.kernel_database, "")?,
            milestone: milestone.clone(),
            summary: prefix.summary,
            head: prefix.digest,
            coordinate: prefix.coordinate,
            crc32c: prefix.crc32c,
            ..State::default()
        })
    }
    /// A server whose rows aren't those that its events made can't go on as if they were.
    #[test]
    fn altered_rows_refuse_the_next_event_that_changes_them() -> Result<()> {
        let mut stager = State::default().into_stager();
        stager.prepare(vec![command("1")])?;
        let now = 2u8.into();
        let mut leader = altered(&stager, &now, "")?.into_stager();
        let mut same = altered(&stager, &now, "")?;
        // Of a row that changes, its other fields have to be the same too.
        let sql = "UPDATE flows SET revision='another'";
        let mut other = altered(&stager, &now, sql)?;
        let event = leader.prepare(vec![command("2")])?.bytes().to_vec();
        same.apply_entry(3u8.into(), &event)?;
        let refused = other.apply_entry(3u8.into(), &event).unwrap_err();
        assert!(
            format!("{refused:#}").contains("another row"),
            "{refused:#}"
        );
        assert_eq!(other.milestone, now);
        Ok(())
    }
    #[test]
    fn counters_pass_what_machines_count_to() -> Result<()> {
        let mut stager = State::default().into_stager();
        stager.prepare(vec![command("1")])?;
        let huge = BigUint::from(1u8) << 256usize;
        let place = lexidecimal::encode(&huge.clone().into());
        let sql = format!(
            "UPDATE flows SET viewpoint='{huge}'; UPDATE marker_ranges SET downstream='{place}', upstream='{place}'"
        );
        let [leader, mut follower] =
            [(); 2].map(|()| altered(&stager, &huge, &sql).unwrap().summarized().unwrap());
        let mut leader = leader.into_stager();
        let next = &huge + 1u8;
        let event = leader.prepare(vec![command(&next.to_string())])?;
        follower.apply_entry(next.clone(), event.bytes())?;
        assert_eq!(follower.prefix(), leader.prefix());
        assert_eq!(follower.count_rows()?, follower.summary);
        let database = follower.database.as_ref().unwrap();
        let latest = database.latest("group")?.unwrap();
        let next = next.to_string();
        assert_eq!([database.milestone()?, latest.decimal()], [&*next, &*next]);
        let found = database.location("group", &latest)?.unwrap();
        assert_eq!(found.upstream.to_string(), next);
        let blob = found.offset as usize..(found.offset + found.length) as usize;
        assert_eq!(event.bytes()[blob], [42]);
        Ok(())
    }
    #[test]
    fn kernel_reservations_commits_and_both_change_feeds_recover() -> Result<()> {
        let mut stager = State::default().into_stager();
        let first = stager.prepare(vec![command("1")])?;
        let snapshot = first.snapshot();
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
                        snapshot.kernel_view.image()?.len() as u64,
                        event::digest(&snapshot.kernel_view.image()?),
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
            committed.snapshot().activity,
            snapshot.activity,
            "backup bookkeeping must not trigger itself"
        );
        let mut recovered = State::default();
        for (i, event) in [&first, &reserved, &committed].into_iter().enumerate() {
            recovered.apply_entry((i as u8 + 1).into(), event.bytes())?;
        }
        assert_eq!(recovered.prefix(), stager.prefix());
        let commits = crate::kernel::committed(&committed.snapshot().kernel_view)?;
        assert_eq!(commits.len(), 1);
        assert_eq!(commits[0].viewpoint.decimal(), "1");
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

#[cfg(test)]
mod auth_tests {
    use super::*;
    use crate::auth::{AuthKey, Change, Grant};
    use proptest::prelude::*;
    use std::collections::{BTreeMap, BTreeSet};

    fn key_id(n: u8) -> String {
        format!("{n:016x}")
    }
    fn grant(key: u8, n: u8) -> Grant {
        let relation = ["writer", "appender", "reader"][usize::from(n % 3)];
        let object = ["flow:a", "flow:b", auth::DATASHED][usize::from(n / 3 % 3)];
        Grant {
            object: object.into(),
            relation: relation.into(),
            user: format!("key:{}", key_id(key)),
        }
    }
    fn new_key(id: u8, name: &str) -> AuthKey {
        AuthKey {
            attributes: BTreeMap::from([("team".into(), name.into())]),
            disabled: name.len().is_multiple_of(2),
            expires: name
                .len()
                .is_multiple_of(3)
                .then(|| "2030-01-01T00:00:00Z".into()),
            name: name.into(),
            verifier: event::digest(&[id]),
        }
    }
    /// Keys, and grants by key, that some of the changes leave.
    type Expected = BTreeMap<u8, BTreeSet<u8>>;
    /// Make or delete a key, or give or take one of its grants.
    fn toggle(expected: &mut Expected, whole: bool, key: u8, n: u8, name: &str) -> Change {
        let mut change = Change::default();
        match expected.get_mut(&key) {
            Some(grants) if whole => {
                change.deletes = grants.iter().map(|n| grant(key, *n)).collect();
                change.keys.insert(key_id(key), None);
                expected.remove(&key);
            }
            Some(grants) => {
                if grants.remove(&n) {
                    change.deletes.push(grant(key, n));
                } else {
                    grants.insert(n);
                    change.writes.push(grant(key, n));
                }
            }
            None => {
                let made = new_key(key, name);
                change.keys.insert(key_id(key), Some(made));
                change.writes.push(grant(key, n));
                expected.insert(key, BTreeSet::from([n]));
            }
        }
        change
    }
    fn agrees(directory: &Directory, expected: &Expected) -> bool {
        let grants = expected.iter().flat_map(|(key, grants)| {
            let grants = grants.iter();
            grants.map(|n| grant(*key, *n))
        });
        let keys = expected.keys().map(|key| key_id(*key));
        let made = directory.keys().unwrap().into_iter().map(|(id, _)| id);
        let given: BTreeSet<_> = grants.collect();
        made.eq(keys) && directory.grants().unwrap().into_iter().eq(given)
    }

    /// The Basin's events, and the state that each left.
    struct History {
        stager: Stager,
        events: Vec<(Vec<u8>, Snapshot)>,
    }
    impl History {
        fn new() -> Self {
            Self {
                stager: State::default().into_stager(),
                events: vec![],
            }
        }
        fn add(&mut self, prepared: Prepared) {
            let snapshot = prepared.snapshot();
            self.events.push((prepared.bytes().to_vec(), snapshot));
        }
        /// Replay from nothing, and each event from the backup of the prefix before it.
        /// Return the state restored from the last.
        fn replays(&self) -> Result<Option<State>> {
            let mut full = State::default();
            let mut backup = None;
            for (n, (bytes, snapshot)) in self.events.iter().enumerate() {
                for state in [Some(&mut full), backup.as_mut()].into_iter().flatten() {
                    state.apply_entry((n + 1).into(), bytes)?;
                    assert_eq!(state.prefix(), snapshot.prefix);
                    let (ours, theirs) = (&state.auth, &snapshot.prefix.auth);
                    assert_eq!(ours.keys()?, theirs.keys()?);
                    assert_eq!(ours.grants()?, theirs.grants()?);
                }
                backup = Some(restored(snapshot)?);
            }
            Ok(backup)
        }
    }
    fn restored(snapshot: &Snapshot) -> Result<State> {
        let auth_database = snapshot.auth_view.as_ref().map(loaded).transpose()?;
        let auth = match &auth_database {
            Some(database) => Directory::open(database.snapshot()?.connect()?)?,
            None => Default::default(),
        };
        State {
            milestone: snapshot.prefix.milestone.clone(),
            coordinate: snapshot.prefix.coordinate.clone(),
            crc32c: snapshot.prefix.crc32c,
            head: snapshot.prefix.digest.clone(),
            auth: Arc::new(auth),
            kernel_database: Some(loaded(&snapshot.kernel_view)?),
            database: Some(loaded(&snapshot.view)?),
            auth_database,
            ..Default::default()
        }
        .summarized()
    }
    fn marker(viewpoint: u32) -> event::FlowCommand {
        event::FlowCommand {
            markers: BTreeMap::from([(
                "flow".into(),
                event::Marker {
                    leases: None,
                    covers: "0".into(),
                    context: Default::default(),
                    edges: Default::default(),
                    verified: Default::default(),
                    viewpoint: viewpoint.to_string(),
                    blob: vec![],
                    sha384: event::digest(&[]),
                },
            )]),
        }
    }

    proptest! {
        #![proptest_config(ProptestConfig {
            cases: std::env::var("PROPTEST_CASES").ok().and_then(|n| n.parse().ok()).unwrap_or(24),
            ..Default::default()
        })]
        /// Changes, and commits among them, leave what each change says, from any backup too.
        #[test]
        fn changes_replay_from_every_prefix(
            steps in prop::collection::vec((0..6u8, 0..3u8, 0..9u8, "[a-z]{1,4}", any::<bool>()), 1..16),
        ) {
            let mut basin = History::new();
            let mut expected = Expected::new();
            let mut commits = 1;
            let mut left = vec![];
            for (kind, key, n, name, fails) in steps {
                if kind > 3 {
                    let event = basin.stager.prepare(vec![marker(commits)]).unwrap();
                    basin.add(event);
                    commits += 1;
                } else {
                    let mut next = expected.clone();
                    let change = toggle(&mut next, kind == 0, key, n, &name);
                    // One that can't be made, or fails once prepared, changes nothing. What comes
                    // after one of those is written anew.
                    if fails {
                        let before = basin.stager.prefix();
                        let twice = Change {
                            writes: [change.writes.clone(), change.writes.clone()].concat(),
                            deletes: [change.deletes.clone(), change.deletes.clone()].concat(),
                            ..change.clone()
                        };
                        if !twice.writes.is_empty() || !twice.deletes.is_empty() {
                            prop_assert!(basin.stager.prepare_change(&twice).is_err());
                        }
                        let failed = basin.stager.fail(|this| this.prepare_change(&change).map(drop));
                        prop_assert!(failed.is_err());
                        prop_assert_eq!(basin.stager.prefix(), before);
                    }
                    let event = basin.stager.prepare_change(&change).unwrap();
                    basin.add(event);
                    expected = next;
                }
                let auth = basin.stager.auth().clone();
                prop_assert!(agrees(&auth, &expected));
                left.push((auth, expected.clone()));
            }
            // Those in use don't change with the next.
            for (auth, expected) in left {
                prop_assert!(agrees(&auth, &expected));
            }
            basin.replays().unwrap();
        }
    }

    /// An event is not applied if its rows weren't there before, don't do what it says, or don't come to
    /// its state, or if they are another event's.
    #[test]
    fn replay_refuses_rows_that_are_not_the_event() -> Result<()> {
        let mut stager = State::default().into_stager();
        let mut state = State::default();
        let change = toggle(&mut Expected::new(), true, 1, 1, "made");
        state.apply_entry(1u8.into(), stager.prepare_change(&change)?.bytes())?;
        state.apply_entry(2u8.into(), stager.prepare(vec![marker(1)])?.bytes())?;
        let bytes = stager.prepare(vec![marker(2)])?.bytes().to_vec();
        let before = state.summary.clone();
        let (event, after) = {
            let rows = event::decode_entry(&bytes)?.rows;
            rows::Event::decode(&rows, &before)?
        };
        let with = |rows: &rows::Event, after: &Summary| -> Result<Vec<u8>> {
            let mut chunks = event::FlowChunks::new(&[])?;
            for (_, command) in &event::decode_entry(&bytes)?.commands {
                chunks.append_command(command)?;
            }
            let coordinate = event::coordinate(&bytes)?;
            chunks.finish(&rows.encode(after)?, &[], &coordinate)
        };
        assert_eq!(with(&event, &after)?, bytes);
        let mut refused = vec![];
        let elsewhere = [
            rows::Event {
                milestone: 4u8.into(),
                ..event.clone()
            },
            rows::Event {
                parent: Some(event::digest(b"another")),
                ..event.clone()
            },
        ];
        refused.extend(elsewhere.map(|event| (event, after.clone())));
        // The Flow's Viewpoint, as it was or as it is now.
        let flow = (1, vec![rows::Value::Text("flow".into())]);
        let viewpoint = |row: &mut Option<rows::Row>| {
            row.as_mut()
                .unwrap()
                .insert(2, rows::Value::Text("9".into()));
        };
        let mut old = event.clone();
        viewpoint(&mut old.changes.rows.get_mut(&flow).unwrap().0);
        let mut new = event.clone();
        viewpoint(&mut new.changes.rows.get_mut(&flow).unwrap().1);
        let mut less = event.clone();
        less.changes.rows.remove(&flow);
        // A grant that no change of authorization made.
        let mut more = event.clone();
        let grant = ["basin", "admin", "another"].map(|part| rows::Value::Text(part.into()));
        more.changes
            .rows
            .insert((31, grant.into()), (None, Some(Default::default())));
        for event in [old, new, less, more] {
            // Whether or not it says what those rows come to.
            let stated = before.after(&event.changes)?;
            refused.extend([(event.clone(), stated), (event, after.clone())]);
        }
        for (event, after) in refused {
            assert!(
                state
                    .apply_entry(3u8.into(), &with(&event, &after)?)
                    .is_err(),
                "{event:?}"
            );
            assert_eq!(state.summary, before);
        }
        state.apply_entry(3u8.into(), &bytes)?;
        assert_eq!(state.summary, after);
        Ok(())
    }

    /// An event whose rows do something other than its change says is not applied.
    #[test]
    fn replay_refuses_rows_that_are_not_the_change() -> Result<()> {
        let prepare = |name: &str| -> Result<(Change, Vec<u8>)> {
            let change = toggle(&mut Expected::new(), true, 1, 1, name);
            let prepared = History::new().stager.prepare_change(&change)?;
            Ok((change, prepared.bytes().to_vec()))
        };
        let (claimed, _) = prepare("claimed")?;
        let (made, bytes) = prepare("made")?;
        for (claim, applies) in [(Some(&made), true), (Some(&claimed), false), (None, false)] {
            let rows = event::decode_entry(&bytes)?.rows;
            let mut chunks = event::FlowChunks::new(&[])?;
            if let Some(change) = claim {
                chunks.append_change(change)?;
            }
            let event = chunks.finish(&rows, &[], &BigUint::ZERO)?;
            let mut state = State::default();
            let before = state.prefix();
            assert_eq!(state.apply_entry(1u8.into(), &event).is_ok(), applies);
            assert_eq!(state.prefix() == before, !applies);
        }
        Ok(())
    }
}
