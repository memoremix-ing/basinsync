use crate::{
    auth::{self, Change, Directory},
    batch::{Before, Draft},
    branching,
    collections::{self, Rows},
    commits::{self, Location},
    database::Database,
    engine::Image,
    event,
    feeds::{Index, Recent, Touched},
    follower::{Author, Lost, Site, author},
    kernel,
    later::Later,
    lexidecimal::{self, Viewpoint},
    reservation, rounds,
    rows::{self, Changes, Summary},
    spool::Spool,
    store,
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
    /// Every row, but for those that the next event adds if it is the first.
    pub database: Database,
    /// The digests of all rows, and the schemas that they have.
    pub summary: Summary,
    pub head: Option<String>,
    /// The backup that it was loaded from, which is whole then.
    pub backup: Option<Viewpoint>,
    /// Keys and grants, whose last change may be long before `milestone`.
    pub auth: Arc<Directory>,
    /// The latest events.
    pub spool: Spool,
    pub touched: Touched,
    pub recent: Recent,
}

impl State {
    /// What a backup has, from its image and what changed later.
    pub(crate) fn load(image: Image, later: &[Later], graph: &kernel::Graph) -> Result<Self> {
        let milestone: BigUint = graph.milestone.parse()?;
        let groups = graph.state.iter();
        let groups = groups.map(|(name, group)| (name.clone(), group.milestone.clone()));
        let database = collections::load(image, later, &groups.collect())?;
        let rows = Rows::of(database.layers().clone());
        ensure!(
            rows.changed(collections::BASIN)?.as_ref() == Some(&milestone),
            "backup image Milestone mismatch"
        );
        let auth = Directory::of(&rows)?;
        ensure!(
            auth.milestone <= milestone,
            "auth backup Milestone mismatch"
        );
        let summary = collections::summarize(&rows)?;
        let stated = graph.state.iter();
        let stated = stated.map(|(name, group)| (name.clone(), group.sha384.clone()));
        // The bytes are those that the root names, so whoever made it was wrong.
        ensure!(summary.state() == stated.collect(), kernel::CorruptImage);
        Ok(Self {
            auth: auth.into(),
            summary,
            milestone,
            coordinate: graph.coordinate.parse()?,
            crc32c: crate::checksum::parse(&graph.crc32c)?,
            head: Some(graph.parent.clone()),
            database,
            ..Default::default()
        })
    }
    /// Every row that it has now.
    pub fn rows(&self) -> Rows {
        Rows::of(self.database.layers().clone())
    }
    pub fn flow_revision(&self, flow: &str) -> Result<Option<uuid::Uuid>> {
        commits::revision(&self.rows(), flow)
    }
    /// Where a Flow's own events end, or `None` if there is no such Flow.
    pub fn flow(&self, flow: &str) -> Result<Option<crate::deltaflow::Row>> {
        crate::deltaflow::Row::load(&self.rows(), flow)
    }
    /// Every Flow, with zero for one that has no commit yet.
    pub fn flows(&self) -> Result<std::collections::BTreeMap<String, Viewpoint>> {
        commits::flows(&self.rows())
    }
    /// The index of Flows' BulkOrders.
    pub fn bulk_orders(&self) -> Result<Vec<crate::flow_orders::Planned>> {
        crate::flow_orders::all(&self.rows())
    }

    pub fn compaction(&self, flow: &str) -> Result<crate::compaction::Progress> {
        rounds::progress(&self.rows(), flow)
    }

    /// Whether a Flow's marker is kept for a branch, though the Flow is compacted past it.
    pub fn keeps(&self, flow: &str, marker: &Viewpoint) -> Result<bool> {
        rounds::keeps(&self.rows(), flow, marker)
    }

    /// How far the Basin itself has been compacted.
    pub fn compacted(&self) -> Result<crate::kernel::compaction::Progress> {
        match self.milestone == BigUint::ZERO {
            true => Ok(Default::default()),
            false => crate::kernel::compaction::progress(&self.rows()),
        }
    }
    /// Where a Flow came from, if it is a branch.
    pub fn origin(&self, flow: &str) -> Result<Option<branching::Origin>> {
        branching::origin(&self.rows(), flow)
    }
    /// The locks on a Flow, lowest first.
    pub fn flow_locks(
        &self,
        target: &str,
        after: Option<&str>,
        limit: usize,
    ) -> Result<branching::Page<branching::Lock>> {
        branching::locks(&self.rows(), target, after, limit)
    }
    /// Branches from the same point as a Flow whose first marker can be used again.
    pub fn peers(
        &self,
        flow: &str,
        after: Option<&str>,
        limit: usize,
        wanted: impl Fn(&str) -> bool,
    ) -> Result<branching::Page<String>> {
        branching::peers(&self.rows(), flow, after, limit, wanted)
    }

    pub fn latest(&self, flow: &str) -> Result<Option<Viewpoint>> {
        commits::latest(&self.rows(), flow)
    }

    pub fn location(&self, flow: &str, viewpoint: &Viewpoint) -> Result<Option<Location>> {
        commits::location(&self.rows(), flow, viewpoint)
    }

    /// Where the Flow's latest marker is.
    pub fn place(&self, flow: &str) -> Result<event::Place> {
        commits::place(&self.rows(), flow)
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
    rows: Rows,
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
    pub(crate) fn summary(&self) -> &Summary {
        &self.summary
    }
}

#[derive(Clone)]
pub struct Snapshot {
    pub(crate) prefix: Prefix,
    pub(crate) rows: Rows,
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
        commits::revision(&self.rows, flow)
    }
    /// Every group that has schemas, as a backup's root says it.
    pub fn groups(&self) -> Result<std::collections::BTreeMap<String, kernel::Group>> {
        let groups = self.prefix.summary.state().into_iter();
        let groups = groups.map(|(name, sha384)| {
            let changed = self.rows.changed(&name).context(Damaged)?;
            let milestone = changed.context(Damaged)?.to_string();
            Ok((name, kernel::Group { milestone, sha384 }))
        });
        groups.collect()
    }
    /// Count every row anew. Fails as `Damaged` unless they are those that events made.
    pub(crate) fn recount(&self) -> Result<()> {
        match collections::summarize(&self.rows).context(Damaged)? == self.prefix.summary {
            true => Ok(()),
            false => Err(Damaged.into()),
        }
    }
    /// As whoever loads a backup of it has it.
    #[cfg(test)]
    pub(crate) fn load(&self) -> Result<State> {
        let image = self.image()?;
        let node = kernel::Node::new(crate::engine::PAGE_SIZE as u64, event::digest(b"image"));
        let graph = kernel::Graph::whole(self, image.kind(), node)?;
        State::load(image, &[], &graph)
    }
    /// A file that has all of its rows, for a backup. Whoever loads that has nothing to compare them with, so each
    /// is counted anew as it is written, and this fails as `Damaged` unless they are those that events made.
    pub fn image(&self) -> Result<Image> {
        let (image, summary) = collections::copy(&self.rows)?;
        ensure!(summary == self.prefix.summary, Damaged);
        Ok(image)
    }
}
/// A server's own rows aren't those that events made, or can't be read or written. Only recovering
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
    /// The Milestone and the coordinate after the last event that is known to be published.
    published: (BigUint, BigUint),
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
    /// Note that all through this prefix is published, so that nothing takes it back.
    pub fn published(&mut self, prefix: &Prefix) {
        self.published = (prefix.milestone.clone(), prefix.coordinate.clone());
    }
    /// Fails as `Damaged` if a write to its files failed, after which no other can succeed.
    pub fn usable(&self) -> Result<()> {
        let state = &self.state;
        let usable = state.database.usable() && state.recent.usable();
        let usable = usable.then_some(()).ok_or(Damaged);
        usable.context("a write to this server's files failed")
    }
    /// Do all of this, or if it fails nothing.
    fn transaction<T>(&mut self, operation: impl FnOnce(&mut Self) -> Result<T>) -> Result<T> {
        self.state.settle(&self.published)?;
        let (prefix, waiting) = (self.state.prefix(), self.state.database.waiting());
        let done = operation(self);
        if done.is_err() {
            let state = &mut self.state;
            state.recent.undo(&prefix.coordinate);
            state.database.forget(waiting);
            state.auth = prefix.auth;
            state.summary = prefix.summary;
            state.milestone = prefix.milestone;
            state.coordinate = prefix.coordinate;
            state.crc32c = prefix.crc32c;
            state.head = prefix.digest;
        }
        done
    }
    /// Change rows in an event of no command.
    #[cfg(test)]
    pub(crate) fn change(
        &mut self,
        rule: impl FnOnce(&mut store::Draft<Rows>) -> Result<()>,
    ) -> Result<Prepared> {
        self.seal(rule)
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
            use crate::kernel::Operation;
            let state = &mut this.state;
            let at = crate::cleanup::now()?;
            let upstream = &state.milestone + 1u8;
            let mut next = state.next(false)?;
            let viewpoint = kernel::next(&next.rows)?;
            next.decide(|draft| match &operation {
                Operation::Promote(change) => kernel::promotion::decide(draft, change),
                Operation::Compact(step) => kernel::compaction::decide(draft, step, &upstream),
                Operation::Reserve(graph) => {
                    ensure!(
                        graph.milestone.parse::<BigUint>()? <= state.milestone,
                        "backup prefix is not durable"
                    );
                    kernel::reserve(draft, graph, &viewpoint, &at)
                }
                Operation::Orders(change) => {
                    kernel::orders::decide(draft, change, &upstream)?;
                    crate::archive::decide(draft, change)
                }
                Operation::Commit { command, etag } => {
                    ensure!(
                        command.graph.milestone.parse::<BigUint>()? < upstream,
                        "invalid backup prefix"
                    );
                    ensure!(
                        crate::flow_orders::is_finished(draft)?,
                        "a backup before its BulkOrders"
                    );
                    kernel::commit(draft, command, etag, &upstream, &at)
                }
            })?;
            let mut kernels = vec![];
            if let Operation::Commit { command, .. } = operation {
                kernels.push(command);
            }
            let prepared = state.make(event::FlowChunks::new(&[])?, &kernels, next.changes)?;
            let mut prepared = this.advance(prepared)?;
            this.state.cover(covered(&kernels)?);
            prepared.spool = this.state.spool.clone();
            prepared.feeds = this.state.recent.index();
            Ok((prepared, viewpoint))
        })
    }
    pub fn inspect_heap(&self, request: &mut crate::heap::Request) -> Result<()> {
        reservation::inspect(&self.state.rows(), request)
    }
    pub fn inspect_children(
        &self,
        edges: &std::collections::BTreeSet<String>,
        proofs: &mut crate::heap::Proofs,
    ) -> Result<()> {
        reservation::inspect_children(&self.state.rows(), edges, proofs)
    }
    pub fn check_children(
        &self,
        edges: &std::collections::BTreeSet<String>,
        stated: &crate::heap::Stated,
        proofs: &crate::heap::Proofs,
    ) -> Result<Option<crate::heap::NodeError>> {
        reservation::check_children(&self.state.rows(), edges, stated, proofs)
    }
    pub fn prepare_promotion(
        &mut self,
        command: crate::promotion::Command,
    ) -> Result<Option<Prepared>> {
        let changes = crate::promotion::decide(&self.state.rows(), &command)?;
        changes
            .map(|changes| self.seal_changes(changes))
            .transpose()
    }
    pub fn prepare_heap(
        &mut self,
        request: &crate::heap::Request,
    ) -> Result<(Option<Prepared>, crate::heap::Outcome)> {
        let now = crate::cleanup::now()?;
        let (command, outcome) = reservation::plan(&self.state.rows(), request, &now)?;
        let reserve = |command| self.seal(|draft| reservation::reserve(draft, &command));
        Ok((command.map(reserve).transpose()?, outcome))
    }
    pub fn prepare_cleanup(
        &mut self,
        command: crate::cleanup::Command,
    ) -> Result<Option<Prepared>> {
        let changes = crate::cleanup::decide(&self.state.rows(), &command)?;
        changes
            .map(|changes| self.seal_changes(changes))
            .transpose()
    }
    /// Take a step of a Flow's compaction, if it has anything to do.
    pub fn prepare_compaction(
        &mut self,
        command: &crate::compaction::Command,
    ) -> Result<Option<Prepared>> {
        if !rounds::applies(&self.state.rows(), command)? {
            return Ok(None);
        }
        self.seal(|draft| rounds::decide(draft, command)).map(Some)
    }
    /// Make a branch, or say why not.
    pub fn prepare_branch(
        &mut self,
        command: &branching::Command,
    ) -> Result<std::result::Result<(Prepared, branching::Made), branching::Refusal>> {
        let recent = self.state.recent.index();
        let made = match branching::decide(&self.state.rows(), &recent, command)? {
            Ok(made) => made,
            Err(refusal) => return Ok(Err(refusal)),
        };
        let prepared =
            self.seal(|draft| branching::make(draft, &command.destination, &made, &command.at))?;
        Ok(Ok((prepared, made)))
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
            let mut next = state.next(true)?;
            next.decide(|draft| auth::store(draft, change))?;
            let mut chunks = event::FlowChunks::new(&[])?;
            chunks.append_change(change)?;
            let prepared = state.finish(chunks, next)?;
            this.advance(prepared)
        })
    }
    /// Advance past an event of no command but what this rule changes.
    fn seal(
        &mut self,
        rule: impl FnOnce(&mut store::Draft<Rows>) -> Result<()>,
    ) -> Result<Prepared> {
        self.transaction(|this| {
            let mut next = this.state.next(false)?;
            next.decide(rule)?;
            let prepared = (this.state).finish(event::FlowChunks::new(&[])?, next)?;
            this.advance(prepared)
        })
    }
    fn seal_changes(&mut self, changes: Changes) -> Result<Prepared> {
        self.transaction(|this| {
            let mut next = this.state.next(false)?;
            next.changes.then(changes)?;
            let prepared = (this.state).finish(event::FlowChunks::new(&[])?, next)?;
            this.advance(prepared)
        })
    }
    /// Advance past an event whose rows are there.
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
            rows: self.rows.clone(),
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
    pub fn snapshot(&self) -> Result<Option<Snapshot>> {
        if self.milestone == 0u8.into() {
            return Ok(None);
        }
        let rows = self.rows();
        Ok(Some(Snapshot {
            prefix: self.prefix(),
            activity: crate::kernel::activity(&rows)?,
            rows,
            // Another event may have been prepared here, and dropped.
            spool: self.spool.until(&self.coordinate),
            touched: self.touched.clone(),
            feeds: self.recent.index(),
        }))
    }
    pub fn into_stager(self) -> Stager {
        Stager {
            published: (self.milestone.clone(), self.coordinate.clone()),
            state: self,
        }
    }
    /// Forget events that a backup covers: no server needs them.
    fn cover(&mut self, coordinate: Option<BigUint>) {
        if let Some(coordinate) = coordinate {
            self.spool.covered(&coordinate);
            self.recent.covered(&coordinate);
        }
    }
    /// Have files keep what is published by now, if enough waits.
    fn settle(&mut self, (milestone, coordinate): &(BigUint, BigUint)) -> Result<()> {
        ensure!(*milestone <= self.milestone, "an event that isn't here");
        let left = usize::try_from(&self.milestone - milestone)?;
        // What a server starts with doesn't wait.
        self.database.settle(left.min(self.database.waiting()))?;
        self.recent.settle(coordinate)
    }
    /// The next event, before any rule has changed anything. `auth` says whether it is about keys or grants.
    fn next(&self, auth: bool) -> Result<Next> {
        let mut rows = self.rows();
        let mut changes = Changes::default();
        for group in collections::groups(auth) {
            if rows.changed(group)?.is_none() {
                changes.then(collections::genesis(group)?)?;
            }
        }
        if !changes.schema.is_empty() {
            let edits = collections::edits(&rows, &(&self.milestone + 1u8), &changes)?;
            rows = rows.with(Arc::new(edits));
        }
        Ok(Next { rows, changes })
    }
    /// The next event, of `chunks` and a draft, whose rows say that its markers are at `locations`.
    #[cfg(test)]
    pub(crate) fn event_at(
        &mut self,
        chunks: event::FlowChunks,
        draft: &Draft,
        locations: &[event::BlobRange],
    ) -> Result<Vec<u8>> {
        let (mut next, at) = (self.next(false)?, crate::cleanup::now()?);
        let milestone = &self.milestone + 1u8;
        next.decide(|rows| draft.decide(rows, &milestone, locations, &at))?;
        Ok(self.finish(chunks, next)?.bytes)
    }
    /// The next event, of `chunks` and what they change, which shows that someone is at work.
    fn finish(&mut self, chunks: event::FlowChunks, mut next: Next) -> Result<Prepared> {
        let milestone = (&self.milestone + 1u8).to_string();
        next.decide(|draft| crate::kernel::be_active(draft, &milestone))?;
        self.make(chunks, &[], next.changes)
    }
    /// The next event, which has these changes.
    fn make(
        &mut self,
        chunks: event::FlowChunks,
        kernels: &[crate::kernel::Commit],
        changes: Changes,
    ) -> Result<Prepared> {
        let milestone = &self.milestone + 1u8;
        let edits = collections::edits(&self.rows(), &milestone, &changes)?;
        let summary = self.summary.after(&changes)?;
        let rows = rows::Event {
            milestone: milestone.clone(),
            parent: self.head.clone(),
            changes,
        };
        let bytes = chunks.finish(&rows.encode(&summary)?, kernels, &self.coordinate)?;
        self.spool
            .put(&self.coordinate, event::coordinate_bytes(&bytes)?)?;
        self.touched.put(&milestone, Default::default());
        self.database.push(Arc::new(edits));
        self.summary = summary;
        let rows = self.rows();
        self.auth = Arc::new(self.auth.at(&rows)?);
        let prepared = Prepared {
            crc32c_base: self.crc32c,
            crc32c: crate::checksum::event(self.crc32c, &bytes)?,
            milestone,
            parent: self.head.clone(),
            digest: event::entry_digest(&bytes)?,
            bytes,
            activity: crate::kernel::activity(&rows)?,
            rows,
            spool: self.spool.clone(),
            touched: self.touched.clone(),
            feeds: self.recent.index(),
            auth: self.auth.clone(),
            summary: self.summary.clone(),
        };
        // That its rows are all that changed takes long to see.
        #[cfg(test)]
        prepared.snapshot().recount().unwrap();
        Ok(prepared)
    }
    fn prepare_draft(&mut self, draft: &Draft) -> Result<Prepared> {
        ensure!(!draft.commands().is_empty(), "empty command batch");
        let milestone = &self.milestone + 1u8;
        key(&milestone)?;
        ensure!(
            self.milestone == 0u8.into() || self.head.is_some(),
            "missing predecessor event digest"
        );
        let mut chunks = event::FlowChunks::new(&[])?;
        let mut starts = vec![];
        for command in draft.commands() {
            starts.push(chunks.append_command(command)?);
        }
        let mut next = self.next(false)?;
        let at = crate::cleanup::now()?;
        next.decide(|rows| draft.decide(rows, &milestone, chunks.ranges(), &at))?;
        self.recent.add(&draft.entries(&self.coordinate, &starts));
        let mut prepared = self.finish(chunks, next)?;
        let appended = draft.appended().cloned();
        self.touched.put(&milestone, appended.collect());
        prepared.touched = self.touched.clone();
        Ok(prepared)
    }
    /// Replay the next event, or change nothing.
    pub fn apply_entry(&mut self, milestone: BigUint, bytes: &[u8]) -> Result<()> {
        ensure!(milestone == &self.milestone + 1u8, "Timeline Milestone gap");
        ensure!(
            event::coordinate(bytes)? == self.coordinate,
            "Timeline byte coordinate gap"
        );
        // Whoever replays has only what is published.
        self.settle(&(self.milestone.clone(), self.coordinate.clone()))?;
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
        let (event, summary) = rows::Event::decode(&rows, &self.summary)?;
        ensure!(
            event.milestone == milestone && event.parent == self.head,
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
        let rows = self.rows();
        collections::validate(&rows, &event.changes, change.is_some())?;
        let edits = Arc::new(collections::edits(&rows, &milestone, &event.changes)?);
        let rows = rows.with(edits.clone());
        let auth = Arc::new(self.auth.at(&rows)?);
        checks.hold(&rows, &self.auth, &auth)?;
        let (length, head) = (
            event::coordinate_length(bytes)?,
            event::entry_digest(bytes)?,
        );
        let covered = covered(&kernels)?;
        // Nothing fails from here on.
        self.recent.add(&entries);
        self.database.push(edits);
        self.auth = auth;
        self.summary = summary;
        self.touched.put(&milestone, flows);
        self.milestone = milestone;
        self.crc32c = crc32c;
        self.coordinate += length;
        self.head = Some(head);
        self.cover(covered);
        #[cfg(test)]
        assert_eq!(
            collections::summarize(&self.rows())?,
            self.summary,
            "rows that no event has"
        );
        Ok(())
    }
}

/// Where the last of these backups ends.
fn covered(backups: &[crate::kernel::Commit]) -> Result<Option<BigUint>> {
    let last = backups.last().map(|backup| backup.graph.coordinate.parse());
    Ok(last.transpose()?)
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
    /// Check what the event makes of the rows, before anyone else can read it.
    fn hold(&self, rows: &Rows, before: &Directory, after: &Directory) -> Result<()> {
        self.draft.verify(rows)?;
        validate_locations(rows, self.milestone, self.ranges)?;
        for command in self.kernels {
            let vp = Viewpoint::parse(&command.viewpoint)?;
            let index = crate::kernel::roots::Index::get(rows, &vp)?;
            let stated = crate::kernel::roots::Index::from_command(command, self.milestone)?;
            ensure!(index == Some(stated), "recovered commitkernel mismatch");
        }
        let sound = match self.change {
            // It may say what is there already, and then changes nothing.
            Some(change) => before.led_to(change, after)?,
            None => after.milestone != *self.milestone,
        };
        ensure!(sound, "recovered auth state mismatch");
        Ok(())
    }
}

/// An event that is being made: the rows as it finds them, with what its first adds, and all that it changes.
struct Next {
    rows: Rows,
    changes: Changes,
}
impl Next {
    /// Have a rule make more changes, to other rows than any before it.
    fn decide(&mut self, rule: impl FnOnce(&mut store::Draft<Rows>) -> Result<()>) -> Result<()> {
        let mut draft = store::Draft::over(&self.rows);
        rule(&mut draft)?;
        self.changes.then(draft.finish())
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
        crate::flow_orders::strength_since(&self.rows(), &recent, flow, event)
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

fn validate_locations(rows: &Rows, milestone: &BigUint, ranges: &[event::BlobRange]) -> Result<()> {
    for range in ranges {
        ensure!(
            commits::location(rows, &range.flow, &range.viewpoint)?
                == Some(Location {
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
        let counted = collections::summarize(&state.rows())?;
        assert_eq!(counted, state.summary, "rows that no event has");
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
            let mut recovered = snapshot.load()?;
            let start: usize = recovered.milestone.to_string().parse()?;
            for (i, bytes) in entries.iter().enumerate().skip(start) {
                recovered.apply_entry((i + 1).into(), bytes)?;
            }
            assert_eq!(recovered.prefix(), full.prefix());
        }
        Ok(())
    }

    #[test]
    fn servers_take_turns_to_lead() -> Result<()> {
        let [mut leader, mut other] = [(); 2].map(|()| State::default().into_stager());
        for n in 1..=12u32 {
            let event = leader.prepare(vec![event::FlowCommand {
                markers: BTreeMap::from([("flow".into(), marker(&n.to_string()))]),
            }])?;
            other.state.apply_entry(n.into(), event.bytes())?;
            assert_eq!(leader.prefix(), other.prefix());
            leader.published(&other.prefix());
            other.published(&leader.prefix());
            if n % 5 != 0 {
                std::mem::swap(&mut leader, &mut other);
            }
        }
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
    use crate::{
        store::{Record, texts},
        testing::{Table, all},
    };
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
    /// Whatever fails while events are made, and however many were, those before it stay.
    #[test]
    fn what_fails_takes_back_every_event_that_it_made() -> Result<()> {
        for made in 0..3u8 {
            for published in [false, true] {
                let mut stager = State::default().into_stager();
                let first = stager.prepare(vec![command("1")])?;
                let prefix = stager.prefix();
                if published {
                    stager.published(&prefix);
                }
                let before = first.snapshot();
                let failure = stager.transaction(|this| {
                    for n in 0..made {
                        this.prepare(vec![command(&(n + 2).to_string())])?;
                    }
                    let mut next = this.state.next(false)?;
                    next.decide(|draft| {
                        draft.put(commits::flow("another", &Viewpoint::default())?)?;
                        anyhow::bail!("within a rule")
                    })
                });
                assert!(failure.is_err());
                assert_eq!(stager.prefix(), prefix);
                for snapshot in [&before, &stager.state.snapshot()?.unwrap()] {
                    assert_eq!(snapshot.prefix, prefix);
                    snapshot.recount()?;
                }
                // The next takes the place of what failed.
                let second = stager.prepare(vec![command("2")])?;
                let mut recovered = State::default();
                recovered.apply_entry(1u8.into(), first.bytes())?;
                recovered.apply_entry(2u8.into(), second.bytes())?;
                assert_eq!(recovered.latest("group")?.unwrap().decimal(), "2");
                assert_eq!(recovered.prefix(), stager.prefix());
            }
        }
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
        assert!(failed.is_err());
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
    /// An event that is refused changes nothing, nor how the right one applies.
    #[test]
    fn a_refused_event_changes_nothing() -> Result<()> {
        let mut stager = State::default().into_stager();
        let mut state = State::default();
        let first = stager.prepare(vec![command("1")])?;
        let second = stager.prepare(vec![command("2")])?;
        for (milestone, event) in (1u8..).zip([&first, &second]) {
            let prefix = state.prefix();
            let entry = event::decode_entry(event.bytes())?;
            let (rows, _) = rows::Event::decode(&entry.rows, &state.summary)?;
            // One row isn't what it says was there.
            let mut bad = rows.clone();
            let state_of_basin = (20, vec![rows::Value::Int(1)]);
            let row = bad.changes.rows.get_mut(&state_of_basin).unwrap();
            row.0 = row.1.clone();
            let mut chunks = event::FlowChunks::new(&[])?;
            for (_, command) in &entry.commands {
                chunks.append_command(command)?;
            }
            let bad = bad.encode(&state.summary.after(&bad.changes)?)?;
            let bad = chunks.finish(&bad, &[], &prefix.coordinate)?;
            assert!(state.apply_entry(milestone.into(), &bad).is_err());
            assert_eq!(state.prefix(), prefix);
            assert_eq!(collections::summarize(&state.rows())?, state.summary);
            state.apply_entry(milestone.into(), event.bytes())?;
        }
        assert_eq!(state.prefix(), stager.prefix());
        Ok(())
    }
    /// A server's state, but at a later Milestone, and with other rows than its events made.
    fn altered(
        stager: &Stager,
        milestone: &BigUint,
        change: impl Fn(&Table) -> Result<()>,
    ) -> Result<State> {
        let table = Table::of(&stager.state.rows())?;
        change(&table)?;
        let rows = table.rows();
        let later = collections::edits(&rows, milestone, &Default::default())?;
        let mut snapshot = stager.state.snapshot()?.unwrap();
        snapshot.rows = rows.with(Arc::new(later));
        snapshot.prefix.milestone = milestone.clone();
        snapshot.prefix.summary = collections::summarize(&snapshot.rows)?;
        snapshot.load()
    }
    /// A server whose rows aren't those that its events made can't go on as if they were.
    #[test]
    fn altered_rows_refuse_the_next_event_that_changes_them() -> Result<()> {
        let mut stager = State::default().into_stager();
        stager.prepare(vec![command("1")])?;
        let now = 2u8.into();
        let mut leader = altered(&stager, &now, |_| Ok(()))?.into_stager();
        let mut same = altered(&stager, &now, |_| Ok(()))?;
        // Of a row that changes, its other fields have to be the same too.
        let mut other = altered(&stager, &now, |table| {
            table.each("flows", |flow| flow.set("revision", "another"))
        })?;
        // It doesn't know.
        other.summary = same.summary.clone();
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
        // A marker's place is its key, so it has to be made anew.
        let raise = |table: &Table| {
            table.each("flows", |flow| flow.set("viewpoint", &huge.to_string()))?;
            table.decide(|draft| {
                for marker in all(draft, "marker_ranges")? {
                    let mut moved = Record::new("marker_ranges", texts(["group", &place]))?;
                    moved.row = marker.row.clone();
                    moved.set("upstream", &place)?;
                    draft.delete(&marker)?;
                    draft.put(moved)?;
                }
                Ok(())
            })
        };
        let [leader, mut follower] = [(); 2].map(|()| altered(&stager, &huge, raise).unwrap());
        let mut leader = leader.into_stager();
        let next = &huge + 1u8;
        let event = leader.prepare(vec![command(&next.to_string())])?;
        follower.apply_entry(next.clone(), event.bytes())?;
        assert_eq!(follower.prefix(), leader.prefix());
        let rows = follower.rows();
        assert_eq!(collections::summarize(&rows)?, follower.summary);
        let latest = follower.latest("group")?.unwrap();
        let next = next.to_string();
        assert_eq!(
            [follower.milestone.to_string(), latest.decimal()],
            [&*next, &*next]
        );
        let found = commits::location(&rows, "group", &latest)?.unwrap();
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
        let node =
            crate::kernel::Node::new(crate::engine::PAGE_SIZE as u64, event::digest(b"image"));
        let graph = crate::kernel::Graph::whole(&snapshot, crate::engine::Kind::chosen()?, node)?;
        let (reserved, vp) =
            stager.prepare_kernel(crate::kernel::Operation::Reserve(graph.clone()))?;
        let command = crate::kernel::Commit::new(vp.decimal(), graph.clone())?;
        let before = stager.prefix();
        assert!(
            stager
                .prepare_kernel(crate::kernel::Operation::Commit {
                    command: command.clone(),
                    etag: Default::default()
                })
                .is_err()
        );
        assert_eq!(stager.prefix(), before);
        let etag = "verified".into();
        let (committed, _) =
            stager.prepare_kernel(crate::kernel::Operation::Commit { command, etag })?;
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
        let commits = crate::kernel::committed(&committed.snapshot().rows)?;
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
        /// Replay from nothing, and each event from the backup of the prefix before it, which every other time
        /// has the image of an earlier one and what changed since.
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
                let earlier = &self.events[n / 2].1;
                let built = match n % 2 {
                    0 => None,
                    _ => crate::backup::load_over(earlier, snapshot)?,
                };
                // One that has other schemas is an image.
                let same = earlier.groups()?.len() == snapshot.groups()?.len();
                assert_eq!(built.is_some(), same && n % 2 == 1);
                backup = Some(built.map_or_else(|| snapshot.load(), Ok)?);
            }
            Ok(backup)
        }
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

    /// Whoever makes a key what it is already publishes an event as good as any other.
    #[test]
    fn a_change_that_changes_nothing_replays() -> Result<()> {
        let mut basin = History::new();
        let change = toggle(&mut Expected::new(), true, 1, 1, "made");
        let again = Change {
            keys: change.keys.clone(),
            ..Default::default()
        };
        for change in [&change, &again] {
            let prepared = basin.stager.prepare_change(change)?;
            basin.add(prepared);
        }
        basin.replays().map(drop)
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
