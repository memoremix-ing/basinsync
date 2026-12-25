use crate::{event::Marker, lexidecimal::Viewpoint, reservoir::Reservoir};
use anyhow::{Result, ensure};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha384};
use std::{
    collections::{BTreeMap, HashMap},
    num::NonZeroUsize,
    sync::{Arc, Mutex},
};
use turso_core::{
    Buffer, CheckpointMode, Completion, ConnectOpts, Connection, Database, File, IO, IOExt,
    MemoryIO, OpenFlags, OpenOptions, SqliteDialect, StepResult, Value,
    mvcc::persistent_storage::{
        DurableStorage, Storage,
        logical_log::{LOG_HDR_SIZE, LogTxFrameInfo, StreamingLogicalLogReader},
    },
};

mod cleanup;
pub mod cow;
#[cfg(test)]
mod deep;
mod heap;
#[cfg(test)]
mod mbt;
mod promotion;

pub const ID: &str = "default.turso";
pub const VERSION: &str = "0.9.0-pre.1+032f5bb2c7e74107f7ef9b66d576312379000a88";
pub const PAGE_SIZE: usize = 16384;
pub const SCHEMA: &str = "CREATE TABLE basin (id INTEGER PRIMARY KEY CHECK (id = 1), milestone TEXT NOT NULL); CREATE TABLE flows (id TEXT PRIMARY KEY NOT NULL, viewpoint TEXT NOT NULL, strength BLOB NOT NULL DEFAULT x'', revision TEXT NOT NULL DEFAULT (uuid4_str()) CHECK(revision<>'')); CREATE TABLE marker_ranges (flow TEXT NOT NULL, downstream TEXT NOT NULL, upstream TEXT NOT NULL, blob_offset INTEGER NOT NULL CHECK(blob_offset>=0), content_length INTEGER NOT NULL CHECK(content_length>=0), sha384 TEXT NOT NULL, PRIMARY KEY(flow, downstream)); CREATE INDEX marker_ranges_upstream ON marker_ranges(upstream); CREATE TABLE userspace_nodes (id TEXT PRIMARY KEY NOT NULL, content_length INTEGER NOT NULL CHECK(content_length>=0), reserved DATETIME NOT NULL, etag TEXT NOT NULL, promoted DATETIME NOT NULL, revision TEXT NOT NULL DEFAULT (uuid4_str()) CHECK(revision<>''), freed DATETIME NOT NULL DEFAULT '', marked DATETIME NOT NULL DEFAULT '', context TEXT NOT NULL DEFAULT '{}'); CREATE INDEX userspace_nodes_promotion ON userspace_nodes(promoted,marked); CREATE INDEX userspace_nodes_freed ON userspace_nodes(freed,id); CREATE TABLE sweeping_tasks (flow TEXT NOT NULL, viewpoint TEXT NOT NULL, covers TEXT NOT NULL DEFAULT '', prioritized DATETIME NOT NULL, PRIMARY KEY(flow,viewpoint)); CREATE INDEX sweeping_tasks_prioritized ON sweeping_tasks(prioritized,flow,viewpoint); CREATE TABLE marking_tasks (flow TEXT NOT NULL, viewpoint TEXT NOT NULL, upstream TEXT NOT NULL, prioritized DATETIME NOT NULL DEFAULT CURRENT_TIMESTAMP, PRIMARY KEY(flow,viewpoint)); CREATE INDEX marking_tasks_prioritized ON marking_tasks(prioritized,flow,viewpoint); CREATE TABLE userspace_edges (node TEXT NOT NULL, retainer TEXT NOT NULL, PRIMARY KEY(node, retainer), CHECK(retainer<node)); CREATE TABLE staging_areas (flow TEXT PRIMARY KEY NOT NULL, viewpoint TEXT NOT NULL, opened DATETIME NOT NULL, heartbeat DATETIME NOT NULL); CREATE INDEX staging_areas_heartbeat ON staging_areas(heartbeat, flow); CREATE INDEX userspace_edges_retainer ON userspace_edges(retainer, node); CREATE TABLE authintents (number INTEGER PRIMARY KEY, command BLOB NOT NULL, confirmed TEXT); INSERT INTO basin VALUES (1, '0');";

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct Blob(#[serde(with = "serde_bytes")] pub Vec<u8>);
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct LogicalFrames {
    pub base: Option<Blob>,
    pub header: Blob,
    pub frames: Vec<Blob>,
}
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct PageFrame {
    pub number: u64,
    pub data: Blob,
}
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct PhysicalFrames {
    pub before: String,
    pub after: String,
    pub size: u64,
    pub pages: Vec<PageFrame>,
}
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Edit {
    pub version: String,
    pub logical: LogicalFrames,
    pub physical: PhysicalFrames,
}

#[derive(Debug)]
struct CapturedStorage {
    inner: Arc<dyn DurableStorage>,
    frames: Mutex<Vec<Blob>>,
}
impl turso_core::mvcc::persistent_storage::DurableStorage for CapturedStorage {
    fn serialize_row_version(
        &self,
        log_record: &mut turso_core::mvcc::database::LogRecord,
        row_version: &turso_core::mvcc::database::RowVersion,
        portable_extension: Option<&[u8]>,
    ) -> turso_core::Result<()> {
        self.inner
            .serialize_row_version(log_record, row_version, portable_extension)
    }

    fn serialize_database_header(
        &self,
        log_record: &mut turso_core::mvcc::database::LogRecord,
        header: &turso_core::storage::sqlite3_ondisk::DatabaseHeader,
    ) -> turso_core::Result<()> {
        self.inner.serialize_database_header(log_record, header)
    }

    fn log_tx(
        &self,
        m: turso_core::mvcc::database::LogRecord,
        on_serialization_complete: Option<
            &dyn Fn(turso_core::SharedBufferData, LogTxFrameInfo) -> turso_core::Result<()>,
        >,
    ) -> turso_core::Result<(turso_core::Completion, u64)> {
        let capture = |bytes: turso_core::SharedBufferData, info: LogTxFrameInfo| {
            if let Some(observer) = on_serialization_complete {
                observer(bytes.clone(), info)?;
            }
            let start = if info.logical_start_offset == 0 {
                LOG_HDR_SIZE
            } else {
                0
            };
            self.frames
                .lock()
                .unwrap()
                .push(Blob(bytes.as_slice()[start..].to_vec()));
            Ok(())
        };
        self.inner.log_tx(m, Some(&capture))
    }

    fn sync(
        &self,
        sync_type: turso_core::io::FileSyncType,
    ) -> turso_core::Result<turso_core::Completion> {
        self.inner.sync(sync_type)
    }

    fn update_header(&self) -> turso_core::Result<turso_core::Completion> {
        self.inner.update_header()
    }

    fn truncate(
        &self,
        checkpointed_through_ts: u64,
    ) -> turso_core::Result<(
        turso_core::Completion,
        turso_core::mvcc::persistent_storage::LogicalLogTruncateOutcome,
    )> {
        self.inner.truncate(checkpointed_through_ts)
    }

    fn reset_to_fresh_header(&self) -> turso_core::Result<turso_core::Completion> {
        self.inner.reset_to_fresh_header()
    }

    fn get_logical_log_file(&self) -> Arc<dyn turso_core::File> {
        self.inner.get_logical_log_file()
    }

    fn logical_log_offset(&self) -> u64 {
        self.inner.logical_log_offset()
    }

    fn should_checkpoint(&self) -> bool {
        self.inner.should_checkpoint()
    }

    fn set_checkpoint_threshold(&self, threshold: i64) {
        self.inner.set_checkpoint_threshold(threshold)
    }

    fn checkpoint_threshold(&self) -> i64 {
        self.inner.checkpoint_threshold()
    }

    fn upgrade_header_for_log_tx(
        &self,
        m: &turso_core::mvcc::database::LogRecord,
    ) -> turso_core::Result<Option<turso_core::Completion>> {
        self.inner.upgrade_header_for_log_tx(m)
    }

    fn advance_logical_log_offset_after_success(&self, bytes: u64) -> turso_core::Result<()> {
        self.inner.advance_logical_log_offset_after_success(bytes)
    }

    fn discard_pending_log_write(&self) -> turso_core::Result<()> {
        self.inner.discard_pending_log_write()
    }

    fn restore_logical_log_state_after_recovery(&self, offset: u64, running_crc: u32) {
        self.inner
            .restore_logical_log_state_after_recovery(offset, running_crc)
    }

    fn set_header(&self, header: turso_core::mvcc::persistent_storage::logical_log::LogHeader) {
        self.inner.set_header(header)
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Location {
    pub upstream: num_bigint::BigUint,
    pub offset: u64,
    pub length: u64,
    pub sha384: String,
}

/// The Reservoir a database belongs to, whose name its table of the applied
/// Milestone has.
pub(crate) fn owner(conn: &Arc<Connection>) -> Result<Reservoir> {
    let mut owners = vec![];
    rows(
        conn,
        "SELECT name FROM sqlite_schema WHERE type='table' AND name IN ('basin','jet')",
        |row| {
            owners.push(row.get::<String>(0)?);
            Ok(())
        },
    )?;
    match owners.iter().map(String::as_str).collect::<Vec<_>>()[..] {
        ["basin"] => Ok(Reservoir::Basin),
        ["jet"] => Ok(Reservoir::Jet),
        _ => anyhow::bail!("database belongs to no single Reservoir"),
    }
}

pub(crate) fn flow_revision(
    conn: &std::sync::Arc<turso_core::Connection>,
    flow: &str,
) -> Result<Option<uuid::Uuid>> {
    let mut query = conn.prepare("SELECT revision FROM flows WHERE id=?1")?;
    query.bind_at(
        NonZeroUsize::new(1).unwrap(),
        Value::build_text(flow.to_owned()),
    )?;
    let mut revision = None;
    query.run_with_row_callback(|row| {
        revision = Some(row.get::<String>(0)?);
        Ok(())
    })?;
    revision.map(|text| self::revision(&text)).transpose()
}
/// A Flow's canonical UUIDv4.
pub(crate) fn revision(text: &str) -> Result<uuid::Uuid> {
    let uuid = uuid::Uuid::parse_str(text)?;
    ensure!(
        uuid.get_version_num() == 4 && uuid.to_string() == text,
        "noncanonical Flow UUIDv4"
    );
    Ok(uuid)
}

/// One version of a database, on disk, or the one that a writer is making.
pub struct State {
    native: Native,
    view: Option<Arc<cow::View>>,
}

impl State {
    pub fn genesis(reservoir: Reservoir) -> Result<Self> {
        let schema = match reservoir {
            Reservoir::Basin => SCHEMA.into(),
            Reservoir::Jet => crate::deltaflow::schema(),
        };
        Self::genesis_schema(ID, &schema)
    }
    /// The Reservoir this database belongs to.
    pub fn owner(&self) -> Result<Reservoir> {
        owner(&self.native.conn)
    }
    pub(crate) fn genesis_schema(name: &str, schema: &str) -> Result<Self> {
        let store = cow::Store::temporary_named(&[], name)?;
        let native = Native::connect(&store, None)?;
        native.conn.pragma_update("page_size", PAGE_SIZE)?;
        native.conn.pragma_update("journal_mode", "'mvcc'")?;
        native.conn.set_portable_logical_changes_enabled(true);
        native.conn.execute(schema)?;
        native.settle(&store)
    }

    pub fn from_image(image: &[u8]) -> Result<Self> {
        Self::named(ID, image)
    }
    pub(crate) fn named(name: &str, image: &[u8]) -> Result<Self> {
        Self::latest_in(&cow::Store::temporary_named(image, name)?)
    }
    /// What `store` has now.
    pub(crate) fn latest_in(store: &Arc<cow::Store>) -> Result<Self> {
        Self::at(store.pin()?)
    }
    pub(crate) fn at(view: Arc<cow::View>) -> Result<Self> {
        ensure!(
            view.size() >= PAGE_SIZE as u64 && view.size().is_multiple_of(PAGE_SIZE as u64),
            "invalid database length"
        );
        ensure!(view.page_size()? == PAGE_SIZE, "expected 16 KiB pages");
        let native = Native::read(&view)?;
        ensure!(
            native.conn.pragma_query("journal_mode")? == vec![vec![Value::build_text("mvcc")]],
            "expected MVCC"
        );
        let view = Some(view);
        Ok(Self { native, view })
    }
    pub(crate) fn view(&self) -> Result<&Arc<cow::View>> {
        (self.view.as_ref()).ok_or_else(|| anyhow::anyhow!("a writer's database has no version"))
    }
    /// All of its bytes, to compare or to put in an event that starts a history.
    pub fn image(&self) -> Result<Vec<u8>> {
        self.view()?.image()
    }
    /// The state that these pages, once checked, make of this one.
    pub(crate) fn install(&self, size: u64, pages: &BTreeMap<u64, Vec<u8>>) -> Result<Self> {
        Self::at(self.view()?.install(size, pages)?)
    }

    pub(crate) fn connection(&self) -> &Arc<Connection> {
        &self.native.conn
    }
    pub(crate) fn kernel_genesis(
        reservoir: Reservoir,
        milestone: &num_bigint::BigUint,
    ) -> Result<Self> {
        let schema = format!(
            "{} UPDATE {} SET milestone='{milestone}'; UPDATE kernel_state SET activity='{milestone}'",
            crate::kernel::schema(reservoir),
            reservoir.name()
        );
        Self::genesis_schema(crate::kernel::ID, &schema)
    }
    /// Whether it has recorded no Flow.
    pub fn is_empty(&self) -> Result<bool> {
        let mut empty = true;
        rows(&self.native.conn, "SELECT id FROM flows LIMIT 1", |_| {
            empty = false;
            Ok(())
        })?;
        Ok(empty)
    }
    /// Every Flow, with zero for one that has no commit yet.
    pub fn flows(&self) -> Result<BTreeMap<String, Viewpoint>> {
        let mut query = self
            .native
            .conn
            .query("SELECT id, viewpoint FROM flows ORDER BY id")?
            .unwrap();
        let mut result = BTreeMap::new();
        loop {
            match query.step()? {
                StepResult::Row => {
                    let row = query.row().unwrap();
                    result.insert(
                        row.get::<String>(0)?,
                        Viewpoint::parse(&row.get::<String>(1)?)?,
                    );
                }
                StepResult::Done => break,
                StepResult::IO => self.native.io.step()?,
                other => anyhow::bail!("unexpected query result: {other:?}"),
            }
        }
        Ok(result)
    }

    /// The Flow's latest committed Viewpoint, if it exists and has one.
    pub fn latest(&self, flow: &str) -> Result<Option<Viewpoint>> {
        let mut query = self
            .native
            .conn
            .prepare("SELECT viewpoint FROM flows WHERE id = ?1")?;
        query.bind_at(
            NonZeroUsize::new(1).unwrap(),
            Value::build_text(flow.to_owned()),
        )?;
        match ready_step(&*self.native.io, || query.step())? {
            StepResult::Row => {
                let viewpoint = Viewpoint::parse(&query.row().unwrap().get::<String>(0)?)?;
                ensure!(
                    matches!(
                        ready_step(&*self.native.io, || query.step())?,
                        StepResult::Done
                    ),
                    "duplicate Flow"
                );
                Ok((!viewpoint.is_none()).then_some(viewpoint))
            }
            StepResult::Done => Ok(None),
            other => anyhow::bail!("unexpected in-memory query result: {other:?}"),
        }
    }

    pub fn flow_revision(&self, flow: &str) -> Result<Option<uuid::Uuid>> {
        flow_revision(&self.native.conn, flow)
    }

    /// How strong a lease of the Flow's must be, or none if there is no such Flow.
    pub fn strength(&self, flow: &str) -> Result<Option<Vec<u8>>> {
        let mut query = (self.native.conn).prepare("SELECT strength FROM flows WHERE id=?1")?;
        let first = NonZeroUsize::new(1).unwrap();
        query.bind_at(first, Value::build_text(flow.to_owned()))?;
        let mut strength = None;
        query.run_with_row_callback(|row| {
            strength = row.get::<&Value>(0)?.to_blob().map(<[u8]>::to_vec);
            Ok(())
        })?;
        Ok(strength)
    }

    pub fn location(&self, flow: &str, viewpoint: &Viewpoint) -> Result<Option<Location>> {
        let mut query = self.native.conn.prepare("SELECT upstream, blob_offset, content_length, sha384 FROM marker_ranges WHERE flow=?1 AND downstream=?2")?;
        query.bind_at(
            NonZeroUsize::new(1).unwrap(),
            Value::build_text(flow.to_owned()),
        )?;
        query.bind_at(
            NonZeroUsize::new(2).unwrap(),
            Value::build_text(viewpoint.lexidecimal()),
        )?;
        match ready_step(&*self.native.io, || query.step())? {
            StepResult::Done => Ok(None),
            StepResult::Row => {
                let row = query.row().unwrap();
                let upstream = crate::lexidecimal::decode(&row.get::<String>(0)?)?
                    .to_biguint()
                    .ok_or_else(|| anyhow::anyhow!("negative upstream Milestone"))?;
                let location = Location {
                    upstream,
                    offset: u64::try_from(row.get::<i64>(1)?)?,
                    length: u64::try_from(row.get::<i64>(2)?)?,
                    sha384: row.get(3)?,
                };
                ensure!(
                    matches!(
                        ready_step(&*self.native.io, || query.step())?,
                        StepResult::Done
                    ),
                    "duplicate marker location"
                );
                Ok(Some(location))
            }
            other => anyhow::bail!("unexpected location query result: {other:?}"),
        }
    }

    pub fn milestone(&self) -> Result<String> {
        let mut query = self
            .native
            .conn
            .query(format!(
                "SELECT milestone FROM {} WHERE id = 1",
                self.owner()?.name()
            ))?
            .unwrap();
        ensure!(
            matches!(
                ready_step(&*self.native.io, || query.step())?,
                StepResult::Row
            ),
            "missing applied Milestone"
        );
        let value = query.row().unwrap().get::<String>(0)?;
        ensure!(
            matches!(
                ready_step(&*self.native.io, || query.step())?,
                StepResult::Done
            ),
            "duplicate applied Milestone"
        );
        Ok(value)
    }

    /// A branch that a test can change through its connection.
    #[cfg(test)]
    pub(crate) fn writable(&self) -> Result<Self> {
        let (native, _) = self.branch(None)?;
        Ok(Self { native, view: None })
    }
    /// A branch to change, after what `log` adds.
    fn branch(&self, log: Option<&[u8]>) -> Result<(Native, Arc<cow::Store>)> {
        let store = cow::Store::fork(self.view()?.clone())?;
        Ok((Native::connect(&store, log)?, store))
    }

    pub fn stage(
        &self,
        milestone: &str,
        markers: &BTreeMap<String, Marker>,
        first: bool,
    ) -> Result<(Self, Edit)> {
        self.stage_observed(milestone, markers, first, &mut |_| {})
    }

    fn stage_observed(
        &self,
        milestone: &str,
        markers: &BTreeMap<String, Marker>,
        first: bool,
        observed: &mut impl FnMut(&str),
    ) -> Result<(Self, Edit)> {
        let branch = self.branch(None)?;
        observed("open_branch");
        Self::transact(&branch.0, milestone, markers)?;
        observed("transaction");
        self.capture_observed(branch, first, observed)
    }

    fn transact(
        native: &Native,
        milestone: &str,
        markers: &BTreeMap<String, Marker>,
    ) -> Result<()> {
        Self::transact_ranges(
            native,
            milestone,
            markers
                .iter()
                .map(|(flow, marker)| (flow.as_str(), marker.viewpoint.as_str())),
            &[],
            &[crate::event::FlowCommand {
                markers: markers.clone(),
            }],
        )
    }

    fn transact_ranges<'a>(
        native: &Native,
        milestone: &str,
        values: impl IntoIterator<Item = (&'a str, &'a str)>,
        ranges: &[crate::event::BlobRange],
        commands: &[crate::event::FlowCommand],
    ) -> Result<()> {
        let conn = &native.conn;
        conn.set_portable_logical_changes_enabled(true);
        let upstream = crate::lexidecimal::encode(
            &num_bigint::BigInt::parse_bytes(milestone.as_bytes(), 10)
                .ok_or_else(|| anyhow::anyhow!("invalid Milestone"))?,
        );
        conn.execute("BEGIN CONCURRENT")?;
        promotion::retain_markers(native, commands, &upstream)?;
        let markers = commands.iter().flat_map(|command| &command.markers);
        let covered: BTreeMap<_, _> = markers
            .map(|(flow, marker)| ((flow.as_str(), marker.viewpoint.as_str()), &marker.covers))
            .collect();
        let now = crate::cleanup::now()?;
        let end_staging = |flow: &str, viewpoint: &str| {
            let covers = covered.get(&(flow, viewpoint)).copied();
            let covers = covers.and_then(Option::as_deref).unwrap_or_default();
            cleanup::end_staging(conn, flow, viewpoint, covers, &now)
        };
        for (flow, viewpoint) in values {
            let mut stmt = conn.prepare("INSERT INTO flows (id, viewpoint) VALUES (?1, ?2) ON CONFLICT (id) DO UPDATE SET viewpoint = excluded.viewpoint")?;
            stmt.bind_at(
                NonZeroUsize::new(1).unwrap(),
                Value::build_text(flow.to_owned()),
            )?;
            stmt.bind_at(
                NonZeroUsize::new(2).unwrap(),
                Value::build_text(viewpoint.to_owned()),
            )?;
            stmt.run_ignore_rows()?;
            end_staging(flow, viewpoint)?;
        }
        for range in ranges {
            end_staging(&range.flow, &range.viewpoint.decimal())?;
            let mut stmt = conn.prepare("INSERT INTO marker_ranges(flow,downstream,upstream,blob_offset,content_length,sha384) VALUES(?1,?2,?3,?4,?5,?6)")?;
            for (index, value) in [
                Value::build_text(range.flow.clone()),
                Value::build_text(range.viewpoint.lexidecimal()),
                Value::build_text(upstream.clone()),
                Value::from_i64(i64::try_from(range.offset)?),
                Value::from_i64(i64::try_from(range.length)?),
                Value::build_text(range.sha384.clone()),
            ]
            .into_iter()
            .enumerate()
            {
                stmt.bind_at(NonZeroUsize::new(index + 1).unwrap(), value)?;
            }
            stmt.run_ignore_rows()?;
        }
        let mut stmt = conn.prepare("UPDATE basin SET milestone = ?1 WHERE id = 1")?;
        stmt.bind_at(
            NonZeroUsize::new(1).unwrap(),
            Value::build_text(milestone.to_owned()),
        )?;
        stmt.run_ignore_rows()?;
        drop(stmt);
        conn.execute("COMMIT")?;
        Ok(())
    }

    #[cfg(test)]
    fn capture(&self, branch: (Native, Arc<cow::Store>), first: bool) -> Result<(Self, Edit)> {
        self.capture_observed(branch, first, &mut |_| {})
    }

    fn capture_observed(
        &self,
        (native, store): (Native, Arc<cow::Store>),
        first: bool,
        observed: &mut impl FnMut(&str),
    ) -> Result<(Self, Edit)> {
        let before = self.image()?;
        let log = read_file(&*native.io, &*native.storage.get_logical_log_file())?;
        let frames = std::mem::take(&mut *native.storage.frames.lock().unwrap());
        ensure!(
            frames.len() == 1 && log.len() > LOG_HDR_SIZE,
            "expected one captured transaction"
        );
        ensure!(
            log[LOG_HDR_SIZE..] == frames[0].0,
            "captured logical frame differs from log"
        );
        let logical = LogicalFrames {
            base: first.then(|| Blob(before.clone())),
            header: Blob(log[..LOG_HDR_SIZE].to_vec()),
            frames,
        };
        validate_log(&native.io, native.storage.get_logical_log_file(), log.len())?;
        observed("logical_capture");
        let next = native.settle(&store)?;
        observed("checkpoint");
        let image = next.image()?;
        observed("image_read");
        let physical = PhysicalFrames::between(&before, &image);
        observed("page_diff_hash");
        let edit = Edit {
            version: VERSION.into(),
            logical,
            physical,
        };
        ensure!(
            edit.ingest_logical(self)?.image()? == image,
            "logical replay differs from captured physical state"
        );
        observed("logical_replay_verify");
        Ok((next, edit))
    }

    pub fn ingest_logical(before: &Self, logical: &LogicalFrames) -> Result<Self> {
        let log = logical.validated_bytes()?;
        let (native, store) = before.branch(Some(&log))?;
        native.settle(&store)
    }
}

impl Edit {
    pub fn validate_version(&self) -> Result<()> {
        ensure!(
            self.version == VERSION,
            "unsupported Turso edit version {:?}; expected {VERSION}",
            self.version
        );
        Ok(())
    }

    pub fn ingest_logical(&self, before: &State) -> Result<State> {
        self.validate_version()?;
        ensure!(
            before.view()?.digest()? == self.physical.before,
            "logical edit base mismatch"
        );
        let state = State::ingest_logical(before, &self.logical)?;
        ensure!(
            state.view()?.size() == self.physical.size
                && state.view()?.digest()? == self.physical.after,
            "logical edit result mismatch"
        );
        Ok(state)
    }
}

impl LogicalFrames {
    pub fn validated_bytes(&self) -> Result<Vec<u8>> {
        ensure!(
            self.header.0.len() == LOG_HDR_SIZE && self.frames.len() == 1,
            "invalid logical frame envelope"
        );
        let mut log = self.header.0.clone();
        for frame in &self.frames {
            log.extend_from_slice(&frame.0);
        }
        let io: Arc<dyn IO> = Arc::new(MemoryIO::new());
        let file = io.open_file("validate-log", OpenFlags::default(), false)?;
        write_file(&*io, &*file, &log)?;
        validate_log(&io, file, log.len())?;
        Ok(log)
    }
}

impl PhysicalFrames {
    fn between(before: &[u8], after: &[u8]) -> Self {
        Self {
            before: hash(before),
            after: hash(after),
            size: after.len() as u64,
            pages: after
                .chunks(PAGE_SIZE)
                .enumerate()
                .filter(|&(index, data)| {
                    before.get(index * PAGE_SIZE..(index + 1) * PAGE_SIZE) != Some(data)
                })
                .map(|(index, data)| PageFrame {
                    number: index as u64 + 1,
                    data: Blob(data.to_vec()),
                })
                .collect(),
        }
    }

    pub fn ingest(&self, before: &State) -> Result<State> {
        ensure!(
            before.view()?.digest()? == self.before,
            "physical edit base mismatch"
        );
        ensure!(
            self.size >= PAGE_SIZE as u64 && self.size.is_multiple_of(PAGE_SIZE as u64),
            "invalid database size"
        );
        let mut pages = BTreeMap::new();
        let mut previous = 0;
        for page in &self.pages {
            ensure!(
                page.number > previous
                    && page.number <= self.size / PAGE_SIZE as u64
                    && page.data.0.len() == PAGE_SIZE,
                "invalid page frame"
            );
            pages.insert(page.number, page.data.0.clone());
            previous = page.number;
        }
        let after = before.install(self.size, &pages)?;
        ensure!(
            after.view()?.digest()? == self.after,
            "physical edit result mismatch"
        );
        Ok(after)
    }
}

fn hash(bytes: &[u8]) -> String {
    format!("{:x}", Sha384::digest(bytes))
}

/// Where this server keeps files that it may lose.
fn local_root() -> Result<std::path::PathBuf> {
    let root = std::env::var_os("BASINSYNC_DATA_DIR")
        .map(std::path::PathBuf::from)
        .unwrap_or_else(|| std::path::PathBuf::from(".local/state"));
    std::fs::create_dir_all(&root)?;
    Ok(root)
}
fn local_directory() -> Result<tempfile::TempDir> {
    Ok(tempfile::Builder::new()
        .prefix("basinsync-")
        .tempdir_in(local_root()?)?)
}
/// A file there without a name.
pub(crate) fn scratch_file() -> Result<std::fs::File> {
    Ok(tempfile::tempfile_in(local_root()?)?)
}

/// One version of a database's rows, read as needed.
pub(crate) struct Rows {
    conn: Arc<Connection>,
    prepared: Mutex<HashMap<String, turso_core::Statement>>,
}
impl Rows {
    /// Those that `conn` sees.
    pub(crate) fn of(conn: Arc<Connection>) -> Self {
        Self {
            conn,
            prepared: Mutex::default(),
        }
    }
    pub(crate) fn select<T>(
        &self,
        sql: &str,
        values: impl IntoIterator<Item = Value>,
        mut read: impl FnMut(&turso_core::Row) -> Result<T>,
    ) -> Result<Vec<T>> {
        let mut found = vec![];
        self.each(sql, values, |row| {
            found.push(read(row)?);
            Ok(true)
        })?;
        Ok(found)
    }
    /// Read rows for as long as `read` returns `true`.
    pub(crate) fn each(
        &self,
        sql: &str,
        values: impl IntoIterator<Item = Value>,
        mut read: impl FnMut(&turso_core::Row) -> Result<bool>,
    ) -> Result<()> {
        let mut prepared = self.prepared.lock().unwrap();
        // One that fails is prepared anew.
        let mut statement = match prepared.remove(sql) {
            Some(statement) => statement,
            None => self.conn.prepare(sql)?,
        };
        for (index, value) in values.into_iter().enumerate() {
            statement.bind_at((index + 1).try_into()?, value)?;
        }
        let mut wanted = Ok(true);
        while let Ok(true) = wanted
            && let Some(row) = statement.run_one_step_blocking(|| Ok(()), || Ok(()))?
        {
            wanted = read(row);
        }
        statement.reset()?;
        prepared.insert(sql.to_owned(), statement);
        wanted.map(drop)
    }
}

/// A branch of a database that no event or backup has, so nothing captures it.
pub(crate) struct Branch {
    native: Native,
    store: Arc<cow::Store>,
}
impl Branch {
    pub(crate) fn of(view: Arc<cow::View>, name: &str) -> Result<Self> {
        let store = cow::Store::fork_as(view, name)?;
        let native = Native::connect_at(store.io(), store.path().into(), None, false)?;
        native.conn.pragma_update("cache_size", -2048)?;
        Ok(Self { native, store })
    }
    /// Make its next version. Go back to a branch of the one before if that fails.
    pub(crate) fn transaction(
        &self,
        change: impl FnOnce(&Arc<Connection>) -> Result<()>,
    ) -> Result<()> {
        let conn = &self.native.conn;
        conn.execute("BEGIN CONCURRENT")?;
        change(conn)?;
        conn.execute("COMMIT")?;
        self.native.checkpoint()?;
        self.store.seal();
        Ok(())
    }
    pub(crate) fn snapshot(&self) -> Result<Arc<cow::View>> {
        self.store.pin()
    }
}

struct Native {
    conn: Arc<Connection>,
    io: Arc<dyn IO>,
    storage: Arc<CapturedStorage>,
}
impl Native {
    /// To change what `store` has, once.
    fn connect(store: &Arc<cow::Store>, log: Option<&[u8]>) -> Result<Self> {
        Self::connect_at(store.io(), store.path().into(), log, true)
    }
    fn read(view: &Arc<cow::View>) -> Result<Self> {
        let (conn, io) = view.open()?;
        // Never written, as the connection cannot write.
        let log = io.open_file("unused-log", OpenFlags::default(), false)?;
        Ok(Self {
            conn,
            storage: Arc::new(CapturedStorage {
                inner: Arc::new(Storage::new(log, io.clone(), None)),
                frames: Mutex::default(),
            }),
            io,
        })
    }
    /// Checkpoint, close, and read what `store` then has.
    fn settle(self, store: &Arc<cow::Store>) -> Result<State> {
        self.checkpoint()?;
        drop(self);
        store.seal();
        State::latest_in(store)
    }
    fn connect_at(
        io: Arc<dyn IO>,
        path: String,
        log: Option<&[u8]>,
        capture: bool,
    ) -> Result<Self> {
        let log_file = io.open_file(&format!("{path}-log"), OpenFlags::default(), false)?;
        if let Some(log) = log {
            write_file(&*io, &*log_file, log)?;
        }
        let storage = Arc::new(CapturedStorage {
            inner: Arc::new(Storage::new(log_file, io.clone(), None)),
            frames: Mutex::default(),
        });
        storage.set_checkpoint_threshold(-1);
        let db = Database::open(
            io.clone(),
            &path,
            OpenOptions::new(Arc::new(SqliteDialect)).durable_storage(if capture {
                storage.clone() as Arc<dyn DurableStorage>
            } else {
                storage.inner.clone()
            }),
        )?;
        let conn = db.connect(ConnectOpts::new())?;
        Ok(Self { conn, io, storage })
    }
    fn checkpoint(&self) -> Result<()> {
        self.conn.checkpoint(CheckpointMode::Truncate {
            upper_bound_inclusive: None,
        })?;
        Ok(())
    }
}
pub(crate) fn rows(
    conn: &Arc<Connection>,
    sql: &str,
    mut row: impl FnMut(&turso_core::Row) -> Result<()>,
) -> Result<()> {
    conn.prepare(sql)?.run_with_row_callback(|r| {
        row(r).map_err(|e| turso_core::LimboError::InternalError(e.to_string()))
    })?;
    Ok(())
}
fn ready_step(
    io: &dyn IO,
    mut step: impl FnMut() -> turso_core::Result<StepResult>,
) -> Result<StepResult> {
    loop {
        match step()? {
            StepResult::IO => io.step()?,
            result => return Ok(result),
        }
    }
}
fn read_file(io: &dyn IO, file: &dyn File) -> Result<Vec<u8>> {
    let size = usize::try_from(file.size()?)?;
    if size == 0 {
        return Ok(vec![]);
    }
    let buffer = Arc::new(Buffer::new_temporary(size));
    let complete = Completion::new_read(buffer.clone(), |_| None);
    io.wait_for_completion(file.pread(0, complete)?)?;
    Ok(buffer.as_slice().to_vec())
}
fn write_file(io: &dyn IO, file: &dyn File, data: &[u8]) -> Result<()> {
    if !data.is_empty() {
        let buffer = Arc::new(Buffer::new_temporary(data.len()));
        buffer.as_mut_slice().copy_from_slice(data);
        io.wait_for_completion(file.pwrite(0, buffer, Completion::new_write(|_| {}))?)?;
    }
    Ok(())
}
fn validate_log(io: &Arc<dyn IO>, file: Arc<dyn File>, size: usize) -> Result<()> {
    let mut reader = StreamingLogicalLogReader::new(file, None);
    reader.read_header(io)?;
    let mut count = 0;
    while let Some(frame) = io.block(|| reader.next_portable_change_frame())? {
        ensure!(
            !frame.payload.is_empty(),
            "portable logical changes missing"
        );
        count += 1;
    }
    ensure!(
        count == 1 && reader.last_valid_offset() == size,
        "incomplete or invalid logical frame"
    );
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn flow_revisions_are_stable_unique_and_recovered_from_frames() -> Result<()> {
        let genesis = State::genesis(Reservoir::Basin)?;
        let make = |vp: &str| Marker {
            covers: None,
            context: Default::default(),
            edges: Default::default(),
            verified: Default::default(),
            viewpoint: vp.into(),
            sha384: hash(&[]),
            blob: vec![],
        };
        let (first, edit) = genesis.stage(
            "1",
            &BTreeMap::from([("a".into(), make("1")), ("b".into(), make("1"))]),
            true,
        )?;
        let a = first.flow_revision("a")?.unwrap();
        let b = first.flow_revision("b")?.unwrap();
        assert_eq!(a.get_version_num(), 4);
        assert_ne!(a, b);
        assert_eq!(edit.ingest_logical(&genesis)?.flow_revision("a")?, Some(a));
        let (next, edit) = first.stage("2", &BTreeMap::from([("a".into(), make("2"))]), false)?;
        assert_eq!(next.flow_revision("a")?, Some(a));
        assert_eq!(next.flow_revision("b")?, Some(b));
        assert_eq!(edit.ingest_logical(&first)?.image()?, next.image()?);
        assert_eq!(
            State::from_image(&next.image()?)?.flow_revision("a")?,
            Some(a)
        );
        Ok(())
    }
    #[test]
    fn logical_recovery_reproduces_physical_database() -> Result<()> {
        let state = State::genesis(Reservoir::Basin)?;
        let marker = Marker {
            covers: None,
            context: Default::default(),
            edges: Default::default(),
            verified: Default::default(),
            viewpoint: "1".into(),
            sha384: hash(&[]),
            blob: vec![],
        };
        let (next, edit) = state.stage("1", &BTreeMap::from([("a".into(), marker)]), true)?;
        let logical = edit.ingest_logical(&state)?;
        let physical = edit.physical.ingest(&state)?.image()?;
        assert_eq!(next.image()?, physical);
        assert_eq!(logical.image()?, physical);
        assert_eq!(logical.flows()?["a"].decimal(), "1");
        Ok(())
    }
    fn assert_reconstruction(base: &State, next: &State, edit: &Edit) -> Result<()> {
        let bytes = flexbuffers::to_vec(edit)?;
        let decoded = Edit::deserialize(flexbuffers::Reader::get_root(bytes.as_slice())?)?;
        let edit = &decoded;
        assert_eq!(edit.version, VERSION);
        let logical = edit.ingest_logical(base)?.image()?;
        let reopened = edit.physical.ingest(base)?;
        let image = reopened.image()?;
        assert_eq!(logical, image, "logical and physical images differ");
        assert_eq!(image, next.image()?);
        assert_eq!(reopened.flows()?, next.flows()?);
        assert_eq!(reopened.milestone()?, next.milestone()?);
        let result = reopened.native.conn.pragma_query("integrity_check")?;
        assert_eq!(result, vec![vec![Value::build_text("ok")]]);
        Ok(())
    }

    #[test]
    fn page_splits_overflow_utf8_and_large_counters_reconstruct() -> Result<()> {
        let mut state = State::genesis(Reservoir::Basin)?;
        let huge_number = num_bigint::BigUint::from(1u8) << 1024usize;
        let huge = huge_number.to_string();
        for round in 0..4 {
            let markers = (0..300)
                .map(|n| {
                    (
                        format!(
                            "{n:04}/雪/'/{}",
                            "x".repeat(if n == 1 { 20000 } else { 150 })
                        ),
                        Marker {
                            covers: None,
                            context: Default::default(),
                            edges: Default::default(),
                            verified: Default::default(),
                            viewpoint: huge.clone(),
                            sha384: hash(&[]),
                            blob: vec![],
                        },
                    )
                })
                .collect();
            let (next, edit) = state.stage(
                &(&huge_number + round as u32).to_string(),
                &markers,
                round == 0,
            )?;
            assert_reconstruction(&state, &next, &edit)?;
            state = next;
        }
        assert!(state.image()?.len() > PAGE_SIZE * 10);
        Ok(())
    }

    #[test]
    fn deletes_rollback_and_freelist_reuse_reconstruct() -> Result<()> {
        let initial = State::genesis(Reservoir::Basin)?;
        let markers = (0..600)
            .map(|n| {
                (
                    format!("{n:04}/{}", "x".repeat(200)),
                    Marker {
                        covers: None,
                        context: Default::default(),
                        edges: Default::default(),
                        verified: Default::default(),
                        viewpoint: "1".into(),
                        sha384: hash(&[]),
                        blob: vec![],
                    },
                )
            })
            .collect();
        let (mut state, _) = initial.stage("1", &markers, true)?;
        for sql in [
            "DELETE FROM flows WHERE rowid % 2 = 0; UPDATE basin SET milestone = '2'",
            "UPDATE flows SET viewpoint = '340282366920938463463374607431768211456'; UPDATE basin SET milestone = '3'",
            "DELETE FROM flows; UPDATE basin SET milestone = '4'",
            "INSERT INTO flows VALUES ('reused', '0', x'', '00000000-0000-4000-8000-000000000001'); UPDATE basin SET milestone = '5'",
        ] {
            let (native, store) = state.branch(None)?;
            native.conn.set_portable_logical_changes_enabled(true);
            native.conn.execute(
                "BEGIN CONCURRENT; INSERT INTO flows VALUES ('abandoned', '999', x'', '00000000-0000-4000-8000-000000000001'); ROLLBACK",
            )?;
            native.conn.execute("BEGIN CONCURRENT")?;
            native.conn.execute(sql)?;
            native.conn.execute("COMMIT")?;
            let (next, edit) = state.capture((native, store), false)?;
            assert_reconstruction(&state, &next, &edit)?;
            assert!(next.latest("abandoned")?.is_none());
            state = next;
        }
        assert_eq!(state.flows()?.len(), 1);
        Ok(())
    }

    proptest::proptest! {
        // Each run draws new cases; set PROPTEST_CASES for a deeper search.
    #![proptest_config(proptest::test_runner::Config::with_cases(std::env::var("PROPTEST_CASES").ok().and_then(|c| c.parse().ok()).unwrap_or(32)))]
        #[test]
        fn randomized_histories_reconstruct_at_every_prefix(ops in proptest::collection::vec(proptest::collection::vec(0u16..80, 1..16), 2..40)) {
            let mut state = State::genesis(Reservoir::Basin).unwrap();
            let mut expected: BTreeMap<String, Viewpoint> = BTreeMap::new();
            for (n, batch) in ops.into_iter().enumerate() {
                let mut markers = BTreeMap::new();
                for id in batch {
                    let flow = format!("{id}/\"/雪/{}", "z".repeat(id as usize));
                    let viewpoint = expected.get(&flow).map_or_else(Viewpoint::first, Viewpoint::next);
                    markers.insert(flow.clone(), Marker { covers: None, context: Default::default(),
            edges: Default::default(), verified: Default::default(), viewpoint: viewpoint.decimal(), sha384: hash(&[]), blob: vec![] });
                }
                for (flow, marker) in &markers { expected.insert(flow.clone(), marker.validate().unwrap()); }
                let (next, edit) = state.stage(&(n+1).to_string(), &markers, n == 0).unwrap();
                assert_reconstruction(&state, &next, &edit).unwrap();
                proptest::prop_assert_eq!(next.flows().unwrap(), expected.clone());
                state = next;
            }
        }
    }

    #[test]
    fn rejects_truncated_corrupt_reordered_and_wrong_base_frames() -> Result<()> {
        let state = State::genesis(Reservoir::Basin)?;
        let markers = BTreeMap::from([(
            "flow".into(),
            Marker {
                covers: None,
                context: Default::default(),
                edges: Default::default(),
                verified: Default::default(),
                viewpoint: "1".into(),
                sha384: hash(&[]),
                blob: vec![],
            },
        )]);
        let (_, edit) = state.stage("1", &markers, true)?;
        let other = State::genesis(Reservoir::Jet)?;
        for length in 0..edit.logical.frames[0].0.len() {
            let mut bad = edit.logical.clone();
            bad.frames[0].0.truncate(length);
            assert!(
                State::ingest_logical(&state, &bad).is_err(),
                "accepted logical prefix {length}"
            );
        }
        for position in [0, 10, edit.logical.frames[0].0.len() - 1] {
            let mut bad = edit.logical.clone();
            bad.frames[0].0[position] ^= 1;
            assert!(State::ingest_logical(&state, &bad).is_err());
        }
        for position in 0..edit.logical.header.0.len() {
            let mut bad = edit.logical.clone();
            bad.header.0[position] ^= 1;
            assert!(
                bad.validated_bytes().is_err(),
                "accepted corrupt log header byte {position}"
            );
        }
        let mut bad = edit.logical.clone();
        bad.frames.push(bad.frames[0].clone());
        assert!(State::ingest_logical(&state, &bad).is_err());
        let mut bad = edit.physical.clone();
        bad.pages.reverse();
        assert!(bad.ingest(&state).is_err());
        let mut bad = edit.physical.clone();
        bad.pages[0].data.0[0] ^= 1;
        assert!(bad.ingest(&state).is_err());
        assert!(edit.physical.ingest(&other).is_err());
        assert!(edit.ingest_logical(&other).is_err());
        let mut bad = edit.clone();
        bad.version = "incompatible".into();
        assert!(
            bad.ingest_logical(&state)
                .err()
                .unwrap()
                .to_string()
                .contains("unsupported Turso edit version")
        );
        let mut bad = edit.clone();
        bad.physical.after = "00".repeat(48);
        assert!(bad.ingest_logical(&state).is_err());
        let mut bad = edit.physical.clone();
        bad.pages.clear();
        assert!(bad.ingest(&state).is_err());
        Ok(())
    }
}

pub mod wal;
