use crate::{
    deltaflow::Leases,
    event::Marker,
    lexidecimal::Viewpoint,
    store::{Read, texts},
};
use anyhow::{Result, ensure};
use std::{
    collections::{BTreeMap, HashMap},
    num::NonZeroUsize,
    sync::{Arc, Mutex},
};
use turso_core::{
    Buffer, CheckpointMode, Completion, ConnectOpts, Connection, Database, File, IO, OpenFlags,
    OpenOptions, SqliteDialect, StepResult, Value,
    mvcc::persistent_storage::{
        DurableStorage, Storage,
        logical_log::{LOG_HDR_SIZE, LogTxFrameInfo},
    },
};

pub(crate) mod branching;
mod cleanup;
pub(crate) mod compaction;
pub mod cow;
#[cfg(test)]
mod deep;
mod heap;
#[cfg(test)]
mod mbt;
mod promotion;
pub(crate) mod rows;
pub mod writer;

pub const ID: &str = "default.turso";
pub const VERSION: &str = "0.9.0-pre.1+032f5bb2c7e74107f7ef9b66d576312379000a88";
pub const PAGE_SIZE: usize = 16384;
pub const SCHEMA: &str = "CREATE TABLE basin (id INTEGER PRIMARY KEY CHECK (id = 1), milestone TEXT NOT NULL); CREATE TABLE flows (id TEXT PRIMARY KEY NOT NULL, viewpoint TEXT NOT NULL, revision TEXT NOT NULL DEFAULT (uuid4_str()) CHECK(revision<>''), source TEXT, source_milestone TEXT, source_strength BLOB); CREATE INDEX flows_source ON flows(source, source_milestone, id); CREATE TABLE flow_tails (flow TEXT PRIMARY KEY NOT NULL, milestone TEXT NOT NULL, update_id BLOB NOT NULL, strength BLOB NOT NULL, coordinate TEXT NOT NULL, crc32c TEXT NOT NULL, compacted TEXT NOT NULL DEFAULT '0zg0', compacted_coordinate TEXT NOT NULL DEFAULT '0', compacted_crc32c TEXT NOT NULL DEFAULT '00000000'); CREATE TABLE bulk_orders (flow TEXT NOT NULL, lowest TEXT NOT NULL, highest TEXT NOT NULL, coordinate TEXT NOT NULL, bulkmanifest_start INTEGER NOT NULL CHECK (bulkmanifest_start > 0), base_crc32c TEXT NOT NULL, crc32c TEXT NOT NULL, update_id BLOB NOT NULL, manifest BLOB NOT NULL, etag TEXT NOT NULL DEFAULT '', PRIMARY KEY (flow, lowest)); CREATE INDEX bulk_orders_etag ON bulk_orders (etag, flow, lowest); CREATE TABLE flow_locks (holder TEXT PRIMARY KEY NOT NULL, target TEXT NOT NULL, milestone TEXT NOT NULL, created DATETIME NOT NULL); CREATE INDEX flow_locks_target ON flow_locks (target, milestone, holder); CREATE TABLE marker_ranges (flow TEXT NOT NULL, downstream TEXT NOT NULL, upstream TEXT NOT NULL, blob_offset INTEGER NOT NULL CHECK(blob_offset>=0), content_length INTEGER NOT NULL CHECK(content_length>=0), sha384 TEXT NOT NULL, covers TEXT NOT NULL, weakest BLOB, strongest BLOB, PRIMARY KEY(flow, downstream)); CREATE INDEX marker_ranges_upstream ON marker_ranges(upstream); CREATE TABLE userspace_nodes (id TEXT PRIMARY KEY NOT NULL, content_length INTEGER NOT NULL CHECK(content_length>=0), reserved DATETIME NOT NULL, etag TEXT NOT NULL, promoted DATETIME NOT NULL, revision TEXT NOT NULL DEFAULT (uuid4_str()) CHECK(revision<>''), freed DATETIME NOT NULL DEFAULT '', marked DATETIME NOT NULL DEFAULT '', context TEXT NOT NULL DEFAULT '{}'); CREATE INDEX userspace_nodes_promotion ON userspace_nodes(promoted,marked); CREATE INDEX userspace_nodes_freed ON userspace_nodes(freed,id); CREATE TABLE sweeping_tasks (flow TEXT NOT NULL, viewpoint TEXT NOT NULL, prioritized DATETIME NOT NULL, PRIMARY KEY(flow,viewpoint)); CREATE INDEX sweeping_tasks_prioritized ON sweeping_tasks(prioritized,flow,viewpoint); CREATE TABLE marking_tasks (flow TEXT NOT NULL, viewpoint TEXT NOT NULL, upstream TEXT NOT NULL, prioritized DATETIME NOT NULL DEFAULT CURRENT_TIMESTAMP, PRIMARY KEY(flow,viewpoint)); CREATE INDEX marking_tasks_prioritized ON marking_tasks(prioritized,flow,viewpoint); CREATE TABLE userspace_edges (node TEXT NOT NULL, retainer TEXT NOT NULL, PRIMARY KEY(node, retainer), CHECK(retainer<node)); CREATE TABLE staging_areas (flow TEXT PRIMARY KEY NOT NULL, viewpoint TEXT NOT NULL, opened DATETIME NOT NULL, heartbeat DATETIME NOT NULL); CREATE INDEX staging_areas_heartbeat ON staging_areas(heartbeat, flow); CREATE INDEX userspace_edges_retainer ON userspace_edges(retainer, node); CREATE TABLE flow_compactions (flow TEXT PRIMARY KEY NOT NULL, viewpoint TEXT NOT NULL, finished TEXT NOT NULL, floor BLOB NOT NULL); CREATE TABLE compaction_tasks (flow TEXT PRIMARY KEY NOT NULL, viewpoint TEXT NOT NULL, prioritized DATETIME NOT NULL); CREATE INDEX compaction_tasks_prioritized ON compaction_tasks (prioritized, flow); CREATE TABLE kept_ranges (flow TEXT NOT NULL, viewpoint TEXT NOT NULL, after TEXT NOT NULL, through TEXT NOT NULL, weakest BLOB, strongest BLOB, PRIMARY KEY (flow, viewpoint)); CREATE TABLE erasure_tasks (flow TEXT NOT NULL, viewpoint TEXT NOT NULL, until TEXT NOT NULL, after TEXT NOT NULL, through TEXT NOT NULL, prioritized DATETIME NOT NULL, PRIMARY KEY (flow, viewpoint)); CREATE INDEX erasure_tasks_prioritized ON erasure_tasks (prioritized, flow, viewpoint); INSERT INTO basin VALUES (1, '0');";

/// It keeps what each transaction logs, which says which rows it touched.
#[derive(Debug)]
struct CapturedStorage {
    inner: Arc<dyn DurableStorage>,
    frames: Mutex<Vec<Vec<u8>>>,
}
impl CapturedStorage {
    fn take(&self) -> Vec<Vec<u8>> {
        std::mem::take(&mut *self.frames.lock().unwrap())
    }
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
                .push(bytes.as_slice()[start..].to_vec());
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
    pub covers: num_bigint::BigUint,
    /// What its state relies on where it has no edge.
    pub leases: Option<Leases>,
}

/// How strong a lease of the Flow's must be, or none if there is no such Flow.
pub(crate) fn floor(conn: &Arc<Connection>, flow: &str) -> Result<Option<Vec<u8>>> {
    let sql =
        "SELECT c.floor FROM flows f LEFT JOIN flow_compactions c ON c.flow=f.id WHERE f.id=?1";
    let flow = Value::build_text(flow.to_owned());
    let found = Rows::of(conn.clone()).select(sql, [flow], |row| {
        Ok(strength(row.get_value(0))?.unwrap_or_default())
    })?;
    Ok(found.into_iter().next())
}

/// How strong a Flow is before its first event, or none if there is no such Flow.
pub(crate) fn opening(conn: &Arc<Connection>, flow: &str) -> Result<Option<Vec<u8>>> {
    let sql = "SELECT source_strength FROM flows WHERE id=?1";
    let flow = Value::build_text(flow.to_owned());
    let found = Rows::of(conn.clone()).select(sql, [flow], |row| {
        Ok(strength(row.get_value(0))?.unwrap_or_default())
    })?;
    Ok(found.into_iter().next())
}

/// The band in these two columns, unless they are null.
pub(crate) fn band(row: &turso_core::Row, column: usize) -> Result<Option<Leases>> {
    let ends = [column, column + 1].map(|column| strength(row.get_value(column)));
    let [min, max] = ends;
    Ok(match (min?, max?) {
        (Some(min), Some(max)) => Some(Leases { min, max }),
        (None, None) => None,
        _ => anyhow::bail!("half a band"),
    })
}
/// What `band` reads.
pub(crate) fn ends(band: Option<&Leases>) -> [Value; 2] {
    band.map_or([Value::Null, Value::Null], |band| {
        [&band.min, &band.max].map(|end| Value::from_blob(end.clone()))
    })
}
/// A strength, unless it is null.
pub(crate) fn strength(value: &Value) -> Result<Option<Vec<u8>>> {
    match value {
        Value::Null => Ok(None),
        Value::Blob(strength) => Ok(Some(strength.clone())),
        _ => anyhow::bail!("a strength must be a blob"),
    }
}

/// Where a Flow's marker is, unless it was compacted.
pub(crate) fn location(
    conn: &Arc<Connection>,
    flow: &str,
    viewpoint: &Viewpoint,
) -> Result<Option<Location>> {
    let sql = "SELECT upstream, blob_offset, content_length, sha384, covers, weakest, strongest FROM marker_ranges WHERE flow=?1 AND downstream=?2";
    let place = [flow.to_owned(), viewpoint.lexidecimal()].map(Value::build_text);
    let found = Rows::of(conn.clone()).select(sql, place, |row| {
        let milestone = |column| {
            crate::lexidecimal::decode(&row.get::<String>(column)?)?
                .to_biguint()
                .ok_or_else(|| anyhow::anyhow!("negative Milestone"))
        };
        Ok(Location {
            upstream: milestone(0)?,
            offset: u64::try_from(row.get::<i64>(1)?)?,
            length: u64::try_from(row.get::<i64>(2)?)?,
            sha384: row.get(3)?,
            covers: milestone(4)?,
            leases: band(row, 5)?,
        })
    })?;
    Ok(found.into_iter().next())
}

/// Commit the markers of the event at `upstream`, each of which is where `ranges` has it.
pub(crate) fn commit<'a>(
    conn: &Arc<Connection>,
    upstream: &num_bigint::BigUint,
    markers: impl IntoIterator<Item = (&'a String, &'a Marker)>,
    ranges: &[crate::event::BlobRange],
) -> Result<()> {
    let upstream = crate::lexidecimal::encode(&upstream.clone().into());
    let now = crate::cleanup::now()?;
    for (flow, marker) in markers {
        promotion::retain_marker(conn, flow, marker, &upstream)?;
        cleanup::execute(
            conn,
            "INSERT INTO flows (id, viewpoint) VALUES (?1, ?2) ON CONFLICT (id) DO UPDATE SET viewpoint = excluded.viewpoint",
            &[flow, &marker.viewpoint],
        )?;
        cleanup::end_staging(conn, flow, &marker.viewpoint, &now)?;
    }
    for range in ranges {
        if range.viewpoint == Viewpoint::first() {
            branching::first_marker(conn, &range.flow, &range.covers, &now)?;
        }
        let [weakest, strongest] = ends(range.leases.as_ref());
        let mut stmt = conn.prepare("INSERT INTO marker_ranges(flow,downstream,upstream,blob_offset,content_length,sha384,covers,weakest,strongest) VALUES(?1,?2,?3,?4,?5,?6,?7,?8,?9)")?;
        for (index, value) in [
            Value::build_text(range.flow.clone()),
            Value::build_text(range.viewpoint.lexidecimal()),
            Value::build_text(upstream.clone()),
            Value::from_i64(i64::try_from(range.offset)?),
            Value::from_i64(i64::try_from(range.length)?),
            Value::build_text(range.sha384.clone()),
            Value::build_text(crate::lexidecimal::encode(&range.covers.clone().into())),
            weakest,
            strongest,
        ]
        .into_iter()
        .enumerate()
        {
            stmt.bind_at(NonZeroUsize::new(index + 1).unwrap(), value)?;
        }
        stmt.run_ignore_rows()?;
    }
    Ok(())
}

/// Whether a Viewpoint is still to be swept.
pub(crate) fn sweeping_task(conn: &Arc<Connection>, task: &crate::cleanup::Task) -> Result<bool> {
    let key = texts([&task.flow, &task.viewpoint]);
    Ok(Rows::of(conn.clone())
        .get("sweeping_tasks", &key)?
        .is_some())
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
    pub fn genesis() -> Result<Self> {
        Self::genesis_schema(ID, SCHEMA)
    }
    pub(crate) fn genesis_schema(name: &str, schema: &str) -> Result<Self> {
        let store = cow::Store::temporary_named(&[], name)?;
        let native = Native::connect(&store)?;
        native.conn.pragma_update("page_size", PAGE_SIZE)?;
        native.conn.pragma_update("journal_mode", "'mvcc'")?;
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
    /// All of its bytes, to compare.
    pub fn image(&self) -> Result<Vec<u8>> {
        self.view()?.image()
    }
    pub(crate) fn connection(&self) -> &Arc<Connection> {
        &self.native.conn
    }
    /// One that a test can change through its connection.
    #[cfg(test)]
    pub(crate) fn writable(self) -> Result<writer::Writer> {
        writer::Writer::resume(self)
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
    pub fn floor(&self, flow: &str) -> Result<Option<Vec<u8>>> {
        floor(&self.native.conn, flow)
    }

    /// Where the Flow's latest marker is.
    pub fn place(&self, flow: &str) -> Result<crate::event::Place> {
        let Some(viewpoint) = self.latest(flow)? else {
            return Ok(Default::default());
        };
        let found = self.location(flow, &viewpoint)?;
        let covers = found
            .ok_or_else(|| anyhow::anyhow!("a marker without a location"))?
            .covers;
        Ok(crate::event::Place { viewpoint, covers })
    }

    pub fn location(&self, flow: &str, viewpoint: &Viewpoint) -> Result<Option<Location>> {
        location(&self.native.conn, flow, viewpoint)
    }

    pub fn milestone(&self) -> Result<String> {
        let mut query = self
            .native
            .conn
            .query("SELECT milestone FROM basin WHERE id = 1")?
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
        let native = Native::connect_at(store.io(), store.path().into(), false)?;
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
    /// To connect again, unless it only reads.
    database: Option<Arc<Database>>,
    io: Arc<dyn IO>,
    storage: Arc<CapturedStorage>,
}
impl Native {
    /// To change what `store` has.
    fn connect(store: &Arc<cow::Store>) -> Result<Self> {
        Self::connect_at(store.io(), store.path().into(), true)
    }
    fn read(view: &Arc<cow::View>) -> Result<Self> {
        let (conn, io) = view.open()?;
        // Never written, as the connection cannot write.
        let log = io.open_file("unused-log", OpenFlags::default(), false)?;
        Ok(Self {
            conn,
            database: None,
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
    fn connect_at(io: Arc<dyn IO>, path: String, capture: bool) -> Result<Self> {
        let log_file = io.open_file(&format!("{path}-log"), OpenFlags::default(), false)?;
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
        Ok(Self {
            conn,
            database: Some(db),
            io,
            storage,
        })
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
