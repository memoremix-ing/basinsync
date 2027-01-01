use crate::lexidecimal::Viewpoint;
use anyhow::{Result, ensure};
use std::{
    collections::{BTreeMap, HashMap},
    sync::{Arc, Mutex},
};
use turso_core::{
    Buffer, CheckpointMode, Completion, ConnectOpts, Connection, Database, File, IO, OpenFlags,
    OpenOptions, SqliteDialect, Value,
    mvcc::persistent_storage::{DurableStorage, Storage},
};

mod cleanup;
#[cfg(test)]
mod compaction;
pub mod cow;
#[cfg(test)]
mod deep;
mod heap;
#[cfg(test)]
mod mbt;
pub(crate) mod rows;
pub mod writer;

pub const ID: &str = "default.turso";
pub const VERSION: &str = "0.9.0-pre.1+032f5bb2c7e74107f7ef9b66d576312379000a88";
pub const PAGE_SIZE: usize = 16384;
pub const SCHEMA: &str = "CREATE TABLE basin (id INTEGER PRIMARY KEY CHECK (id = 1), milestone TEXT NOT NULL); CREATE TABLE flows (id TEXT PRIMARY KEY NOT NULL, viewpoint TEXT NOT NULL, revision TEXT NOT NULL DEFAULT (uuid4_str()) CHECK(revision<>''), source TEXT, source_milestone TEXT, source_strength BLOB); CREATE INDEX flows_source ON flows(source, source_milestone, id); CREATE TABLE flow_tails (flow TEXT PRIMARY KEY NOT NULL, milestone TEXT NOT NULL, update_id BLOB NOT NULL, strength BLOB NOT NULL, coordinate TEXT NOT NULL, crc32c TEXT NOT NULL, compacted TEXT NOT NULL DEFAULT '0zg0', compacted_coordinate TEXT NOT NULL DEFAULT '0', compacted_crc32c TEXT NOT NULL DEFAULT '00000000'); CREATE TABLE bulk_orders (flow TEXT NOT NULL, lowest TEXT NOT NULL, highest TEXT NOT NULL, coordinate TEXT NOT NULL, bulkmanifest_start INTEGER NOT NULL CHECK (bulkmanifest_start > 0), base_crc32c TEXT NOT NULL, crc32c TEXT NOT NULL, update_id BLOB NOT NULL, etag TEXT NOT NULL DEFAULT '', PRIMARY KEY (flow, lowest)); CREATE INDEX bulk_orders_etag ON bulk_orders (etag, flow, lowest); CREATE TABLE bulk_manifests (flow TEXT NOT NULL, lowest TEXT NOT NULL, manifest BLOB NOT NULL, PRIMARY KEY (flow, lowest)); CREATE TABLE flow_locks (holder TEXT PRIMARY KEY NOT NULL, target TEXT NOT NULL, milestone TEXT NOT NULL, created DATETIME NOT NULL); CREATE INDEX flow_locks_target ON flow_locks (target, milestone, holder); CREATE TABLE marker_ranges (flow TEXT NOT NULL, downstream TEXT NOT NULL, upstream TEXT NOT NULL, blob_offset INTEGER NOT NULL CHECK(blob_offset>=0), content_length INTEGER NOT NULL CHECK(content_length>=0), sha384 TEXT NOT NULL, covers TEXT NOT NULL, weakest BLOB, strongest BLOB, PRIMARY KEY(flow, downstream)); CREATE INDEX marker_ranges_upstream ON marker_ranges(upstream); CREATE TABLE userspace_nodes (id TEXT PRIMARY KEY NOT NULL, content_length INTEGER NOT NULL CHECK(content_length>=0), reserved DATETIME NOT NULL, etag TEXT NOT NULL, promoted DATETIME NOT NULL, revision TEXT NOT NULL DEFAULT (uuid4_str()) CHECK(revision<>''), freed DATETIME NOT NULL DEFAULT '', marked DATETIME NOT NULL DEFAULT '', context TEXT NOT NULL DEFAULT '{}'); CREATE INDEX userspace_nodes_promotion ON userspace_nodes(promoted,marked); CREATE INDEX userspace_nodes_freed ON userspace_nodes(freed,id); CREATE TABLE sweeping_tasks (flow TEXT NOT NULL, viewpoint TEXT NOT NULL, prioritized DATETIME NOT NULL, PRIMARY KEY(flow,viewpoint)); CREATE INDEX sweeping_tasks_prioritized ON sweeping_tasks(prioritized,flow,viewpoint); CREATE TABLE marking_tasks (flow TEXT NOT NULL, viewpoint TEXT NOT NULL, upstream TEXT NOT NULL, prioritized DATETIME NOT NULL DEFAULT CURRENT_TIMESTAMP, PRIMARY KEY(flow,viewpoint)); CREATE INDEX marking_tasks_prioritized ON marking_tasks(prioritized,flow,viewpoint); CREATE TABLE userspace_edges (node TEXT NOT NULL, retainer TEXT NOT NULL, PRIMARY KEY(node, retainer), CHECK(retainer<node)); CREATE TABLE staging_areas (flow TEXT PRIMARY KEY NOT NULL, viewpoint TEXT NOT NULL, opened DATETIME NOT NULL, heartbeat DATETIME NOT NULL); CREATE INDEX staging_areas_heartbeat ON staging_areas(heartbeat, flow); CREATE INDEX userspace_edges_retainer ON userspace_edges(retainer, node); CREATE TABLE flow_compactions (flow TEXT PRIMARY KEY NOT NULL, viewpoint TEXT NOT NULL, finished TEXT NOT NULL, floor BLOB NOT NULL); CREATE TABLE compaction_tasks (flow TEXT PRIMARY KEY NOT NULL, viewpoint TEXT NOT NULL, prioritized DATETIME NOT NULL); CREATE INDEX compaction_tasks_prioritized ON compaction_tasks (prioritized, flow); CREATE TABLE kept_ranges (flow TEXT NOT NULL, viewpoint TEXT NOT NULL, after TEXT NOT NULL, through TEXT NOT NULL, weakest BLOB, strongest BLOB, PRIMARY KEY (flow, viewpoint)); CREATE TABLE erasure_tasks (flow TEXT NOT NULL, viewpoint TEXT NOT NULL, until TEXT NOT NULL, after TEXT NOT NULL, through TEXT NOT NULL, prioritized DATETIME NOT NULL, PRIMARY KEY (flow, viewpoint)); CREATE INDEX erasure_tasks_prioritized ON erasure_tasks (prioritized, flow, viewpoint); INSERT INTO basin VALUES (1, '0');";

pub use crate::commits::Location;

/// One version of a database, on disk, or the one that a writer is making.
pub struct State {
    native: Native,
    rows: Rows,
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
        let native = Native {
            conn: view.connect()?,
        };
        ensure!(
            native.conn.pragma_query("journal_mode")? == vec![vec![Value::build_text("mvcc")]],
            "expected MVCC"
        );
        Ok(Self {
            rows: Rows::of(native.conn.clone()),
            view: Some(view),
            native,
        })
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
    /// Its rows, as its connection sees them.
    pub(crate) fn rows(&self) -> Rows {
        self.rows.clone()
    }
    /// One that a test can change through its connection.
    #[cfg(test)]
    pub(crate) fn writable(self) -> Result<writer::Writer> {
        writer::Writer::resume(self)
    }
    /// Every Flow, with zero for one that has no commit yet.
    pub fn flows(&self) -> Result<BTreeMap<String, Viewpoint>> {
        use crate::store::{Read, Scan};
        let flows = self.rows.first(&Scan::of("flows", "id")?, usize::MAX)?;
        let flow = |flow: &crate::store::Record| {
            let viewpoint = Viewpoint::parse(flow.text("viewpoint")?)?;
            Ok((flow.text("id")?.into(), viewpoint))
        };
        flows.iter().map(flow).collect()
    }

    /// The Flow's latest committed Viewpoint, if it exists and has one.
    pub fn latest(&self, flow: &str) -> Result<Option<Viewpoint>> {
        crate::commits::latest(&self.rows, flow)
    }

    pub fn flow_revision(&self, flow: &str) -> Result<Option<uuid::Uuid>> {
        crate::commits::revision(&self.rows, flow)
    }

    /// How strong a lease of the Flow's must be, or none if there is no such Flow.
    pub fn floor(&self, flow: &str) -> Result<Option<Vec<u8>>> {
        crate::erasure::floor(&self.rows, flow)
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
        crate::commits::location(&self.rows, flow, viewpoint)
    }

    /// Of the last event that changed it.
    pub fn milestone(&self) -> Result<String> {
        let sql = "SELECT milestone FROM basin";
        let found = self.rows.select(sql, [], |row| Ok(row.get(0)?))?;
        let [milestone] = <[String; 1]>::try_from(found)
            .map_err(|found| anyhow::anyhow!("{} applied Milestones", found.len()))?;
        Ok(milestone)
    }
}

/// One version of a database's rows, read as needed.
#[derive(Clone)]
pub(crate) struct Rows {
    conn: Arc<Connection>,
    /// Whoever reads holds these, as the connection can only do one thing at a time.
    prepared: Arc<Mutex<HashMap<String, turso_core::Statement>>>,
}
impl Rows {
    /// Those that `conn` sees.
    pub(crate) fn of(conn: Arc<Connection>) -> Self {
        Self {
            conn,
            prepared: Arc::default(),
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
    /// Read rows for as long as `read` returns `true`. It can't read others from here meanwhile.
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

/// A branch of a database that no event or backup has.
pub(crate) struct Branch {
    native: Native,
    store: Arc<cow::Store>,
}
impl Branch {
    pub(crate) fn of(view: Arc<cow::View>, name: &str) -> Result<Self> {
        let store = cow::Store::fork_as(view, name)?;
        let native = Native::connect(&store)?;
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
}
impl Native {
    /// To change what `store` has.
    fn connect(store: &Arc<cow::Store>) -> Result<Self> {
        Self::connect_by(store.io(), store.path())
    }
    fn connect_by(io: Arc<dyn IO>, path: &str) -> Result<Self> {
        let log = io.open_file(&format!("{path}-log"), OpenFlags::default(), false)?;
        let storage: Arc<dyn DurableStorage> = Arc::new(Storage::new(log, io.clone(), None));
        // It is checkpointed when a writer says.
        storage.set_checkpoint_threshold(-1);
        let options = OpenOptions::new(Arc::new(SqliteDialect)).durable_storage(storage);
        let conn = Database::open(io, path, options)?.connect(ConnectOpts::new())?;
        Ok(Self { conn })
    }
    /// Checkpoint, close, and read what `store` then has.
    fn settle(self, store: &Arc<cow::Store>) -> Result<State> {
        self.checkpoint()?;
        drop(self);
        store.seal();
        State::latest_in(store)
    }
    fn checkpoint(&self) -> Result<()> {
        self.conn.checkpoint(CheckpointMode::Truncate {
            upper_bound_inclusive: None,
        })?;
        Ok(())
    }
}
