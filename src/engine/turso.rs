//! Turso, with one table of entries, in a file that goes through a VFS of ours.
use super::{Edits, Engine, Entry, Image, PAGE_SIZE, Version};
use anyhow::{Context, Result, ensure};
use std::{
    collections::HashMap,
    ops::Range,
    sync::{Arc, Mutex, OnceLock},
};
use turso_core::{
    CheckpointMode, ConnectOpts, Connection, Database, IO, OpenFlags, OpenOptions, SqliteDialect,
    Value,
    mvcc::persistent_storage::{DurableStorage, Storage},
};

mod cow;

pub const FORMAT: &str = "turso/0.9.0-pre.1+032f5bb2c7e74107f7ef9b66d576312379000a88";
const SCHEMA: &str = "CREATE TABLE entries (key BLOB PRIMARY KEY NOT NULL, value BLOB NOT NULL)";

pub struct Turso {
    conn: Arc<Connection>,
    store: Arc<cow::Store>,
}
impl Turso {
    /// In a file that has nothing yet.
    pub(super) fn create(image: Image) -> Result<Self> {
        let it = Self::of(image)?;
        it.begin()?;
        Ok(it)
    }
    fn begin(&self) -> Result<()> {
        self.conn.pragma_update("page_size", PAGE_SIZE)?;
        self.conn.pragma_update("journal_mode", "'mvcc'")?;
        self.conn.execute(SCHEMA)?;
        self.checkpoint()
    }
    /// In a file that has some.
    pub(super) fn open(image: Image) -> Result<Self> {
        let it = Self::of(image)?;
        let set = |name| it.conn.pragma_query(name);
        ensure!(
            set("page_size")? == vec![vec![Value::from_i64(PAGE_SIZE as i64)]]
                && set("journal_mode")? == vec![vec![Value::build_text("mvcc")]],
            "a file of another kind"
        );
        Ok(it)
    }
    fn of(image: Image) -> Result<Self> {
        let store = cow::Store::over(image)?;
        let io = store.io()?;
        Self::over(store, io)
    }
    fn over(store: Arc<cow::Store>, io: Arc<dyn IO>) -> Result<Self> {
        let path = store.path()?;
        let log = io.open_file(&format!("{path}-log"), OpenFlags::default(), false)?;
        let storage: Arc<dyn DurableStorage> = Arc::new(Storage::new(log, io.clone(), None));
        // It is checkpointed when this says.
        storage.set_checkpoint_threshold(-1);
        let options = OpenOptions::new(Arc::new(SqliteDialect)).durable_storage(storage);
        let conn = Database::open(io, &path, options)?.connect(ConnectOpts::new())?;
        conn.pragma_update("cache_size", -(super::CACHE_KB as i64))?;
        Ok(Self { conn, store })
    }
    /// Have the file be all that there is, as its next version.
    fn checkpoint(&self) -> Result<()> {
        self.conn.checkpoint(CheckpointMode::Truncate {
            upper_bound_inclusive: None,
        })?;
        self.store.seal();
        Ok(())
    }
    fn change(&self, edits: &Edits) -> Result<()> {
        let mut delete = self.conn.prepare("DELETE FROM entries WHERE key = ?1")?;
        let mut put = self.conn.prepare("INSERT INTO entries VALUES (?1, ?2)")?;
        for (key, value) in edits {
            delete.bind_at(1.try_into()?, Value::from_blob(key.clone()))?;
            delete.run_ignore_rows()?;
            delete.reset()?;
            let Some(value) = value else { continue };
            put.bind_at(1.try_into()?, Value::from_blob(key.clone()))?;
            put.bind_at(2.try_into()?, Value::from_blob(value.clone()))?;
            put.run_ignore_rows()?;
            put.reset()?;
        }
        Ok(())
    }
}
impl Engine for Turso {
    fn version(&self) -> Result<Arc<dyn Version>> {
        Ok(Arc::new(Held {
            view: self.store.pin()?,
            reader: OnceLock::new(),
        }))
    }
    fn apply(&mut self, edits: &Edits) -> Result<()> {
        self.conn.execute("BEGIN CONCURRENT")?;
        if let Err(error) = self.change(edits) {
            // There may be nothing to undo.
            let _ = self.conn.execute("ROLLBACK");
            return Err(error);
        }
        self.conn.execute("COMMIT")?;
        self.checkpoint()
    }
    fn close(self: Box<Self>) -> Result<Image> {
        let Self { conn, store } = *self;
        drop(conn);
        store.close()
    }
}

/// A version that is opened once something is read.
struct Held {
    view: Arc<cow::View>,
    reader: OnceLock<Reader>,
}
struct Reader {
    conn: Arc<Connection>,
    /// Whoever reads holds these, as the connection can only do one thing at a time.
    prepared: Mutex<HashMap<&'static str, turso_core::Statement>>,
}
impl Held {
    fn select(
        &self,
        sql: &'static str,
        values: impl IntoIterator<Item = Value>,
        mut read: impl FnMut(&turso_core::Row) -> Result<()>,
    ) -> Result<()> {
        if self.reader.get().is_none() {
            let _ = self.reader.set(Reader {
                conn: self.view.connect()?,
                prepared: Mutex::default(),
            });
        }
        let Reader { conn, prepared } = self.reader.get().context("just set")?;
        let mut prepared = prepared.lock().unwrap();
        // One that fails is prepared anew.
        let mut statement = match prepared.remove(sql) {
            Some(statement) => statement,
            None => conn.prepare(sql)?,
        };
        for (index, value) in values.into_iter().enumerate() {
            statement.bind_at((index + 1).try_into()?, value)?;
        }
        while let Some(row) = statement.run_one_step_blocking(|| Ok(()), || Ok(()))? {
            read(row)?;
        }
        statement.reset()?;
        prepared.insert(sql, statement);
        Ok(())
    }
    fn range(&self, sql: &'static str, range: Range<&[u8]>, limit: usize) -> Result<Vec<Entry>> {
        let limit = i64::try_from(limit).unwrap_or(i64::MAX);
        let [start, end] = [range.start, range.end].map(|key| Value::from_blob(key.into()));
        let mut found = vec![];
        self.select(sql, [start, end, Value::from_i64(limit)], |row| {
            found.push((blob(row, 0)?, blob(row, 1)?));
            Ok(())
        })?;
        Ok(found)
    }
}
fn blob(row: &turso_core::Row, n: usize) -> Result<Vec<u8>> {
    match row.get_value(n) {
        Value::Blob(bytes) => Ok(bytes.to_vec()),
        other => anyhow::bail!("an entry with {other:?}"),
    }
}
impl Version for Held {
    fn get(&self, key: &[u8]) -> Result<Option<Vec<u8>>> {
        let mut found = None;
        let sql = "SELECT value FROM entries WHERE key = ?1";
        self.select(sql, [Value::from_blob(key.into())], |row| {
            found = Some(blob(row, 0)?);
            Ok(())
        })?;
        Ok(found)
    }
    fn first(&self, range: Range<&[u8]>, limit: usize) -> Result<Vec<Entry>> {
        let sql =
            "SELECT key, value FROM entries WHERE key >= ?1 AND key < ?2 ORDER BY key LIMIT ?3";
        self.range(sql, range, limit)
    }
    fn last(&self, range: Range<&[u8]>, limit: usize) -> Result<Vec<Entry>> {
        let sql = "SELECT key, value FROM entries WHERE key >= ?1 AND key < ?2 ORDER BY key DESC LIMIT ?3";
        self.range(sql, range, limit)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// As where the disk is full: nobody sees a part of it, and it can be made again.
    #[test]
    fn what_fails_can_be_made_again() -> Result<()> {
        let edits = |from: u8| -> Edits {
            let keys = (0..=255u8).map(|key| vec![key, 0]);
            keys.map(|key| (key, Some(vec![from; 999]))).collect()
        };
        let mut engine = Turso::create(Image::new()?)?;
        engine.apply(&edits(1))?;
        let all = |version: &dyn Version| version.first(&[][..]..&[255, 255][..], usize::MAX);
        let before = engine.version()?;
        for writes in [0, 1, 5] {
            engine.store.fail_after(Some(writes));
            assert!(engine.apply(&edits(2)).is_err(), "after {writes} writes");
            assert!(all(&*before)?.iter().all(|(_, value)| value[0] == 1));
        }
        engine.store.fail_after(None);
        engine.apply(&edits(2))?;
        assert!(all(&*before)?.iter().all(|(_, value)| value[0] == 1));
        let after = all(&*engine.version()?)?;
        assert!(after.len() == 256 && after.iter().all(|(_, value)| value[0] == 2));
        Ok(())
    }
}
