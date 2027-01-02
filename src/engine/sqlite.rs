//! SQLite, with one table of entries, and its log beside its file.
use super::{Edits, Engine, Entry, Image, PAGE_SIZE, Version, sql};
use anyhow::{Result, ensure};
use rusqlite::{Connection, Params, params};
use std::{
    ops::Range,
    path::Path,
    sync::{Arc, Mutex, Weak},
    time::Duration,
};

pub const FORMAT: &str = "sqlite/3";
/// How many pages its log may have before it starts over.
const LOG: i64 = if cfg!(test) { 4 } else { 256 };

pub struct Sqlite {
    /// Only changes use it, so nobody ever waits.
    conn: Mutex<Connection>,
    image: Image,
    /// The latest version, if anyone still has it.
    latest: Mutex<Weak<Held>>,
}
fn connect(path: &Path) -> Result<Connection> {
    let conn = Connection::open(path)?;
    // Whoever loses it makes another.
    conn.pragma_update(None, "synchronous", "OFF")?;
    conn.pragma_update(None, "cache_size", -(super::CACHE_KB as i64))?;
    // Only versions that are held are ever in the way, and waiting for them would take too long.
    conn.busy_timeout(Duration::ZERO)?;
    Ok(conn)
}
/// What the file has now, for as long as this is open.
fn hold(path: &Path) -> Result<Connection> {
    let conn = connect(path)?;
    conn.execute_batch("BEGIN")?;
    // It is held from the first time that it is read.
    conn.query_row(
        "SELECT count(*) FROM (SELECT 1 FROM entries LIMIT 1)",
        [],
        |_| Ok(()),
    )?;
    Ok(conn)
}
impl Sqlite {
    /// In a file that has nothing yet.
    pub(super) fn create(image: Image) -> Result<Self> {
        let conn = connect(&image.path())?;
        conn.pragma_update(None, "page_size", PAGE_SIZE as i64)?;
        conn.execute_batch(&format!("{} WITHOUT ROWID", sql::SCHEMA))?;
        drop(conn);
        Self::open(image)
    }
    /// In a file that has some.
    pub(super) fn open(image: Image) -> Result<Self> {
        let conn = connect(&image.path())?;
        let size: i64 = conn.pragma_query_value(None, "page_size", |row| row.get(0))?;
        let mode: String =
            conn.pragma_update_and_check(None, "journal_mode", "WAL", |row| row.get(0))?;
        ensure!(
            size == PAGE_SIZE as i64 && mode == "wal",
            "a file of another kind"
        );
        // Its log is put into the file when this says.
        conn.pragma_update(None, "wal_autocheckpoint", 0)?;
        // One that starts over is cut, so that its length says how much it has.
        conn.pragma_update(None, "journal_size_limit", LOG * PAGE_SIZE as i64 / 2)?;
        Ok(Self {
            conn: Mutex::new(conn),
            image,
            latest: Mutex::default(),
        })
    }
    /// Have a long log start over with the next change, unless an earlier version needs it. Somebody always has the
    /// latest, which needs the file alone if it is opened anew once the file has all of the log.
    fn start_over(&mut self) -> Result<()> {
        let log = std::fs::metadata(self.image.folder().join("rows-wal"));
        if log.map_or(0, |log| log.len() as i64) < LOG * PAGE_SIZE as i64 {
            return Ok(());
        }
        let pragma = "PRAGMA wal_checkpoint(PASSIVE)";
        let pages = |row: &rusqlite::Row| Ok((row.get::<_, i64>(1)?, row.get::<_, i64>(2)?));
        let (all, done) = self.conn.get_mut().unwrap().query_row(pragma, [], pages)?;
        if all == done
            && let Some(latest) = self.latest.lock().unwrap().upgrade()
        {
            *latest.0.lock().unwrap() = hold(&self.image.path())?;
        }
        Ok(())
    }
}
impl Engine for Sqlite {
    fn version(&self) -> Result<Arc<dyn Version>> {
        let held = Arc::new(Held(Mutex::new(hold(&self.image.path())?)));
        *self.latest.lock().unwrap() = Arc::downgrade(&held);
        Ok(held)
    }
    fn apply(&mut self, edits: &Edits) -> Result<()> {
        self.start_over()?;
        // It is undone if this fails.
        let change = self.conn.get_mut().unwrap().transaction()?;
        for (key, value) in edits {
            match value {
                Some(value) => change
                    .prepare_cached("INSERT OR REPLACE INTO entries VALUES (?1, ?2)")?
                    .execute(params![key, value])?,
                None => change.prepare_cached(sql::DELETE)?.execute([key])?,
            };
        }
        Ok(change.commit()?)
    }
    fn close(self: Box<Self>) -> Result<Image> {
        let Self { conn, image, .. } = *self;
        let conn = conn.into_inner().unwrap();
        // Its file is all there is only if nobody has the log open.
        let mode: String =
            conn.pragma_update_and_check(None, "journal_mode", "DELETE", |row| row.get(0))?;
        ensure!(mode == "delete", "a file that is still read");
        conn.close().map_err(|(_, error)| error)?;
        Ok(image)
    }
}

/// It can only do one thing at a time.
struct Held(Mutex<Connection>);
impl Held {
    fn range(&self, sql: &str, values: impl Params) -> Result<Vec<Entry>> {
        let conn = self.0.lock().unwrap();
        let mut statement = conn.prepare_cached(sql)?;
        let found = statement.query_map(values, |row| Ok((row.get(0)?, row.get(1)?)))?;
        Ok(found.collect::<rusqlite::Result<_>>()?)
    }
}
fn most(limit: usize) -> i64 {
    i64::try_from(limit).unwrap_or(i64::MAX)
}
impl Version for Held {
    fn get(&self, key: &[u8]) -> Result<Option<Vec<u8>>> {
        let conn = self.0.lock().unwrap();
        let mut statement = conn.prepare_cached(sql::GET)?;
        let mut found = statement.query([key])?;
        Ok(found.next()?.map(|row| row.get(0)).transpose()?)
    }
    fn first(&self, range: Range<&[u8]>, limit: usize) -> Result<Vec<Entry>> {
        self.range(sql::FIRST, params![range.start, range.end, most(limit)])
    }
    fn last(&self, range: Range<&[u8]>, limit: usize) -> Result<Vec<Entry>> {
        self.range(sql::LAST, params![range.start, range.end, most(limit)])
    }
}
