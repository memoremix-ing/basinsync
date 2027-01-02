//! redb, with one table of entries.
use super::{Edits, Engine, Entry, Image, PAGE_SIZE, Version};
use anyhow::{Context, Result};
use redb::{
    BackendError, Builder, Database, ReadOnlyTable, ReadableDatabase, ReadableTable,
    StorageBackend, TableDefinition,
};
use std::{fs, ops::Range, os::unix::fs::FileExt, sync::Arc};

pub const FORMAT: &str = "redb/3";
type Bytes = &'static [u8];
const ENTRIES: TableDefinition<Bytes, Bytes> = TableDefinition::new("entries");

/// A file that nobody syncs, as whoever loses it makes another.
#[derive(Debug)]
struct Unsynced {
    file: fs::File,
    /// Have writes fail.
    #[cfg(test)]
    full: Arc<std::sync::atomic::AtomicBool>,
}
impl StorageBackend for Unsynced {
    fn len(&self) -> Result<u64, BackendError> {
        Ok(self.file.metadata()?.len())
    }
    fn read(&self, offset: u64, out: &mut [u8]) -> Result<(), BackendError> {
        Ok(self.file.read_exact_at(out, offset)?)
    }
    fn set_len(&self, len: u64) -> Result<(), BackendError> {
        Ok(self.file.set_len(len)?)
    }
    fn sync_data(&self) -> Result<(), BackendError> {
        Ok(())
    }
    fn write(&self, offset: u64, data: &[u8]) -> Result<(), BackendError> {
        #[cfg(test)]
        if self.full.load(std::sync::atomic::Ordering::Relaxed) {
            return Err(std::io::Error::from(std::io::ErrorKind::StorageFull).into());
        }
        Ok(self.file.write_all_at(data, offset)?)
    }
}

pub struct Redb {
    /// It is closed once nobody has it, and its versions can't be read then.
    database: Arc<Database>,
    image: Image,
    /// Once a write has failed, it refuses every other.
    failed: bool,
    #[cfg(test)]
    full: Arc<std::sync::atomic::AtomicBool>,
}
impl Redb {
    /// In a file that has nothing yet.
    pub(super) fn create(image: Image) -> Result<Self> {
        let it = Self::open(image)?;
        let begun = it.database.begin_write()?;
        begun.open_table(ENTRIES)?;
        begun.commit()?;
        Ok(it)
    }
    /// In a file that has some, or nothing at all.
    pub(super) fn open(image: Image) -> Result<Self> {
        let file = fs::OpenOptions::new()
            .read(true)
            .write(true)
            .open(image.path())?;
        let mut builder = Builder::new();
        builder
            .set_page_size(PAGE_SIZE)
            .set_cache_size(super::CACHE_KB * 1024);
        #[cfg(test)]
        let full = Arc::default();
        let file = Unsynced {
            file,
            #[cfg(test)]
            full: Arc::clone(&full),
        };
        let database = Arc::new(builder.create_with_backend(file)?);
        Ok(Self {
            database,
            image,
            failed: false,
            #[cfg(test)]
            full,
        })
    }
    fn change(&self, edits: &Edits) -> Result<()> {
        let changing = self.database.begin_write()?;
        let mut entries = changing.open_table(ENTRIES)?;
        for (key, value) in edits {
            match value {
                Some(value) => entries.insert(&**key, &**value)?,
                None => entries.remove(&**key)?,
            };
        }
        drop(entries);
        Ok(changing.commit()?)
    }
}
impl Engine for Redb {
    fn version(&self) -> Result<Arc<dyn Version>> {
        Ok(Arc::new(Held {
            entries: self.database.begin_read()?.open_table(ENTRIES)?,
            _database: self.database.clone(),
        }))
    }
    fn apply(&mut self, edits: &Edits) -> Result<()> {
        let done = self.change(edits);
        self.failed |= done.is_err();
        done
    }
    fn usable(&self) -> bool {
        !self.failed
    }
    fn close(self: Box<Self>) -> Result<Image> {
        let Self {
            database, image, ..
        } = *self;
        let database = Arc::into_inner(database).context("a file that is still read")?;
        // This also notes which pages are free, or whoever opens it would have to read all of it.
        database.close()?;
        Ok(image)
    }
}

struct Held {
    entries: ReadOnlyTable<Bytes, Bytes>,
    _database: Arc<Database>,
}
type Found<'a> = (redb::AccessGuard<'a, Bytes>, redb::AccessGuard<'a, Bytes>);
fn entry(found: Result<Found, redb::StorageError>) -> Result<Entry> {
    let (key, value) = found?;
    Ok((key.value().to_vec(), value.value().to_vec()))
}
impl Version for Held {
    fn get(&self, key: &[u8]) -> Result<Option<Vec<u8>>> {
        let found = self.entries.get(key)?;
        Ok(found.map(|value| value.value().to_vec()))
    }
    fn first(&self, range: Range<&[u8]>, limit: usize) -> Result<Vec<Entry>> {
        if range.is_empty() {
            return Ok(vec![]);
        }
        let found = self.entries.range(range)?;
        found.take(limit).map(entry).collect()
    }
    fn last(&self, range: Range<&[u8]>, limit: usize) -> Result<Vec<Entry>> {
        if range.is_empty() {
            return Ok(vec![]);
        }
        let found = self.entries.range(range)?;
        found.rev().take(limit).map(entry).collect()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::engine::Kind;
    use std::sync::atomic::Ordering;

    /// Once the disk is full, it says that it can't go on, but what it had can still be read.
    #[test]
    fn a_write_that_failed_is_the_last() -> Result<()> {
        let edits = |value: u8| -> Edits {
            let keys = (0..=255u8).map(|key| vec![key]);
            keys.map(|key| (key, Some(vec![value; 999]))).collect()
        };
        let mut engine = Redb::create(Image::new(Kind::Redb)?)?;
        engine.apply(&edits(1))?;
        engine.full.store(true, Ordering::Relaxed);
        assert!(engine.usable() && engine.apply(&edits(2)).is_err() && !engine.usable());
        engine.full.store(false, Ordering::Relaxed);
        // It is for whoever has it to make another.
        assert!(engine.apply(&edits(2)).is_err() && !engine.usable());
        let left = engine.version()?.first(&[]..&[255, 255], usize::MAX)?;
        assert!(left.len() == 256 && left.iter().all(|(_, value)| value[0] == 1));
        Ok(())
    }
}
