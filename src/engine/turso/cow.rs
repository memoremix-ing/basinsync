//! A file whose earlier versions stay readable while the engine writes the next.
use crate::engine::{CACHE_KB, Image, PAGE_SIZE};
use anyhow::{Context, Result, ensure};
#[cfg(unix)]
use std::os::unix::fs::FileExt;
use std::{
    collections::BTreeMap,
    fs,
    path::Path,
    sync::{Arc, Mutex},
};
use turso_core::{
    Buffer, Clock, Completion, ConnectOpts, Connection, Database, File, IO, MonotonicInstant,
    OpenFlags, OpenOptions, SqliteDialect, WallClockInstant,
    io::{FileId, FileSyncType, MemoryIO, PlatformIO},
};

pub(super) struct Store {
    state: Mutex<History>,
    image: Image,
}
struct Pin {
    count: usize,
    size: u64,
}
struct History {
    base: fs::File,
    history: fs::File,
    generation: u64,
    versions: BTreeMap<(u64, u64), u64>,
    pins: BTreeMap<u64, Pin>,
    free: Vec<u64>,
    highwater: u64,
    #[cfg(test)]
    fail_after: Option<usize>,
}
impl Store {
    pub(super) fn over(image: Image) -> Result<Arc<Self>> {
        let mut options = fs::OpenOptions::new();
        options.read(true).write(true);
        let base = options.open(image.path())?;
        let history = options.create(true).truncate(true);
        let history = history.open(image.folder().join("history"))?;
        let state = History {
            base,
            history,
            generation: 0,
            versions: BTreeMap::new(),
            pins: BTreeMap::new(),
            free: Vec::new(),
            highwater: 0,
            #[cfg(test)]
            fail_after: None,
        };
        let state = Mutex::new(state);
        Ok(Arc::new(Self { state, image }))
    }
    /// Its file, once nobody else has it open.
    pub(super) fn close(self: Arc<Self>) -> Result<Image> {
        let store = Arc::into_inner(self).context("a file that is still read")?;
        Ok(store.image)
    }
    #[cfg(test)]
    pub(super) fn fail_after(&self, writes: Option<usize>) {
        self.state.lock().unwrap().fail_after = writes;
    }
    pub(super) fn path(&self) -> Result<String> {
        let path = self.image.path().into_os_string().into_string();
        path.map_err(|path| anyhow::anyhow!("{path:?} is not UTF-8"))
    }
    pub(super) fn pin(self: &Arc<Self>) -> Result<Arc<View>> {
        let mut s = self.state.lock().unwrap();
        let generation = s.generation;
        let size = s.base.metadata()?.len();
        let pin = s.pins.entry(generation).or_insert(Pin { count: 0, size });
        ensure!(
            pin.size == size,
            "pinning a generation before sealing its checkpoint"
        );
        pin.count += 1;
        Ok(Arc::new(View {
            store: self.clone(),
            generation,
            size,
        }))
    }
    pub(super) fn seal(&self) {
        self.state.lock().unwrap().generation += 1;
    }
    #[cfg(test)]
    pub(super) fn retained(&self) -> (usize, u64) {
        let s = self.state.lock().unwrap();
        (s.versions.len(), s.highwater)
    }
    pub(super) fn io(self: &Arc<Self>) -> Result<Arc<dyn IO>> {
        Ok(self.io_by(Arc::new(PlatformIO::new()?)))
    }
    fn io_by(self: &Arc<Self>, inner: Arc<dyn IO>) -> Arc<dyn IO> {
        let store = self.clone();
        Arc::new(CowIO { inner, store })
    }
    fn preserve(s: &mut History, start: u64, len: u64) -> turso_core::Result<()> {
        if s.pins.is_empty() || len == 0 {
            return Ok(());
        }
        let size = s.base.metadata().map_err(error)?.len();
        for page in start / PAGE_SIZE as u64..(start + len).div_ceil(PAGE_SIZE as u64) {
            let key = (page, s.generation);
            if page * PAGE_SIZE as u64 >= size || s.versions.contains_key(&key) {
                continue;
            }
            let previous = s
                .versions
                .range((page, 0)..=(page, s.generation))
                .next_back()
                .map(|((_, g), _)| *g);
            let lower = previous.map_or(std::ops::Bound::Unbounded, std::ops::Bound::Excluded);
            let needs_page = s
                .pins
                .range((lower, std::ops::Bound::Included(s.generation)))
                .any(|(_, pin)| pin.size > page * PAGE_SIZE as u64);
            if !needs_page {
                continue;
            }
            let mut bytes = vec![0; PAGE_SIZE];
            let count = PAGE_SIZE.min((size - page * PAGE_SIZE as u64) as usize);
            s.base
                .read_exact_at(&mut bytes[..count], page * PAGE_SIZE as u64)
                .map_err(error)?;
            let offset = s.free.pop().unwrap_or_else(|| {
                let n = s.highwater;
                s.highwater += PAGE_SIZE as u64;
                n
            });
            s.history.write_all_at(&bytes, offset).map_err(error)?;
            s.versions.insert(key, offset);
        }
        Ok(())
    }
}
pub(super) struct View {
    store: Arc<Store>,
    generation: u64,
    size: u64,
}
impl Drop for View {
    fn drop(&mut self) {
        let mut s = self.store.state.lock().unwrap();
        let pins = s.pins.get_mut(&self.generation).unwrap();
        pins.count -= 1;
        if pins.count == 0 {
            s.pins.remove(&self.generation);
        }
        // Keep only versions selected by a live pin. An old, slow upload must
        // not retain every intervening generation of frequently rewritten pages.
        let mut previous = None;
        let obsolete: Vec<_> = s
            .versions
            .keys()
            .filter_map(|&(page, generation)| {
                let lower = match previous {
                    Some((p, g)) if p == page => std::ops::Bound::Excluded(g),
                    _ => std::ops::Bound::Unbounded,
                };
                previous = Some((page, generation));
                s.pins
                    .range((lower, std::ops::Bound::Included(generation)))
                    .all(|(_, pin)| pin.size <= page * PAGE_SIZE as u64)
                    .then_some((page, generation))
            })
            .collect();
        for key in obsolete {
            let offset = s.versions.remove(&key).unwrap();
            s.free.push(offset);
        }
    }
}
impl View {
    fn read_at(&self, pos: u64, bytes: &mut [u8]) -> std::io::Result<()> {
        let s = self.store.state.lock().unwrap();
        let mut written = 0;
        while written < bytes.len() {
            let at = pos + written as u64;
            let page = at / PAGE_SIZE as u64;
            let offset = at % PAGE_SIZE as u64;
            let n = (PAGE_SIZE - offset as usize).min(bytes.len() - written);
            let old = s
                .versions
                .range((page, self.generation)..=(page, u64::MAX))
                .next()
                .map(|(_, offset)| *offset);
            if let Some(old) = old {
                s.history
                    .read_exact_at(&mut bytes[written..written + n], old + offset)?;
            } else {
                s.base.read_exact_at(&mut bytes[written..written + n], at)?;
            }
            written += n;
        }
        Ok(())
    }
    pub(super) fn connect(self: &Arc<Self>) -> Result<Arc<Connection>> {
        let path = format!("{}-{}", self.store.path()?, self.generation);
        let io: Arc<dyn IO> = Arc::new(ViewIO {
            view: self.clone(),
            path: path.clone(),
            sidecars: Arc::new(MemoryIO::new()),
        });
        let db = Database::open(
            io,
            &path,
            OpenOptions::new(Arc::new(SqliteDialect)).flags(OpenFlags::ReadOnly),
        )?;
        let conn = db.connect(ConnectOpts::new())?;
        conn.pragma_update("cache_size", -(CACHE_KB as i64))?;
        Ok(conn)
    }
}
struct CowIO {
    inner: Arc<dyn IO>,
    store: Arc<Store>,
}
impl Clock for CowIO {
    fn current_time_monotonic(&self) -> MonotonicInstant {
        self.inner.current_time_monotonic()
    }
    fn current_time_wall_clock(&self) -> WallClockInstant {
        self.inner.current_time_wall_clock()
    }
}
impl IO for CowIO {
    fn open_file(
        &self,
        path: &str,
        flags: OpenFlags,
        direct: bool,
    ) -> turso_core::Result<Arc<dyn File>> {
        let inner = self.inner.open_file(path, flags, direct)?;
        if Path::new(path) == self.store.image.path() {
            Ok(Arc::new(CowFile {
                inner,
                io: self.inner.clone(),
                store: self.store.clone(),
            }))
        } else {
            Ok(Arc::new(Sidecar(inner)))
        }
    }
    fn remove_file(&self, path: &str) -> turso_core::Result<()> {
        self.inner.remove_file(path)
    }
    fn file_id(&self, path: &str) -> turso_core::Result<FileId> {
        self.inner.file_id(path)
    }
    fn step(&self) -> turso_core::Result<()> {
        self.inner.step()
    }
}
struct CowFile {
    inner: Arc<dyn File>,
    io: Arc<dyn IO>,
    store: Arc<Store>,
}
impl File for CowFile {
    fn lock_file(&self, e: bool) -> turso_core::Result<()> {
        self.inner.lock_file(e)
    }
    fn unlock_file(&self) -> turso_core::Result<()> {
        self.inner.unlock_file()
    }
    fn pread(&self, pos: u64, c: Completion) -> turso_core::Result<Completion> {
        let b = c.as_read().buf();
        let s = self.store.state.lock().unwrap();
        let count = b
            .len()
            .min(s.base.metadata().map_err(error)?.len().saturating_sub(pos) as usize);
        s.base
            .read_exact_at(&mut b.as_mut_slice()[..count], pos)
            .map_err(error)?;
        c.complete(count as i32);
        Ok(c)
    }
    fn size(&self) -> turso_core::Result<u64> {
        self.inner.size()
    }
    fn sync(&self, c: Completion, _: FileSyncType) -> turso_core::Result<Completion> {
        Ok(unsynced(c))
    }
    fn pwrite(&self, pos: u64, b: Arc<Buffer>, c: Completion) -> turso_core::Result<Completion> {
        let mut s = self.store.state.lock().unwrap();
        #[cfg(test)]
        if let Some(left) = &mut s.fail_after {
            if *left == 0 {
                return Err(turso_core::LimboError::InternalError(
                    "injected partial checkpoint".into(),
                ));
            }
            *left -= 1;
        }
        Store::preserve(&mut s, pos, b.len() as u64)?;
        let done = self.inner.pwrite(pos, b, c)?;
        self.io.wait_for_completion(done.clone())?;
        Ok(done)
    }
    fn truncate(&self, len: u64, c: Completion) -> turso_core::Result<Completion> {
        let mut s = self.store.state.lock().unwrap();
        let size = self.inner.size()?;
        if len < size {
            Store::preserve(&mut s, len, size - len)?;
        }
        let done = self.inner.truncate(len, c)?;
        self.io.wait_for_completion(done.clone())?;
        Ok(done)
    }
}
/// Nothing reads a file again once its server stops, as the Timeline and backups have
/// all that it had. So none is synced, whatever the engine asks.
fn unsynced(c: Completion) -> Completion {
    c.complete(0);
    c
}
/// A writer's log.
struct Sidecar(Arc<dyn File>);
impl File for Sidecar {
    fn lock_file(&self, e: bool) -> turso_core::Result<()> {
        self.0.lock_file(e)
    }
    fn unlock_file(&self) -> turso_core::Result<()> {
        self.0.unlock_file()
    }
    fn pread(&self, pos: u64, c: Completion) -> turso_core::Result<Completion> {
        self.0.pread(pos, c)
    }
    fn pwrite(&self, pos: u64, b: Arc<Buffer>, c: Completion) -> turso_core::Result<Completion> {
        self.0.pwrite(pos, b, c)
    }
    fn pwritev(
        &self,
        pos: u64,
        b: Vec<Arc<Buffer>>,
        c: Completion,
    ) -> turso_core::Result<Completion> {
        self.0.pwritev(pos, b, c)
    }
    fn sync(&self, c: Completion, _: FileSyncType) -> turso_core::Result<Completion> {
        Ok(unsynced(c))
    }
    fn size(&self) -> turso_core::Result<u64> {
        self.0.size()
    }
    fn truncate(&self, len: u64, c: Completion) -> turso_core::Result<Completion> {
        self.0.truncate(len, c)
    }
}
struct ViewIO {
    view: Arc<View>,
    path: String,
    sidecars: Arc<MemoryIO>,
}
impl Clock for ViewIO {
    fn current_time_monotonic(&self) -> MonotonicInstant {
        self.sidecars.current_time_monotonic()
    }
    fn current_time_wall_clock(&self) -> WallClockInstant {
        self.sidecars.current_time_wall_clock()
    }
}
impl IO for ViewIO {
    fn open_file(
        &self,
        path: &str,
        flags: OpenFlags,
        direct: bool,
    ) -> turso_core::Result<Arc<dyn File>> {
        if path == self.path {
            Ok(Arc::new(ViewFile(self.view.clone())))
        } else {
            self.sidecars
                .open_file(path, flags | OpenFlags::Create, direct)
        }
    }
    fn remove_file(&self, _: &str) -> turso_core::Result<()> {
        Err(turso_core::LimboError::ReadOnly)
    }
    fn file_id(&self, path: &str) -> turso_core::Result<FileId> {
        Ok(FileId::from_path_hash(path))
    }
}
struct ViewFile(Arc<View>);
impl File for ViewFile {
    fn lock_file(&self, _: bool) -> turso_core::Result<()> {
        Ok(())
    }
    fn unlock_file(&self) -> turso_core::Result<()> {
        Ok(())
    }
    fn size(&self) -> turso_core::Result<u64> {
        Ok(self.0.size)
    }
    fn sync(&self, c: Completion, _: FileSyncType) -> turso_core::Result<Completion> {
        Ok(unsynced(c))
    }
    fn pwrite(&self, _: u64, _: Arc<Buffer>, _: Completion) -> turso_core::Result<Completion> {
        Err(turso_core::LimboError::ReadOnly)
    }
    fn truncate(&self, _: u64, _: Completion) -> turso_core::Result<Completion> {
        Err(turso_core::LimboError::ReadOnly)
    }
    fn pread(&self, pos: u64, c: Completion) -> turso_core::Result<Completion> {
        let b = c.as_read().buf();
        let count = (b.len() as u64).min(self.0.size.saturating_sub(pos)) as usize;
        self.0
            .read_at(pos, &mut b.as_mut_slice()[..count])
            .map_err(error)?;
        c.complete(count as i32);
        Ok(c)
    }
}
fn error(e: std::io::Error) -> turso_core::LimboError {
    turso_core::LimboError::InternalError(e.to_string())
}

// The History mutex serializes these fallback file-position operations.
#[cfg(not(unix))]
trait FileExt {
    fn read_exact_at(&self, bytes: &mut [u8], pos: u64) -> std::io::Result<()>;
    fn write_all_at(&self, bytes: &[u8], pos: u64) -> std::io::Result<()>;
}
#[cfg(not(unix))]
impl FileExt for fs::File {
    fn read_exact_at(&self, bytes: &mut [u8], pos: u64) -> std::io::Result<()> {
        use std::io::{Read, Seek, SeekFrom};
        let mut file = self;
        file.seek(SeekFrom::Start(pos))?;
        file.read_exact(bytes)
    }
    fn write_all_at(&self, bytes: &[u8], pos: u64) -> std::io::Result<()> {
        use std::io::{Seek, SeekFrom};
        let mut file = self;
        file.seek(SeekFrom::Start(pos))?;
        file.write_all(bytes)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use proptest::prelude::*;

    fn store(bytes: &[u8]) -> Result<Arc<Store>> {
        let image = Image::new(crate::engine::Kind::Turso)?;
        fs::write(image.path(), bytes)?;
        Store::over(image)
    }
    fn open(io: &Arc<dyn IO>, store: &Store) -> Result<Arc<dyn File>> {
        Ok(io.open_file(&store.path()?, OpenFlags::default(), false)?)
    }
    fn write(io: &dyn IO, file: &dyn File, at: u64, data: &[u8]) -> Result<()> {
        let buffer = Arc::new(Buffer::new_temporary(data.len()));
        buffer.as_mut_slice().copy_from_slice(data);
        io.wait_for_completion(file.pwrite(at, buffer, Completion::new_write(|_| {}))?)?;
        Ok(())
    }
    fn bytes(view: &View) -> Result<Vec<u8>> {
        let mut bytes = vec![0; view.size as usize];
        view.read_at(0, &mut bytes)?;
        Ok(bytes)
    }

    #[test]
    fn a_slow_reader_keeps_only_the_pages_that_it_may_read() -> Result<()> {
        let original = vec![7; PAGE_SIZE * 8];
        let store = store(&original)?;
        let io = store.io()?;
        let file = open(&io, &store)?;
        let oldest = store.pin()?;
        for value in 0..200u16 {
            let recent = store.pin()?;
            write(&*io, &*file, 0, &vec![(value % 251) as u8; PAGE_SIZE])?;
            store.seal();
            drop(recent);
            assert_eq!(store.retained().0, 1);
        }
        assert_eq!(bytes(&oldest)?, original);
        assert!(store.retained().1 <= (PAGE_SIZE * 2) as u64);
        drop(oldest);
        assert_eq!(store.retained().0, 0);
        Ok(())
    }

    proptest! {
        // Each run draws new cases; set PROPTEST_CASES for a deeper search.
        #![proptest_config(ProptestConfig::with_cases(std::env::var("PROPTEST_CASES").ok().and_then(|c| c.parse().ok()).unwrap_or(32)))]
        /// Whatever is written or cut, and wherever in a page, each version that is held stays as it was.
        #[test]
        fn versions_stay_as_they_were(
            steps in prop::collection::vec(
                (0..PAGE_SIZE * 5, 1..PAGE_SIZE * 2, 0..PAGE_SIZE * 6, any::<bool>(), any::<bool>()),
                1..24,
            ),
        ) {
            let mut now = vec![0; PAGE_SIZE * 3];
            let store = store(&now).unwrap();
            let io = store.io().unwrap();
            let file = open(&io, &store).unwrap();
            let mut held = vec![(store.pin().unwrap(), now.clone())];
            for (n, (at, length, size, cut, forget)) in steps.into_iter().enumerate() {
                let data = vec![n as u8 + 1; length];
                now.resize(now.len().max(at + length), 0);
                now[at..][..length].copy_from_slice(&data);
                write(&*io, &*file, at as u64, &data).unwrap();
                if cut {
                    now.resize(size, 0);
                    let cut = file.truncate(size as u64, Completion::new_write(|_| {})).unwrap();
                    io.wait_for_completion(cut).unwrap();
                }
                store.seal();
                if forget {
                    held.remove(n % held.len());
                }
                held.push((store.pin().unwrap(), now.clone()));
                for (view, was) in &held {
                    prop_assert!(&bytes(view).unwrap() == was);
                }
            }
            held.clear();
            prop_assert_eq!(store.retained().0, 0);
        }
    }

    /// Files that cannot be synced.
    struct Unsyncable(PlatformIO);
    struct UnsyncableFile(Arc<dyn File>);
    impl Clock for Unsyncable {
        fn current_time_monotonic(&self) -> MonotonicInstant {
            self.0.current_time_monotonic()
        }
        fn current_time_wall_clock(&self) -> WallClockInstant {
            self.0.current_time_wall_clock()
        }
    }
    impl IO for Unsyncable {
        fn open_file(
            &self,
            path: &str,
            flags: OpenFlags,
            direct: bool,
        ) -> turso_core::Result<Arc<dyn File>> {
            Ok(Arc::new(UnsyncableFile(
                self.0.open_file(path, flags, direct)?,
            )))
        }
        fn remove_file(&self, path: &str) -> turso_core::Result<()> {
            self.0.remove_file(path)
        }
        fn file_id(&self, path: &str) -> turso_core::Result<FileId> {
            self.0.file_id(path)
        }
        fn step(&self) -> turso_core::Result<()> {
            self.0.step()
        }
    }
    impl File for UnsyncableFile {
        fn lock_file(&self, e: bool) -> turso_core::Result<()> {
            self.0.lock_file(e)
        }
        fn unlock_file(&self) -> turso_core::Result<()> {
            self.0.unlock_file()
        }
        fn pread(&self, pos: u64, c: Completion) -> turso_core::Result<Completion> {
            self.0.pread(pos, c)
        }
        fn pwrite(
            &self,
            pos: u64,
            b: Arc<Buffer>,
            c: Completion,
        ) -> turso_core::Result<Completion> {
            self.0.pwrite(pos, b, c)
        }
        fn sync(&self, _: Completion, _: FileSyncType) -> turso_core::Result<Completion> {
            Err(turso_core::LimboError::InternalError("synced".into()))
        }
        fn size(&self) -> turso_core::Result<u64> {
            self.0.size()
        }
        fn truncate(&self, len: u64, c: Completion) -> turso_core::Result<Completion> {
            self.0.truncate(len, c)
        }
    }
    /// Syncing each commit would take longer than all else that it does.
    #[test]
    fn the_engine_syncs_no_file() -> Result<()> {
        use crate::engine::{Edits, Engine};
        let store = Store::over(Image::new(crate::engine::Kind::Turso)?)?;
        let io = store.io_by(Arc::new(Unsyncable(PlatformIO::new()?)));
        let mut engine = super::super::Turso::over(store, io)?;
        engine.begin()?;
        engine.apply(&Edits::from([(vec![1], Some(vec![2]))]))?;
        assert_eq!(engine.version()?.get(&[1])?, Some(vec![2]));
        Ok(())
    }
}
