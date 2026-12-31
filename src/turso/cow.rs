use super::*;
use anyhow::Context;
#[cfg(unix)]
use std::os::unix::fs::FileExt;
use std::{fs, io::Write};
use turso_core::io::PlatformIO;
use turso_core::{
    Clock, MonotonicInstant, WallClockInstant,
    io::{FileId, FileSyncType},
};

pub(crate) struct Store {
    path: String,
    state: Mutex<History>,
    _directory: Option<crate::scratch::Directory>,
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
    ancestor: Option<Arc<View>>,
    materialized: std::collections::BTreeSet<u64>,
    #[cfg(test)]
    fail_after: Option<usize>,
}
impl Store {
    pub(crate) fn open(path: &str, history: &str) -> Result<Arc<Self>> {
        Ok(Arc::new(Self {
            path: path.into(),
            _directory: None,
            state: Mutex::new(History {
                base: fs::OpenOptions::new().read(true).write(true).open(path)?,
                history: fs::OpenOptions::new()
                    .create(true)
                    .truncate(true)
                    .read(true)
                    .write(true)
                    .open(history)?,
                generation: 0,
                versions: BTreeMap::new(),
                pins: BTreeMap::new(),
                free: Vec::new(),
                highwater: 0,
                ancestor: None,
                materialized: Default::default(),
                #[cfg(test)]
                fail_after: None,
            }),
        }))
    }
    #[cfg(test)]
    pub(crate) fn temporary(image: &[u8]) -> Result<Arc<Self>> {
        Self::temporary_named(image, "default.turso")
    }
    pub(crate) fn temporary_named(image: &[u8], name: &str) -> Result<Arc<Self>> {
        let incoming = Incoming::new(name)?;
        fs::write(&incoming.path, image)?;
        incoming.store()
    }
}
/// A database file that is still being written.
pub(crate) struct Incoming {
    directory: crate::scratch::Directory,
    pub(crate) path: std::path::PathBuf,
}
impl Incoming {
    pub(crate) fn new(name: &str) -> Result<Self> {
        ensure!(
            matches!(
                name,
                "default.turso" | "kernel.turso" | crate::feeds::ID | crate::auth::ID
            ),
            "invalid database filename"
        );
        let directory = crate::scratch::Directory::new(crate::scratch::DATABASE)?;
        let path = directory.path().join(name);
        fs::File::create(&path)?;
        Ok(Self { directory, path })
    }
    pub(crate) fn store(self) -> Result<Arc<Store>> {
        let Self { directory, path } = self;
        let mut store = Store::open(
            path.to_str()
                .ok_or_else(|| anyhow::anyhow!("non-UTF8 database path"))?,
            directory.path().join("history.pages").to_str().unwrap(),
        )?;
        Arc::get_mut(&mut store).unwrap()._directory = Some(directory);
        Ok(store)
    }
}
impl Store {
    /// A sparse writable branch. Unchanged pages remain owned by the pinned parent.
    pub(crate) fn fork(view: Arc<View>) -> Result<Arc<Self>> {
        let name = std::path::Path::new(view.store.path())
            .file_name()
            .and_then(|s| s.to_str())
            .context("invalid database path")?
            .to_owned();
        Self::fork_as(view, &name)
    }
    /// The name of the database.
    pub(crate) fn name(&self) -> &str {
        let name = std::path::Path::new(self.path()).file_name();
        name.and_then(|name| name.to_str())
            .expect("a database's name")
    }
    /// As `fork`, in a file of this name.
    pub(crate) fn fork_as(mut view: Arc<View>, name: &str) -> Result<Arc<Self>> {
        // Rejected operations which never checkpointed must not grow an ancestry chain.
        loop {
            let ancestor = {
                let state = view.store.state.lock().unwrap();
                if state.materialized.is_empty()
                    && state.versions.is_empty()
                    && state.generation == view.generation
                {
                    state
                        .ancestor
                        .as_ref()
                        .filter(|parent| parent.size == view.size)
                        .cloned()
                } else {
                    None
                }
            };
            match ancestor {
                Some(parent) => view = parent,
                None => break,
            }
        }
        let store = Self::temporary_named(&[], name)?;
        {
            let mut state = store.state.lock().unwrap();
            state.base.set_len(view.size)?;
            state.ancestor = Some(view);
        }
        // Each branch has fresh sidecars and a distinct Turso database identity.
        Ok(store)
    }
    fn read_current(s: &History, at: u64, bytes: &mut [u8]) -> std::io::Result<()> {
        let page = at / PAGE_SIZE as u64;
        if !s.materialized.contains(&page)
            && let Some(parent) = &s.ancestor
            && at < parent.size
        {
            let count = bytes.len().min((parent.size - at) as usize);
            parent.read_at(at, &mut bytes[..count])?;
            bytes[count..].fill(0);
            return Ok(());
        }
        s.base.read_exact_at(bytes, at)
    }
    fn materialize(s: &mut History, page: u64) -> std::io::Result<()> {
        if s.ancestor.is_some() && !s.materialized.contains(&page) {
            let at = page * PAGE_SIZE as u64;
            let size = s.base.metadata()?.len();
            let count = PAGE_SIZE.min(size.saturating_sub(at) as usize);
            let mut bytes = vec![0; PAGE_SIZE];
            if count > 0 {
                Self::read_current(s, at, &mut bytes[..count])?;
            }
            s.base.write_all_at(&bytes, at)?;
            s.materialized.insert(page);
        }
        Ok(())
    }
    #[cfg(test)]
    pub(crate) fn fail_after(&self, writes: usize) {
        self.state.lock().unwrap().fail_after = Some(writes);
    }
    pub(crate) fn path(&self) -> &str {
        &self.path
    }
    pub(crate) fn pin(self: &Arc<Self>) -> Result<Arc<View>> {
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
    fn write(self: &Arc<Self>, size: u64, pages: &BTreeMap<u64, Vec<u8>>) -> Result<()> {
        let io = self.io();
        let file = io.open_file(&self.path, OpenFlags::default(), false)?;
        for (number, data) in pages {
            let page = Arc::new(Buffer::new_temporary(data.len()));
            page.as_mut_slice().copy_from_slice(data);
            let at = (number - 1) * PAGE_SIZE as u64;
            io.wait_for_completion(file.pwrite(at, page, Completion::new_write(|_| {}))?)?;
        }
        if file.size()? > size {
            io.wait_for_completion(file.truncate(size, Completion::new_write(|_| {}))?)?;
        }
        ensure!(file.size()? == size, "uncovered database growth");
        Ok(())
    }
    pub(crate) fn seal(&self) {
        self.state.lock().unwrap().generation += 1;
    }
    #[cfg(test)]
    pub(crate) fn retained(&self) -> (usize, u64) {
        let s = self.state.lock().unwrap();
        (s.versions.len(), s.highwater)
    }
    pub(crate) fn io(self: &Arc<Self>) -> Arc<dyn IO> {
        Arc::new(CowIO {
            inner: Arc::new(PlatformIO::new().unwrap()),
            store: self.clone(),
        })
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
            Self::read_current(s, page * PAGE_SIZE as u64, &mut bytes[..count]).map_err(error)?;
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
pub struct View {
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
    /// The version after this one: `pages` replace its own, and its file has `size` bytes.
    /// This one can still be read. If its file already has a later version, as when that
    /// was refused, the new one is in a branch.
    pub(crate) fn install(
        self: &Arc<Self>,
        size: u64,
        pages: &BTreeMap<u64, Vec<u8>>,
    ) -> Result<Arc<View>> {
        let store = match self.latest() {
            Some(store) => store,
            None => Store::fork(self.clone())?,
        };
        let written = store.write(size, pages);
        // Even if that failed: the file no longer has this version.
        store.seal();
        written?;
        store.pin()
    }
    pub(crate) fn size(&self) -> u64 {
        self.size
    }
    /// Its file.
    #[cfg(test)]
    pub(crate) fn path(&self) -> &str {
        self.store.path()
    }
    /// The SHA-384 of its file.
    pub(crate) fn digest(self: &Arc<Self>) -> Result<String> {
        self.copy_to(&mut std::io::sink())
    }
    /// The file that has it, if no later version is there.
    pub(crate) fn latest(self: &Arc<Self>) -> Option<Arc<Store>> {
        let generation = self.store.state.lock().unwrap().generation;
        (generation == self.generation).then(|| self.store.clone())
    }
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
                Store::read_current(&s, at, &mut bytes[written..written + n])?;
            }
            written += n;
        }
        Ok(())
    }
    /// Read a stable checkpointed generation; the primary may continue writing.
    pub fn image(self: &Arc<Self>) -> Result<Vec<u8>> {
        let mut bytes = Vec::with_capacity(self.size as usize);
        self.copy_to(&mut bytes)?;
        Ok(bytes)
    }

    pub(crate) fn copy_to(self: &Arc<Self>, out: &mut impl Write) -> Result<String> {
        let mut digest = Sha384::new();
        let file = ViewFile(self.clone());
        let mut at = 0;
        while at < self.size {
            let count = (self.size - at).min(64 * 1024) as usize;
            let buffer = Arc::new(Buffer::new_temporary(count));
            drop(file.pread(at, Completion::new_read(buffer.clone(), |_| None))?);
            out.write_all(buffer.as_slice())?;
            digest.update(buffer.as_slice());
            at += count as u64;
        }
        Ok(format!("{:x}", digest.finalize()))
    }
    /// Spool one consistent image with bounded read/lock sizes and memory.
    pub fn export(self: &Arc<Self>) -> Result<(fs::File, String)> {
        let mut file = crate::scratch::file()?;
        let digest = self.copy_to(&mut file)?;
        Ok((file, digest))
    }
    pub(crate) fn page_size(&self) -> Result<usize> {
        let mut bytes = [0; 2];
        self.read_at(16, &mut bytes)?;
        Ok(u16::from_be_bytes(bytes).into())
    }
    pub(crate) fn connect(self: &Arc<Self>) -> Result<Arc<Connection>> {
        Ok(self.open()?.0)
    }
    pub(crate) fn open(self: &Arc<Self>) -> Result<(Arc<Connection>, Arc<dyn IO>)> {
        let path = format!("{}.snapshot-{}", self.store.path, self.generation);
        let io: Arc<dyn IO> = Arc::new(ViewIO {
            view: self.clone(),
            path: path.clone(),
            sidecars: Arc::new(MemoryIO::new()),
        });
        let db = Database::open(
            io.clone(),
            &path,
            OpenOptions::new(Arc::new(SqliteDialect)).flags(OpenFlags::ReadOnly),
        )?;
        let conn = db.connect(ConnectOpts::new())?;
        conn.pragma_update("cache_size", -2048)?;
        Ok((conn, io))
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
        if path == self.store.path {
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
        let mut done = 0;
        while done < count {
            let at = pos + done as u64;
            let n = (PAGE_SIZE - at as usize % PAGE_SIZE).min(count - done);
            Store::read_current(&s, at, &mut b.as_mut_slice()[done..done + n]).map_err(error)?;
            done += n;
        }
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
        let original_size = self.inner.size()?;
        for page in pos / PAGE_SIZE as u64..(pos + b.len() as u64).div_ceil(PAGE_SIZE as u64) {
            Store::materialize(&mut s, page).map_err(error)?;
        }
        // Materializing a partial page may grow the sparse file beyond this write.
        let final_size = original_size.max(pos + b.len() as u64);
        let done = self.inner.pwrite(pos, b, c)?;
        self.io.wait_for_completion(done.clone())?;
        s.base.set_len(final_size).map_err(error)?;
        Ok(done)
    }
    fn truncate(&self, len: u64, c: Completion) -> turso_core::Result<Completion> {
        let mut s = self.store.state.lock().unwrap();
        let size = self.inner.size()?;
        if len < size {
            Store::preserve(&mut s, len, size - len)?;
        }
        if s.ancestor.is_some() && len < size {
            // A later extension must not resurrect inherited bytes past EOF.
            for page in len / PAGE_SIZE as u64..size.div_ceil(PAGE_SIZE as u64) {
                Store::materialize(&mut s, page).map_err(error)?;
            }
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

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn slow_snapshot_retains_only_pages_selected_by_live_views() -> Result<()> {
        let original = vec![7; PAGE_SIZE * 8];
        let store = Store::temporary(&original)?;
        let io = store.io();
        let file = io.open_file(store.path(), OpenFlags::default(), false)?;
        let oldest = store.pin()?;
        for value in 0..200u16 {
            let recent = store.pin()?;
            let bytes = vec![(value % 251) as u8; PAGE_SIZE];
            write_file(&*io, &*file, &bytes)?;
            store.seal();
            drop(recent);
            assert_eq!(store.retained().0, 1);
        }
        assert_eq!(oldest.image()?, original);
        assert!(store.retained().1 <= (PAGE_SIZE * 2) as u64);
        drop(oldest);
        assert_eq!(store.retained().0, 0);
        Ok(())
    }

    #[test]
    fn export_remains_consistent_while_primary_overwrites_and_truncates() -> Result<()> {
        let original: Vec<u8> = (0..PAGE_SIZE * 32).map(|n| (n % 251) as u8).collect();
        let store = Store::temporary(&original)?;
        let view = store.pin()?;
        let io = store.io();
        let file = io.open_file(store.path(), OpenFlags::default(), false)?;
        let (entered, wait) = std::sync::mpsc::sync_channel(0);
        let (resume, gate) = std::sync::mpsc::sync_channel(0);
        struct SlowOutput {
            bytes: Vec<u8>,
            entered: Option<std::sync::mpsc::SyncSender<()>>,
            gate: std::sync::mpsc::Receiver<()>,
        }
        impl Write for SlowOutput {
            fn write(&mut self, bytes: &[u8]) -> std::io::Result<usize> {
                self.bytes.extend_from_slice(bytes);
                if let Some(entered) = self.entered.take() {
                    entered.send(()).unwrap();
                    self.gate.recv().unwrap();
                }
                Ok(bytes.len())
            }
            fn flush(&mut self) -> std::io::Result<()> {
                Ok(())
            }
        }
        let copy = std::thread::spawn(move || -> Result<_> {
            let mut out = SlowOutput {
                bytes: vec![],
                entered: Some(entered),
                gate,
            };
            let digest = view.copy_to(&mut out)?;
            Ok((out.bytes, digest))
        });
        wait.recv()?;
        write_file(&*io, &*file, &vec![9; original.len() * 2])?;
        io.wait_for_completion(file.truncate(10, Completion::new_write(|_| {}))?)?;
        store.seal();
        resume.send(())?;
        let (bytes, digest) = copy.join().unwrap()?;
        assert_eq!(bytes, original);
        assert_eq!(digest, hash(&original));
        assert_eq!(store.retained().0, 0);
        Ok(())
    }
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
mod branch_tests {
    use super::*;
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
    #[test]
    fn the_engine_syncs_no_file() -> Result<()> {
        let genesis = State::genesis()?;
        let store = Store::fork(genesis.view()?.clone())?;
        let io = Arc::new(CowIO {
            inner: Arc::new(Unsyncable(PlatformIO::new()?)),
            store: store.clone(),
        });
        let native = Native::connect_at(io, store.path().into(), None, true)?;
        native
            .conn
            .execute("UPDATE basin SET milestone = '1' WHERE id = 1")?;
        assert_eq!(native.settle(&store)?.milestone()?, "1");
        Ok(())
    }

    proptest::proptest! {
        // Each run draws new cases; set PROPTEST_CASES for a deeper search.
        #![proptest_config(proptest::test_runner::Config::with_cases(std::env::var("PROPTEST_CASES").ok().and_then(|c| c.parse().ok()).unwrap_or(32)))]
        /// Installing pages on any version, even one with later versions, changes no other
        /// version, and a refused install changes none. Only an older version needs a new file.
        #[test]
        fn installs_on_any_version_leave_the_others(
            installs in proptest::collection::vec(
                (0usize..64, 1usize..7, proptest::collection::btree_set(0usize..6, 0..4), proptest::bool::weighted(0.2)),
                1..24,
            ),
        ) {
            let first = vec![0; PAGE_SIZE * 3];
            let mut versions = vec![(Store::temporary(&first).unwrap().pin().unwrap(), first)];
            for (n, (from, size, mut changed, refused)) in installs.into_iter().enumerate() {
                // Mostly go on from the newest version, as replay does.
                let from = if from < 40 { versions.len() - 1 } else { from % versions.len() };
                let (view, mut image) = versions[from].clone();
                changed.retain(|&page| page < size);
                let had = image.len() / PAGE_SIZE;
                changed.extend(had..size);
                let pages = changed.iter().map(|&page| {
                    let data = vec![n as u8 + 1; PAGE_SIZE];
                    (page as u64 + 1, data)
                }).collect();
                let latest = view.latest();
                let bytes = (PAGE_SIZE * size) as u64;
                if refused {
                    // Its file cannot be longer than its pages make it.
                    let longer = bytes.max(view.size()) + PAGE_SIZE as u64;
                    proptest::prop_assert!(view.install(longer, &pages).is_err());
                } else {
                    let next = view.install(bytes, &pages).unwrap();
                    image.resize(PAGE_SIZE * size, 0);
                    for page in changed {
                        image[page * PAGE_SIZE..][..PAGE_SIZE].fill(n as u8 + 1);
                    }
                    if let Some(store) = latest {
                        proptest::prop_assert_eq!(next.path(), store.path());
                    }
                    versions.push((next, image));
                }
                for (view, image) in &versions {
                    proptest::prop_assert!(&view.image().unwrap() == image);
                }
            }
        }
    }
    #[test]
    fn rejected_operations_do_not_build_an_unmodified_branch_chain() -> Result<()> {
        let root = Store::temporary(&vec![1; PAGE_SIZE])?;
        let mut view = root.pin()?;
        for _ in 0..128 {
            let fork = Store::fork(view)?;
            let state = fork.state.lock().unwrap();
            assert!(
                state
                    .ancestor
                    .as_ref()
                    .unwrap()
                    .store
                    .state
                    .lock()
                    .unwrap()
                    .ancestor
                    .is_none()
            );
            drop(state);
            view = fork.pin()?;
        }
        assert_eq!(view.image()?, vec![1; PAGE_SIZE]);
        Ok(())
    }
    #[test]
    fn sparse_writable_branches_keep_parents_and_pins_through_partial_writes_and_truncation()
    -> Result<()> {
        let original: Vec<_> = (0..PAGE_SIZE * 4)
            .map(|n| (n / PAGE_SIZE + 1) as u8)
            .collect();
        let root = Store::temporary(&original)?;
        let parent = root.pin()?;
        let branch = Store::fork(parent.clone())?;
        let before = branch.pin()?;
        let io = branch.io();
        let file = io.open_file(branch.path(), OpenFlags::default(), false)?;
        let b = Arc::new(Buffer::new_temporary(1));
        b.as_mut_slice()[0] = 99;
        io.wait_for_completion(file.pwrite(7, b, Completion::new_write(|_| {}))?)?;
        branch.seal();
        assert_eq!(
            branch.state.lock().unwrap().materialized.len(),
            1,
            "unchanged pages must not be copied"
        );
        let changed = branch.pin()?;
        let mut expected = original.clone();
        expected[7] = 99;
        assert_eq!(changed.image()?, expected);
        assert_eq!(before.image()?, original);
        assert_eq!(parent.image()?, original);
        let child = Store::fork(changed.clone())?;
        let cio = child.io();
        let cfile = cio.open_file(child.path(), OpenFlags::default(), false)?;
        cio.wait_for_completion(cfile.truncate(17, Completion::new_write(|_| {}))?)?;
        cio.wait_for_completion(
            cfile.truncate((PAGE_SIZE * 5) as u64, Completion::new_write(|_| {}))?,
        )?;
        child.seal();
        let mut truncated = expected[..17].to_vec();
        truncated.resize(PAGE_SIZE * 5, 0);
        assert_eq!(child.pin()?.image()?, truncated);
        assert_eq!(changed.image()?, expected);
        assert_eq!(before.image()?, original);
        Ok(())
    }
}
