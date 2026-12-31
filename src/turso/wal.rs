use super::*;
use crate::batch::Draft;
use num_bigint::BigUint;
use turso_core::{
    Clock, MonotonicInstant, WallClockInstant,
    io::{FileId, FileSyncType},
};

#[derive(Default)]
struct Recorder {
    current: Vec<u8>,
    segments: Vec<Blob>,
}
struct WalIO {
    inner: Arc<dyn IO>,
    recorder: Arc<Mutex<Recorder>>,
}
impl Clock for WalIO {
    fn current_time_monotonic(&self) -> MonotonicInstant {
        self.inner.current_time_monotonic()
    }
    fn current_time_wall_clock(&self) -> WallClockInstant {
        self.inner.current_time_wall_clock()
    }
}
impl IO for WalIO {
    fn open_file(
        &self,
        path: &str,
        flags: OpenFlags,
        direct: bool,
    ) -> turso_core::Result<Arc<dyn File>> {
        let inner = self.inner.open_file(path, flags, direct)?;
        if path.ends_with("-wal") {
            Ok(Arc::new(WalFile {
                inner,
                io: self.inner.clone(),
                recorder: self.recorder.clone(),
            }))
        } else {
            Ok(inner)
        }
    }
    fn remove_file(&self, path: &str) -> turso_core::Result<()> {
        self.inner.remove_file(path)
    }
    fn supports_shared_wal_coordination(&self) -> bool {
        self.inner.supports_shared_wal_coordination()
    }
    fn step(&self) -> turso_core::Result<()> {
        self.inner.step()
    }
    fn file_id(&self, path: &str) -> turso_core::Result<FileId> {
        self.inner.file_id(path)
    }
}
struct WalFile {
    inner: Arc<dyn File>,
    io: Arc<dyn IO>,
    recorder: Arc<Mutex<Recorder>>,
}
impl File for WalFile {
    fn lock_file(&self, exclusive: bool) -> turso_core::Result<()> {
        self.inner.lock_file(exclusive)
    }
    fn unlock_file(&self) -> turso_core::Result<()> {
        self.inner.unlock_file()
    }
    fn pread(&self, pos: u64, c: Completion) -> turso_core::Result<Completion> {
        self.inner.pread(pos, c)
    }
    fn pwrite(
        &self,
        pos: u64,
        buffer: Arc<Buffer>,
        c: Completion,
    ) -> turso_core::Result<Completion> {
        let completed = self.inner.pwrite(pos, buffer.clone(), c)?;
        self.io.wait_for_completion(completed.clone())?;
        let mut recorder = self.recorder.lock().unwrap();
        let start = pos as usize;
        let size = recorder.current.len().max(start + buffer.len());
        recorder.current.resize(size, 0);
        recorder.current[start..start + buffer.len()].copy_from_slice(buffer.as_slice());
        Ok(completed)
    }
    fn sync(&self, c: Completion, kind: FileSyncType) -> turso_core::Result<Completion> {
        self.inner.sync(c, kind)
    }
    fn size(&self) -> turso_core::Result<u64> {
        self.inner.size()
    }
    fn truncate(&self, len: u64, c: Completion) -> turso_core::Result<Completion> {
        let completed = self.inner.truncate(len, c)?;
        self.io.wait_for_completion(completed.clone())?;
        let mut recorder = self.recorder.lock().unwrap();
        if len == 0 && !recorder.current.is_empty() {
            let bytes = std::mem::take(&mut recorder.current);
            recorder.segments.push(Blob(bytes));
        } else {
            recorder.current.resize(len as usize, 0);
        }
        Ok(completed)
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Frames {
    pub format: String,
    pub base: String,
    pub milestone: String,
    pub parent: Option<String>,
    pub base_sha384: Option<String>,
    pub segments: Vec<Blob>,
}
impl Frames {
    pub(crate) fn pages(&self) -> Result<(usize, BTreeMap<u64, Vec<u8>>)> {
        let mut pages = BTreeMap::new();
        let mut size = 0;
        ensure!(!self.segments.is_empty(), "missing WAL segment");
        for segment in &self.segments {
            let bytes = &segment.0;
            ensure!(
                bytes.len() >= 32 && (bytes.len() - 32).is_multiple_of(PAGE_SIZE + 24),
                "truncated WAL"
            );
            let word =
                |offset: usize| u32::from_be_bytes(bytes[offset..offset + 4].try_into().unwrap());
            let magic = word(0);
            ensure!(
                (magic == 0x377f0682 || magic == 0x377f0683)
                    && word(4) == 3007000
                    && word(8) == PAGE_SIZE as u32,
                "invalid WAL header"
            );
            let little = magic == 0x377f0682;
            let mut crc = checksum(&bytes[..24], (0, 0), little);
            ensure!(crc == (word(24), word(28)), "WAL header checksum");
            let mut transaction = BTreeMap::new();
            let mut committed = false;
            for frame in bytes[32..].as_chunks::<{ PAGE_SIZE + 24 }>().0 {
                let fw = |offset: usize| {
                    u32::from_be_bytes(frame[offset..offset + 4].try_into().unwrap())
                };
                ensure!(
                    fw(0) > 0 && frame[8..16] == bytes[16..24],
                    "WAL salt/page mismatch"
                );
                crc = checksum(&frame[..8], crc, little);
                crc = checksum(&frame[24..], crc, little);
                ensure!(crc == (fw(16), fw(20)), "WAL frame checksum");
                transaction.insert(fw(0) as u64, frame[24..].to_vec());
                committed = fw(4) > 0;
                if committed {
                    size = fw(4) as usize * PAGE_SIZE;
                    pages.append(&mut transaction);
                    pages.retain(|&number, _| number <= fw(4) as u64);
                }
            }
            ensure!(committed && transaction.is_empty(), "uncommitted WAL tail");
        }
        ensure!(size >= PAGE_SIZE, "missing WAL commit");
        Ok((size, pages))
    }
    /// The state that this edit makes of the one before it.
    pub fn ingest(
        &self,
        before: &State,
        base: &num_bigint::BigUint,
        parent: Option<&str>,
    ) -> Result<State> {
        self.ingest_at(before, base, &(base + 1u8), parent)
    }
    /// As `ingest`, for a database whose last edit, at `base`, may be older than the
    /// event before `milestone`.
    pub(crate) fn ingest_at(
        &self,
        before: &State,
        base: &num_bigint::BigUint,
        milestone: &num_bigint::BigUint,
        parent: Option<&str>,
    ) -> Result<State> {
        self.validate_binding_at(base, milestone, parent)?;
        if let Some(checksum) = &self.base_sha384 {
            ensure!(
                *checksum == before.view()?.digest()?,
                "initial database checksum mismatch"
            );
        } else {
            ensure!(
                base != &num_bigint::BigUint::from(0u8),
                "missing initial database checksum"
            );
        }
        let (size, pages) = self.pages()?;
        let (size, had) = (size as u64, before.view()?.size());
        ensure!(
            size <= had.saturating_add((pages.len() * PAGE_SIZE) as u64),
            "uncovered WAL growth"
        );
        ensure!(
            (pages.last_key_value()).is_none_or(|(last, _)| last * PAGE_SIZE as u64 <= size),
            "page beyond database"
        );
        before.install(size, &pages)
    }
    pub fn validate_binding(&self, base: &num_bigint::BigUint, parent: Option<&str>) -> Result<()> {
        self.validate_binding_at(base, &(base + 1u8), parent)
    }
    fn validate_binding_at(
        &self,
        base: &num_bigint::BigUint,
        milestone: &num_bigint::BigUint,
        parent: Option<&str>,
    ) -> Result<()> {
        ensure!(
            self.format == "sqlite-wal/1",
            "unsupported physical frame format"
        );
        ensure!(
            self.base == base.to_string() && self.milestone == milestone.to_string(),
            "WAL Milestone gap"
        );
        ensure!(
            self.parent.as_deref() == parent,
            "WAL predecessor digest mismatch"
        );
        Ok(())
    }
}

fn checksum(bytes: &[u8], mut s: (u32, u32), little: bool) -> (u32, u32) {
    for words in bytes.as_chunks::<8>().0 {
        let read = |x: &[u8]| {
            if little {
                u32::from_le_bytes(x.try_into().unwrap())
            } else {
                u32::from_be_bytes(x.try_into().unwrap())
            }
        };
        s.0 = s.0.wrapping_add(read(&words[..4])).wrapping_add(s.1);
        s.1 = s.1.wrapping_add(read(&words[4..])).wrapping_add(s.0);
    }
    s
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Edit {
    pub version: String,
    pub logical: LogicalFrames,
    pub physical: Frames,
    /// The same as rows, where it was made.
    #[serde(skip)]
    pub changes: crate::rows::Changes,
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
}

pub(crate) struct Savepoint {
    view: Arc<super::cow::View>,
    bootstrap: Option<Vec<u8>>,
}
pub struct Writer {
    state: State,
    recorder: Arc<Mutex<Recorder>>,
    cursor: BigUint,
    bootstrap: Option<Vec<u8>>,
    store: Arc<super::cow::Store>,
    /// What rows were before a transaction, and what they are after it.
    before: Rows,
    after: Rows,
}
impl Writer {
    /// Start a history, whose first edit has `state`, from this one's first version.
    pub fn open(state: State) -> Result<Self> {
        let image = state.image()?;
        let mut writer = Self::resume(state)?;
        writer.bootstrap = Some(image);
        Ok(writer)
    }
    /// Go on from `state`, in the file that has it.
    pub fn resume(state: State) -> Result<Self> {
        let view = state.view()?.clone();
        // Its connection must not see the file change.
        drop(state);
        match view.latest() {
            Some(store) => Self::over(store),
            None => Self::over(super::cow::Store::fork(view)?),
        }
    }
    pub(crate) fn fork(view: Arc<super::cow::View>) -> Result<Self> {
        Self::over(super::cow::Store::fork(view)?)
    }
    fn over(store: Arc<super::cow::Store>) -> Result<Self> {
        let recorder = Arc::new(Mutex::new(Recorder::default()));
        let io = Arc::new(WalIO {
            inner: store.io(),
            recorder: recorder.clone(),
        });
        let native = Native::connect_at(io, store.path().into(), None, true)?;
        native.conn.pragma_update("cache_size", -2048)?;
        let database = native.database.as_ref().expect("a writer's database");
        let before = database.connect(ConnectOpts::new())?;
        before.pragma_update("cache_size", -512)?;
        let before = Rows::of(before);
        let after = Rows::of(native.conn.clone());
        let state = State { native, view: None };
        let cursor: BigUint = state.milestone()?.parse()?;
        let bootstrap = match cursor == 0u8.into() {
            true => Some(store.pin()?.image()?),
            false => None,
        };
        *recorder.lock().unwrap() = Recorder::default();
        Ok(Self {
            state,
            recorder,
            cursor,
            bootstrap,
            store,
            before,
            after,
        })
    }
    /// Keep the rows readable as they are now, until the next capture.
    fn hold(&self) -> Result<()> {
        let conn = &self.before.conn;
        // One that failed may still have others.
        let _ = conn.execute("ROLLBACK");
        Ok(conn.execute("BEGIN CONCURRENT")?)
    }
    /// Stop writing, and read what it wrote.
    pub fn settle(self) -> Result<State> {
        let store = self.store.clone();
        drop(self);
        State::latest_in(&store)
    }
    pub(crate) fn bootstrap_pending(&self) -> bool {
        self.bootstrap.is_some()
    }
    #[cfg(test)]
    pub(crate) fn fail_checkpoint_after(&self, writes: usize) {
        self.store.fail_after(writes);
    }
    pub(crate) fn savepoint(&self) -> Result<Savepoint> {
        Ok(Savepoint {
            view: self.store.pin()?,
            bootstrap: self.bootstrap.clone(),
        })
    }
    pub(crate) fn restore(savepoint: Savepoint) -> Result<Self> {
        let mut writer = Self::fork(savepoint.view)?;
        writer.bootstrap = savepoint.bootstrap;
        Ok(writer)
    }
    pub(crate) fn transaction(
        &mut self,
        base: &BigUint,
        parent: Option<&str>,
        change: impl FnOnce(&Arc<Connection>) -> Result<()>,
    ) -> Result<Edit> {
        ensure!(&self.cursor == base, "unpublished database transaction");
        self.transaction_at(base + 1u8, parent, change)
    }
    /// As `transaction`, for a database that not every event changes.
    pub(crate) fn transaction_at(
        &mut self,
        milestone: BigUint,
        parent: Option<&str>,
        change: impl FnOnce(&Arc<Connection>) -> Result<()>,
    ) -> Result<Edit> {
        let base = &self.cursor.clone();
        self.hold()?;
        let conn = &self.state.native.conn;
        conn.set_portable_logical_changes_enabled(true);
        conn.execute("BEGIN CONCURRENT")?;
        let result = (|| {
            change(conn)?;
            conn.execute(format!(
                "UPDATE basin SET milestone='{milestone}' WHERE id=1"
            ))?;
            conn.execute("COMMIT")?;
            Ok(())
        })();
        if let Err(error) = result {
            let _ = conn.execute("ROLLBACK");
            return Err(error);
        }
        self.capture(base, parent, milestone)
    }
    pub(crate) fn connection(&self) -> &Arc<Connection> {
        &self.state.native.conn
    }
    pub fn snapshot(&self) -> Result<Arc<super::cow::View>> {
        self.store.pin()
    }
    pub(crate) fn inspect_heap(&self, request: &mut crate::heap::Request) -> Result<()> {
        self.state.inspect_heap(request)
    }
    pub(crate) fn inspect_children(
        &self,
        edges: &std::collections::BTreeSet<String>,
        proofs: &mut crate::heap::Proofs,
    ) -> Result<()> {
        self.state.inspect_children(edges, proofs)
    }
    pub(crate) fn check_children(
        &self,
        edges: &std::collections::BTreeSet<String>,
        stated: &crate::heap::Stated,
        proofs: &crate::heap::Proofs,
    ) -> Result<Option<crate::heap::NodeError>> {
        self.state.check_children(edges, stated, proofs)
    }
    pub(crate) fn prepare_promotion(
        &mut self,
        base: &BigUint,
        parent: Option<&str>,
        command: &crate::promotion::Command,
    ) -> Result<Option<Edit>> {
        ensure!(&self.cursor == base, "unpublished database transaction");
        if !self.state.promotion_pending(command)? {
            return Ok(None);
        }
        let milestone = base + 1u8;
        self.hold()?;
        self.state
            .transact_promotion(&milestone.to_string(), command)?;
        Ok(Some(self.capture(base, parent, milestone)?))
    }
    pub fn latest(&self, flow: &str) -> Result<Option<Viewpoint>> {
        self.state.latest(flow)
    }
    pub fn flow_revision(&self, flow: &str) -> Result<Option<uuid::Uuid>> {
        self.state.flow_revision(flow)
    }
    pub fn place(&self, flow: &str) -> Result<crate::event::Place> {
        self.state.place(flow)
    }
    pub fn location(&self, flow: &str, viewpoint: &Viewpoint) -> Result<Option<super::Location>> {
        self.state.location(flow, viewpoint)
    }
    /// All of its bytes, to compare.
    pub fn image(&self) -> Result<Vec<u8>> {
        self.store.pin()?.image()
    }
    pub fn cursor(&self) -> &BigUint {
        &self.cursor
    }
    pub(crate) fn prepare_heap(
        &mut self,
        base: &BigUint,
        parent: Option<&str>,
        request: &crate::heap::Request,
    ) -> Result<(Option<(crate::heap::Command, Edit)>, crate::heap::Outcome)> {
        ensure!(&self.cursor == base, "unpublished database transaction");
        let (command, outcome) = self.state.plan_heap(request)?;
        let captured = if let Some(command) = command {
            let milestone = base + 1u8;
            self.hold()?;
            self.state.transact_heap(&milestone.to_string(), &command)?;
            Some((command, self.capture(base, parent, milestone)?))
        } else {
            None
        };
        Ok((captured, outcome))
    }
    pub(crate) fn prepare_cleanup(
        &mut self,
        base: &BigUint,
        parent: Option<&str>,
        command: crate::cleanup::Command,
    ) -> Result<Option<(crate::cleanup::Command, Edit)>> {
        ensure!(&self.cursor == base, "unpublished database transaction");
        let Some(command) = self.state.plan_cleanup(command)? else {
            return Ok(None);
        };
        let milestone = base + 1u8;
        self.hold()?;
        self.state
            .transact_cleanup(&milestone.to_string(), &command)?;
        Ok(Some((command, self.capture(base, parent, milestone)?)))
    }
    pub fn prepare(
        &mut self,
        base: &BigUint,
        parent: Option<&str>,
        commands: &[crate::event::FlowCommand],
    ) -> Result<Edit> {
        let chunks = crate::event::FlowChunks::new(commands)?;
        let draft = Draft::commits(commands.to_vec(), &self.state)?;
        self.prepare_batch(base, parent, &draft, chunks.ranges())
    }
    /// Do what a draft of the next event has.
    pub(crate) fn prepare_batch(
        &mut self,
        base: &BigUint,
        parent: Option<&str>,
        draft: &Draft,
        ranges: &[crate::event::BlobRange],
    ) -> Result<Edit> {
        ensure!(!draft.commands().is_empty(), "empty command batch");
        self.transaction(base, parent, |conn| {
            commit(conn, &(base + 1u8), draft.markers(), ranges)?;
            draft.store(conn)
        })
    }
    fn capture(
        &mut self,
        base: &BigUint,
        parent: Option<&str>,
        milestone: BigUint,
    ) -> Result<Edit> {
        ensure!(
            &self.cursor == base && milestone > *base,
            "capture prefix mismatch"
        );
        let native = &self.state.native;
        let bytes = read_file(&*native.io, &*native.storage.get_logical_log_file())?;
        let frames = std::mem::take(&mut *native.storage.frames.lock().unwrap());
        ensure!(
            frames.len() == 1 && bytes.len() > LOG_HDR_SIZE && frames[0].0 == bytes[LOG_HDR_SIZE..],
            "captured logical transaction mismatch: {} frames, {} payload bytes, {} log bytes",
            frames.len(),
            frames.iter().map(|f| f.0.len()).sum::<usize>(),
            bytes.len()
        );
        let bootstrap = self.bootstrap.take();
        let base_sha384 = bootstrap.as_deref().map(hash);
        let logical = LogicalFrames {
            base: bootstrap.map(Blob),
            header: Blob(bytes[..LOG_HDR_SIZE].to_vec()),
            frames,
        };
        logical.validated_bytes()?;
        let changes = match logical.base {
            // A history starts with all that is there.
            Some(_) => super::rows::all(self.store.name(), &native.conn),
            None => super::rows::between(self.store.name(), &logical, &self.before, &self.after),
        }?;
        self.before.conn.execute("COMMIT")?;
        native.checkpoint()?;
        self.store.seal();
        let mut recorder = self.recorder.lock().unwrap();
        if !recorder.current.is_empty() {
            let current = std::mem::take(&mut recorder.current);
            recorder.segments.push(Blob(current));
        }
        let physical = Frames {
            format: "sqlite-wal/1".into(),
            base: base.to_string(),
            milestone: milestone.to_string(),
            parent: parent.map(str::to_owned),
            base_sha384,
            segments: std::mem::take(&mut recorder.segments),
        };
        physical.validate_binding_at(base, &milestone, parent)?;
        physical.pages()?;
        self.cursor = milestone;
        Ok(Edit {
            version: VERSION.into(),
            logical,
            physical,
            changes,
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use proptest::prelude::*;

    /// A page's number and what fills it, and the file's pages if it ends a transaction.
    type Write = (u32, u8, Option<u32>);
    /// A WAL segment with these writes, as SQLite's file format describes it.
    fn segment(salt: u64, writes: &[Write]) -> Vec<u8> {
        let mut bytes = vec![];
        for word in [0x377f0683u32, 3007000, PAGE_SIZE as u32, 0] {
            bytes.extend(word.to_be_bytes());
        }
        bytes.extend(salt.to_be_bytes());
        let mut crc = checksum(&bytes, (0, 0), false);
        bytes.extend([crc.0, crc.1].map(u32::to_be_bytes).concat());
        for (page, filler, ends) in writes {
            let head = [*page, ends.unwrap_or(0)].map(u32::to_be_bytes).concat();
            let data = [*filler; PAGE_SIZE];
            crc = checksum(&data, checksum(&head, crc, false), false);
            bytes.extend(head);
            bytes.extend(salt.to_be_bytes());
            bytes.extend([crc.0, crc.1].map(u32::to_be_bytes).concat());
            bytes.extend(data);
        }
        bytes
    }
    fn frames(segments: Vec<Vec<u8>>) -> Frames {
        Frames {
            format: "sqlite-wal/1".into(),
            base: "1".into(),
            milestone: "2".into(),
            parent: None,
            base_sha384: None,
            segments: segments.into_iter().map(Blob).collect(),
        }
    }
    fn transaction() -> impl Strategy<Value = Vec<Write>> {
        (prop::collection::vec((1u32..6, any::<u8>()), 1..5), 1u32..6).prop_map(|(writes, size)| {
            let last = writes.len() - 1;
            let writes = writes.into_iter().enumerate();
            writes
                .map(|(n, (page, filler))| (page, filler, (n == last).then_some(size)))
                .collect()
        })
    }
    proptest! {
        #![proptest_config(ProptestConfig::with_cases(std::env::var("PROPTEST_CASES").ok().and_then(|c| c.parse().ok()).unwrap_or(64)))]
        /// The last write of each page stands, but for those past where a later commit ends the
        /// file. Whatever is damaged, cut short, or not committed is refused whole.
        #[test]
        fn pages_are_the_last_committed_ones(
            segments in prop::collection::vec(prop::collection::vec(transaction(), 1..4), 1..4),
            damaged in any::<prop::sample::Index>(),
            bit in 0u8..8,
            tail in transaction(),
        ) {
            let mut expected = BTreeMap::new();
            let mut size = 0;
            for (page, filler, ends) in segments.iter().flatten().flatten() {
                expected.insert(u64::from(*page), vec![*filler; PAGE_SIZE]);
                if let Some(ends) = ends {
                    size = *ends as usize;
                    expected.retain(|page, _| *page <= size as u64);
                }
            }
            let bytes: Vec<_> = (1..).zip(&segments).map(|(salt, s)| segment(salt, &s.concat())).collect();
            prop_assert_eq!(frames(bytes.clone()).pages().unwrap(), (size * PAGE_SIZE, expected));

            let mut last = bytes.last().unwrap().clone();
            let at = damaged.index(last.len());
            last[at] ^= 1 << bit;
            prop_assert!(frames(vec![last.clone()]).pages().is_err(), "damage at byte {}", at);
            last[at] ^= 1 << bit;
            last.truncate(at);
            prop_assert!(frames(vec![last]).pages().is_err(), "cut at byte {}", at);

            let mut writes = segments[0].concat();
            writes.extend(tail.into_iter().map(|(page, filler, _)| (page, filler, None)));
            prop_assert!(frames(vec![segment(1, &writes)]).pages().is_err());
        }
    }
}
