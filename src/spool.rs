//! A Reservoir's latest events, on this server's own disk.
//!
//! They are the bytes of its coordinate run, so a coordinate finds them. Readers and
//! both kinds of BulkOrder take events from here rather than from S3. An event is
//! written as it is prepared or replayed, before any snapshot says that it is there. If
//! it fails, the next one takes its place.
use crate::{checksum, checksum::Run};
use anyhow::{Context, Result, ensure};
use bytes::Bytes;
use futures_util::{Stream, stream};
use num_bigint::BigUint;
use std::{fs::File, os::unix::fs::FileExt, sync::Arc};

/// Bytes at which to begin another file.
const SEGMENT: usize = if cfg!(test) { 600 } else { 32 << 20 };
/// Bytes of an upload to hold at once.
const CHUNK: usize = if cfg!(test) { 100 } else { 256 << 10 };

struct Segment {
    start: BigUint,
    /// It has no name, so it goes away with whoever last has it open.
    file: File,
}

/// Consecutive events. A clone keeps the files, and does not see what is added after it.
#[derive(Clone, Default)]
pub struct Spool {
    /// The oldest first. An event is all in one.
    segments: Vec<Arc<Segment>>,
    end: BigUint,
}

impl Spool {
    /// Whether it has these bytes, all of one event.
    pub fn has(&self, coordinate: &BigUint) -> bool {
        *coordinate < self.end && *coordinate >= *self.start()
    }
    fn start(&self) -> &BigUint {
        self.segments
            .first()
            .map_or(&self.end, |first| &first.start)
    }
    /// Put an event here, in place of any here or after. If those before it are missing,
    /// this keeps none.
    pub fn put(&mut self, coordinate: &BigUint, event: &[u8]) -> Result<()> {
        if *coordinate > self.end || *coordinate < *self.start() {
            self.segments.clear();
        }
        while (self.segments.last()).is_some_and(|last| last.start > *coordinate) {
            self.segments.pop();
        }
        let full = |last: &Arc<Segment>| *coordinate >= &last.start + SEGMENT;
        if self.segments.last().is_none_or(full) {
            let file = crate::turso::scratch_file()?;
            let start = coordinate.clone();
            self.segments.push(Arc::new(Segment { start, file }));
        }
        let last = self.segments.last().context("just added")?;
        let at = u64::try_from(coordinate - &last.start)?;
        last.file.write_all_at(event, at)?;
        self.end = coordinate + event.len();
        Ok(())
    }
    /// The same, up to here.
    pub fn until(&self, coordinate: &BigUint) -> Self {
        let mut spool = self.clone();
        if spool.end > *coordinate {
            spool.end.clone_from(coordinate);
            spool.segments.retain(|segment| segment.start < *coordinate);
        }
        spool
    }
    /// Close the files that have nothing from here on.
    pub fn covered(&mut self, coordinate: &BigUint) {
        let ends = self.segments.iter().skip(1).map(|next| &next.start);
        let count = ends.chain([&self.end]).take_while(|end| *end <= coordinate);
        let count = count.count().min(self.segments.len());
        self.segments.drain(..count);
    }
    /// Take what `later` adds, and keep what it no longer has.
    pub fn follow(&mut self, later: &Self) {
        if *later.start() <= self.end {
            let earlier = self.segments.iter();
            let earlier = earlier.filter(|segment| segment.start < *later.start());
            self.segments = earlier.chain(&later.segments).cloned().collect();
            self.end.clone_from(&later.end);
        } else {
            self.clone_from(later);
        }
    }
    /// Bytes of one event.
    pub fn piece(&self, coordinate: &BigUint, length: usize) -> Result<Piece> {
        let after = (self.segments).partition_point(|segment| segment.start <= *coordinate);
        let segment = after
            .checked_sub(1)
            .map(|index| self.segments[index].clone());
        let segment = segment.context("events that are not on disk")?;
        ensure!(
            coordinate + length <= self.end,
            "events that are not on disk yet"
        );
        let at = u64::try_from(coordinate - &segment.start)?;
        Ok(Piece {
            source: Source::File(segment, at),
            length,
        })
    }
    /// The event that begins here.
    pub fn event(&self, coordinate: &BigUint) -> Result<(Piece, Vec<u8>)> {
        let header = self.piece(coordinate, crate::envbuf::FRAME)?.read()?;
        let piece = self.piece(coordinate, crate::envbuf::length(&header)?)?;
        let bytes = piece.read()?;
        Ok((piece, bytes))
    }
}

#[derive(Clone)]
enum Source {
    File(Arc<Segment>, u64),
    Held(Bytes),
}
/// Bytes that are ready to be read.
#[derive(Clone)]
pub struct Piece {
    source: Source,
    length: usize,
}
impl From<Vec<u8>> for Piece {
    fn from(bytes: Vec<u8>) -> Self {
        Self {
            length: bytes.len(),
            source: Source::Held(bytes.into()),
        }
    }
}
impl Piece {
    fn read_at(&self, from: usize, into: &mut [u8]) -> std::io::Result<()> {
        match &self.source {
            Source::File(segment, at) => segment.file.read_exact_at(into, at + from as u64),
            Source::Held(bytes) => {
                into.copy_from_slice(&bytes[from..from + into.len()]);
                Ok(())
            }
        }
    }
    pub fn read(&self) -> Result<Vec<u8>> {
        let mut bytes = vec![0; self.length];
        self.read_at(0, &mut bytes)?;
        Ok(bytes)
    }
    pub fn part(&self, range: std::ops::Range<usize>) -> Self {
        assert!(range.end <= self.length, "part of a piece");
        Self {
            source: match &self.source {
                Source::File(segment, at) => Source::File(segment.clone(), at + range.start as u64),
                Source::Held(bytes) => Source::Held(bytes.slice(range.clone())),
            },
            length: range.len(),
        }
    }
    /// Whether `next` could be added to this one.
    fn meets(&self, next: &Self) -> bool {
        match (&self.source, &next.source) {
            (Source::File(a, at), Source::File(b, then)) => {
                Arc::ptr_eq(a, b) && at + self.length as u64 == *then
            }
            _ => false,
        }
    }
}

/// What a BulkOrder is to have, without holding it, and its checksums.
#[derive(Clone)]
pub struct Body {
    pieces: Vec<Piece>,
    length: usize,
    /// The coordinate run's checksum before its events and after them.
    pub run: Run,
    md5: md5::Context,
}
impl Body {
    pub fn new(crc32c: u32) -> Self {
        Self {
            pieces: vec![],
            length: 0,
            run: Run {
                before: crc32c,
                after: crc32c,
            },
            md5: md5::Context::new(),
        }
    }
    pub fn len(&self) -> usize {
        self.length
    }
    pub fn is_empty(&self) -> bool {
        self.length == 0
    }
    /// Add events, which are these bytes.
    pub fn push(&mut self, piece: Piece, bytes: &[u8]) {
        self.run.after = checksum::append(self.run.after, bytes);
        self.add(piece, bytes);
    }
    /// Add what comes after the events.
    pub fn close(&mut self, footer: Vec<u8>) {
        let piece = Piece::from(footer.clone());
        self.add(piece, &footer);
    }
    fn add(&mut self, piece: Piece, bytes: &[u8]) {
        self.md5.consume(bytes);
        self.length += piece.length;
        match self.pieces.last_mut() {
            Some(last) if last.meets(&piece) => last.length += piece.length,
            _ => self.pieces.push(piece),
        }
    }
    pub fn md5(&self) -> [u8; 16] {
        self.md5.clone().finalize().0
    }
    /// All of it at once.
    pub fn read(&self) -> Result<Vec<u8>> {
        let mut bytes = vec![];
        for piece in &self.pieces {
            bytes.extend(piece.read()?);
        }
        Ok(bytes)
    }
    /// All of it, a little at a time.
    pub fn stream(self) -> impl Stream<Item = std::io::Result<Bytes>> + Send + 'static {
        let pieces = std::collections::VecDeque::from(self.pieces);
        stream::try_unfold((pieces, 0), |(mut pieces, mut from)| async move {
            let read = tokio::task::spawn_blocking(move || {
                let mut chunk = vec![];
                while chunk.len() < CHUNK
                    && let Some(piece) = pieces.front()
                {
                    let had = chunk.len();
                    let count = (CHUNK - had).min(piece.length - from);
                    chunk.resize(had + count, 0);
                    piece.read_at(from, &mut chunk[had..])?;
                    from += count;
                    if from == piece.length {
                        pieces.pop_front();
                        from = 0;
                    }
                }
                Ok::<_, std::io::Error>((chunk, (pieces, from)))
            });
            let (chunk, rest) = read.await.map_err(std::io::Error::other)??;
            Ok((!chunk.is_empty()).then(|| (Bytes::from(chunk), rest)))
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use futures_util::TryStreamExt;
    use proptest::prelude::*;

    #[derive(Clone, Debug)]
    enum Step {
        /// An event with so much content.
        Put(usize),
        /// The same, but it fails.
        Fail(usize),
        /// A backup of all but so many of the events.
        Cover(usize),
        /// The slow reader looks.
        Look,
    }
    fn steps() -> impl Strategy<Value = Vec<Step>> {
        let step = prop_oneof![
            6 => (0..400usize).prop_map(Step::Put),
            1 => (0..400usize).prop_map(Step::Fail),
            1 => (0..9usize).prop_map(Step::Cover),
            2 => Just(Step::Look),
        ];
        prop::collection::vec(step, 1..40)
    }
    /// Every event since the start, and where each begins.
    type Model = Vec<(BigUint, Vec<u8>)>;

    /// It has all events from the `floor`th up to `count`, and none later.
    fn check(spool: &Spool, model: &Model, floor: usize, count: usize) -> Result<()> {
        for (at, event) in &model[floor.min(count)..count] {
            assert!(spool.has(at), "a missing event");
            let (piece, bytes) = spool.event(at)?;
            assert_eq!((&bytes, &piece.read()?), (event, event));
        }
        for (at, event) in &model[count..] {
            assert!(!spool.has(at) && spool.piece(at, event.len()).is_err());
        }
        Ok(())
    }

    proptest! {
        #![proptest_config(ProptestConfig::with_cases(
            std::env::var("PROPTEST_CASES").ok().and_then(|n| n.parse().ok()).unwrap_or(64)
        ))]
        /// Every version keeps its events, whatever fails, is added, or is covered later;
        /// a reader that looks now and then has all since it began; and an upload of any
        /// of them is what they are.
        #[test]
        fn versions_keep_their_events(steps in steps()) {
            let mut spool = Spool::default();
            let mut model = Model::new();
            let mut end = BigUint::ZERO;
            let mut floor = 0;
            let mut versions = vec![];
            let mut slow = Spool::default();
            let mut looked = 0;
            for (n, step) in steps.into_iter().enumerate() {
                let event = |length: usize| {
                    crate::envbuf::nest(&crate::envbuf::wrap(&vec![n as u8; length]).unwrap())
                };
                match step {
                    Step::Put(length) => {
                        let event = event(length).unwrap();
                        spool.put(&end, &event).unwrap();
                        model.push((end.clone(), event.clone()));
                        end += event.len();
                    }
                    Step::Fail(length) => spool.put(&end, &event(length).unwrap()).unwrap(),
                    Step::Cover(but) if floor <= looked => {
                        // Files go only once the slow reader has seen them.
                        let count = model.len().saturating_sub(but).min(looked);
                        if count > floor {
                            floor = count;
                            spool.covered(model.get(count).map_or(&end, |(at, _)| at));
                        }
                    }
                    Step::Cover(_) => {}
                    Step::Look => {
                        slow.follow(&spool.until(&end));
                        looked = model.len();
                    }
                }
                versions.push((spool.until(&end), floor, model.len()));
            }
            for (version, floor, count) in &versions {
                check(version, &model, *floor, *count).unwrap();
            }
            check(&slow, &model, 0, looked).unwrap();

            let mut body = Body::new(7);
            let mut all = vec![];
            for (at, _) in &model[..looked] {
                let (piece, bytes) = slow.event(at).unwrap();
                body.push(piece, &bytes);
                all.extend(bytes);
            }
            prop_assert_eq!(body.run.after, checksum::append(7, &all));
            body.close(b"footer".to_vec());
            all.extend(b"footer");
            prop_assert_eq!((body.len(), body.md5()), (all.len(), md5::compute(&all).0));
            let runtime = tokio::runtime::Builder::new_current_thread().build().unwrap();
            let chunks: Vec<Bytes> = runtime.block_on(body.stream().try_collect()).unwrap();
            prop_assert!(chunks.iter().all(|chunk| chunk.len() <= CHUNK));
            prop_assert_eq!(chunks.concat(), all);

            // Files that nothing needs go away.
            let mut spool = spool.until(&end);
            spool.covered(&end);
            prop_assert!(spool.segments.is_empty());
        }
    }
}
