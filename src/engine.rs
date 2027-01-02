//! What an engine has to do: keep entries, each a value at a key, in the order of their keys.
//!
//! An engine knows nothing of rows, and its file has only what is published. What is prepared waits above
//! it, in `Layers`.
use anyhow::Result;
use std::{
    collections::{BTreeMap, btree_map},
    ops::{Bound, Range},
    path::Path,
    sync::Arc,
};

#[cfg(test)]
mod tests;
mod turso;

/// What a file of this build's engine is, for whoever finds one in a backup.
pub const FORMAT: &str = turso::FORMAT;
pub const PAGE_SIZE: usize = 16384;
/// How much of a file each that reads or writes it may have in memory.
const CACHE_KB: usize = 2048;
/// How many entries to read at once where there may be many.
const PAGE: usize = if cfg!(test) { 2 } else { 256 };

pub type Entry = (Vec<u8>, Vec<u8>);
/// The value to put at each key, or none to delete it.
pub type Edits = BTreeMap<Vec<u8>, Option<Vec<u8>>>;

/// One version of the entries, for as long as it is held, whatever comes next.
pub trait Version: Send + Sync {
    fn get(&self, key: &[u8]) -> Result<Option<Vec<u8>>>;
    /// At most `limit` entries of a range, from its first on.
    fn first(&self, range: Range<&[u8]>, limit: usize) -> Result<Vec<Entry>>;
    /// At most `limit` entries of a range, from its last back.
    fn last(&self, range: Range<&[u8]>, limit: usize) -> Result<Vec<Entry>>;
}
pub trait Engine: Send + Sync {
    /// What it has now.
    fn version(&self) -> Result<Arc<dyn Version>>;
    /// Make all of these edits. If it fails it may have made some, and can make all of them again.
    fn apply(&mut self, edits: &Edits) -> Result<()>;
    /// Its file, once nobody reads a version of it.
    fn close(self: Box<Self>) -> Result<Image>;
}
/// An engine with no entries yet.
pub fn create() -> Result<Box<dyn Engine>> {
    Ok(Box::new(turso::Turso::create(Image::new()?)?))
}
/// An engine that goes on in a file that one had.
pub fn open(image: Image) -> Result<Box<dyn Engine>> {
    Ok(Box::new(turso::Turso::open(image)?))
}

/// An engine's file that no engine has open. It is deleted when this is dropped.
pub struct Image {
    directory: crate::scratch::Directory,
}
impl Image {
    /// One with nothing in it yet.
    pub fn new() -> Result<Self> {
        let directory = crate::scratch::Directory::new(crate::scratch::DATABASE)?;
        std::fs::File::create(directory.path().join(Self::NAME))?;
        Ok(Self { directory })
    }
    const NAME: &str = "rows";
    pub fn path(&self) -> std::path::PathBuf {
        self.directory.path().join(Self::NAME)
    }
    fn folder(&self) -> &Path {
        self.directory.path()
    }
}
/// A version of an engine that has no file.
struct Nothing;
impl Version for Nothing {
    fn get(&self, _: &[u8]) -> Result<Option<Vec<u8>>> {
        Ok(None)
    }
    fn first(&self, _: Range<&[u8]>, _: usize) -> Result<Vec<Entry>> {
        Ok(vec![])
    }
    fn last(&self, _: Range<&[u8]>, _: usize) -> Result<Vec<Entry>> {
        Ok(vec![])
    }
}

/// A version, and edits over it that wait in memory, from the first to the last.
#[derive(Clone)]
pub struct Layers {
    base: Arc<dyn Version>,
    over: Vec<Arc<Edits>>,
}
impl Default for Layers {
    fn default() -> Self {
        Self::of(Arc::new(Nothing))
    }
}
impl Layers {
    pub fn of(base: Arc<dyn Version>) -> Self {
        Self { base, over: vec![] }
    }
    /// This with more edits over it.
    pub fn with(&self, edits: Arc<Edits>) -> Self {
        let mut next = self.clone();
        next.over.push(edits);
        next
    }
    /// The edits that wait, from the first to the last.
    pub fn waiting(&self) -> &[Arc<Edits>] {
        &self.over
    }
    /// This without the last of them, so that `left` wait.
    pub fn without(&self, left: usize) -> Self {
        let mut next = self.clone();
        next.over.truncate(left);
        next
    }
    /// This over a version that has its first `done` edits.
    pub fn rebased(&self, base: Arc<dyn Version>, done: usize) -> Self {
        let over = self.over[done..].to_vec();
        Self { base, over }
    }
    /// Pass the entries of a range in order, a page at a time, for as long as `more` says.
    pub fn pass(
        &self,
        range: Range<&[u8]>,
        mut more: impl FnMut(Vec<u8>, Vec<u8>) -> Result<bool>,
    ) -> Result<()> {
        let mut start = range.start.to_vec();
        // Most that pass few say so soon.
        let mut limit = PAGE.min(4);
        loop {
            let page = self.first(&*start..range.end, limit)?;
            let full = page.len() == limit;
            let Some((last, _)) = page.last() else {
                return Ok(());
            };
            start = [last, &[0][..]].concat();
            for (key, value) in page {
                if !more(key, value)? {
                    return Ok(());
                }
            }
            if !full {
                return Ok(());
            }
            limit = PAGE.min(2 * limit);
        }
    }
    /// Merge what waits with what the version has, reading no more of either than is wanted.
    fn scan(&self, range: Range<&[u8]>, limit: usize, back: bool) -> Result<Vec<Entry>> {
        if range.start >= range.end || limit == 0 {
            return Ok(vec![]);
        }
        let read = |range: Range<&[u8]>, limit| match back {
            true => self.base.last(range, limit),
            false => self.base.first(range, limit),
        };
        let bounds = (Bound::Included(range.start), Bound::Excluded(range.end));
        // The next edit of each event, the latest event first.
        let edits = (self.over.iter().rev()).map(|edits| edits.range::<[u8], _>(bounds));
        fn next<'a, K, V>(
            edits: &mut btree_map::Range<'a, K, V>,
            back: bool,
        ) -> Option<(&'a K, &'a V)> {
            match back {
                true => edits.next_back(),
                false => edits.next(),
            }
        }
        let edits = edits.filter_map(|mut rest| Some((next(&mut rest, back)?, rest)));
        let mut waiting: Vec<_> = edits.collect();
        if waiting.is_empty() {
            return read(range, limit);
        }
        let mut found = vec![];
        let (mut start, mut end) = (range.start.to_vec(), range.end.to_vec());
        let mut page = vec![].into_iter().peekable();
        while found.len() < limit {
            if page.peek().is_none() && start < end {
                let wanted = limit - found.len();
                let entries = read(&*start..&*end, wanted)?;
                match entries.last().filter(|_| entries.len() == wanted) {
                    Some((key, _)) if back => end.clone_from(key),
                    Some((key, _)) => start = [key, &[0][..]].concat(),
                    None => start.clone_from(&end),
                }
                page = entries.into_iter().peekable();
            }
            let keys = waiting.iter().map(|((key, _), _)| *key);
            let keys = keys.chain(page.peek().map(|(key, _)| key));
            let Some(key) = (match back {
                true => keys.max(),
                false => keys.min(),
            }) else {
                break;
            };
            let key = key.clone();
            let entry = page.next_if(|(at, _)| *at == key);
            // The latest of its edits prevails.
            let mut edit = None;
            waiting.retain_mut(|(head, rest)| {
                if *head.0 != key {
                    return true;
                }
                edit.get_or_insert(head.1);
                next(rest, back).map(|then| *head = then).is_some()
            });
            found.extend(match edit {
                Some(value) => value.clone().map(|value| (key, value)),
                None => entry,
            });
        }
        Ok(found)
    }
}
impl Version for Layers {
    fn get(&self, key: &[u8]) -> Result<Option<Vec<u8>>> {
        let waiting = self.over.iter().rev().find_map(|edits| edits.get(key));
        waiting.map_or_else(|| self.base.get(key), |value| Ok(value.clone()))
    }
    fn first(&self, range: Range<&[u8]>, limit: usize) -> Result<Vec<Entry>> {
        self.scan(range, limit, false)
    }
    fn last(&self, range: Range<&[u8]>, limit: usize) -> Result<Vec<Entry>> {
        self.scan(range, limit, true)
    }
}
