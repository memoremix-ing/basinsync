//! Files that a server may lose, in a folder that servers may share.
//!
//! Files without names are deleted by the system, whatever happens to their server. A
//! file that needs a name has a directory, which its server keeps locked. A server that is
//! killed leaves its directories behind, unlocked, so another can tell that nobody
//! uses them.
use anyhow::{Context, Result};
use std::{
    fs::{File, OpenOptions, TryLockError},
    io::ErrorKind,
    path::{Path, PathBuf},
};

/// How the names of directories start, by what is in them. Others there are left alone.
pub(crate) const DATABASE: &str = "database-";
pub(crate) const ENDPOINT: &str = "endpoint-";
/// A file to lock, in the folder and in each directory.
const LOCK: &str = "lock";

/// The folder, which is there now.
pub fn root() -> Result<PathBuf> {
    let root = std::env::var_os("BASINSYNC_SCRATCH_DIR")
        .map(PathBuf::from)
        .unwrap_or_else(|| PathBuf::from(".local/scratch"));
    std::fs::create_dir_all(&root)
        .with_context(|| format!("make the scratch folder {}", root.display()))?;
    Ok(root)
}

/// The lock file of a folder or directory, not locked yet.
fn lock_file(of: &Path) -> std::io::Result<File> {
    OpenOptions::new()
        .create(true)
        .truncate(false)
        .write(true)
        .open(of.join(LOCK))
}

/// A directory that nobody else deletes. It is deleted when this is dropped.
pub(crate) struct Directory {
    files: tempfile::TempDir,
    /// Kept until they are deleted.
    _lock: File,
}
impl Directory {
    pub(crate) fn new(prefix: &str) -> Result<Self> {
        Self::within(&root()?, prefix)
    }
    fn within(root: &Path, prefix: &str) -> Result<Self> {
        // No sweep may see the directory before it is locked.
        let making = lock_file(root)?;
        making.lock_shared().context("lock the scratch folder")?;
        let files = tempfile::Builder::new().prefix(prefix).tempdir_in(root)?;
        let lock = lock_file(files.path())?;
        lock.lock().context("lock a scratch directory")?;
        Ok(Self { files, _lock: lock })
    }
    pub(crate) fn path(&self) -> &Path {
        self.files.path()
    }
    /// Whether to only unlock it when this is dropped, for a sweep to find.
    pub(crate) fn outlive(&mut self, outlive: bool) {
        self.files.disable_cleanup(outlive);
    }
}

/// A file without a name. The system deletes it once nobody has it open.
pub(crate) fn file() -> Result<File> {
    file_in(None)
}
/// The same, but in another folder if one is given.
pub(crate) fn file_in(folder: Option<&Path>) -> Result<File> {
    Ok(match folder {
        Some(folder) => tempfile::tempfile_in(folder)?,
        None => tempfile::tempfile_in(root()?)?,
    })
}

/// Delete the databases of servers that have died.
pub fn sweep() {
    match root().and_then(|root| sweep_within(&root)) {
        Ok(0) => {}
        Ok(count) => tracing::info!(count, "deleted abandoned scratch directories"),
        Err(error) => tracing::warn!(?error, "cannot sweep the scratch folder"),
    }
}
fn sweep_within(root: &Path) -> Result<usize> {
    let mut count = 0;
    for path in abandoned_within(root, DATABASE)? {
        match delete(&path) {
            Ok(()) => count += 1,
            Err(error) => {
                tracing::warn!(?error, path = %path.display(), "cannot delete a scratch directory");
            }
        }
    }
    Ok(count)
}
/// Delete a directory that was abandoned.
pub(crate) fn delete(path: &Path) -> Result<()> {
    match std::fs::remove_dir_all(path) {
        // Another sweep, or a server that is done with it, got there first.
        Err(error) if error.kind() == ErrorKind::NotFound => Ok(()),
        result => Ok(result?),
    }
}
/// Directories that nobody has locked. Nobody ever will, so they stay abandoned.
pub(crate) fn abandoned(prefix: &str) -> Result<Vec<PathBuf>> {
    abandoned_within(&root()?, prefix)
}
fn abandoned_within(root: &Path, prefix: &str) -> Result<Vec<PathBuf>> {
    let still = lock_file(root)?;
    still.lock().context("lock the scratch folder")?;
    let mut found = vec![];
    for entry in std::fs::read_dir(root)? {
        let entry = entry?;
        let ours = entry.file_name().to_string_lossy().starts_with(prefix);
        if !ours || !entry.file_type()?.is_dir() {
            continue;
        }
        let lock = OpenOptions::new().write(true).open(entry.path().join(LOCK));
        let unused = match lock {
            Ok(lock) => match lock.try_lock() {
                Ok(()) => true,
                Err(TryLockError::WouldBlock) => false,
                Err(TryLockError::Error(error)) => return Err(error.into()),
            },
            // Its server died before locking it, or is deleting it.
            Err(error) => error.kind() == ErrorKind::NotFound,
        };
        if unused {
            found.push(entry.path());
        }
    }
    Ok(found)
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::atomic::{AtomicBool, Ordering};

    /// What a server that was killed leaves: its files, but no lock.
    fn killed(root: &Path) -> Result<PathBuf> {
        let Directory { files, _lock } = Directory::within(root, DATABASE)?;
        std::fs::write(files.path().join("rows"), "rows")?;
        Ok(files.keep())
    }

    #[test]
    fn a_sweep_deletes_only_what_nobody_uses() -> Result<()> {
        let root = tempfile::tempdir()?;
        let root = root.path();
        let used = Directory::within(root, DATABASE)?;
        std::fs::write(used.path().join("rows"), "rows")?;
        let left = killed(root)?;
        let unlocked = root.join(format!("{DATABASE}unlocked"));
        std::fs::create_dir(&unlocked)?;
        // Someone else's.
        let other = root.join("other");
        std::fs::create_dir(&other)?;

        assert_eq!(sweep_within(root)?, 2);
        assert!(!left.exists() && !unlocked.exists());
        assert!(used.path().join("rows").exists() && other.exists());
        assert_eq!(sweep_within(root)?, 0);

        let path = used.path().to_owned();
        drop(used);
        assert!(!path.exists());
        Ok(())
    }

    #[test]
    fn sweeps_spare_directories_that_are_being_made() -> Result<()> {
        let root = tempfile::tempdir()?;
        let root = root.path();
        let done = AtomicBool::new(false);
        std::thread::scope(|scope| {
            let sweeps = scope.spawn(|| -> Result<()> {
                while !done.load(Ordering::Relaxed) {
                    sweep_within(root)?;
                }
                Ok(())
            });
            let made = (0..4).map(|_| {
                scope.spawn(|| -> Result<()> {
                    for _ in 0..500 {
                        let directory = Directory::within(root, DATABASE)?;
                        std::fs::write(directory.path().join("rows"), "rows")?;
                        std::thread::yield_now();
                        anyhow::ensure!(directory.path().join(LOCK).exists(), "swept");
                    }
                    Ok(())
                })
            });
            let made: Vec<_> = made.collect();
            let made: Result<Vec<()>> = made.into_iter().map(|made| made.join().unwrap()).collect();
            done.store(true, Ordering::Relaxed);
            sweeps.join().unwrap()?;
            made.map(drop)
        })
    }
}
