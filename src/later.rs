//! What rows changed since an earlier backup, in a file that any engine can take.
//!
//! It has what each of them is, or that it is gone, in the order of their keys, a piece at a time. So nobody
//! has all of a file in memory.
use crate::{
    collections::{self, Rows},
    envbuf,
    rows::{self, Key, Latest, Schemas},
    store::Read,
};
use anyhow::{Context, Result};
use std::{
    io::{BufWriter, Write},
    iter::Peekable,
    os::unix::fs::FileExt,
    path::PathBuf,
};

/// About how many bytes of rows a piece has, unless one row has more.
const PIECE: usize = if cfg!(test) { 64 } else { 1 << 16 };
/// A row's collection and key.
pub(crate) type At = (u32, Key);

/// Such a file. It is deleted when this is dropped.
pub struct Later(crate::scratch::Directory);
impl Later {
    /// One with nothing in it yet.
    pub fn new() -> Result<Self> {
        let it = Self(crate::scratch::Directory::new(crate::scratch::DATABASE)?);
        std::fs::File::create(it.path())?;
        Ok(it)
    }
    pub fn path(&self) -> PathBuf {
        self.0.path().join("later")
    }
    /// What these rows are now, in order.
    pub(crate) fn of(rows: &Rows, all: impl Iterator<Item = Result<At>>) -> Result<Self> {
        let (it, schemas) = (Self::new()?, schemas());
        let mut file = BufWriter::new(std::fs::File::create(it.path())?);
        let (mut piece, mut bytes) = (Latest::new(), 0);
        let mut write = |piece: &mut Latest| -> Result<()> {
            let piece = std::mem::take(piece);
            let message = rows::encode_latest(&schemas, &piece)?;
            Ok(file.write_all(&envbuf::wrap(&message)?)?)
        };
        for at in all {
            let (id, key) = at?;
            let of = schemas.get(&id).context("no such collection")?;
            let now = rows.get(&of.name, &key)?.map(|record| record.row);
            let values = key.iter().chain(now.iter().flat_map(|row| row.values()));
            bytes += values.map(|value| value.size()).sum::<usize>();
            piece.insert((id, key), now);
            if bytes >= PIECE {
                write(&mut piece)?;
                bytes = 0;
            }
        }
        if !piece.is_empty() {
            write(&mut piece)?;
        }
        file.flush()?;
        drop(file);
        Ok(it)
    }
    /// What it has, a piece at a time.
    pub(crate) fn pieces(&self) -> impl Iterator<Item = Result<Latest>> + use<> {
        Pieces {
            file: std::fs::File::open(self.path()).map_err(Some),
            at: 0,
            schemas: schemas(),
        }
    }
    /// The rows that any of these has, in order and each once.
    pub(crate) fn touched(files: &[Self]) -> impl Iterator<Item = Result<At>> + use<> {
        type Rows = Box<dyn Iterator<Item = Result<At>> + Send>;
        let of = |file: &Self| -> Peekable<Rows> {
            let rows = file.pieces().flat_map(|piece| {
                let (rows, error) = match piece {
                    Ok(rows) => (rows, None),
                    Err(error) => (Latest::new(), Some(Err(error))),
                };
                rows.into_keys().map(Ok).chain(error)
            });
            (Box::new(rows) as Rows).peekable()
        };
        let mut sources: Vec<_> = files.iter().map(of).collect();
        std::iter::from_fn(move || {
            let mut first: Option<At> = None;
            for source in &mut sources {
                match source.peek() {
                    Some(Err(_)) => return source.next(),
                    Some(Ok(at)) if first.as_ref().is_none_or(|first| at < first) => {
                        first = Some(at.clone());
                    }
                    _ => {}
                }
            }
            let first = first?;
            for source in &mut sources {
                source.next_if(|at| at.as_ref().is_ok_and(|at| *at == first));
            }
            Some(Ok(first))
        })
    }
}
/// Those of every group, as a backup that is built on another has no change of them.
fn schemas() -> Schemas {
    let groups = collections::groups(true).iter();
    groups
        .flat_map(|group| collections::schemas(group))
        .collect()
}

struct Pieces {
    /// None once it failed, and that was told.
    file: Result<std::fs::File, Option<std::io::Error>>,
    at: u64,
    schemas: Schemas,
}
impl Pieces {
    fn piece(&mut self) -> Result<Option<Latest>> {
        let file = match &mut self.file {
            Ok(file) => file,
            Err(error) => return error.take().map_or(Ok(None), |error| Err(error.into())),
        };
        if self.at == file.metadata()?.len() {
            return Ok(None);
        }
        let mut bytes = vec![0; envbuf::FRAME];
        file.read_exact_at(&mut bytes, self.at)?;
        bytes.resize(envbuf::length(&bytes)?, 0);
        file.read_exact_at(&mut bytes, self.at)?;
        self.at += bytes.len() as u64;
        rows::decode_latest(&self.schemas, envbuf::message(&bytes)?).map(Some)
    }
}
impl Iterator for Pieces {
    type Item = Result<Latest>;
    fn next(&mut self) -> Option<Self::Item> {
        let piece = self.piece();
        if piece.is_err() {
            self.file = Err(None);
        }
        piece.transpose()
    }
}
