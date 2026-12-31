//! Sequence objects: conditional creates, tombstones, PromotionSigns, and the
//! zero-byte invalid entries operators reserve.
use crate::object_read::Retrying;
use anyhow::{Result, ensure};
use axum::http::HeaderMap;
use s3::{Bucket, request::ResponseData};
use std::{
    collections::BTreeMap,
    sync::{Mutex, OnceLock},
};
use tokio::sync::watch;

/// A retired position: below the EnvBuf floor, so never data.
pub const TOMBSTONE: &[u8] = &[0xde, 0xad];

/// Something is gone. If that is by compaction, a later backup covers it.
#[derive(Debug)]
pub struct Evicted(pub String);
impl std::fmt::Display for Evicted {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{} is gone", self.0)
    }
}
impl std::error::Error for Evicted {}

/// One empty margin envelope.
pub fn sign_bytes() -> Result<Vec<u8>> {
    let mut bytes = vec![];
    crate::envbuf::append(&mut bytes, &[], crate::envbuf::MARGIN)?;
    Ok(bytes)
}

/// Invalid entries found, by bucket, for the commit worker to stop on.
static INVALID: OnceLock<Mutex<BTreeMap<String, watch::Sender<Option<String>>>>> = OnceLock::new();
fn invalid_sender(bucket: &Bucket) -> watch::Sender<Option<String>> {
    INVALID
        .get_or_init(Default::default)
        .lock()
        .unwrap()
        .entry(bucket.name())
        .or_insert_with(|| watch::channel(None).0)
        .clone()
}
/// The first invalid entry any task found in this bucket, once there is one.
pub fn invalid_entries(bucket: &Bucket) -> watch::Receiver<Option<String>> {
    invalid_sender(bucket).subscribe()
}
/// A zero-byte object where an entry was expected.
#[derive(Debug)]
pub struct InvalidEntry(String);
impl std::fmt::Display for InvalidEntry {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "zero-byte invalid entry at {}", self.0)
    }
}
impl std::error::Error for InvalidEntry {}

/// Record a zero-byte object found where an entry was expected. Servers do not
/// interpret these, so the commit worker stops as after a lost race.
pub fn invalid_entry(bucket: &Bucket, key: &str) -> anyhow::Error {
    tracing::error!(key, "zero-byte invalid entry at a sequence key");
    invalid_sender(bucket).send_if_modified(|found| {
        let first = found.is_none();
        if first {
            *found = Some(key.to_owned());
        }
        first
    });
    InvalidEntry(key.into()).into()
}
/// Check a short sequence object: zero bytes is an invalid entry, and anything
/// else below the EnvBuf floor must be a tombstone.
pub fn check_short(bucket: &Bucket, key: &str, bytes: &[u8]) -> Result<()> {
    if bytes.is_empty() {
        return Err(invalid_entry(bucket, key));
    }
    ensure!(
        bytes == TOMBSTONE,
        "invalid sub-EnvBuf sequence object at {key}"
    );
    Ok(())
}

/// Whether `key` holds an object; a zero-byte one is an invalid entry.
pub async fn present(bucket: &Bucket, key: &str) -> Result<bool> {
    let (head, status) = crate::object_read::if_present(bucket)?
        .head_retrying(key)
        .await?;
    match status {
        200 if head.content_length == Some(0) => Err(invalid_entry(bucket, key)),
        200 => Ok(true),
        404 | 412 => Ok(false),
        _ => anyhow::bail!("sequence HEAD returned HTTP {status}"),
    }
}

/// Create a framed entry with the caller's `If-None-Match: *`; 412 means
/// another writer won.
pub async fn put_feed(
    bucket: &Bucket,
    key: &str,
    bytes: &[u8],
    headers: HeaderMap,
) -> Result<ResponseData> {
    ensure!(
        bytes.len() >= 16,
        "published sequence entry is below the EnvBuf floor"
    );
    Ok(bucket
        .put_object_with_headers(key, bytes, Some(headers))
        .await?)
}

/// Create a PromotionSign, one empty margin envelope.
pub async fn put_sign(bucket: &Bucket, key: &str, headers: HeaderMap) -> Result<ResponseData> {
    put_feed(bucket, key, &sign_bytes()?, headers).await
}

#[cfg(test)]
mod mbt;
#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn signs_and_tombstones_are_told_apart_by_length() -> Result<()> {
        let sign = sign_bytes()?;
        assert_eq!(sign.len(), 16);
        assert!(crate::envbuf::readable(&sign)?.is_empty());
        assert!(TOMBSTONE.len() < 16);
        Ok(())
    }
}
