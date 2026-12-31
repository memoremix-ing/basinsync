//! Reservoir object namespaces and durable Basin recovery anchors.
use crate::object_read::Retrying;
use crate::{event, lexidecimal::Viewpoint, turso};
use anyhow::{Context, Result, ensure};
use axum::http::{HeaderMap, HeaderValue};
use num_bigint::BigUint;
use s3::Bucket;
use std::collections::HashMap;

pub const BASIN_PREFIX: &str = "kernelspace/basin/epilogue/";
pub fn flow_prefix(flow: &str, revision: &uuid::Uuid) -> String {
    format!("userspace/flows/{flow}/{revision}/epilogue/")
}
pub fn flow_key(flow: &str, revision: &uuid::Uuid, viewpoint: &Viewpoint) -> Result<String> {
    event::valid_flow(flow)?;
    viewpoint.key(&flow_prefix(flow, revision))
}
/// Validate an incoming Flow namespace before its revision has been allocated.
pub fn check_flow_key(flow: &str, viewpoint: &Viewpoint) -> Result<()> {
    flow_key(flow, &uuid::Uuid::nil(), viewpoint).map(|_| ())
}
pub fn promotion_key(prefix: &str, viewpoint: &Viewpoint) -> Result<String> {
    let key = format!("{prefix}{}", viewpoint.lexidecimal());
    ensure!(
        key.len() <= 1024,
        "PromotionSign key exceeds S3's key size limit"
    );
    Ok(key)
}
pub fn flow_promotion_key(
    flow: &str,
    revision: &uuid::Uuid,
    viewpoint: &Viewpoint,
) -> Result<String> {
    event::valid_flow(flow)?;
    promotion_key(&flow_prefix(flow, revision), viewpoint)
}
/// A sign is one empty margin envelope; confirmation also resolves ambiguous PUT replies.
/// Returns whether it was not there before.
pub async fn confirm_promotion_sign(
    bucket: &Bucket,
    key: &str,
    upstream: &BigUint,
) -> Result<bool> {
    ensure!(
        upstream > &BigUint::from(0u8),
        "PromotionSign upstream must be positive"
    );
    if promotion_sign_matches(bucket, key, upstream).await? {
        return Ok(false);
    }
    let mut headers = conditional_headers();
    headers.insert("x-amz-meta-upstream", upstream.to_string().parse()?);
    let result = crate::sequence::put_sign(bucket, key, headers).await;
    ensure!(
        promotion_sign_matches(bucket, key, upstream).await?,
        "PromotionSign not confirmed: {result:?}"
    );
    Ok(true)
}
/// Confirm the sign of a Flow's marker, unless compaction overtook it.
pub async fn confirm_flow_sign(
    bucket: &Bucket,
    (flow, revision): (&str, &uuid::Uuid),
    viewpoint: &Viewpoint,
    upstream: &BigUint,
) -> Result<()> {
    let sign = flow_promotion_key(flow, revision, viewpoint)?;
    if confirm_promotion_sign(bucket, &sign, upstream).await? {
        let (_, retired) = marker(bucket, &flow_key(flow, revision, viewpoint)?).await?;
        if retired {
            crate::object_read::delete(bucket, &sign).await?;
        }
    }
    Ok(())
}

/// The ETag of what is in a marker's place, if anything is, and whether it is a tombstone.
async fn marker(bucket: &Bucket, key: &str) -> Result<(Option<String>, bool)> {
    let (head, status) = crate::object_read::if_present(bucket)?
        .head_retrying(key)
        .await?;
    match status {
        404 | 412 => Ok((None, false)),
        200 if head.content_length == Some(0) => Err(crate::sequence::invalid_entry(bucket, key)),
        200 => {
            let retired = head.content_length == Some(crate::sequence::TOMBSTONE.len() as i64);
            Ok((Some(head.e_tag.context("a marker has no ETag")?), retired))
        }
        _ => anyhow::bail!("marker HEAD returned HTTP {status}"),
    }
}
/// Replace an object of a sequence with a tombstone, whatever it is.
pub(crate) async fn bury(bucket: &Bucket, key: &str) -> Result<()> {
    let headers = compacted()?;
    let body = crate::sequence::TOMBSTONE;
    let response = (bucket.put_object_with_headers(key, body, Some(headers))).await?;
    let status = response.status_code();
    ensure!(
        (200..300).contains(&status),
        "tombstone PUT returned HTTP {status}"
    );
    Ok(())
}
/// What a tombstone says of itself.
fn compacted() -> Result<HeaderMap> {
    let at = crate::cleanup::now()?.parse()?;
    let name = axum::http::HeaderName::from_static("x-amz-meta-compacted-at");
    Ok(HeaderMap::from_iter([(name, at)]))
}
/// Attempts to replace a marker that may change meanwhile, which happens once at most.
const RETIRING: usize = 4;
/// Replace a marker with a tombstone, or create that where it would go.
pub async fn retire(bucket: &Bucket, key: &str) -> Result<()> {
    let mut last = None;
    for _ in 0..RETIRING {
        let mut headers = match marker(bucket, key).await? {
            (_, true) => return Ok(()),
            (None, _) => conditional_headers(),
            (Some(etag), _) => {
                HeaderMap::from_iter([(axum::http::header::IF_MATCH, etag.parse()?)])
            }
        };
        headers.extend(compacted()?);
        let body = crate::sequence::TOMBSTONE;
        match bucket
            .put_object_with_headers(key, body, Some(headers))
            .await
        {
            Ok(response) if (200..300).contains(&response.status_code()) => return Ok(()),
            // It may have been replaced all the same.
            result => last = Some(result),
        }
    }
    anyhow::bail!("tombstone not written: {last:?}")
}
async fn promotion_sign_matches(bucket: &Bucket, key: &str, upstream: &BigUint) -> Result<bool> {
    let (head, status) = crate::object_read::if_present(bucket)?
        .head_retrying(key)
        .await?;
    match status {
        200 if head.content_length == Some(0) => Err(crate::sequence::invalid_entry(bucket, key)),
        200 => {
            ensure!(
                head.content_length
                    .is_some_and(|length| length >= 16 && length % 8 == 0),
                "invalid PromotionSign envelope length"
            );
            ensure!(
                head.metadata.as_ref().and_then(|m| m.get("upstream"))
                    == Some(&upstream.to_string()),
                "PromotionSign upstream mismatch"
            );
            Ok(true)
        }
        404 | 412 => Ok(false),
        _ => anyhow::bail!("PromotionSign HEAD returned HTTP {status}"),
    }
}

pub fn conditional_headers() -> HeaderMap {
    HeaderMap::from_iter([(
        axum::http::header::IF_NONE_MATCH,
        HeaderValue::from_static("*"),
    )])
}

/// The latest marker whose key follows `after`: one older than that key's.
async fn key_after(
    bucket: &Bucket,
    prefix: &str,
    mut after: Option<String>,
) -> Result<Option<(String, Viewpoint)>> {
    loop {
        let (page, status) = crate::object_read::list(bucket, prefix, after.clone(), 1).await?;
        ensure!(status == 200, "Epilogue LIST returned HTTP {status}");
        let Some(object) = page.contents.first() else {
            return Ok(None);
        };
        ensure!(
            after.as_ref().is_none_or(|key: &String| object.key > *key),
            "Epilogue LIST did not advance"
        );
        let suffix = object
            .key
            .strip_prefix(prefix)
            .context("invalid Epilogue key")?;
        // All complemented markers precede uncomplemented signs.
        if suffix.starts_with("0z") {
            crate::lexidecimal::decode(suffix)?;
            return Ok(None);
        }
        let viewpoint = Viewpoint::from_key(prefix, &object.key)?;
        if object.size >= 16 {
            return Ok(Some((object.key.clone(), viewpoint)));
        }
        if object.size == 0 {
            return Err(crate::sequence::invalid_entry(bucket, &object.key));
        }
        let existing = crate::object_read::if_present(bucket)?
            .get_retrying(&object.key)
            .await?;
        ensure!(
            existing.status_code() == 200,
            "Epilogue tombstone GET failed"
        );
        crate::sequence::check_short(bucket, &object.key, existing.as_slice())?;
        // Immutable tombstones are not recovery anchors.
        after = Some(object.key.clone());
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Checkpoint {
    pub crc32c: u32,
    pub coordinate: BigUint,
    pub viewpoint: Viewpoint,
    pub milestone: BigUint,
    pub digest: String,
    pub sha384: String,
    pub version: String,
}
impl Checkpoint {
    fn from_headers(viewpoint: Viewpoint, headers: &HashMap<String, String>) -> Result<Self> {
        let field = |name: &str| -> Result<String> {
            headers
                .iter()
                .find(|(k, _)| k.eq_ignore_ascii_case(&format!("x-amz-meta-{name}")))
                .map(|(_, v)| v.clone())
                .with_context(|| format!("missing backup {name}"))
        };
        let decimal = field("milestone")?;
        let milestone = decimal.parse::<BigUint>()?;
        ensure!(
            milestone > 0u8.into() && milestone.to_string() == decimal,
            "invalid backup Milestone"
        );
        let result = Self {
            viewpoint,
            milestone,
            coordinate: {
                let text = field("coordinate")?;
                let value: BigUint = text.parse()?;
                ensure!(value.to_string() == text, "invalid backup coordinate");
                value
            },
            crc32c: crate::checksum::parse(&field("crc32c")?)?,
            digest: field("event-sha384")?,
            sha384: field("sha384")?,
            version: field("turso-version")?,
        };
        ensure!(
            result.version == turso::VERSION,
            "unsupported backup Turso version"
        );
        for digest in [&result.digest, &result.sha384] {
            ensure!(
                digest.len() == 96
                    && digest
                        .bytes()
                        .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b)),
                "invalid backup digest"
            );
        }
        Ok(result)
    }
    pub(crate) fn verify_headers(&self, headers: &HashMap<String, String>) -> Result<()> {
        ensure!(
            Self::from_headers(self.viewpoint.clone(), headers)? == *self,
            "backup metadata changed"
        );
        Ok(())
    }
    pub fn headers(&self) -> Result<HeaderMap> {
        let mut headers = conditional_headers();
        for (name, value) in [
            ("x-amz-meta-milestone", self.milestone.to_string()),
            ("x-amz-meta-coordinate", self.coordinate.to_string()),
            ("x-amz-meta-crc32c", crate::checksum::format(self.crc32c)),
            ("x-amz-meta-event-sha384", self.digest.clone()),
            ("x-amz-meta-sha384", self.sha384.clone()),
            ("x-amz-meta-turso-version", self.version.clone()),
        ] {
            headers.insert(axum::http::HeaderName::from_static(name), value.parse()?);
        }
        Ok(headers)
    }
    pub async fn load(&self, bucket: &Bucket) -> Result<crate::timeline::State> {
        let response = crate::object_read::if_present(bucket)?
            .get_retrying(self.viewpoint.key(BASIN_PREFIX)?)
            .await?;
        if matches!(response.status_code(), 404 | 412)
            || response.as_slice() == crate::sequence::TOMBSTONE
        {
            let root = format!("backup {}", self.viewpoint.decimal());
            return Err(crate::sequence::Evicted(root).into());
        }
        ensure!(
            response.status_code() == 200,
            "backup GET returned HTTP {}",
            response.status_code()
        );
        let actual = Self::from_headers(self.viewpoint.clone(), &response.headers())?;
        ensure!(
            actual.crc32c == self.crc32c
                && actual.coordinate == self.coordinate
                && actual.milestone == self.milestone
                && actual.digest == self.digest
                && actual.sha384 == self.sha384,
            "backup metadata changed"
        );
        let blob = crate::envbuf::message(response.as_slice())?;
        ensure!(
            event::digest(blob) == self.sha384,
            "backup checksum mismatch"
        );
        // Before there were nodes, the marker had the database itself.
        let (database, kernel_database, auth_database) = if blob.starts_with(b"SQLite format 3\0") {
            (turso::State::from_image(blob)?, None, None)
        } else {
            let graph = crate::kernel::Graph::decode(blob)?;
            ensure!(
                graph.milestone == self.milestone.to_string()
                    && graph.coordinate == self.coordinate.to_string()
                    && graph.crc32c == crate::checksum::format(self.crc32c)
                    && graph.parent == self.digest,
                "backup graph prefix mismatch"
            );
            let restore = |id| crate::kernel::restore(bucket, id, &graph.databases[id]);
            let auth = async {
                match graph.databases.get(crate::auth::ID) {
                    Some(_) => restore(crate::auth::ID).await.map(Some),
                    None => Ok(None),
                }
            };
            let (primary, kernel, auth) =
                tokio::try_join!(restore(turso::ID), restore(crate::kernel::ID), auth)?;
            ensure!(
                kernel.milestone()? == self.milestone.to_string(),
                "kernel backup Milestone mismatch"
            );
            (primary, Some(kernel), auth)
        };
        ensure!(
            database.milestone()? == self.milestone.to_string(),
            "backup database Milestone mismatch"
        );
        let auth = match &auth_database {
            Some(state) => crate::auth::Directory::open(state.connection().clone())?,
            None => Default::default(),
        };
        ensure!(
            auth.milestone <= self.milestone,
            "auth backup Milestone mismatch"
        );
        // Its rows aren't counted yet: the events after it may still be from before events had any.
        Ok(crate::timeline::State {
            auth: auth.into(),
            auth_database,
            milestone: self.milestone.clone(),
            coordinate: self.coordinate.clone(),
            crc32c: self.crc32c,
            head: Some(self.digest.clone()),
            database: Some(database),
            kernel_database,
            ..Default::default()
        })
    }
}

pub async fn latest_checkpoint(bucket: &Bucket) -> Result<Option<Checkpoint>> {
    checkpoint_before(bucket, None).await
}
/// The latest recovery anchor older than `newer`.
pub async fn checkpoint_before(
    bucket: &Bucket,
    newer: Option<&Checkpoint>,
) -> Result<Option<Checkpoint>> {
    let prefix = BASIN_PREFIX;
    let mut after = newer.map(|cp| cp.viewpoint.key(prefix)).transpose()?;
    loop {
        let Some((key, viewpoint)) = key_after(bucket, prefix, after.clone()).await? else {
            return Ok(None);
        };
        match checkpoint_at(bucket, &viewpoint).await? {
            Some(found) => return Ok(Some(found)),
            None => after = Some(key),
        }
    }
}
/// The backup at one Viewpoint, unless a tombstone or nothing is there.
pub async fn checkpoint_at(bucket: &Bucket, viewpoint: &Viewpoint) -> Result<Option<Checkpoint>> {
    let key = viewpoint.key(BASIN_PREFIX)?;
    let (head, status) = crate::object_read::if_present(bucket)?
        .head_retrying(&key)
        .await?;
    if matches!(status, 404 | 412) {
        return Ok(None);
    }
    ensure!(status == 200, "backup HEAD returned HTTP {status}");
    if head.content_length.is_some_and(|length| length < 16) {
        return Ok(None);
    }
    let headers = head
        .metadata
        .context("missing backup metadata")?
        .into_iter()
        .map(|(key, value)| (format!("x-amz-meta-{key}"), value))
        .collect();
    Ok(Some(Checkpoint::from_headers(viewpoint.clone(), &headers)?))
}

/// The last of its Flow's events that a marker's state includes.
const COVERS: &str = "x-amz-meta-covers";

pub async fn replicate(
    bucket: &Bucket,
    flow: &str,
    revision: &uuid::Uuid,
    marker: &event::Marker,
) -> Result<()> {
    let viewpoint = marker.validate()?;
    let key = flow_key(flow, revision, &viewpoint)?;
    let mut headers = conditional_headers();
    headers.insert("x-amz-meta-sha384", marker.sha384.parse()?);
    headers.insert(COVERS, marker.covers.parse()?);
    headers.extend(crate::details::context_headers(&marker.context)?);
    let bytes = crate::envbuf::wrap(&marker.blob)?;
    let result = crate::sequence::put_feed(bucket, &key, &bytes, headers).await;
    match result {
        Ok(response) if (200..300).contains(&response.status_code()) => return Ok(()),
        // Resolve conflicts and ambiguous replies by verifying the immutable object.
        result => {
            ensure!(
                crate::sequence::present(bucket, &key).await?,
                "Flow replication failed: {result:?}"
            );
            let existing = crate::object_read::if_present(bucket)?
                .get_retrying(&key)
                .await?;
            ensure!(
                existing.status_code() == 200,
                "Flow replication failed: {result:?}"
            );
            if existing.as_slice() == crate::sequence::TOMBSTONE {
                // The Flow was compacted first.
                return Ok(());
            }
            ensure!(
                crate::envbuf::message(existing.as_slice())? == marker.blob,
                "conflicting stored Flow CommitMarker"
            );
            let stored = existing.headers();
            let covers = (stored.iter()).find(|(key, _)| key.eq_ignore_ascii_case(COVERS));
            ensure!(
                covers.is_some_and(|(_, covers)| covers.trim() == marker.covers),
                "conflicting stored Flow coverage"
            );
            let actual: std::collections::BTreeMap<_, _> = stored
                .into_iter()
                .filter_map(|(key, value)| {
                    key.to_ascii_lowercase()
                        .strip_prefix("x-amz-meta-ctx-")
                        .map(|suffix| (suffix.to_owned(), value.trim().to_owned()))
                })
                .collect();
            let expected: std::collections::BTreeMap<_, _> =
                crate::details::context_headers(&marker.context)?
                    .iter()
                    .map(|(key, value)| {
                        (
                            key.as_str()
                                .strip_prefix("x-amz-meta-ctx-")
                                .unwrap()
                                .to_owned(),
                            value.to_str().unwrap().trim().to_owned(),
                        )
                    })
                    .collect();
            ensure!(actual == expected, "conflicting stored Flow context");
        }
    }
    Ok(())
}

pub async fn matches_marker(
    bucket: &Bucket,
    flow: &str,
    revision: &uuid::Uuid,
    viewpoint: &Viewpoint,
    location: &turso::Location,
) -> Result<bool> {
    let (head, status) = crate::object_read::if_present(bucket)?
        .head_retrying(flow_key(flow, revision, viewpoint)?)
        .await?;
    ensure!(
        matches!(status, 200 | 404 | 412),
        "Flow HEAD returned HTTP {status}"
    );
    Ok(status == 200
        && head
            .content_length
            .and_then(|n| u64::try_from(n).ok())
            .is_some_and(|length| {
                crate::envbuf::encoded_length(location.length)
                    .is_ok_and(|minimum| length >= minimum && length % 8 == 0)
            })
        && head
            .metadata
            .as_ref()
            .and_then(|m| m.get("sha384"))
            .map(String::as_str)
            == Some(location.sha384.as_str()))
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn reservoir_keys_are_disjoint_and_flow_ids_are_unambiguous() -> Result<()> {
        let revision = uuid::Uuid::new_v4();
        let vp = Viewpoint::first();
        let ids = ["a", "0", "0x1", "dot.id", "a-b", "a_b", "__proto__"];
        let mut keys = std::collections::BTreeSet::new();
        for flow in ids {
            let key = flow_key(flow, &revision, &vp)?;
            assert!(keys.insert(key));
        }
        assert!(flow_key(&"x".repeat(600), &revision, &vp).is_err());
        Ok(())
    }
    /// The TypeScript tests build keys from the same table.
    #[test]
    fn layouts_match_the_shared_object_key_table() -> Result<()> {
        let table: HashMap<String, String> =
            serde_json::from_str(include_str!("../tests/vectors/object-keys.json"))?;
        for (name, key) in [
            ("timeline", crate::timeline::PREFIX),
            ("basinEpilogue", BASIN_PREFIX),
            ("analogue", crate::analogue::PREFIX),
            ("kernelHeap", crate::kernel::HEAP),
        ] {
            assert_eq!(table[name], key);
        }
        assert_eq!(format!("{}young/", table["userHeap"]), crate::heap::YOUNG);
        assert_eq!(format!("{}old/", table["userHeap"]), crate::heap::OLD);
        let revision = uuid::Uuid::nil();
        assert_eq!(
            flow_prefix("f", &revision),
            format!("{}f/{revision}/epilogue/", table["userFlows"])
        );
        Ok(())
    }
    /// A retry finds its own marker, and never takes another for it.
    #[test]
    fn replication_verifies_what_is_there() -> Result<()> {
        let runtime = tokio::runtime::Builder::new_multi_thread()
            .enable_all()
            .build()?;
        let (fake, gates) = crate::fake_s3::Fake::start(&runtime, &[], &["s"]);
        let bucket = fake.bucket(&gates["s"].0);
        let revision = uuid::Uuid::nil();
        let marker = |covers: &str, blob: &[u8], owner: &str| event::Marker {
            leases: None,
            covers: covers.into(),
            context: [("owner".into(), owner.into())].into(),
            edges: Default::default(),
            verified: Default::default(),
            viewpoint: "1".into(),
            sha384: event::digest(blob),
            blob: blob.into(),
        };
        let replicate =
            |marker: event::Marker| runtime.block_on(replicate(&bucket, "f", &revision, &marker));
        replicate(marker("7", b"a", "x"))?;
        replicate(marker("7", b"a", "x"))?;
        for other in [
            marker("8", b"a", "x"),
            marker("0", b"a", "x"),
            marker("7", b"b", "x"),
            marker("7", b"a", "y"),
        ] {
            assert!(replicate(other.clone()).is_err(), "{other:?}");
        }
        Ok(())
    }
    /// A history from before events had rows can go on after its backup, first without them.
    #[test]
    fn backups_take_events_from_before_there_were_rows() -> Result<()> {
        let runtime = tokio::runtime::Builder::new_multi_thread()
            .enable_all()
            .build()?;
        let (fake, gates) = crate::fake_s3::Fake::start(&runtime, &[], &["s"]);
        let bucket = fake.bucket(&gates["s"].0);
        let command = |viewpoint: &str| event::FlowCommand {
            markers: [(
                "f".into(),
                event::Marker {
                    leases: None,
                    covers: "0".into(),
                    context: Default::default(),
                    edges: Default::default(),
                    verified: Default::default(),
                    viewpoint: viewpoint.into(),
                    sha384: event::digest(b"a"),
                    blob: b"a".into(),
                },
            )]
            .into(),
        };
        let mut writer = turso::wal::Writer::open(turso::State::genesis()?)?;
        let mut old = |base: u8, parent: Option<&str>| {
            let commands = vec![command(&(base + 1).to_string())];
            let edit = writer.prepare(&base.into(), parent, &commands)?;
            event::encode_wal(commands, edit)
        };
        let first = old(0, None)?;
        let digest = event::entry_digest(&first)?;
        let second = old(1, Some(&digest))?;

        let mut state = crate::timeline::State::default();
        state.apply_entry(1u8.into(), &first)?;
        let image = state.database.as_ref().unwrap().image()?;
        let cp = Checkpoint {
            crc32c: state.crc32c,
            coordinate: state.coordinate.clone(),
            viewpoint: Viewpoint::first(),
            milestone: 1u8.into(),
            digest,
            sha384: event::digest(&image),
            version: turso::VERSION.into(),
        };
        let (key, bytes) = (
            cp.viewpoint.key(BASIN_PREFIX)?,
            crate::envbuf::wrap(&image)?,
        );
        let put = crate::sequence::put_feed(&bucket, &key, &bytes, cp.headers()?);
        assert_eq!(runtime.block_on(put)?.status_code(), 200);

        let mut loaded = runtime.block_on(cp.load(&bucket))?;
        loaded.apply_entry(2u8.into(), &second)?;
        let mut leader = loaded.counted()?.into_stager();
        let third = leader.prepare(vec![command("3")])?;
        let mut loaded = runtime.block_on(cp.load(&bucket))?;
        loaded.apply_entry(2u8.into(), &second)?;
        loaded.apply_entry(3u8.into(), third.bytes())?;
        assert_eq!(loaded.prefix(), leader.prefix());
        Ok(())
    }
    #[test]
    fn promotion_signs_use_uncomplemented_keys_after_every_marker() -> Result<()> {
        let revision = uuid::Uuid::new_v4();
        let values = ["0", "1", "16", "340282366920938463463374607431768211456"];
        let mut markers = Vec::new();
        let mut signs = Vec::new();
        for value in values {
            let vp = Viewpoint::parse(value)?;
            let marker = flow_key("f-snow", &revision, &vp)?;
            let sign = flow_promotion_key("f-snow", &revision, &vp)?;
            assert!(sign.ends_with(&vp.lexidecimal()));
            assert!(marker < sign);
            assert!(Viewpoint::from_key("e/", &promotion_key("e/", &vp)?).is_err());
            markers.push(marker);
            signs.push(sign);
        }
        assert!(markers.iter().all(|m| signs.iter().all(|s| m < s)));
        assert!(flow_promotion_key(&"x".repeat(600), &revision, &Viewpoint::first()).is_err());
        Ok(())
    }
    #[test]
    fn backup_metadata_requires_a_complete_canonical_anchor() -> Result<()> {
        let cp = Checkpoint {
            crc32c: 0x12345678,
            coordinate: 4096u32.into(),
            viewpoint: Viewpoint::first(),
            milestone: 42u8.into(),
            digest: "a".repeat(96),
            sha384: "b".repeat(96),
            version: turso::VERSION.into(),
        };
        let headers: HashMap<_, _> = cp
            .headers()?
            .iter()
            .map(|(k, v)| (k.to_string(), v.to_str().unwrap().to_owned()))
            .collect();
        assert_eq!(
            Checkpoint::from_headers(cp.viewpoint.clone(), &headers)?.milestone,
            cp.milestone
        );
        for name in [
            "milestone",
            "coordinate",
            "crc32c",
            "event-sha384",
            "sha384",
            "turso-version",
        ] {
            let mut bad = headers.clone();
            bad.remove(&format!("x-amz-meta-{name}"));
            assert!(Checkpoint::from_headers(cp.viewpoint.clone(), &bad).is_err());
        }
        for (name, value) in [
            ("milestone", "01"),
            ("milestone", "0"),
            ("turso-version", "old"),
            ("sha384", "ff"),
        ] {
            let mut bad = headers.clone();
            bad.insert(format!("x-amz-meta-{name}"), value.into());
            assert!(Checkpoint::from_headers(cp.viewpoint.clone(), &bad).is_err());
        }
        Ok(())
    }
}
