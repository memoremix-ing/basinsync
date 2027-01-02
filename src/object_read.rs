//! Conditional object reads; only existence probes interpret absent objects.
use anyhow::{Result, bail, ensure};
use axum::http::{HeaderValue, header};
use s3::Bucket;
use sha2::{Digest, Sha384};

/// `BASINSYNC_READ_RETRY_LIMIT`: further attempts for a GET or HEAD that fails
/// by transport error or HTTP 408, 429, or 5xx. Answers such as 404 are final.
static READ_RETRY_LIMIT: std::sync::atomic::AtomicU32 = std::sync::atomic::AtomicU32::new(3);
pub fn set_read_retry_limit(limit: u32) {
    READ_RETRY_LIMIT.store(limit, std::sync::atomic::Ordering::Relaxed);
}

/// A read failed on its last attempt, though a later one may succeed.
#[derive(Debug)]
pub struct Unreachable(String);
impl std::fmt::Display for Unreachable {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "the bucket cannot be read: {}", self.0)
    }
}
impl std::error::Error for Unreachable {}

fn transient(status: u16) -> bool {
    matches!(status, 408 | 429 | 500..=599)
}

/// Run `read` until it answers, backing off from 100 ms and doubling.
async fn retrying<T, E, F, Fut>(mut read: F, status: impl Fn(&T) -> u16) -> Result<T>
where
    E: std::fmt::Display,
    F: FnMut() -> Fut,
    Fut: std::future::Future<Output = Result<T, E>>,
{
    let limit = READ_RETRY_LIMIT.load(std::sync::atomic::Ordering::Relaxed);
    let mut delay = std::time::Duration::from_millis(100);
    for attempt in 0.. {
        let result = read().await;
        let failure = match result {
            Ok(answer) if !transient(status(&answer)) => return Ok(answer),
            Ok(answer) => format!("HTTP {}", status(&answer)),
            Err(error) => error.to_string(),
        };
        if attempt >= limit {
            return Err(Unreachable(failure).into());
        }
        tokio::time::sleep(delay).await;
        delay = (delay * 2).min(std::time::Duration::from_secs(5));
    }
    unreachable!()
}

/// Reads that retry transient failures; see `BASINSYNC_READ_RETRY_LIMIT`.
pub trait Retrying {
    fn get_retrying<'a>(
        &'a self,
        key: impl AsRef<str> + Send + 'a,
    ) -> impl std::future::Future<Output = Result<s3::request::ResponseData>> + Send + 'a;
    fn head_retrying<'a>(
        &'a self,
        key: impl AsRef<str> + Send + 'a,
    ) -> impl std::future::Future<Output = Result<(s3::serde_types::HeadObjectResult, u16)>> + Send + 'a;
}
impl Retrying for Bucket {
    async fn get_retrying<'a>(
        &'a self,
        key: impl AsRef<str> + Send + 'a,
    ) -> Result<s3::request::ResponseData> {
        let key = key.as_ref();
        retrying(|| self.get_object(key), |response| response.status_code()).await
    }
    async fn head_retrying<'a>(
        &'a self,
        key: impl AsRef<str> + Send + 'a,
    ) -> Result<(s3::serde_types::HeadObjectResult, u16)> {
        let key = key.as_ref();
        retrying(|| self.head_object(key), |(_, status)| *status).await
    }
}

/// Stream an object that is present to the file at `path`, retried as reads are, and
/// return the status and what was written's SHA-384.
pub async fn download(bucket: &Bucket, key: &str, path: &std::path::Path) -> Result<(u16, String)> {
    use tokio::io::AsyncWriteExt;
    let attempt = || async {
        let access = crate::range_get::presign_whole(bucket, key).await?;
        let mut request = bucket.http_client().get(&access.url);
        for (name, value) in access.headers {
            request = request.header(name, value);
        }
        if let Some(timeout) = bucket.request_timeout {
            request = request.timeout(timeout);
        }
        let mut response = request.send().await.map_err(|error| error.without_url())?;
        let status = response.status().as_u16();
        let mut digest = Sha384::new();
        if status == 200 {
            let mut file = tokio::fs::File::create(path).await?;
            while let Some(bytes) = (response.chunk().await).map_err(|error| error.without_url())? {
                digest.update(&bytes);
                file.write_all(&bytes).await?;
            }
            file.flush().await?;
        }
        anyhow::Ok((status, format!("{:x}", digest.finalize())))
    };
    retrying(attempt, |(status, _)| *status).await
}

/// A file's length, its digest as `download` has it, and its MD5 as a header has it.
pub async fn digest(path: &std::path::Path) -> Result<(u64, String, String)> {
    use base64::Engine;
    use tokio::io::AsyncReadExt;
    let mut file = tokio::fs::File::open(path).await?;
    let (mut length, mut digest, mut md5) = (0, Sha384::new(), md5::Context::new());
    let mut bytes = vec![0; 1 << 16];
    loop {
        let read = file.read(&mut bytes).await?;
        if read == 0 {
            let md5 = base64::engine::general_purpose::STANDARD.encode(md5.finalize().0);
            return Ok((length, format!("{:x}", digest.finalize()), md5));
        }
        digest.update(&bytes[..read]);
        md5.consume(&bytes[..read]);
        length += read as u64;
    }
}

/// One page of a LIST, retried as reads are.
pub async fn list(
    bucket: &Bucket,
    prefix: &str,
    after: Option<String>,
    max: usize,
) -> Result<(s3::serde_types::ListBucketResult, u16)> {
    retrying(
        || bucket.list_page(prefix.to_owned(), None, None, after.clone(), Some(max)),
        |(_, status)| *status,
    )
    .await
}

pub fn if_present(bucket: &Bucket) -> Result<Bucket> {
    let mut headers = bucket.extra_headers().clone();
    headers.insert(header::IF_MATCH, HeaderValue::from_static("*"));
    Ok(bucket.with_extra_headers(headers)?)
}

/// Whether an object is there, asked again and again. `seen` is when it was last modified,
/// once known. If it hasn't been since, the answer is a 304, which some providers don't
/// charge for.
pub async fn remains(bucket: &Bucket, key: &str, seen: &mut Option<String>) -> Result<bool> {
    let mut bucket = if_present(bucket)?;
    if let Some(seen) = &seen {
        let mut headers = bucket.extra_headers().clone();
        headers.insert(header::IF_MODIFIED_SINCE, HeaderValue::from_str(seen)?);
        bucket = bucket.with_extra_headers(headers)?;
    }
    let (head, status) = bucket.head_retrying(key).await?;
    match status {
        200 => *seen = head.last_modified,
        304 => {}
        404 | 412 => *seen = None,
        _ => bail!("object existence HEAD returned HTTP {status}"),
    }
    Ok(matches!(status, 200 | 304))
}

/// Delete an object, if it is there.
pub async fn delete(bucket: &Bucket, key: &str) -> Result<()> {
    let status = bucket.delete_object(key).await?.status_code();
    ensure!(
        matches!(status, 200..=299 | 404),
        "DELETE returned HTTP {status}"
    );
    Ok(())
}

pub async fn exists(bucket: &Bucket, key: &str) -> Result<bool> {
    let (head, status) = if_present(bucket)?.head_retrying(key).await?;
    match status {
        200 => match head.content_length {
            Some(0) => Err(crate::sequence::invalid_entry(bucket, key)),
            Some(length) if (1..16).contains(&length) => {
                let object = if_present(bucket)?.get_retrying(key).await?;
                ensure!(object.status_code() == 200, "sequence GET failed");
                crate::sequence::check_short(bucket, key, object.as_slice())?;
                // An immutable tombstone occupies an older position: a lower bound.
                Ok(true)
            }
            Some(_) => Ok(true),
            None => bail!("sequence HEAD has no content length"),
        },
        // Some providers check If-Match before absence; others return 404 first.
        404 | 412 => Ok(false),
        _ => bail!("object existence HEAD returned HTTP {status}"),
    }
}
