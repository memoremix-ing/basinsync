//! Conditional object reads; only existence probes interpret absent objects.
use anyhow::{Result, bail, ensure};
use axum::http::{HeaderValue, header};
use s3::Bucket;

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
async fn retrying<T, F, Fut>(mut read: F, status: impl Fn(&T) -> u16) -> Result<T>
where
    F: FnMut() -> Fut,
    Fut: std::future::Future<Output = Result<T, s3::error::S3Error>>,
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
