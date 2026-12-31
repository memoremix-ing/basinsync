//! What leaders and followers share: each server's identity, the endpoint objects
//! where they find each other, and the messages they exchange.
use crate::{
    auth::Presented,
    envbuf, event,
    flexbuffer::{self, Extension},
    object_read::{self, Retrying, Unreachable},
    scratch,
};
use anyhow::{Context, Result, bail, ensure};
use flexbuffers::{FlexBufferType, MapReader, Reader};
use num_bigint::BigUint;
use s3::Bucket;
use serde::{Deserialize, Serialize};
use std::{
    path::Path,
    sync::{Arc, Mutex},
    time::{Duration, Instant},
};
use tokio::io::{AsyncRead, AsyncReadExt};

/// The metadata of an event that names its server's endpoint.
pub const METADATA: &str = "iroh-endpoint";
/// The most bytes one message may take: a request's body, or an event, with room
/// for what surrounds it.
pub const MAX_MESSAGE: usize = 64 << 20;
const BACKOFF: Duration = Duration::from_millis(100);
const MAX_BACKOFF: Duration = Duration::from_secs(5);

/// Another server holds the Milestone this one expected.
#[derive(Clone, Debug)]
pub struct Lost {
    /// The endpoint that its event names.
    pub leader: Option<String>,
    /// Whether the event there may have been this server's own, which nobody can tell once
    /// it has been evicted.
    pub unknown: bool,
}
impl std::fmt::Display for Lost {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("another server published the next Milestone")
    }
}
impl std::error::Error for Lost {}

/// How many operations are failing, and since when any has been.
#[derive(Debug, Default)]
pub struct Health(Mutex<(usize, Option<Instant>)>);
impl Health {
    /// Count as unhealthy until the guard drops.
    pub fn trouble(self: &Arc<Self>) -> Trouble {
        let mut state = self.0.lock().unwrap();
        state.0 += 1;
        state.1.get_or_insert_with(Instant::now);
        Trouble(self.clone())
    }
    /// How long something has been failing.
    pub fn troubled(&self) -> Option<Duration> {
        self.0.lock().unwrap().1.map(|since| since.elapsed())
    }
}
pub struct Trouble(Arc<Health>);
impl Drop for Trouble {
    fn drop(&mut self) {
        let mut state = self.0.0.lock().unwrap();
        state.0 -= 1;
        if state.0 == 0 {
            state.1 = None;
        }
    }
}

/// A server that can follow, and be followed. Its endpoint is new at each start, so
/// an event that names it is its own.
#[derive(Clone, Debug)]
pub struct Identity {
    pub endpoint: String,
    pub health: Arc<Health>,
}

/// Paces the attempts of something that must succeed before its server goes on.
#[derive(Default)]
pub struct Persistence {
    trouble: Option<Trouble>,
    delay: Duration,
}
impl Persistence {
    pub async fn wait(&mut self, health: &Arc<Health>, error: &anyhow::Error) {
        if self.trouble.is_none() {
            tracing::warn!(error = format!("{error:#}"), "retrying until it succeeds");
            self.trouble = Some(health.trouble());
        }
        self.delay = (self.delay * 2).clamp(BACKOFF, MAX_BACKOFF);
        tokio::time::sleep(self.delay).await;
    }
}

/// A bucket as one server sees it.
#[derive(Clone)]
pub struct Site {
    bucket: Box<Bucket>,
    /// Without one, a server that loses a race stops.
    pub identity: Option<Identity>,
}
impl std::ops::Deref for Site {
    type Target = Bucket;
    fn deref(&self) -> &Bucket {
        &self.bucket
    }
}
impl Site {
    pub fn new(bucket: &Bucket) -> Self {
        Self {
            bucket: Box::new(bucket.clone()),
            identity: None,
        }
    }
    /// Repeat reads that cannot reach the bucket. A server without an identity
    /// gives up instead.
    pub async fn persist<T, F>(&self, mut read: impl FnMut() -> F) -> Result<T>
    where
        F: Future<Output = Result<T>>,
    {
        let mut persistence = Persistence::default();
        loop {
            match (read().await, &self.identity) {
                (Err(error), Some(identity)) if error.is::<Unreachable>() => {
                    persistence.wait(&identity.health, &error).await;
                }
                (result, _) => return result,
            }
        }
    }
}

/// Who published an event.
pub struct Author {
    /// The endpoint that it names, if it does.
    pub endpoint: Option<String>,
    /// Whether a tombstone has taken its place, which names none.
    pub evicted: bool,
}
pub async fn author(bucket: &Bucket, key: &str) -> Result<Author> {
    let (head, status) = object_read::if_present(bucket)?.head_retrying(key).await?;
    ensure!(status == 200, "event HEAD returned HTTP {status}");
    if head.content_length == Some(0) {
        return Err(crate::sequence::invalid_entry(bucket, key));
    }
    let evicted = head.content_length == Some(crate::sequence::TOMBSTONE.len() as i64);
    let endpoint = (head.metadata).and_then(|mut entries| entries.remove(METADATA));
    Ok(Author { endpoint, evicted })
}

/// Where a server's endpoint can be reached.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct EndpointRecord {
    pub addresses: Vec<String>,
}
impl EndpointRecord {
    pub fn key(endpoint: &str) -> String {
        format!("kernelspace/endpoints/{endpoint}")
    }
    pub async fn write(&self, bucket: &Bucket, endpoint: &str) -> Result<()> {
        let bytes = flexbuffers::to_vec(self)?;
        let response = bucket.put_object(Self::key(endpoint), &bytes).await?;
        let status = response.status_code();
        ensure!(status == 200, "endpoint PUT returned HTTP {status}");
        Ok(())
    }
    /// `None` once its server has stopped, or is known to have died.
    pub async fn read(bucket: &Bucket, endpoint: &str) -> Result<Option<Self>> {
        let object = object_read::if_present(bucket)?
            .get_retrying(Self::key(endpoint))
            .await?;
        match object.status_code() {
            200 => {
                let record = Self::deserialize(flexbuffer::root(object.as_slice())?)?;
                ensure!(!record.addresses.is_empty(), "endpoint without an address");
                Ok(Some(record))
            }
            404 | 412 => Ok(None),
            status => bail!("endpoint GET returned HTTP {status}"),
        }
    }
    pub async fn exists(bucket: &Bucket, endpoint: &str) -> Result<bool> {
        let (_, status) = object_read::if_present(bucket)?
            .head_retrying(Self::key(endpoint))
            .await?;
        match status {
            200 => Ok(true),
            404 | 412 => Ok(false),
            status => bail!("endpoint HEAD returned HTTP {status}"),
        }
    }
    pub async fn delete(bucket: &Bucket, endpoint: &str) -> Result<()> {
        let response = bucket.delete_object(Self::key(endpoint)).await?;
        let status = response.status_code();
        ensure!(
            matches!(status, 200 | 204 | 404),
            "endpoint DELETE returned HTTP {status}"
        );
        Ok(())
    }
}

/// The file in a claim's directory.
const NOTE: &str = "endpoint.json";
#[derive(Serialize, Deserialize)]
struct Note {
    bucket: String,
    endpoint: String,
}
/// A note in the scratch folder that this server has an endpoint object. If the server
/// is killed, the next to start beside it finds the note, and deletes the object.
pub struct Claim {
    endpoint: String,
    directory: scratch::Directory,
}
impl Claim {
    /// Make one before writing the object.
    pub fn new(bucket: &Bucket, endpoint: &str) -> Result<Self> {
        let mut directory = scratch::Directory::new(scratch::ENDPOINT)?;
        let note = Note {
            bucket: bucket.url(),
            endpoint: endpoint.into(),
        };
        std::fs::write(directory.path().join(NOTE), serde_json::to_vec(&note)?)?;
        directory.outlive(true);
        Ok(Self {
            endpoint: endpoint.into(),
            directory,
        })
    }
    /// Delete the object, then the note.
    pub async fn settle(mut self, bucket: &Bucket) -> Result<()> {
        EndpointRecord::delete(bucket, &self.endpoint).await?;
        self.directory.outlive(false);
        Ok(())
    }
}
/// Delete the endpoint objects of servers that died, by the notes that they left.
pub async fn sweep(bucket: &Bucket) {
    let settled = async {
        for path in scratch::abandoned(scratch::ENDPOINT)? {
            settle(bucket, &path).await?;
        }
        anyhow::Ok(())
    };
    if let Err(error) = settled.await {
        tracing::warn!(?error, "endpoint objects of dead servers remain");
    }
}
async fn settle(bucket: &Bucket, path: &Path) -> Result<()> {
    // Without a whole note, it died before it wrote an object.
    let note = std::fs::read(path.join(NOTE)).ok();
    let note = note.and_then(|note| serde_json::from_slice::<Note>(&note).ok());
    if let Some(Note {
        bucket: noted,
        endpoint,
    }) = note
    {
        if noted != bucket.url() {
            // Leave it to a server of that bucket, or to an operator.
            tracing::info!(path = %path.display(), bucket = %noted, %endpoint, "kept a dead server's note about another bucket");
            return Ok(());
        }
        EndpointRecord::delete(bucket, &endpoint).await?;
        tracing::info!(%endpoint, "deleted a dead server's endpoint object");
    }
    scratch::delete(path)
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Request {
    pub method: String,
    pub target: String,
    pub content_type: Option<String>,
    pub body: Vec<u8>,
    /// The credential it came with.
    pub key: Option<Presented>,
}
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Response {
    pub status: u16,
    pub content_type: Option<String>,
    pub body: Vec<u8>,
}

/// One tuple of a stream between a follower and its leader.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Message {
    Subscribe,
    /// The leader's published prefix.
    Subscribed(BigUint),
    Update {
        milestone: BigUint,
        event: Arc<[u8]>,
    },
    /// Whom to follow instead of the sender, which does not lead, if it knows.
    Redirect(Option<String>),
    Forward(Request),
    /// `None` if the server does not lead: the request was not applied.
    Forwarded(Option<Response>),
    Channel {
        key: Option<Presented>,
    },
    Deltaflow(crate::deltaflow::Request),
    /// A `DeltaflowReply`, or `None` as for `Forwarded`.
    Replied(Option<Vec<u8>>),
}

const SUBSCRIBE: &str = "sts/0/databasin/subscribe";
const SUBSCRIBED: &str = "sts/0/databasin/subscribed";
const UPDATE: &str = "sts/0/databasin/update";
const REDIRECT: &str = "sts/0/databasin/redirect";
const FORWARD: &str = "sts/0/databasin/forward";
const FORWARDED: &str = "sts/0/databasin/forwarded";
const CHANNEL: &str = "sts/0/databasin/channel";
const REPLIED: &str = "sts/0/databasin/replied";

#[derive(Serialize)]
struct Empty {}
#[derive(Serialize)]
struct Channel<'a> {
    key: Option<&'a str>,
}
#[derive(Serialize)]
struct Milestone {
    milestone: String,
}
#[derive(Serialize)]
struct Update<'a> {
    #[serde(with = "serde_bytes")]
    event: &'a [u8],
    milestone: String,
}
#[derive(Serialize)]
struct Redirect<'a> {
    endpoint: Option<&'a str>,
}
#[derive(Serialize)]
struct Forward<'a> {
    #[serde(with = "serde_bytes")]
    body: &'a [u8],
    key: Option<&'a str>,
    method: &'a str,
    target: &'a str,
    r#type: Option<&'a str>,
}
#[derive(Serialize)]
struct Answer<'a> {
    #[serde(with = "serde_bytes")]
    body: &'a [u8],
    status: u16,
    r#type: Option<&'a str>,
}
#[derive(Serialize)]
struct Forwarded<'a> {
    response: Option<Answer<'a>>,
}
#[derive(Serialize)]
struct Replied<'a> {
    reply: Option<&'a serde_bytes::Bytes>,
}

fn exactly(map: &MapReader<&[u8]>, fields: &[&str]) -> Result<()> {
    ensure!(
        map.iter_keys().eq(fields.iter().copied()),
        "expected only the fields {fields:?}"
    );
    Ok(())
}
fn is_null(reader: &Reader<&[u8]>) -> bool {
    reader.flexbuffer_type() == FlexBufferType::Null
}
fn blob(reader: Reader<&[u8]>) -> Result<Vec<u8>> {
    ensure!(
        reader.flexbuffer_type() == FlexBufferType::Blob,
        "expected a blob"
    );
    Ok(reader.get_blob()?.0.to_vec())
}
fn text(reader: Reader<&[u8]>) -> Result<Option<String>> {
    if is_null(&reader) {
        return Ok(None);
    }
    Ok(Some(reader.get_str()?.to_owned()))
}
fn digest(reader: Reader<&[u8]>) -> Result<Option<Presented>> {
    text(reader)?
        .map(|digest| Presented::from_digest(&digest))
        .transpose()
}
fn decimal(reader: Reader<&[u8]>) -> Result<BigUint> {
    let text = reader.get_str()?;
    let value: BigUint = text.parse()?;
    ensure!(value.to_string() == text, "noncanonical decimal");
    Ok(value)
}

impl Message {
    /// The tuple in its own envelope.
    pub fn encode(&self) -> Result<Vec<u8>> {
        fn tuple(path: &str, query: impl Serialize) -> Result<Vec<u8>> {
            flexbuffer::command(path, &query, &[])
        }
        let tuple = match self {
            Self::Subscribe => tuple(SUBSCRIBE, Empty {})?,
            Self::Subscribed(milestone) => tuple(
                SUBSCRIBED,
                Milestone {
                    milestone: milestone.to_string(),
                },
            )?,
            Self::Update { milestone, event } => tuple(
                UPDATE,
                Update {
                    event,
                    milestone: milestone.to_string(),
                },
            )?,
            Self::Redirect(endpoint) => tuple(
                REDIRECT,
                Redirect {
                    endpoint: endpoint.as_deref(),
                },
            )?,
            Self::Forward(request) => tuple(
                FORWARD,
                Forward {
                    body: &request.body,
                    key: request.key.as_ref().map(Presented::digest),
                    method: &request.method,
                    target: &request.target,
                    r#type: request.content_type.as_deref(),
                },
            )?,
            Self::Forwarded(response) => tuple(
                FORWARDED,
                Forwarded {
                    response: response.as_ref().map(|response| Answer {
                        body: &response.body,
                        status: response.status,
                        r#type: response.content_type.as_deref(),
                    }),
                },
            )?,
            Self::Channel { key } => tuple(
                CHANNEL,
                Channel {
                    key: key.as_ref().map(Presented::digest),
                },
            )?,
            Self::Deltaflow(request) => request.bytes().to_vec(),
            Self::Replied(reply) => tuple(
                REPLIED,
                Replied {
                    reply: reply.as_deref().map(serde_bytes::Bytes::new),
                },
            )?,
        };
        let mut bytes = Vec::with_capacity(tuple.len() + 24);
        envbuf::append(&mut bytes, &tuple, envbuf::FLEXBUFFERS)?;
        Ok(bytes)
    }

    fn decode(tuple: &[u8]) -> Result<Self> {
        let root = flexbuffer::root(tuple)?.get_vector()?;
        ensure!(
            root.len() == 4
                && flexbuffer::read(root.index(0)?)?
                    == Extension::WellKnownSymbol("species".into())
                && root.index(1)?.get_str()? == event::NAMESPACE,
            "expected a command tuple"
        );
        let path = root.index(2)?.get_str()?;
        if path == crate::deltaflow::COMMAND {
            return Ok(Self::Deltaflow(crate::deltaflow::Request::decode(
                tuple.to_vec(),
            )?));
        }
        let query = root.index(3)?.get_map()?;
        Ok(match path {
            SUBSCRIBE => {
                exactly(&query, &[])?;
                Self::Subscribe
            }
            CHANNEL => {
                exactly(&query, &["key"])?;
                Self::Channel {
                    key: digest(query.index("key")?)?,
                }
            }
            SUBSCRIBED => {
                exactly(&query, &["milestone"])?;
                Self::Subscribed(decimal(query.index("milestone")?)?)
            }
            UPDATE => {
                exactly(&query, &["event", "milestone"])?;
                Self::Update {
                    milestone: decimal(query.index("milestone")?)?,
                    event: blob(query.index("event")?)?.into(),
                }
            }
            REDIRECT => {
                exactly(&query, &["endpoint"])?;
                Self::Redirect(text(query.index("endpoint")?)?)
            }
            FORWARD => {
                exactly(&query, &["body", "key", "method", "target", "type"])?;
                Self::Forward(Request {
                    method: query.index("method")?.get_str()?.into(),
                    target: query.index("target")?.get_str()?.into(),
                    content_type: text(query.index("type")?)?,
                    body: blob(query.index("body")?)?,
                    key: digest(query.index("key")?)?,
                })
            }
            FORWARDED => {
                exactly(&query, &["response"])?;
                let response = query.index("response")?;
                if is_null(&response) {
                    return Ok(Self::Forwarded(None));
                }
                let response = response.get_map()?;
                exactly(&response, &["body", "status", "type"])?;
                Self::Forwarded(Some(Response {
                    status: response.index("status")?.get_u64()?.try_into()?,
                    content_type: text(response.index("type")?)?,
                    body: blob(response.index("body")?)?,
                }))
            }
            REPLIED => {
                exactly(&query, &["reply"])?;
                let reply = query.index("reply")?;
                Self::Replied(if is_null(&reply) {
                    None
                } else {
                    Some(blob(reply)?)
                })
            }
            _ => bail!("unknown command {path:?}"),
        })
    }

    /// Read the next message of a stream, or `None` where it ends between two.
    pub async fn read(stream: &mut (impl AsyncRead + Unpin)) -> Result<Option<Self>> {
        let read = Self::read_admitted(stream, async |_| Ok(())).await?;
        Ok(read.map(|(message, ())| message))
    }
    /// Read one only once `admit` has room for its length, and give what that returned.
    pub async fn read_admitted<T>(
        stream: &mut (impl AsyncRead + Unpin),
        admit: impl AsyncFnOnce(usize) -> Result<T>,
    ) -> Result<Option<(Self, T)>> {
        let mut header = [0; 8];
        let mut filled = 0;
        while filled < header.len() {
            match stream.read(&mut header[filled..]).await? {
                0 if filled == 0 => return Ok(None),
                0 => bail!("stream ends inside a message"),
                count => filled += count,
            }
        }
        let length = u32::from_le_bytes(header[4..].try_into()?);
        let whole = usize::try_from(envbuf::encoded_length(length.into())?)?;
        ensure!(whole <= MAX_MESSAGE, "message of {whole} bytes");
        ensure!(
            header[3] == envbuf::FLEXBUFFERS << 5 | 3,
            "expected a FlexBuffers envelope with eight-byte alignment"
        );
        let admitted = admit(whole).await?;
        // Grow with what arrives rather than with what the header claims.
        let mut bytes = header.to_vec();
        let rest = (whole - header.len()) as u64;
        let count = stream.take(rest).read_to_end(&mut bytes).await?;
        ensure!(count as u64 == rest, "stream ends inside a message");
        Self::decode(envbuf::at(&bytes, 0)?.content)
            .context("invalid follower message")
            .map(|message| Some((message, admitted)))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use proptest::prelude::*;

    #[test]
    fn a_dead_servers_endpoint_is_deleted_by_the_next_of_its_bucket() -> Result<()> {
        let runtime = tokio::runtime::Runtime::new()?;
        let (fake, gates) = crate::fake_s3::Fake::start(&runtime, &[], &["one", "two"]);
        let bucket = |server: &str| fake.bucket(&gates[server].0);
        let (one, two) = (bucket("one"), bucket("two"));
        let left = |endpoint: &str| {
            let key = EndpointRecord::key(endpoint);
            fake.store().objects.contains_key(&key)
        };
        runtime.block_on(async {
            let record = EndpointRecord {
                addresses: vec!["127.0.0.1:1".into()],
            };
            let (live, dead) = ("a".repeat(64), "b".repeat(64));
            let claim = Claim::new(&one, &live)?;
            record.write(&one, &live).await?;
            drop(Claim::new(&one, &dead)?);
            record.write(&one, &dead).await?;

            sweep(&two).await;
            assert!(left(&live) && left(&dead), "not its bucket");
            sweep(&one).await;
            assert!(left(&live) && !left(&dead));
            claim.settle(&one).await?;
            assert!(!left(&live));
            Ok(())
        })
    }

    fn message() -> impl Strategy<Value = Message> {
        let bytes = || prop::collection::vec(any::<u8>(), 0..300);
        let kind = || prop::option::of("[a-z/; =]{0,20}");
        let key = || prop::option::of(".*".prop_map(|key| Presented::new(&key)));
        let milestone = || prop::collection::vec(any::<u32>(), 0..4).prop_map(BigUint::new);
        prop_oneof![
            Just(Message::Subscribe),
            key().prop_map(|key| Message::Channel { key }),
            milestone().prop_map(Message::Subscribed),
            kind().prop_map(Message::Redirect),
            (milestone(), bytes()).prop_map(|(milestone, event)| Message::Update {
                milestone,
                event: event.into(),
            }),
            ("[A-Z]{1,8}", "/[a-z?=/]{0,40}", kind(), bytes(), key()).prop_map(
                |(method, target, content_type, body, key)| Message::Forward(Request {
                    method,
                    target,
                    content_type,
                    body,
                    key,
                })
            ),
            prop::option::of((any::<u16>(), kind(), bytes())).prop_map(|response| {
                Message::Forwarded(response.map(|(status, content_type, body)| Response {
                    status,
                    content_type,
                    body,
                }))
            }),
            prop::option::of(bytes()).prop_map(Message::Replied),
        ]
    }

    async fn read_all(mut bytes: &[u8]) -> Result<Vec<Message>> {
        let mut messages = vec![];
        while let Some(message) = Message::read(&mut bytes).await? {
            messages.push(message);
        }
        Ok(messages)
    }

    proptest! {
        /// A feed gives back its messages, and a cut one never passes for a whole.
        #[test]
        fn feeds_round_trip_and_reject_cuts(
            messages in prop::collection::vec(message(), 1..5),
            cut in any::<prop::sample::Index>(),
        ) {
            let runtime = tokio::runtime::Builder::new_current_thread().build().unwrap();
            let mut bytes = vec![];
            let mut ends = vec![0];
            for message in &messages {
                bytes.extend(message.encode().unwrap());
                ends.push(bytes.len());
            }
            prop_assert_eq!(&runtime.block_on(read_all(&bytes)).unwrap(), &messages);
            let cut = cut.index(bytes.len());
            let read = runtime.block_on(read_all(&bytes[..cut]));
            match ends.iter().position(|end| *end == cut) {
                Some(whole) => prop_assert_eq!(&read.unwrap(), &messages[..whole]),
                None => prop_assert!(read.is_err()),
            }
        }
    }

    #[test]
    fn health_returns_only_when_nothing_is_failing() {
        let health = Arc::<Health>::default();
        assert!(health.troubled().is_none());
        let first = health.trouble();
        let second = health.trouble();
        drop(first);
        assert!(health.troubled().is_some());
        drop(second);
        assert!(health.troubled().is_none());
    }
}
