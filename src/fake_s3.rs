#![allow(dead_code)] // each includer uses part of it
//! An in-process S3 for model-based tests. Several buckets, one per simulated
//! server, share one store, and a gate holds every object request on keys under
//! the given prefixes until the test releases it. A LIST counts as one on `?` and
//! its prefix. Writes and conditions follow
//! S3: a PUT honours `If-None-Match: *` and `If-Match`, reads honour `If-Match`
//! and `If-None-Match`, and zero bytes take the empty MD5 ETag.
//!
//! The library's sequence-writer driver and the server's pipeline driver both
//! include this file.
use axum::{
    Router,
    body::Bytes,
    extract::{DefaultBodyLimit, Path, Query, State},
    http::{HeaderMap, Method, StatusCode, header},
    response::{IntoResponse, Response},
    routing::any,
};
use base64::{Engine, engine::general_purpose::STANDARD};
use std::{
    collections::{BTreeMap, BTreeSet},
    sync::{Arc, Mutex, MutexGuard},
};
use tokio::sync::{mpsc, oneshot};

/// The MD5 ETag of zero bytes, as S3 gives it.
pub const EMPTY: &str = "\"d41d8cd98f00b204e9800998ecf8427e\"";

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Kind {
    /// `PUT` with `If-None-Match`.
    PutNew,
    /// `PUT` with `If-Match`.
    PutMatch,
    Head,
    Get,
    List,
    Other,
}

enum Verdict {
    Serve,
    /// Serve, but answer only once this ends.
    Land {
        stored: oneshot::Sender<()>,
        answer: oneshot::Receiver<()>,
    },
    /// Answer 500; a PUT first stores its bytes if `store` and its condition holds.
    Fail {
        store: bool,
    },
}

/// A request on a gated key, waiting for the test.
pub struct Held {
    pub kind: Kind,
    pub key: String,
    /// What a PUT would store.
    pub body: Bytes,
    release: oneshot::Sender<Verdict>,
}

impl Held {
    /// Serve the request.
    pub fn serve(self) -> bool {
        self.release.send(Verdict::Serve).is_ok()
    }
    /// Serve the request, but keep the answer until the returned sender is used
    /// or dropped.
    pub async fn land(self) -> oneshot::Sender<()> {
        let (stored, landed) = oneshot::channel();
        let (release, answer) = oneshot::channel();
        let _ = self.release.send(Verdict::Land { stored, answer });
        let _ = landed.await;
        release
    }
    /// Fail with 500, storing a PUT's bytes first if `store`.
    pub fn fail(self, store: bool) -> bool {
        self.release.send(Verdict::Fail { store }).is_ok()
    }
}

/// When every object was last modified.
const MODIFIED: &str = "Thu, 01 Jan 2026 00:00:00 GMT";

#[derive(Clone)]
pub struct Object {
    pub bytes: Vec<u8>,
    pub etag: String,
    pub meta: Vec<(String, String)>,
    /// The bucket that stored it, or empty for the test's own writes.
    pub writer: String,
    /// Whether it came with a `Content-MD5`, which was right.
    pub checked: bool,
}

#[derive(Default)]
pub struct Store {
    pub objects: BTreeMap<String, Object>,
    etags: u64,
    /// Those that a read found not modified since the time it gave.
    pub unmodified: BTreeSet<String>,
    /// The status of each bucket's last released gated request.
    pub last: BTreeMap<String, u16>,
    /// Keys that servers got, but not their clients, which say that they are.
    pub got: Vec<String>,
}
/// The header that a client says so with.
pub const CLIENT: &str = "x-client";

impl Store {
    pub fn fresh(&mut self) -> String {
        self.etags += 1;
        format!("\"e{}\"", self.etags)
    }

    /// Store an object as an operator would, with no conditions.
    pub fn place(&mut self, key: String, bytes: Vec<u8>) {
        let etag = if bytes.is_empty() {
            EMPTY.to_owned()
        } else {
            self.fresh()
        };
        let object = Object {
            bytes,
            etag,
            meta: vec![],
            writer: String::new(),
            checked: false,
        };
        self.objects.insert(key, object);
    }

    fn serve(
        &mut self,
        bucket: &str,
        method: &Method,
        key: &str,
        headers: &HeaderMap,
        body: Bytes,
        verdict: Verdict,
    ) -> Response {
        let header = |name: &str| headers.get(name).and_then(|value| value.to_str().ok());
        let fail = match verdict {
            Verdict::Serve | Verdict::Land { .. } => None,
            Verdict::Fail { store } => Some(store),
        };
        if method != Method::PUT && fail.is_some() {
            return StatusCode::INTERNAL_SERVER_ERROR.into_response();
        }
        // A failing request answers 500 whatever its conditions say.
        let refuse = |status: StatusCode| {
            if fail.is_some() {
                StatusCode::INTERNAL_SERVER_ERROR.into_response()
            } else {
                status.into_response()
            }
        };
        let current = self.objects.get(key);
        if let Some(condition) = header("if-match") {
            match current {
                None => return refuse(StatusCode::NOT_FOUND),
                Some(object) if condition != "*" && condition != object.etag => {
                    return refuse(StatusCode::PRECONDITION_FAILED);
                }
                _ => {}
            }
        }
        if let (Some(condition), Some(object)) = (header("if-none-match"), current)
            && (condition == "*" || condition == object.etag)
        {
            return if method == Method::PUT {
                refuse(StatusCode::PRECONDITION_FAILED)
            } else {
                (StatusCode::NOT_MODIFIED, [("etag", object.etag.clone())]).into_response()
            };
        }
        if header("if-modified-since") == Some(MODIFIED) && current.is_some() {
            self.unmodified.insert(key.to_owned());
            return StatusCode::NOT_MODIFIED.into_response();
        }
        if method == Method::PUT {
            if fail == Some(false) {
                return StatusCode::INTERNAL_SERVER_ERROR.into_response();
            }
            let meta = headers
                .iter()
                .filter(|(name, _)| name.as_str().starts_with("x-amz-meta-"))
                .filter_map(|(name, value)| {
                    Some((name.to_string(), value.to_str().ok()?.to_owned()))
                });
            let meta = meta.collect();
            let mut bytes = body.to_vec();
            let md5 = header("content-md5");
            if md5.is_some_and(|sent| sent != STANDARD.encode(md5::compute(&bytes).0)) {
                return StatusCode::BAD_REQUEST.into_response();
            }
            let copied = header("x-amz-copy-source");
            if let Some(source) = copied {
                let source = source.trim_start_matches('/');
                let source = source.split_once('/').map_or("", |(_, key)| key);
                let Some(source) = self.objects.get(source) else {
                    return StatusCode::NOT_FOUND.into_response();
                };
                if header("x-amz-copy-source-if-match").is_some_and(|etag| etag != source.etag) {
                    return StatusCode::PRECONDITION_FAILED.into_response();
                }
                // Its metadata is the request's own, as every COPY here asks.
                bytes = source.bytes.clone();
            }
            let etag = if bytes.is_empty() {
                EMPTY.to_owned()
            } else {
                self.fresh()
            };
            let object = Object {
                bytes,
                etag: etag.clone(),
                meta,
                writer: bucket.to_owned(),
                checked: md5.is_some(),
            };
            self.objects.insert(key.to_owned(), object);
            return if fail.is_some() {
                StatusCode::INTERNAL_SERVER_ERROR.into_response()
            } else if copied.is_some() {
                let xml = format!("<CopyObjectResult><ETag>{etag}</ETag></CopyObjectResult>");
                (StatusCode::OK, xml).into_response()
            } else {
                (StatusCode::OK, [("etag", etag)]).into_response()
            };
        }
        if method == Method::DELETE {
            self.objects.remove(key);
            return StatusCode::NO_CONTENT.into_response();
        }
        let Some(object) = current else {
            return StatusCode::NOT_FOUND.into_response();
        };
        let part = header("range").and_then(|range| {
            let (start, last) = range.strip_prefix("bytes=")?.split_once('-')?;
            let start: usize = start.parse().ok()?;
            match last {
                "" => object.bytes.get(start..),
                last => object.bytes.get(start..=last.parse().ok()?),
            }
        });
        let length = part.map_or(object.bytes.len(), <[u8]>::len);
        if method == Method::GET && header(CLIENT).is_none() {
            self.got.push(key.to_owned());
        }
        let mut response = match part {
            _ if method == Method::HEAD => StatusCode::OK.into_response(),
            Some(part) => (StatusCode::PARTIAL_CONTENT, part.to_vec()).into_response(),
            None => (StatusCode::OK, object.bytes.clone()).into_response(),
        };
        let headers = response.headers_mut();
        headers.insert("etag", object.etag.parse().unwrap());
        headers.insert(header::LAST_MODIFIED, MODIFIED.parse().unwrap());
        headers.insert(header::CONTENT_LENGTH, length.into());
        for (name, value) in &object.meta {
            headers.insert(
                header::HeaderName::from_bytes(name.as_bytes()).unwrap(),
                value.parse().unwrap(),
            );
        }
        response
    }

    /// `ListObjectsV2`, in key order.
    fn list(&self, bucket: &str, query: &BTreeMap<String, String>) -> Response {
        let prefix = query.get("prefix").map_or("", String::as_str);
        let after = query
            .get("continuation-token")
            .or(query.get("start-after"))
            .map_or("", String::as_str);
        let max: usize = query
            .get("max-keys")
            .and_then(|max| max.parse().ok())
            .unwrap_or(1000);
        let matching: Vec<_> = self
            .objects
            .iter()
            .filter(|(key, _)| key.starts_with(prefix) && key.as_str() > after)
            .collect();
        let page = &matching[..matching.len().min(max)];
        let escape = |text: &str| {
            text.replace('&', "&amp;")
                .replace('<', "&lt;")
                .replace('>', "&gt;")
                .replace('"', "&quot;")
        };
        let mut xml = format!(
            "<?xml version=\"1.0\" encoding=\"UTF-8\"?><ListBucketResult \
             xmlns=\"http://s3.amazonaws.com/doc/2006-03-01/\"><Name>{}</Name>\
             <Prefix>{}</Prefix><KeyCount>{}</KeyCount><MaxKeys>{max}</MaxKeys>\
             <IsTruncated>{}</IsTruncated>",
            escape(bucket),
            escape(prefix),
            page.len(),
            page.len() < matching.len(),
        );
        for (key, object) in page {
            xml += &format!(
                "<Contents><Key>{}</Key><LastModified>2026-01-01T00:00:00.000Z</LastModified>\
                 <ETag>{}</ETag><Size>{}</Size><StorageClass>STANDARD</StorageClass></Contents>",
                escape(key),
                escape(&object.etag),
                object.bytes.len(),
            );
        }
        if page.len() < matching.len()
            && let Some((key, _)) = page.last()
        {
            xml += &format!(
                "<NextContinuationToken>{}</NextContinuationToken>",
                escape(key)
            );
        }
        xml += "</ListBucketResult>";
        (
            StatusCode::OK,
            [(header::CONTENT_TYPE, "application/xml")],
            xml,
        )
            .into_response()
    }
}

struct Shared {
    store: Mutex<Store>,
    gates: BTreeMap<String, mpsc::UnboundedSender<Held>>,
    prefixes: Vec<String>,
}

impl Shared {
    fn gates(&self, key: &str) -> bool {
        self.prefixes.iter().any(|prefix| key.starts_with(prefix))
    }
}

/// What the test says to do with a request, unless it drops it, as a crashed server's.
async fn hold(
    gate: &mpsc::UnboundedSender<Held>,
    kind: Kind,
    key: String,
    body: Bytes,
) -> Option<Verdict> {
    let (release, released) = oneshot::channel();
    let held = Held {
        kind,
        key,
        body,
        release,
    };
    gate.send(held).ok()?;
    released.await.ok()
}

async fn object(
    State(shared): State<Arc<Shared>>,
    method: Method,
    Path((bucket, key)): Path<(String, String)>,
    headers: HeaderMap,
    body: Bytes,
) -> Response {
    let Some(gate) = shared.gates.get(&bucket) else {
        return StatusCode::NOT_FOUND.into_response();
    };
    let kind = match method {
        Method::PUT if headers.contains_key(header::IF_NONE_MATCH) => Kind::PutNew,
        Method::PUT if headers.contains_key(header::IF_MATCH) => Kind::PutMatch,
        Method::HEAD => Kind::Head,
        Method::GET => Kind::Get,
        _ => Kind::Other,
    };
    let gated = shared.gates(&key);
    let verdict = match gated {
        true => match hold(gate, kind, key.clone(), body.clone()).await {
            Some(verdict) => verdict,
            None => return StatusCode::SERVICE_UNAVAILABLE.into_response(),
        },
        false => Verdict::Serve,
    };
    let (verdict, landing) = match verdict {
        Verdict::Land { stored, answer } => (Verdict::Serve, Some((stored, answer))),
        verdict => (verdict, None),
    };
    let response = {
        let mut store = shared.store.lock().unwrap();
        let response = store.serve(&bucket, &method, &key, &headers, body, verdict);
        if gated {
            store.last.insert(bucket, response.status().as_u16());
        }
        response
    };
    if let Some((stored, answer)) = landing {
        let _ = stored.send(());
        let _ = answer.await;
    }
    response
}

async fn listing(
    State(shared): State<Arc<Shared>>,
    Path(bucket): Path<String>,
    Query(query): Query<BTreeMap<String, String>>,
) -> Response {
    let Some(gate) = shared.gates.get(&bucket) else {
        return StatusCode::NOT_FOUND.into_response();
    };
    let key = format!("?{}", query.get("prefix").map_or("", String::as_str));
    if shared.gates(&key) {
        match hold(gate, Kind::List, key, Bytes::new()).await {
            Some(Verdict::Fail { .. }) => {
                return StatusCode::INTERNAL_SERVER_ERROR.into_response();
            }
            Some(_) => {}
            None => return StatusCode::SERVICE_UNAVAILABLE.into_response(),
        }
    }
    shared.store.lock().unwrap().list(&bucket, &query)
}

pub struct Fake {
    shared: Arc<Shared>,
    endpoint: String,
}

/// A simulated server's bucket name and the requests its gate holds.
pub type Gate = (String, mpsc::UnboundedReceiver<Held>);

impl Fake {
    /// Serve on `runtime`, holding object requests on keys under `prefixes`. Each
    /// server gets a bucket named after it and the port, so that state keyed
    /// by bucket name stays apart between fakes.
    pub fn start(
        runtime: &tokio::runtime::Runtime,
        prefixes: &[&str],
        servers: &[&str],
    ) -> (Self, BTreeMap<String, Gate>) {
        let listener = runtime
            .block_on(tokio::net::TcpListener::bind("127.0.0.1:0"))
            .unwrap();
        let address = listener.local_addr().unwrap();
        let mut gates = BTreeMap::new();
        let mut receivers = BTreeMap::new();
        for s in servers {
            let name = format!("{s}-{}", address.port());
            let (send, receive) = mpsc::unbounded_channel();
            gates.insert(name.clone(), send);
            receivers.insert(s.to_string(), (name, receive));
        }
        let shared = Arc::new(Shared {
            store: Mutex::default(),
            gates,
            prefixes: prefixes.iter().map(|prefix| prefix.to_string()).collect(),
        });
        let app = Router::new()
            .route("/{bucket}", any(listing))
            .route("/{bucket}/", any(listing))
            .route("/{bucket}/{*key}", any(object))
            .layer(DefaultBodyLimit::disable())
            .with_state(shared.clone());
        runtime.spawn(async move { axum::serve(listener, app).await });
        let fake = Self {
            shared,
            endpoint: format!("http://{address}"),
        };
        (fake, receivers)
    }

    pub fn bucket(&self, name: &str) -> s3::Bucket {
        let region = s3::Region::Custom {
            region: "us-east-1".into(),
            endpoint: self.endpoint.clone(),
        };
        let credentials =
            s3::creds::Credentials::new(Some("mbt"), Some("mbt"), None, None, None).unwrap();
        *s3::Bucket::new(name, region, credentials)
            .unwrap()
            .with_path_style()
    }

    pub fn endpoint(&self) -> &str {
        &self.endpoint
    }

    pub fn store(&self) -> MutexGuard<'_, Store> {
        self.shared.store.lock().unwrap()
    }
}
