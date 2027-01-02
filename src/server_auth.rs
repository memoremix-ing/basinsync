//! Who may ask what of a server, and the APIs that change it.
use super::{server_role::Route, *};
use axum::{
    extract::{Path, rejection::BytesRejection},
    http::{Method, Uri, header},
};
use base64::{Engine, prelude::BASE64_URL_SAFE_NO_PAD};
use basinsync::{
    auth::{self, AuthKey, Change, DATASHED, Directory, FIXED, Filter, Gate, Grant, Presented},
    json0,
};
use num_bigint::BigUint;
use serde_json::{Value, json};
use std::collections::{BTreeMap, BTreeSet};
use tokio::time::{Instant, timeout};

#[cfg(test)]
pub(crate) mod tests;

/// How long a key that is not known may take to look up, and how much of that to
/// leave to events that are on their way before asking the pipeline.
const LOOKUP: Duration = Duration::from_secs(10);
const ARRIVING: Duration = Duration::from_secs(1);

/// The credential that an HTTP request came with.
#[derive(Clone)]
pub struct Caller(pub Option<Presented>);
impl Caller {
    pub fn of(headers: &header::HeaderMap) -> Self {
        let mut credentials = headers.get_all(header::AUTHORIZATION).iter();
        let (credential, other) = (credentials.next(), credentials.next());
        let token = credential.filter(|_| other.is_none()).and_then(|value| {
            let (scheme, token) = value.to_str().ok()?.split_once(' ')?;
            scheme.eq_ignore_ascii_case("bearer").then(|| token.trim())
        });
        Self(token.map(Presented::new))
    }
}

impl From<auth::Refusal> for Failure {
    fn from(refusal: auth::Refusal) -> Self {
        let status = match refusal {
            auth::Refusal::Unauthenticated => StatusCode::UNAUTHORIZED,
            auth::Refusal::Forbidden => StatusCode::FORBIDDEN,
        };
        Self::new(status, refusal.code(), refusal.message())
    }
}

/// Looks up a request's key before the rest of it is read.
pub struct Door {
    pub gate: Gate,
    pub bucket: Site,
    route: Route,
    pub published: watch::Receiver<timeline::Prefix>,
    /// When the last look at the bucket began.
    looked: tokio::sync::Mutex<Option<Instant>>,
}
impl Door {
    pub fn new(
        gate: Gate,
        bucket: Site,
        route: Route,
        published: watch::Receiver<timeline::Prefix>,
    ) -> Self {
        Self {
            gate,
            bucket,
            route,
            published,
            looked: Default::default(),
        }
    }
    fn knows(&self, key: Option<&Presented>) -> bool {
        // Not while borrowing, which would hold publication up.
        let auth = self.published.borrow().auth().clone();
        self.gate.admits(&auth, key)
    }
    /// Whether `key` works, by a state at least as new as this call if it does not.
    pub async fn admits(&self, key: Option<&Presented>) -> Result<bool> {
        if self.knows(key) {
            return Ok(true);
        }
        if key.is_none() {
            return Ok(false);
        }
        self.caught_up().await?;
        Ok(self.knows(key))
    }
    /// Wait until what is published here includes all that any server had published by
    /// this call, and return its Milestone.
    pub async fn caught_up(&self) -> Result<BigUint> {
        let arrived = Instant::now();
        timeout(LOOKUP, async {
            let mut looked = self.looked.lock().await;
            // Whoever waits meanwhile shares the next look.
            if looked.is_none_or(|looked| looked < arrived) {
                let began = Instant::now();
                self.catch_up().await?;
                *looked = Some(began);
            }
            Ok(self.published.borrow().milestone().clone())
        })
        .await
        .context("no answer in time")?
    }
    async fn catch_up(&self) -> Result<()> {
        let published = self.published.borrow().milestone().clone();
        let bucket = &self.bucket;
        let latest = timeline::last_existing(published, |milestone| async move {
            timeline::exists(bucket, &milestone).await
        })
        .await?;
        let mut published = self.published.clone();
        let arrived = published.wait_for(|prefix| *prefix.milestone() >= latest);
        if !matches!(timeout(ARRIVING, arrived).await, Ok(Ok(_))) {
            self.route.caught_up().await?;
        }
        Ok(())
    }
}

/// What a request to these APIs comes to.
pub struct Acted {
    pub body: Value,
    pub change: Change,
}
impl Acted {
    fn read(body: Value) -> Self {
        let change = Change::default();
        Self { body, change }
    }
}
type Act = Box<dyn FnOnce(&Directory) -> Result<Acted, Failure> + Send>;
/// A request that is decided in its turn among all others.
pub struct Queued {
    pub key: Option<Presented>,
    pub act: Act,
    pub reply: oneshot::Sender<ApiReply<Acted>>,
    pub trace: obs::Submission,
}

/// Decide a request, and journal what it changes.
pub fn prepare(
    stager: &mut timeline::Stager,
    gate: &Gate,
    (key, act): (Option<Presented>, Act),
) -> (Option<timeline::Prepared>, Result<Acted, Failure>) {
    let mut prepared = None;
    let decide = || {
        let auth = &stager.auth().clone();
        if !gate.on(auth) {
            return Err(Failure::new(
                StatusCode::FORBIDDEN,
                "auth_disabled",
                "set BASINSYNC_ADMIN_KEY to use API keys",
            ));
        }
        gate.decide(auth, key.as_ref(), [("admin", DATASHED)])?;
        let acted = act(auth)?;
        if !acted.change.is_empty() {
            let journaled = stager.prepare_change(&acted.change);
            prepared = Some(journaled.map_err(|error| unprepared(&error))?);
        }
        Ok(acted)
    };
    let result = decide();
    (prepared, result)
}

/// Have a request decided.
async fn ask(
    term: &server_role::Term,
    Caller(key): Caller,
    act: impl FnOnce(&Directory) -> Result<Acted, Failure> + Send + 'static,
) -> Result<ApiReply<Acted>, Failure> {
    let (reply, answer) = oneshot::channel();
    let queued = Queued {
        key,
        act: Box::new(act),
        reply,
        trace: obs::Submission::new("auth"),
    };
    let sent = term.queue()?.send(Message::Auth(queued)).await;
    sent.map_err(|_| stopped())?;
    answer.await.map_err(|_| stopped())
}

// The key API.

fn text(text: &str) -> Value {
    match text.starts_with('0') {
        true => format!("0{text}").into(),
        false => text.into(),
    }
}
fn shown(id: &str, key: &AuthKey, grants: &[Grant]) -> Value {
    let attributes = key.attributes.iter().map(|(k, v)| (k.clone(), text(v)));
    json!({
        "id": text(id),
        "name": text(&key.name),
        "attributes": attributes.collect::<serde_json::Map<_, _>>(),
        "expires": key.expires.as_deref().map(text),
        "disabled": key.disabled,
        "grants": grants.iter().map(|grant| json!({
            "relation": text(&grant.relation),
            "object": text(&grant.object),
        })).collect::<Vec<_>>(),
    })
}

/// What a request gives of a key. Each replaces the whole of what it names.
#[derive(Default, Deserialize)]
#[serde(default, deny_unknown_fields)]
struct Fields {
    #[serde(deserialize_with = "given")]
    name: Option<Text>,
    #[serde(deserialize_with = "attributes")]
    attributes: Option<BTreeMap<String, String>>,
    #[serde(deserialize_with = "given")]
    expires: Option<Option<Text>>,
    #[serde(deserialize_with = "given")]
    disabled: Option<bool>,
    #[serde(deserialize_with = "given")]
    grants: Option<Vec<Granted>>,
}
#[derive(Deserialize)]
struct Text(#[serde(deserialize_with = "json0::deserialize_text")] String);
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Granted {
    relation: Text,
    object: Text,
}
/// What a request names has a value, so `null` is one only where the type has it.
fn given<'de, T: Deserialize<'de>, D: serde::Deserializer<'de>>(
    from: D,
) -> Result<Option<T>, D::Error> {
    T::deserialize(from).map(Some)
}
fn attributes<'de, D: serde::Deserializer<'de>>(
    from: D,
) -> Result<Option<BTreeMap<String, String>>, D::Error> {
    json0::deserialize_text_map(from).map(Some)
}
impl Fields {
    fn parse(body: Result<Bytes, BytesRejection>) -> Result<Self, Failure> {
        let body = body.map_err(|error| Failure::new(error.status(), "invalid_request", error))?;
        serde_json::from_slice(&body).map_err(Failure::bad)
    }
    /// The change that gives key `id` these fields.
    fn apply(self, auth: &Directory, id: &str, mut key: AuthKey) -> Result<Acted, Failure> {
        let invalid = |message: String| {
            Failure::new(StatusCode::UNPROCESSABLE_ENTITY, "invalid_key", message)
        };
        if let Some(Text(name)) = self.name {
            key.name = name;
        }
        if let Some(attributes) = self.attributes {
            key.attributes = attributes;
        }
        if let Some(expires) = self.expires {
            key.expires = expires.map(|Text(expires)| expires);
        }
        if let Some(disabled) = self.disabled {
            key.disabled = disabled;
        }
        let old: BTreeSet<_> = (auth.grants_of(id).map_err(unread)?).into_iter().collect();
        let mut new = old.clone();
        if let Some(grants) = self.grants {
            new.clear();
            for Granted { relation, object } in grants {
                let grant = Grant {
                    object: object.0,
                    relation: relation.0,
                    user: format!("key:{id}"),
                };
                if !new.insert(grant) {
                    return Err(invalid("the same grant twice".into()));
                }
            }
        }
        let change = Change {
            keys: match auth.key(id).map_err(unread)?.as_ref() == Some(&key) {
                true => BTreeMap::new(),
                false => BTreeMap::from([(id.into(), Some(key.clone()))]),
            },
            deletes: old.difference(&new).cloned().collect(),
            writes: new.difference(&old).cloned().collect(),
        };
        if change.deletes.len() + change.writes.len() > auth::MAX_GRANTS {
            return Err(invalid(format!(
                "more than {} grants to change at once",
                auth::MAX_GRANTS
            )));
        }
        let mut acted = Acted::read(shown(id, &key, &new.into_iter().collect::<Vec<_>>()));
        if !change.is_empty() {
            auth.accepts(&change).map_err(|error| {
                match error.is::<basinsync::store::Unread>() {
                    true => unread(error),
                    false => invalid(format!("{error:#}")),
                }
            })?;
            acted.change = change;
        }
        Ok(acted)
    }
}

/// The keys and grants could not be read.
fn unread(error: anyhow::Error) -> Failure {
    let message = format!("{error:#}");
    Failure::new(StatusCode::INTERNAL_SERVER_ERROR, "internal_error", message)
}
fn no_key() -> Failure {
    Failure::new(StatusCode::NOT_FOUND, "key_not_found", "no such API key")
}

fn reply(app: &App, status: StatusCode, result: Result<ApiReply<Acted>, Failure>) -> Response {
    let result = result.map(|reply| {
        reply.map(|answer| ApiResponse {
            body: answer.body.body,
            timelines: answer.timelines,
        })
    });
    app.respond(status, result)
}

pub async fn create_key(
    State(app): State<Shared>,
    Extension(term): Current,
    Extension(caller): Extension<Caller>,
    body: Result<Bytes, BytesRejection>,
) -> Response {
    let result = async {
        let fields = Fields::parse(body)?;
        if fields.name.is_none() {
            return Err(Failure::bad("a key needs a name"));
        }
        let (id, whole) = auth::mint().map_err(|error| {
            Failure::new(StatusCode::INTERNAL_SERVER_ERROR, "internal_error", error)
        })?;
        let key = AuthKey {
            attributes: BTreeMap::new(),
            disabled: false,
            expires: None,
            name: String::new(),
            verifier: Presented::new(&whole).verifier().into(),
        };
        ask(&term, caller, move |auth| {
            let mut acted = fields.apply(auth, &id, key)?;
            acted.body = json!({ "key": acted.body, "secret": whole });
            Ok(acted)
        })
        .await
    };
    reply(&app, StatusCode::CREATED, result.await)
}
pub async fn list_keys(
    State(app): State<Shared>,
    Extension(term): Current,
    Extension(caller): Extension<Caller>,
) -> Response {
    let result = ask(&term, caller, |auth| {
        let mut grants = BTreeMap::<_, Vec<_>>::new();
        for grant in auth.grants().map_err(unread)? {
            let user = grant.user.clone();
            grants.entry(user).or_default().push(grant);
        }
        let keys = auth.keys().map_err(unread)?;
        let keys = keys.iter().map(|(id, key)| {
            let grants = grants.get(&format!("key:{id}"));
            shown(id, key, grants.map_or(&[], Vec::as_slice))
        });
        Ok(Acted::read(json!({ "keys": keys.collect::<Vec<_>>() })))
    });
    reply(&app, StatusCode::OK, result.await)
}
pub async fn read_key(
    State(app): State<Shared>,
    Extension(term): Current,
    Extension(caller): Extension<Caller>,
    Path(id): Path<String>,
) -> Response {
    let result = ask(&term, caller, move |auth| {
        let key = auth.key(&id).map_err(unread)?.ok_or_else(no_key)?;
        let grants = auth.grants_of(&id).map_err(unread)?;
        Ok(Acted::read(json!({ "key": shown(&id, &key, &grants) })))
    });
    reply(&app, StatusCode::OK, result.await)
}
pub async fn change_key(
    State(app): State<Shared>,
    Extension(term): Current,
    Extension(caller): Extension<Caller>,
    Path(id): Path<String>,
    body: Result<Bytes, BytesRejection>,
) -> Response {
    let result = async {
        let fields = Fields::parse(body)?;
        ask(&term, caller, move |auth| {
            let key = auth.key(&id).map_err(unread)?.ok_or_else(no_key)?;
            let mut acted = fields.apply(auth, &id, key)?;
            acted.body = json!({ "key": acted.body });
            Ok(acted)
        })
        .await
    };
    reply(&app, StatusCode::OK, result.await)
}
pub async fn delete_key(
    State(app): State<Shared>,
    Extension(term): Current,
    Extension(caller): Extension<Caller>,
    Path(id): Path<String>,
) -> Response {
    let result = ask(&term, caller, move |auth| {
        auth.key(&id).map_err(unread)?.ok_or_else(no_key)?;
        let mut acted = Acted::read(json!({}));
        acted.change.deletes = auth.grants_of(&id).map_err(unread)?;
        acted.change.keys.insert(id, None);
        Ok(acted)
    });
    reply(&app, StatusCode::OK, result.await)
}

// The OpenFGA API.

/// When OpenFGA wants to know when something was made, which is not kept.
const EPOCH: &str = "1970-01-01T00:00:00Z";

fn problem(code: &str, message: impl ToString) -> Value {
    json!({ "code": code, "message": message.to_string() })
}
/// The status that OpenFGA gives with an error.
fn status_of(code: &str) -> StatusCode {
    match code {
        "unauthenticated" => StatusCode::UNAUTHORIZED,
        "forbidden" | "auth_disabled" => StatusCode::FORBIDDEN,
        "store_id_not_found" | "undefined_endpoint" => StatusCode::NOT_FOUND,
        "aborted" => StatusCode::CONFLICT,
        "internal_error" => StatusCode::INTERNAL_SERVER_ERROR,
        "unavailable" => StatusCode::SERVICE_UNAVAILABLE,
        _ => StatusCode::BAD_REQUEST,
    }
}
fn openfga(body: Value) -> Response {
    let status = match body.get("code").and_then(Value::as_str) {
        Some(code) => status_of(code),
        None => StatusCode::OK,
    };
    let mut response = (status, Json(body)).into_response();
    if status == StatusCode::UNAUTHORIZED {
        challenge(&mut response);
    }
    response
}
fn openfga_failure(failure: Failure) -> Response {
    let Failure::Error(status, error) = failure else {
        return openfga(problem("internal_error", "unexpected conflict"));
    };
    let code = match status {
        _ if status_of(error.error) == status => error.error,
        StatusCode::SERVICE_UNAVAILABLE => "unavailable",
        _ if status.is_server_error() => "internal_error",
        _ => "validation_error",
    };
    let mut response = openfga(problem(code, error.message));
    if error.error == STOPPED {
        response.extensions_mut().insert(server_relay::Stopped);
    }
    response
}

/// Say how to authenticate.
pub fn challenge(response: &mut Response) {
    let scheme = header::HeaderValue::from_static("Bearer");
    (response.headers_mut()).insert(header::WWW_AUTHENTICATE, scheme);
}
/// Answer a request that no handler saw, in the way of the API it asked.
pub fn fail(app: &App, uri: &Uri, failure: Failure) -> Response {
    match uri.path().starts_with("/openfga") {
        true => openfga_failure(failure),
        false => app.failure(failure),
    }
}

/// The FGA evaluator's answer, with its errors as the HTTP API has them.
fn translated(answer: Value) -> Value {
    if let Some(error) = answer.get("error") {
        let code = match error["code"].as_str() {
            Some("invalid_argument") | None => "validation_error",
            Some(code) => code,
        };
        return problem(code, error["message"].as_str().unwrap_or_default());
    }
    match answer.get("refused") {
        Some(why) => problem("validation_error", why.as_str().unwrap_or_default()),
        None => answer,
    }
}

#[derive(Default, Deserialize)]
#[serde(default)]
struct ReadRequest {
    tuple_key: Option<ReadKey>,
    page_size: Option<usize>,
    continuation_token: String,
}
#[derive(Default, Deserialize)]
#[serde(default)]
struct ReadKey {
    object: String,
    relation: String,
    user: String,
}
fn read(auth: &Directory, request: ReadRequest) -> Result<Value, Value> {
    let invalid = |message: &str| problem("validation_error", message);
    let key = request.tuple_key.unwrap_or_default();
    let limit = request.page_size.unwrap_or(50);
    if !(1..=100).contains(&limit) {
        return Err(invalid("page_size must be from 1 to 100"));
    }
    if !key.object.is_empty() && !key.object.contains(':') {
        return Err(invalid("object must have a type and a colon"));
    }
    let after = match request.continuation_token.as_str() {
        "" => None,
        token => {
            let grant = BASE64_URL_SAFE_NO_PAD.decode(token).ok();
            let grant = grant.and_then(|grant| serde_json::from_slice::<Grant>(&grant).ok());
            Some(grant.ok_or_else(|| {
                problem("invalid_continuation_token", "Invalid continuation token")
            })?)
        }
    };
    let filter = Filter {
        object: key.object,
        relation: key.relation,
        user: key.user,
    };
    let page = auth.grants_like(&filter, after.as_ref(), limit + 1);
    let mut page = page.map_err(|error| problem("internal_error", format!("{error:#}")))?;
    let more = page.len() > limit;
    page.truncate(limit);
    let token = match page.last().filter(|_| more) {
        Some(last) => BASE64_URL_SAFE_NO_PAD.encode(serde_json::to_vec(last).unwrap_or_default()),
        None => String::new(),
    };
    let tuples = page.into_iter().map(|grant| {
        json!({
            "key": { "user": grant.user, "relation": grant.relation, "object": grant.object },
            "timestamp": EPOCH,
        })
    });
    Ok(json!({ "tuples": tuples.collect::<Vec<_>>(), "continuation_token": token }))
}

/// Answer a request to a store by its path after that, or with OpenFGA's error.
fn answer(auth: &Directory, method: &Method, path: &[&str], body: &[u8]) -> Result<Acted, Value> {
    let model = &*auth::MODEL;
    let body = || -> Result<Value, Value> {
        match serde_json::from_slice::<Value>(body) {
            Ok(body @ Value::Object(_)) => Ok(body),
            Ok(_) => Err(problem("validation_error", "expected an object")),
            Err(error) => Err(problem("validation_error", error)),
        }
    };
    let answered = |body: Value| match body.get("code") {
        Some(_) => Err(body),
        None => Ok(Acted::read(body)),
    };
    let (get, post) = (*method == Method::GET, *method == Method::POST);
    match path {
        [] if get => answered(json!({
            "id": FIXED, "name": "basinsync", "created_at": EPOCH, "updated_at": EPOCH,
        })),
        ["authorization-models"] if get => {
            answered(json!({ "authorization_models": [model], "continuation_token": "" }))
        }
        ["authorization-models", id] if get => match *id == FIXED {
            true => answered(json!({ "authorization_model": model })),
            false => Err(problem(
                "authorization_model_not_found",
                format!("Authorization Model '{id}' not found"),
            )),
        },
        ["check"] if post => {
            let answer = translated(auth.check(&body()?));
            match answer.get("allowed") {
                Some(allowed) => answered(json!({ "allowed": allowed, "resolution": "" })),
                None => answered(answer),
            }
        }
        ["read"] if post => {
            let request = serde_json::from_value(body()?);
            let request = request.map_err(|error| problem("validation_error", error))?;
            answered(read(auth, request)?)
        }
        ["write"] if post => {
            let change = auth.plan(&body()?).map_err(translated)?;
            if !change.is_empty() {
                (auth.accepts(&change)).map_err(|error| {
                    let code = match error.is::<basinsync::store::Unread>() {
                        true => "internal_error",
                        false => "validation_error",
                    };
                    problem(code, format!("{error:#}"))
                })?;
            }
            Ok(Acted {
                body: json!({}),
                change,
            })
        }
        _ => Err(problem("undefined_endpoint", "Not Found")),
    }
}

pub async fn openfga_api(
    Extension(term): Current,
    Extension(caller): Extension<Caller>,
    method: Method,
    Path(path): Path<String>,
    body: Result<Bytes, BytesRejection>,
) -> Response {
    let body = match body {
        Ok(body) => body,
        Err(error) => return openfga(problem("validation_error", error)),
    };
    let result = ask(&term, caller, move |auth| {
        let mut parts = path.split('/');
        let store = parts.next().unwrap_or_default();
        let path: Vec<_> = parts.collect();
        let answered = match store == FIXED {
            true => answer(auth, &method, &path, &body),
            false => Err(problem("store_id_not_found", "Store ID not found")),
        };
        Ok(answered.unwrap_or_else(Acted::read))
    });
    match result.await {
        Ok(Ok(answer)) => openfga(answer.body.body),
        Ok(Err(failure)) => openfga_failure(failure.failure),
        Err(failure) => openfga_failure(failure),
    }
}
