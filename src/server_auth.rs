//! Who may ask what of a server, and the APIs that change it.
//!
//! A change is journaled by the Basin, pushed to the Jet, and in effect in the Basin
//! once the Jet has published it.
use super::{
    server_jet,
    server_pipeline::Work,
    server_role::{Role, Route},
    *,
};
use axum::{
    extract::{Path, rejection::BytesRejection},
    http::{Method, Uri, header},
};
use base64::{Engine, prelude::BASE64_URL_SAFE_NO_PAD};
use basinsync::{
    auth::{self, AuthKey, Change, DATASHED, Directory, FIXED, Filter, Gate, Grant, Presented},
    follower::Message as Tuple,
    json0,
};
use num_bigint::BigUint;
use serde_json::{Value, json};
use std::{
    collections::{BTreeMap, BTreeSet},
    future::pending,
};
use tokio::time::{Instant, timeout};

#[cfg(test)]
pub(crate) mod tests;

/// How long an administrator waits for a change to take effect.
const EFFECT: Duration = Duration::from_secs(10);
/// How long a key that is not known may take to look up, and how much of that to
/// leave to events that are on their way before asking the pipeline.
const LOOKUP: Duration = Duration::from_secs(10);
const ARRIVING: Duration = Duration::from_secs(1);
/// How often to push what the Jet still lacks.
const AGAIN: Duration = Duration::from_secs(1);
/// Changes pushed at once.
const PUSHED: usize = 64;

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
pub struct Door<W> {
    pub gate: Gate,
    bucket: Site,
    route: Route<W>,
    published: watch::Receiver<timeline::Prefix>,
    /// When the last look at the bucket began.
    looked: tokio::sync::Mutex<Option<Instant>>,
}
impl<W: Work> Door<W> {
    pub fn new(
        gate: Gate,
        bucket: Site,
        route: Route<W>,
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
            self.route.look_up(vec![]).await?;
        }
        Ok(())
    }
}

/// What the Basin's worker needs to decide requests and see changes through.
#[derive(Clone, Default)]
pub struct Seat {
    pub gate: Gate,
    /// This server's own Jet, if it has one, once that has started.
    pub jet: Option<watch::Receiver<Option<Half>>>,
}
#[derive(Clone)]
pub struct Half {
    pub route: Route<server_jet::Message>,
    pub published: watch::Receiver<timeline::Prefix>,
}

/// Which Jet has to have a change before the Basin makes it.
#[derive(Clone, Copy, PartialEq, Eq)]
pub enum Beside {
    /// This server's.
    Jet,
    /// None: the bucket has no Jet.
    Nothing,
    /// One that this server can't see.
    Elsewhere,
}
impl Seat {
    pub async fn beside(&self, bucket: &Site) -> Result<Beside> {
        if self.jet.is_some() {
            return Ok(Beside::Jet);
        }
        let mut jet = bucket.clone();
        jet.reservoir = Reservoir::Jet;
        let first = 1u8.into();
        Ok(
            match bucket.persist(|| timeline::exists(&jet, &first)).await? {
                true => Beside::Elsewhere,
                false => Beside::Nothing,
            },
        )
    }
}

/// Send intents to whoever leads the Jet, which says nothing back.
async fn push(jet: &Half, intents: Vec<auth::Intent>) -> Result<()> {
    match &jet.route.current().role {
        Role::Leading(reign) => {
            let sent = reign.queue.send(server_jet::Message::Intents(intents));
            sent.await.ok().context("the Jet stopped")?;
        }
        Role::Following(link, _) => {
            let (mut send, _recv) = link.open().await?;
            for intent in intents {
                send.write_all(&Tuple::Authintent(intent).encode()?).await?;
            }
            send.finish()?;
        }
        Role::Seeking(_) | Role::Stopped => bail!("no Jet leader"),
    }
    Ok(())
}

async fn changed<T>(watched: &mut watch::Receiver<T>) {
    if watched.changed().await.is_err() {
        pending::<()>().await;
    }
}

/// While the Basin leads, give the Jet the changes it lacks, and the Basin those that
/// the Jet has.
pub async fn see_through(
    seat: Seat,
    bucket: Site,
    mut published: watch::Receiver<timeline::Prefix>,
    mut snapshots: watch::Receiver<Option<timeline::Snapshot>>,
    queue: mpsc::Sender<Message>,
) {
    let mut jet = match seat.jet.clone() {
        Some(mut starting) => match starting.wait_for(Option::is_some).await {
            Ok(half) => half.clone(),
            Err(_) => return,
        },
        None => None,
    };
    let jet_changes = jet.is_some();
    let mut confirming = (0, Instant::now());
    // The Jet's last change when last seen, the last one sent, and when to resend.
    let (mut seen, mut sent, mut resend) = (0, 0, Instant::now());
    loop {
        let (effect, tentative) = {
            let prefix = published.borrow_and_update();
            let auth = prefix.auth();
            (auth.effect.number, auth.tentative)
        };
        let snapshot = snapshots.borrow_and_update().clone();
        let there = match &mut jet {
            Some(jet) => {
                let prefix = jet.published.borrow_and_update();
                let effect = &prefix.auth().effect;
                Some((effect.number, effect.milestone.to_string()))
            }
            None if effect == tentative => None,
            // Another server's Jet was to have these, but never started.
            None => match seat.beside(&bucket).await {
                Ok(Beside::Nothing) => Some((tentative, String::new())),
                _ => None,
            },
        };
        let number = there.as_ref().map_or(0, |(number, _)| *number);
        let through = number.min(tentative);
        if let Some((_, milestone)) = there
            && through > effect
            && (through > confirming.0 || Instant::now() >= confirming.1)
        {
            confirming = (through, Instant::now() + AGAIN);
            let confirm = Message::Confirm { through, milestone };
            if queue.send(confirm).await.is_err() {
                return;
            }
        }
        if let Some(jet) = &jet {
            if number > seen || Instant::now() >= resend {
                if number <= seen || sent < number {
                    sent = number;
                }
                (seen, resend) = (number, Instant::now() + AGAIN);
            }
            if sent < tentative {
                match lacking(snapshot, sent, jet).await {
                    Ok(count) => sent += count,
                    Err(error) => tracing::warn!(
                        error = format!("{error:#}"),
                        "the Jet lacks changes to keys or grants"
                    ),
                }
            }
        }
        let jet_changed = async {
            match &mut jet {
                Some(jet) => changed(&mut jet.published).await,
                None => pending().await,
            }
        };
        let unfinished = effect < tentative || (jet_changes && number < tentative);
        tokio::select! {
            () = changed(&mut published) => {}
            // It comes just after the prefix that it is of.
            () = changed(&mut snapshots) => {}
            () = jet_changed => {}
            () = tokio::time::sleep(AGAIN), if unfinished => {}
            () = queue.closed() => return,
        }
    }
}
/// Push the intents after `sent`, and return how many those were.
async fn lacking(snapshot: Option<timeline::Snapshot>, sent: u64, jet: &Half) -> Result<u64> {
    let Some(snapshot) = snapshot else {
        return Ok(0);
    };
    let intents = tokio::task::spawn_blocking(move || snapshot.intents(sent, PUSHED))
        .await
        .context("intent lookup panicked")??;
    let count = intents.len() as u64;
    if count > 0 {
        timeout(AGAIN, push(jet, intents)).await??;
    }
    Ok(count)
}

/// What a request to these APIs comes to.
pub struct Acted {
    pub body: Value,
    pub change: Change,
    /// The last change that its answer rests on.
    pub through: u64,
}
impl Acted {
    fn read(auth: &Directory, body: Value) -> Self {
        Self {
            body,
            change: Change::default(),
            through: auth.number,
        }
    }
}
/// Who may do what, at a request's turn.
pub struct Rules {
    pub effect: Arc<Directory>,
    /// With what is journaled and not in effect yet.
    pub tentative: Arc<Directory>,
}
type Act = Box<dyn FnOnce(&Rules) -> Result<Acted, Failure> + Send>;
/// A request that is decided in its turn among all others.
pub struct Queued {
    pub key: Option<Presented>,
    pub act: Act,
    pub reply: oneshot::Sender<ApiReply<Acted>>,
    pub trace: obs::Submission,
}

/// Decide `request`, and journal what it changes.
pub fn prepare(
    stager: &mut timeline::Stager,
    gate: &Gate,
    beside: Beside,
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
        let mut acted = act(&Rules {
            effect: auth.effect.clone(),
            tentative: stager.preview().map_err(unread)?,
        })?;
        let change = std::mem::take(&mut acted.change);
        if change.is_empty() {
            return Ok(acted);
        }
        if beside == Beside::Elsewhere {
            return Err(Failure::new(
                StatusCode::SERVICE_UNAVAILABLE,
                "jet_unavailable",
                "run a Jet on this server, as others do, to change keys",
            ));
        }
        acted.through = auth.tentative + 1;
        let confirmed = (beside == Beside::Nothing).then_some((acted.through, ""));
        let journaled = auth::Intent::new(acted.through, change)
            .and_then(|intent| stager.prepare_intents(&[intent], confirmed));
        prepared = Some(journaled.map_err(|error| {
            Failure::new(
                StatusCode::INTERNAL_SERVER_ERROR,
                "transaction_failed",
                format!("{error:#}"),
            )
        })?);
        Ok(acted)
    };
    let result = decide();
    (prepared, result)
}

/// Queue a request, and once it is decided, wait for what it changed to take effect.
/// `true` if that is not yet so everywhere.
async fn ask(
    app: &App,
    term: &server_role::Term<Message>,
    Caller(key): Caller,
    changes: bool,
    act: impl FnOnce(&Rules) -> Result<Acted, Failure> + Send + 'static,
) -> Result<ApiReply<(Value, bool)>, Failure> {
    let (reply, answer) = oneshot::channel();
    let queued = Queued {
        key,
        act: Box::new(act),
        reply,
        trace: obs::Submission::new("auth"),
    };
    let sent = term.queue()?.send(Message::Auth(queued)).await;
    sent.map_err(|_| stopped())?;
    let answer = match answer.await.map_err(|_| stopped())? {
        Ok(answer) => answer,
        Err(failure) => return Ok(Err(failure)),
    };
    let Acted { body, through, .. } = answer.body;
    let mut published = app.published.clone();
    let there = |prefix: &timeline::Prefix| prefix.auth().effect.number >= through;
    let mut timelines = answer.timelines;
    if changes && let Ok(Ok(prefix)) = timeout(EFFECT, published.wait_for(there)).await {
        timelines.basin.milestone = prefix.milestone().clone();
    }
    let pending = !there(&app.published.borrow());
    Ok(Ok(ApiResponse {
        body: (body, pending),
        timelines,
    }))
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
        let mut acted = Acted::read(auth, shown(id, &key, &new.into_iter().collect::<Vec<_>>()));
        if !change.is_empty() {
            auth.accepts(&change)
                .map_err(|error| match error.is::<turso_core::LimboError>() {
                    true => unread(error),
                    false => invalid(format!("{error:#}")),
                })?;
            acted.change = change;
        }
        Ok(acted)
    }
}

/// `auth.turso` or its preview could not be read.
fn unread(error: anyhow::Error) -> Failure {
    let message = format!("{error:#}");
    Failure::new(StatusCode::INTERNAL_SERVER_ERROR, "internal_error", message)
}
fn no_key() -> Failure {
    Failure::new(StatusCode::NOT_FOUND, "key_not_found", "no such API key")
}

fn reply(
    app: &App,
    done: StatusCode,
    result: Result<ApiReply<(Value, bool)>, Failure>,
) -> Response {
    let mut status = done;
    let result = result.map(|reply| {
        reply.map(|answer| {
            let (body, pending) = answer.body;
            if pending {
                status = StatusCode::ACCEPTED;
            }
            ApiResponse {
                body,
                timelines: answer.timelines,
            }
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
        ask(&app, &term, caller, true, move |auth| {
            let mut acted = fields.apply(&auth.tentative, &id, key)?;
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
    let result = ask(&app, &term, caller, false, |auth| {
        let auth = &auth.tentative;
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
        let body = json!({ "keys": keys.collect::<Vec<_>>() });
        Ok(Acted::read(auth, body))
    });
    reply(&app, StatusCode::OK, result.await)
}
pub async fn read_key(
    State(app): State<Shared>,
    Extension(term): Current,
    Extension(caller): Extension<Caller>,
    Path(id): Path<String>,
) -> Response {
    let result = ask(&app, &term, caller, false, move |auth| {
        let auth = &auth.tentative;
        let key = auth.key(&id).map_err(unread)?.ok_or_else(no_key)?;
        let grants = auth.grants_of(&id).map_err(unread)?;
        let body = json!({ "key": shown(&id, &key, &grants) });
        Ok(Acted::read(auth, body))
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
        ask(&app, &term, caller, true, move |auth| {
            let auth = &auth.tentative;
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
    let result = ask(&app, &term, caller, true, move |auth| {
        let auth = &auth.tentative;
        auth.key(&id).map_err(unread)?.ok_or_else(no_key)?;
        let mut acted = Acted::read(auth, json!({}));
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
fn answer(auth: &Rules, method: &Method, path: &[&str], body: &[u8]) -> Result<Acted, Value> {
    let model = &*auth::MODEL;
    let body = || -> Result<Value, Value> {
        match serde_json::from_slice::<Value>(body) {
            Ok(body @ Value::Object(_)) => Ok(body),
            Ok(_) => Err(problem("validation_error", "expected an object")),
            Err(error) => Err(problem("validation_error", error)),
        }
    };
    let effect = &auth.effect;
    let answered = |body: Value| match body.get("code") {
        Some(_) => Err(body),
        None => Ok(Acted::read(effect, body)),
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
            let answer = translated(effect.check(&body()?));
            match answer.get("allowed") {
                Some(allowed) => answered(json!({ "allowed": allowed, "resolution": "" })),
                None => answered(answer),
            }
        }
        ["read"] if post => {
            let request = serde_json::from_value(body()?);
            let request = request.map_err(|error| problem("validation_error", error))?;
            answered(read(effect, request)?)
        }
        ["write"] if post => {
            let tentative = &auth.tentative;
            let change = tentative.plan(&body()?).map_err(translated)?;
            if !change.is_empty() {
                (tentative.accepts(&change)).map_err(|error| {
                    let code = match error.is::<turso_core::LimboError>() {
                        true => "internal_error",
                        false => "validation_error",
                    };
                    problem(code, format!("{error:#}"))
                })?;
            }
            Ok(Acted {
                body: json!({}),
                change,
                through: tentative.number,
            })
        }
        _ => Err(problem("undefined_endpoint", "Not Found")),
    }
}

pub async fn openfga_api(
    State(app): State<Shared>,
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
    let writes = path.ends_with("/write");
    let result = ask(&app, &term, caller, writes, move |auth| {
        let mut parts = path.split('/');
        let store = parts.next().unwrap_or_default();
        let path: Vec<_> = parts.collect();
        let answered = match store == FIXED {
            true => answer(auth, &method, &path, &body),
            false => Err(problem("store_id_not_found", "Store ID not found")),
        };
        Ok(answered.unwrap_or_else(|error| Acted {
            body: error,
            change: Change::default(),
            through: 0,
        }))
    });
    match result.await {
        Ok(Ok(answer)) => match answer.body {
            (_, true) if writes => openfga(problem(
                "unavailable",
                "journaled, and will take effect once the Jet can be reached",
            )),
            (body, _) => openfga(body),
        },
        Ok(Err(failure)) => openfga_failure(failure.failure),
        Err(failure) => openfga_failure(failure),
    }
}
