//! Who may do what: API keys, their grants, and the changes to both.
//!
//! A [`Directory`] is what a prefix of the changes leaves.
use crate::{
    event, flexbuffer,
    rows::{Key, Value as Cell},
    store::{Draft, Read, Record, Scan, texts},
    turso,
};
use anyhow::{Context, Result, ensure};
use atomicfga_check::{
    Semantics,
    api::Fga,
    store::{Store, StoreMut},
};
use num_bigint::BigUint;
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use std::{
    cell::RefCell,
    collections::{BTreeMap, BTreeSet, HashMap},
    sync::{Arc, LazyLock, Mutex},
};
use time::{OffsetDateTime, format_description::well_known::Rfc3339};
use turso_core::Connection;

pub const ID: &str = "auth.turso";
pub const COMMAND: &str = "sts/0/databasin/commitauth";
/// The most grants one change may write or delete.
pub const MAX_GRANTS: usize = 100;
/// The one store and authorization model, by the ULID they share.
pub const FIXED: &str = "00000000000000000000000001";
const MODEL_ID: &str = "authorization_model_id";
/// The bucket's Datashed, which has every Flow.
pub const DATASHED: &str = "datashed:default";
/// Keys, and decisions, to remember for each version.
const REMEMBERED: usize = 1 << 14;

pub const SCHEMA: &str = "CREATE TABLE basin (id INTEGER PRIMARY KEY CHECK (id = 1), milestone TEXT NOT NULL); INSERT INTO basin VALUES (1, '0'); CREATE TABLE api_keys (id TEXT PRIMARY KEY NOT NULL, verifier TEXT NOT NULL UNIQUE, name TEXT NOT NULL, attributes TEXT NOT NULL, expires TEXT, disabled INTEGER NOT NULL); CREATE TABLE grants (object TEXT NOT NULL, relation TEXT NOT NULL, user TEXT NOT NULL, PRIMARY KEY (object, relation, user)); CREATE INDEX grants_by_user ON grants (user, object, relation);";

fn direct(kind: &str) -> Value {
    json!({ "directly_related_user_types": [{ "type": kind }] })
}
/// `[key] or ${relation}…`
fn union(others: &[Value]) -> Value {
    let child = [json!({ "this": {} })]
        .into_iter()
        .chain(others.iter().cloned());
    json!({ "union": { "child": child.collect::<Vec<_>>() } })
}
/// The model that every decision follows, in OpenFGA's JSON.
pub static MODEL: LazyLock<Value> = LazyLock::new(|| {
    let own = |relation: &str| json!({ "computedUserset": { "relation": relation } });
    let from = |relation: &str| {
        json!({ "tupleToUserset": {
            "tupleset": { "relation": "datashed" },
            "computedUserset": { "relation": relation },
        } })
    };
    let keys = |relations: &[&str]| -> Value {
        let related = relations.iter().map(|r| ((*r).to_owned(), direct("key")));
        related.collect::<serde_json::Map<_, _>>().into()
    };
    let mut related = keys(&RELATIONS);
    related["datashed"] = direct("datashed");
    json!({
        "id": FIXED,
        "schema_version": "1.1",
        "type_definitions": [
            { "type": "key" },
            {
                "type": "datashed",
                "relations": {
                    "admin": { "this": {} },
                    "brancher": union(&[own("admin")]),
                    "writer": union(&[own("admin")]),
                    "appender": union(&[own("writer")]),
                    "reader": union(&[own("writer")]),
                },
                "metadata": { "relations": keys(&RELATIONS) },
            },
            {
                "type": "flow",
                "relations": {
                    "datashed": { "this": {} },
                    "admin": union(&[from("admin")]),
                    "brancher": union(&[own("admin"), from("brancher")]),
                    "writer": union(&[own("admin"), from("writer")]),
                    "appender": union(&[own("writer"), from("appender")]),
                    "reader": union(&[own("writer"), from("reader")]),
                },
                "metadata": { "relations": related },
            },
        ],
    })
});
/// What a key can have to an object.
const RELATIONS: [&str; 5] = ["admin", "brancher", "writer", "appender", "reader"];
/// The evaluator reads the names that the HTTP API gives in camel case as Protobuf's.
static MODEL_BYTES: LazyLock<Vec<u8>> = LazyLock::new(|| {
    let model = MODEL.to_string();
    let model = model.replace("computedUserset", "computed_userset");
    let model = model.replace("tupleToUserset", "tuple_to_userset");
    model.into_bytes()
});
/// It holds only the compiled model.
static FGA: LazyLock<Fga> = LazyLock::new(Fga::default);

/// What a client presented, by hashes of it.
#[derive(Clone, PartialEq, Eq)]
pub struct Presented {
    digest: String,
    verifier: String,
}
impl Presented {
    pub fn new(credential: &str) -> Self {
        Self::hashed(event::digest(credential.as_bytes()))
    }
    /// From another server, which was presented the credential itself.
    pub fn from_digest(digest: &str) -> Result<Self> {
        ensure!(is_hex(digest, 96), "invalid key digest");
        Ok(Self::hashed(digest.into()))
    }
    fn hashed(digest: String) -> Self {
        let verifier = event::digest(format!("sts/0/databasin/api-key:{digest}").as_bytes());
        Self { digest, verifier }
    }
    /// What to pass to another server, which takes it for the credential. Store
    /// `verifier` instead.
    pub fn digest(&self) -> &str {
        &self.digest
    }
    /// What to store, which nobody can present.
    pub fn verifier(&self) -> &str {
        &self.verifier
    }
}
impl std::fmt::Debug for Presented {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "Presented({})", self.verifier)
    }
}

fn is_hex(text: &str, length: usize) -> bool {
    text.len() == length
        && text
            .bytes()
            .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b))
}

/// A new key's id and the whole key.
pub fn mint() -> Result<(String, String)> {
    let mut random = [0u8; 40];
    getrandom::fill(&mut random).map_err(|error| anyhow::anyhow!("no randomness: {error}"))?;
    let hex: String = random.iter().map(|byte| format!("{byte:02x}")).collect();
    let (id, secret) = hex.split_at(16);
    Ok((id.into(), format!("bsk_{id}_{secret}")))
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct AuthKey {
    pub attributes: BTreeMap<String, String>,
    pub disabled: bool,
    pub expires: Option<String>,
    pub name: String,
    pub verifier: String,
}
impl AuthKey {
    fn validate(&self) -> Result<()> {
        let short = |text: &str, limit: usize| text.chars().count() <= limit;
        ensure!(
            !self.name.is_empty() && short(&self.name, 128),
            "name must have 1 to 128 characters"
        );
        ensure!(
            self.attributes.len() <= 32,
            "more than 32 attributes on one key"
        );
        ensure!(
            (self.attributes.iter())
                .all(|(name, value)| !name.is_empty() && short(name, 256) && short(value, 256)),
            "attributes must have names, and at most 256 characters in each name and value"
        );
        if let Some(expires) = &self.expires {
            OffsetDateTime::parse(expires, &Rfc3339).context("expires must be an RFC 3339 time")?;
        }
        ensure!(is_hex(&self.verifier, 96), "invalid key verifier");
        Ok(())
    }
}

/// Whose a verifier is, and whether the key works.
#[derive(Clone)]
struct Holder {
    id: Arc<str>,
    expires: Option<String>,
    disabled: bool,
}
impl Holder {
    fn works(&self, now: OffsetDateTime) -> bool {
        let unexpired = self.expires.as_ref().is_none_or(|expires| {
            OffsetDateTime::parse(expires, &Rfc3339).is_ok_and(|expires| now < expires)
        });
        !self.disabled && unexpired
    }
}

/// An OpenFGA tuple.
#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
pub struct Grant {
    pub object: String,
    pub relation: String,
    pub user: String,
}
impl Grant {
    /// The id of the key it is for, if the model allows it.
    fn key(&self) -> Result<&str> {
        match self.object.strip_prefix("flow:") {
            Some(flow) => event::valid_flow(flow)?,
            None => ensure!(self.object == DATASHED, "no such object: {:?}", self.object),
        }
        ensure!(
            RELATIONS.contains(&self.relation.as_str()),
            "{:?} has no relation {:?} to grant",
            self.object,
            self.relation
        );
        let id = self.user.strip_prefix("key:");
        id.filter(|id| is_hex(id, 16))
            .with_context(|| format!("not a key: {:?}", self.user))
    }
}

/// `deletes`, then `keys`, then `writes`.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct Change {
    /// New or changed keys by id. `None` deletes one.
    pub keys: BTreeMap<String, Option<AuthKey>>,
    pub deletes: Vec<Grant>,
    pub writes: Vec<Grant>,
}
impl Change {
    pub fn is_empty(&self) -> bool {
        self.keys.is_empty() && self.deletes.is_empty() && self.writes.is_empty()
    }
}
type Triple = (String, String, String);
#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Wire {
    deletes: Vec<Triple>,
    keys: BTreeMap<String, Option<AuthKey>>,
    writes: Vec<Triple>,
}
impl Change {
    /// The tuple that a Timeline has of it.
    pub fn encode(&self) -> Result<Vec<u8>> {
        let triples = |grants: &[Grant]| {
            let grants = grants.iter().cloned();
            grants.map(|g| (g.object, g.relation, g.user)).collect()
        };
        let wire = Wire {
            deletes: triples(&self.deletes),
            keys: self.keys.clone(),
            writes: triples(&self.writes),
        };
        flexbuffer::command(COMMAND, &wire, &[])
    }
    pub fn decode(bytes: &[u8]) -> Result<Self> {
        let query = event::tuple(bytes)?;
        ensure!(query.index(2)?.get_str()? == COMMAND, "not a commitauth");
        let wire = Wire::deserialize(query.index(3)?)?;
        let grants = |triples: Vec<Triple>| {
            let grants = triples.into_iter().map(|(object, relation, user)| Grant {
                object,
                relation,
                user,
            });
            grants.collect()
        };
        Ok(Self {
            keys: wire.keys,
            deletes: grants(wire.deletes),
            writes: grants(wire.writes),
        })
    }
}

impl AuthKey {
    fn of(record: &Record) -> Result<(String, Self)> {
        let key = Self {
            attributes: serde_json::from_str(record.text("attributes")?)?,
            disabled: record.int("disabled")? != 0,
            expires: record.optional("expires")?.map(Into::into),
            name: record.text("name")?.into(),
            verifier: record.text("verifier")?.into(),
        };
        Ok((record.text("id")?.into(), key))
    }
    fn record(&self, id: &str) -> Result<Record> {
        let mut record = Record::new("api_keys", texts([id]))?;
        record.set("attributes", &serde_json::to_string(&self.attributes)?)?;
        record.set_int("disabled", self.disabled.into())?;
        if let Some(expires) = &self.expires {
            record.set("expires", expires)?;
        }
        record.set("name", &self.name)?;
        record.set("verifier", &self.verifier)?;
        Ok(record)
    }
}
impl Grant {
    fn of(record: &Record) -> Result<Self> {
        Ok(Self {
            object: record.text("object")?.into(),
            relation: record.text("relation")?.into(),
            user: record.text("user")?.into(),
        })
    }
    fn place(&self) -> Key {
        texts([&self.object, &self.relation, &self.user])
    }
}

#[derive(Default)]
struct Known {
    keys: HashMap<String, Holder>,
    decisions: HashMap<(String, &'static str, String), bool>,
}

/// Which grants to list. What is empty matches all.
#[derive(Clone, Debug, Default)]
pub struct Filter {
    /// An object, or a type with its colon.
    pub object: String,
    pub relation: String,
    pub user: String,
}

/// Keys and grants as the change at `milestone` left them, or none before the first.
#[derive(Default)]
pub struct Directory {
    pub milestone: BigUint,
    rows: Option<turso::Rows>,
    known: Mutex<Known>,
}
impl PartialEq for Directory {
    fn eq(&self, other: &Self) -> bool {
        self.milestone == other.milestone
    }
}
impl Eq for Directory {}
impl std::fmt::Debug for Directory {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "Directory({})", self.milestone)
    }
}
impl Directory {
    /// The state that `conn` sees, which only this changes, if anything.
    pub(crate) fn open(conn: Arc<Connection>) -> Result<Self> {
        let rows = turso::Rows::of(conn);
        let milestone = rows.select("SELECT milestone FROM basin", [], |row| {
            Ok(row.get::<String>(0)?.parse()?)
        })?;
        let [milestone] = <[BigUint; 1]>::try_from(milestone)
            .map_err(|_| anyhow::anyhow!("not one applied Milestone"))?;
        Ok(Self {
            milestone,
            rows: Some(rows),
            known: Mutex::default(),
        })
    }
    /// Every key, by id.
    pub fn keys(&self) -> Result<Vec<(String, AuthKey)>> {
        let found = self.first(&Scan::of("api_keys", "id")?, usize::MAX)?;
        found.iter().map(AuthKey::of).collect()
    }
    pub fn key(&self, id: &str) -> Result<Option<AuthKey>> {
        let found = self.get("api_keys", &texts([id]))?;
        Ok((found.as_ref().map(AuthKey::of).transpose()?).map(|(_, key)| key))
    }
    fn holder(&self, verifier: &str) -> Result<Option<Holder>> {
        let keys = Scan::of("api_keys", "verifier")?.with(texts([verifier]));
        let found = self.first(&keys, 1)?;
        let holder = |record: &Record| {
            Ok(Holder {
                id: record.text("id")?.into(),
                expires: record.optional("expires")?.map(Into::into),
                disabled: record.int("disabled")? != 0,
            })
        };
        found.first().map(holder).transpose()
    }
    fn has(&self, grant: &Grant) -> Result<bool> {
        Ok(self.get("grants", &grant.place())?.is_some())
    }
    /// Every grant, in order.
    pub fn grants(&self) -> Result<Vec<Grant>> {
        self.grants_like(&Filter::default(), None, usize::MAX)
    }
    /// Those of key `id`, in order.
    pub fn grants_of(&self, id: &str) -> Result<Vec<Grant>> {
        let found = self.first(&to(&format!("key:{id}"))?, usize::MAX)?;
        found.iter().map(Grant::of).collect()
    }
    /// Whether key `id` may read anything: the Datashed, or some Flow in it.
    fn reads(&self, id: &str) -> Result<bool> {
        // By the model, only these relations give `reader`, each on its own object at least.
        let gives = ["admin", "writer", "reader"];
        let mut reads = false;
        self.pass(&to(&format!("key:{id}"))?, |grant| {
            reads = gives.contains(&grant.text("relation")?)
                && self.allows(id, "reader", grant.text("object")?);
            Ok(!reads)
        })?;
        Ok(reads)
    }
    /// The first `limit` that match and come after one, in order.
    pub fn grants_like(
        &self,
        filter: &Filter,
        after: Option<&Grant>,
        limit: usize,
    ) -> Result<Vec<Grant>> {
        let Filter {
            object,
            relation,
            user,
        } = filter;
        let of_type = object.is_empty() || object.ends_with(':');
        let all = match user.is_empty() {
            true => Scan::of("grants", "object relation user")?,
            false => to(user)?,
        };
        // Either way, by object and then relation.
        let mut start = texts([object]);
        if let Some(after) = after.filter(|after| after.object >= *object) {
            start = after.place();
            start.truncate(all.by.len() - all.with.len());
        }
        let mut found = vec![];
        self.pass(&all.from(start), |grant| {
            let grant = Grant::of(&grant)?;
            let within = match of_type {
                true => grant.object.starts_with(object),
                false => grant.object == *object,
            };
            if !within || found.len() == limit {
                return Ok(false);
            }
            let wanted = relation.is_empty() || grant.relation == *relation;
            if wanted && after.is_none_or(|after| grant > *after) {
                found.push(grant);
            }
            Ok(true)
        })?;
        Ok(found)
    }

    /// Whether what `change` names is there, once it is made. An error says why it can't
    /// be made.
    pub fn accepts<'a>(&self, change: &'a Change) -> Result<BTreeMap<&'a Grant, bool>> {
        ensure!(!change.is_empty(), "an empty change");
        let mut grants = BTreeMap::new();
        for grant in &change.deletes {
            ensure!(
                self.has(grant)? && grants.insert(grant, false).is_none(),
                "no such grant: {grant:?}"
            );
        }
        let is_key = |id: &str| match change.keys.get(id) {
            Some(key) => Ok(key.is_some()),
            None => self.key(id).map(|key| key.is_some()),
        };
        let mut verifiers = BTreeSet::new();
        for (id, key) in &change.keys {
            ensure!(is_hex(id, 16), "invalid key id");
            let Some(key) = key else {
                ensure!(self.key(id)?.is_some(), "no such key: {id}");
                let mut left = self.grants_of(id)?.into_iter();
                ensure!(
                    left.all(|grant| grants.contains_key(&grant)),
                    "key {id} is deleted before its grants"
                );
                continue;
            };
            key.validate()?;
            let other = self.holder(&key.verifier)?;
            ensure!(
                verifiers.insert(&key.verifier)
                    && other.is_none_or(|holder| change.keys.contains_key(&*holder.id)),
                "two keys with one verifier"
            );
        }
        for grant in &change.writes {
            ensure!(is_key(grant.key()?)?, "no such key: {:?}", grant.user);
            let has = match grants.insert(grant, true) {
                Some(has) => has,
                None => self.has(grant)?,
            };
            ensure!(!has, "granted: {grant:?}");
        }
        Ok(grants)
    }
    /// Whether `change` makes the rows it names of this what they are in `after`.
    pub(crate) fn led_to(&self, change: &Change, after: &Self) -> Result<bool> {
        for (grant, has) in self.accepts(change)? {
            if after.has(grant)? != has {
                return Ok(false);
            }
        }
        for (id, key) in &change.keys {
            if after.key(id)? != *key {
                return Ok(false);
            }
        }
        Ok(true)
    }

    /// Whose `key` is. What can't be looked up is nobody's.
    fn known(&self, key: &Presented) -> Option<Holder> {
        let verifier = key.verifier();
        let known = self.known.lock().unwrap().keys.get(verifier).cloned();
        Some(match known {
            Some(holder) => holder,
            None => {
                let found = self.holder(verifier).unwrap_or_else(|error| {
                    tracing::error!(error = format!("{error:#}"), "key lookup failed");
                    None
                })?;
                // Strangers' are not remembered, so they can't displace others.
                let keys = &mut self.known.lock().unwrap().keys;
                if keys.len() >= REMEMBERED {
                    keys.clear();
                }
                keys.insert(verifier.to_owned(), found.clone());
                found
            }
        })
    }
    /// The id of `key`, if it works now.
    pub fn admits(&self, key: &Presented, now: OffsetDateTime) -> Option<Arc<str>> {
        let holder = self.known(key)?;
        holder.works(now).then_some(holder.id)
    }
    /// When `key` expires, if it does.
    fn expires(&self, key: &Presented) -> Option<OffsetDateTime> {
        OffsetDateTime::parse(&self.known(key)?.expires?, &Rfc3339).ok()
    }
    /// Whether key `id` has `relation` to `object`. What can't be decided is refused.
    pub fn allows(&self, id: &str, relation: &'static str, object: &str) -> bool {
        let question = (id.to_owned(), relation, object.to_owned());
        if let Some(known) = self.known.lock().unwrap().decisions.get(&question) {
            return *known;
        }
        let request = json!({
            "tuple_key": { "user": format!("key:{id}"), "relation": relation, "object": object },
        });
        let answer = self.check(&request);
        let allowed = answer["allowed"] == json!(true);
        if answer.get("allowed").is_none() {
            tracing::error!(%answer, relation, object, "authorization check failed");
        } else {
            let decisions = &mut self.known.lock().unwrap().decisions;
            if decisions.len() >= REMEMBERED {
                decisions.clear();
            }
            decisions.insert(question, allowed);
        }
        allowed
    }
    /// Answer an OpenFGA `Check`.
    pub fn check(&self, request: &Value) -> Value {
        FGA.check(
            self,
            FIXED,
            named(request).to_string().as_bytes(),
            Semantics::Canonical,
        )
    }
    /// What an OpenFGA `Write` would change, or OpenFGA's error.
    pub fn plan(&self, request: &Value) -> Result<Change, Value> {
        let draft = Planned {
            base: self,
            change: RefCell::default(),
        };
        let answer = FGA.write(&draft, FIXED, named(request).to_string().as_bytes());
        match answer == json!({}) {
            true => Ok(draft.change.into_inner()),
            false => Err(answer),
        }
    }
}

/// `request` with the one model that it means if it names none.
fn named(request: &Value) -> Value {
    let mut request = request.clone();
    let unnamed = |id: Option<&Value>| id.is_none_or(|id| id.is_null() || id == "");
    if unnamed(request.get(MODEL_ID))
        && let Some(fields) = request.as_object_mut()
    {
        fields.insert(MODEL_ID.into(), FIXED.into());
    }
    request
}
/// What a user has, by object and then relation.
fn to(user: &str) -> Result<Scan> {
    Ok(Scan::of("grants", "user object relation")?.with(texts([user])))
}
impl Read for Directory {
    fn get(&self, of: &str, key: &[Cell]) -> Result<Option<Record>> {
        let rows = self.rows.as_ref();
        rows.map_or(Ok(None), |rows| rows.get(of, key))
    }
    fn first(&self, scan: &Scan, limit: usize) -> Result<Vec<Record>> {
        let rows = self.rows.as_ref();
        rows.map_or(Ok(vec![]), |rows| rows.first(scan, limit))
    }
}
fn implicit(object: &str, relation: &str) -> bool {
    relation == "datashed" && object.starts_with("flow:")
}
type Stored<T> = Result<T, String>;
/// Values are conditions, and no grant has one.
impl Store for Directory {
    fn tuple(&self, _: &str, object: &str, relation: &str, user: &str) -> Stored<Option<Vec<u8>>> {
        let found = if implicit(object, relation) {
            user == DATASHED
        } else {
            let grant = Grant {
                object: object.into(),
                relation: relation.into(),
                user: user.into(),
            };
            self.has(&grant).map_err(|error| format!("{error:#}"))?
        };
        Ok(found.then(Vec::new))
    }
    /// The evaluator asks this for users that are objects or usersets, and grants are
    /// only ever to keys.
    fn tuples(&self, _: &str, object: &str, relation: &str) -> Stored<Vec<(String, Vec<u8>)>> {
        if implicit(object, relation) {
            return Ok(vec![(DATASHED.into(), vec![])]);
        }
        Ok(vec![])
    }
    fn model(&self, _: &str, id: &str) -> Stored<Option<Vec<u8>>> {
        Ok((id == FIXED).then(|| MODEL_BYTES.clone()))
    }
    fn latest_model(&self, _: &str) -> Stored<Option<(String, Vec<u8>)>> {
        Ok(Some((FIXED.into(), MODEL_BYTES.clone())))
    }
}

/// Records what a `Write` would do. It reads all it needs before it does any.
struct Planned<'a> {
    base: &'a Directory,
    change: RefCell<Change>,
}
impl Store for Planned<'_> {
    fn tuple(
        &self,
        store: &str,
        object: &str,
        relation: &str,
        user: &str,
    ) -> Stored<Option<Vec<u8>>> {
        self.base.tuple(store, object, relation, user)
    }
    fn tuples(&self, store: &str, object: &str, relation: &str) -> Stored<Vec<(String, Vec<u8>)>> {
        self.base.tuples(store, object, relation)
    }
    fn model(&self, store: &str, id: &str) -> Stored<Option<Vec<u8>>> {
        self.base.model(store, id)
    }
    fn latest_model(&self, store: &str) -> Stored<Option<(String, Vec<u8>)>> {
        self.base.latest_model(store)
    }
}
impl StoreMut for Planned<'_> {
    fn put_tuple(
        &self,
        _: &str,
        object: &str,
        relation: &str,
        user: &str,
        condition: &[u8],
    ) -> Stored<()> {
        if !condition.is_empty() {
            return Err("conditions are not supported".into());
        }
        self.change.borrow_mut().writes.push(Grant {
            object: object.into(),
            relation: relation.into(),
            user: user.into(),
        });
        Ok(())
    }
    fn delete_tuple(&self, _: &str, object: &str, relation: &str, user: &str) -> Stored<()> {
        self.change.borrow_mut().deletes.push(Grant {
            object: object.into(),
            relation: relation.into(),
            user: user.into(),
        });
        Ok(())
    }
    fn put_model(&self, _: &str, _: &str, _: &[u8]) -> Stored<()> {
        Err("the model is fixed".into())
    }
}

/// Make a change that has been checked.
pub(crate) fn store(draft: &mut Draft<impl Read>, change: &Change) -> Result<()> {
    for deleted in &change.deletes {
        draft.delete(&Record::new("grants", deleted.place())?)?;
    }
    for (id, key) in &change.keys {
        match key {
            Some(key) => draft.put(key.record(id)?)?,
            None => draft.delete(&Record::new("api_keys", texts([id]))?)?,
        }
    }
    for written in &change.writes {
        draft.put(Record::new("grants", written.place())?)?;
    }
    Ok(())
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Refusal {
    Unauthenticated,
    Forbidden,
}
impl Refusal {
    pub fn code(self) -> &'static str {
        match self {
            Self::Unauthenticated => "unauthenticated",
            Self::Forbidden => "forbidden",
        }
    }
    pub fn message(self) -> &'static str {
        match self {
            Self::Unauthenticated => "present an API key that works",
            Self::Forbidden => "this API key has no grant for that",
        }
    }
}

/// How a server decides who may do what.
#[derive(Clone, Default)]
pub struct Gate {
    root: Option<Presented>,
}
impl Gate {
    /// `root` is the first administrator's key.
    pub fn new(root: Option<&str>) -> Result<Self> {
        ensure!(
            root.is_none_or(|key| key.chars().count() >= 32),
            "BASINSYNC_ADMIN_KEY must have at least 32 characters"
        );
        Ok(Self {
            root: root.map(Presented::new),
        })
    }
    /// Whether requests need a key.
    pub fn on(&self, auth: &Directory) -> bool {
        self.root.is_some() || auth.rows.is_some()
    }
    /// Whether `key` is one that works.
    pub fn admits(&self, auth: &Directory, key: Option<&Presented>) -> bool {
        !self.on(auth)
            || key.is_some_and(|key| {
                self.root.as_ref() == Some(key)
                    || auth.admits(key, OffsetDateTime::now_utc()).is_some()
            })
    }
    /// Decide whether `key` has each relation to its object.
    pub fn decide<'a>(
        &self,
        auth: &Directory,
        key: Option<&Presented>,
        needs: impl IntoIterator<Item = (&'static str, &'a str)>,
    ) -> Result<(), Refusal> {
        let Some(id) = self.holder(auth, key)? else {
            return Ok(());
        };
        for (relation, object) in needs {
            if !auth.allows(&id, relation, object) {
                return Err(Refusal::Forbidden);
            }
        }
        Ok(())
    }
    /// Decide whether `key` is a reader of anything.
    pub fn reads(&self, auth: &Directory, key: Option<&Presented>) -> Result<(), Refusal> {
        let Some(id) = self.holder(auth, key)? else {
            return Ok(());
        };
        let reads = auth.reads(&id).unwrap_or_else(|error| {
            tracing::error!(error = format!("{error:#}"), "grant lookup failed");
            false
        });
        reads.then_some(()).ok_or(Refusal::Forbidden)
    }
    /// Whose grants decide for `key`, or none if it may do everything.
    fn holder(
        &self,
        auth: &Directory,
        key: Option<&Presented>,
    ) -> Result<Option<Arc<str>>, Refusal> {
        if !self.on(auth) {
            return Ok(None);
        }
        let key = key.ok_or(Refusal::Unauthenticated)?;
        if self.root.as_ref() == Some(key) {
            return Ok(None);
        }
        let id = auth.admits(key, OffsetDateTime::now_utc());
        Ok(Some(id.ok_or(Refusal::Unauthenticated)?))
    }
    /// How long `key` has before it expires, if it does. Until then, only a change to
    /// `auth` changes what `decide` says.
    pub fn lasts(&self, auth: &Directory, key: Option<&Presented>) -> Option<std::time::Duration> {
        if !self.on(auth) || self.root.as_ref() == key {
            return None;
        }
        let expires = auth.expires(key?)?;
        // It is over if that is negative.
        Some(
            (expires - OffsetDateTime::now_utc())
                .try_into()
                .unwrap_or_default(),
        )
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use proptest::prelude::*;

    /// The relations that having `relation` gives, on the same object.
    fn implied(relation: &str) -> &'static [&'static str] {
        match relation {
            "admin" => &RELATIONS,
            "writer" => &["writer", "appender", "reader"],
            "appender" => &["appender"],
            "brancher" => &["brancher"],
            _ => &["reader"],
        }
    }
    fn key(id: &str) -> AuthKey {
        AuthKey {
            attributes: BTreeMap::new(),
            disabled: false,
            expires: None,
            name: "key".into(),
            verifier: Presented::new(id).verifier().into(),
        }
    }

    /// What a first change leaves.
    fn after(change: Change) -> Result<Directory> {
        let genesis = turso::State::genesis_schema(ID, SCHEMA)?.writable()?;
        let conn = genesis.connection();
        Directory::open(conn.clone())?.accepts(&change)?;
        turso::rows::decide(ID, conn, |draft| store(draft, &change))?;
        Directory::open(conn.clone())
    }

    proptest! {
        /// A key may do what its own grants give, on the object or on its Datashed.
        #[test]
        fn decisions_follow_the_model(
            granted in prop::collection::btree_set((0..2usize, 0..3usize, 0..RELATIONS.len()), 0..8),
        ) {
            let ids = ["00000000000000aa", "00000000000000bb"];
            let objects = [DATASHED, "flow:a", "flow:b"];
            let granted: Vec<_> = granted
                .into_iter()
                .map(|(id, object, relation)| (ids[id], objects[object], RELATIONS[relation]))
                .collect();
            let writes = granted.iter().map(|(id, object, relation)| Grant {
                object: (*object).into(),
                relation: (*relation).into(),
                user: format!("key:{id}"),
            });
            let change = Change {
                keys: ids.map(|id| (id.to_owned(), Some(key(id)))).into(),
                deletes: vec![],
                writes: writes.collect(),
            };
            let auth = after(change).unwrap();
            let gate = Gate::default();
            for id in ids {
                let reads = granted.iter().any(|(user, _, has)| *user == id && implied(has).contains(&"reader"));
                let expected = if reads { Ok(()) } else { Err(Refusal::Forbidden) };
                prop_assert_eq!(gate.reads(&auth, Some(&Presented::new(id))), expected, "{} reads", id);
                for object in objects {
                    for relation in RELATIONS {
                        let allowed = granted.iter().any(|(user, on, has)| {
                            *user == id
                                && (*on == object || *on == DATASHED)
                                && implied(has).contains(&relation)
                        });
                        let decided = gate.decide(&auth, Some(&Presented::new(id)), [(relation, object)]);
                        let expected = if allowed { Ok(()) } else { Err(Refusal::Forbidden) };
                        prop_assert_eq!(decided, expected, "{} {} {}", id, relation, object);
                    }
                }
            }
            let stranger = Presented::new("other");
            prop_assert_eq!(gate.decide(&auth, Some(&stranger), []), Err(Refusal::Unauthenticated));
            prop_assert_eq!(gate.reads(&auth, Some(&stranger)), Err(Refusal::Unauthenticated));
        }
    }

    /// A page of grants has those that match and come after a place, whether or not that is a grant.
    #[test]
    fn pages_have_what_matches() {
        let grant = |(object, relation, user): (usize, usize, usize)| Grant {
            object: [DATASHED, "flow:a", "flow:a1", "flow:b"][object].into(),
            relation: RELATIONS[relation].into(),
            user: format!("key:{user:016x}"),
        };
        let one = || (0..4usize, 0..RELATIONS.len(), 0..3usize).prop_map(grant);
        // An object or a type of it, a relation, and a user, or any.
        let filter = (one(), 0..3usize, any::<bool>(), any::<bool>()).prop_map(
            |(grant, object, relation, user)| Filter {
                object: match object {
                    0 => String::new(),
                    1 => format!("{}:", grant.object.split_once(':').unwrap().0),
                    _ => grant.object,
                },
                relation: if relation {
                    grant.relation
                } else {
                    String::new()
                },
                user: if user { grant.user } else { String::new() },
            },
        );
        let asked = (filter, prop::option::of(one()), 0..8usize);
        let asked = prop::collection::vec(asked, 32);
        let granted = prop::collection::btree_set(one(), 0..24);
        let cases = std::env::var("PROPTEST_CASES").ok();
        let cases = cases.and_then(|cases| cases.parse().ok()).unwrap_or(32);
        proptest!(ProptestConfig::with_cases(cases), |(granted in granted, asked in asked)| {
            let keys = (0..3).map(|n| format!("{n:016x}"));
            let directory = after(Change {
                keys: keys.map(|id| (id.clone(), Some(key(&id)))).collect(),
                deletes: vec![],
                writes: granted.iter().cloned().collect(),
            });
            let directory = directory.unwrap();
            for (filter, after, limit) in asked {
                let matches = |grant: &&Grant| {
                    let Filter { object, relation, user } = &filter;
                    (object.is_empty() || grant.object == *object
                        || object.ends_with(':') && grant.object.starts_with(object))
                        && (relation.is_empty() || grant.relation == *relation)
                        && (user.is_empty() || grant.user == *user)
                        && after.as_ref().is_none_or(|after| *grant > after)
                };
                let wanted: Vec<_> = granted.iter().filter(matches).take(limit).cloned().collect();
                let found = directory.grants_like(&filter, after.as_ref(), limit).unwrap();
                prop_assert_eq!(found, wanted);
            }
        });
    }

    /// Whatever breaks a rule changes nothing.
    #[test]
    fn invalid_changes_are_refused() -> Result<()> {
        let id = "00000000000000aa".to_owned();
        let grant = |object: &str, relation: &str, user: &str| Grant {
            object: object.into(),
            relation: relation.into(),
            user: user.into(),
        };
        let own = format!("key:{id}");
        let held = grant("flow:a", "writer", &own);
        let has = Change {
            keys: BTreeMap::from([(id.clone(), Some(key(&id)))]),
            deletes: vec![],
            writes: vec![held.clone()],
        };
        let directory = after(has)?;
        let keyed = |id: &str, key: Option<AuthKey>| Change {
            keys: BTreeMap::from([(id.into(), key)]),
            ..Default::default()
        };
        let written = |grant| Change {
            writes: vec![grant],
            ..Default::default()
        };
        let but = |edit: &dyn Fn(&mut AuthKey)| {
            let mut key = key(&id);
            edit(&mut key);
            keyed(&id, Some(key))
        };
        let refused = [
            Change::default(),
            written(held.clone()),
            written(grant("flow:a", "writer", "key:00000000000000bb")),
            written(grant("flow:a", "writer", "datashed:default")),
            written(grant("flow:a", "owner", &own)),
            written(grant("flow:a", "datashed", DATASHED)),
            written(grant("flow:A", "writer", &own)),
            written(grant("datashed:other", "writer", &own)),
            Change {
                deletes: vec![grant("flow:b", "writer", &own)],
                ..Default::default()
            },
            // Its grant would be left.
            keyed(&id, None),
            keyed("00000000000000bb", None),
            keyed("00000000000000bb", Some(key(&id))),
            keyed("bb", Some(key("bb"))),
            but(&|key| key.name = String::new()),
            but(&|key| key.name = "é".repeat(129)),
            but(&|key| key.expires = Some("tomorrow".into())),
            but(&|key| key.attributes = BTreeMap::from([("a".into(), "é".repeat(257))])),
            but(&|key| {
                key.attributes = (0..33).map(|n| (n.to_string(), String::new())).collect();
            }),
        ];
        for change in refused {
            assert!(directory.accepts(&change).is_err(), "{change:?}");
        }
        let longest = but(&|key| {
            key.name = "é".repeat(128);
            key.attributes = (0..32)
                .map(|n| (format!("{n:0>256}"), "é".repeat(256)))
                .collect();
        });
        let last = Change {
            keys: BTreeMap::from([(id.clone(), None)]),
            deletes: vec![held],
            writes: vec![],
        };
        for change in [longest, last] {
            directory.accepts(&change)?;
        }
        Ok(())
    }
}
