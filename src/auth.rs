//! Who may do what: API keys, their grants, and the numbered changes to both.
//!
//! A [`Directory`] is what a prefix of the changes leaves. The Basin journals each
//! change before the Jet does, but it takes effect in the Jet first, so an [`Auth`]
//! holds both the changes in effect and those only journaled.
use crate::{event, flexbuffer, reservoir::Reservoir, turso};
use anyhow::{Context, Result, ensure};
use atomicfga_check::{
    Semantics,
    api::Fga,
    store::{Store, StoreMut},
};
use bytes::Bytes;
use num_bigint::BigUint;
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use std::{
    cell::RefCell,
    collections::{BTreeMap, HashMap},
    sync::{Arc, LazyLock, Mutex},
};
use time::{OffsetDateTime, format_description::well_known::Rfc3339};
use tokio::sync::watch;
use turso_core::{Connection, Row, Statement, Value as Cell};

pub const ID: &str = "auth.turso";
pub const COMMAND: &str = "sts/0/databasin/authintent";
/// The most grants one change may write or delete.
pub const MAX_GRANTS: usize = 100;
/// The one store and authorization model, by the ULID they share.
pub const FIXED: &str = "00000000000000000000000001";
const MODEL_ID: &str = "authorization_model_id";
/// The bucket's Datashed, which has every Flow.
pub const DATASHED: &str = "datashed:default";
/// The Basin's changes that are not in effect, in a file of its leader's own.
pub(crate) const PREVIEW: &str = "auth-preview.turso";
/// Keys, and decisions, to remember for each version.
const REMEMBERED: usize = 1 << 14;

/// Each Reservoir's own copy.
pub fn schema(reservoir: Reservoir) -> String {
    let owner = reservoir.name();
    format!(
        "CREATE TABLE {owner} (id INTEGER PRIMARY KEY CHECK (id = 1), milestone TEXT NOT NULL); INSERT INTO {owner} VALUES (1, '0'); CREATE TABLE auth_state (id INTEGER PRIMARY KEY CHECK (id = 1), number INTEGER NOT NULL); CREATE TABLE api_keys (id TEXT PRIMARY KEY NOT NULL, verifier TEXT NOT NULL UNIQUE, name TEXT NOT NULL, attributes TEXT NOT NULL, expires TEXT, disabled INTEGER NOT NULL); CREATE TABLE grants (object TEXT NOT NULL, relation TEXT NOT NULL, user TEXT NOT NULL, PRIMARY KEY (object, relation, user)); CREATE INDEX grants_by_user ON grants (user, object, relation); INSERT INTO auth_state VALUES (1, 0);"
    )
}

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
    let mut related = keys(&["writer", "appender", "reader"]);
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
                    "writer": union(&[own("admin")]),
                    "appender": union(&[own("writer")]),
                    "reader": union(&[own("writer")]),
                },
                "metadata": { "relations": keys(&["admin", "writer", "appender", "reader"]) },
            },
            {
                "type": "flow",
                "relations": {
                    "datashed": { "this": {} },
                    "writer": union(&[from("writer")]),
                    "appender": union(&[own("writer"), from("appender")]),
                    "reader": union(&[own("writer"), from("reader")]),
                },
                "metadata": { "relations": related },
            },
        ],
    })
});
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
        let relations: &[&str] = match self.object.strip_prefix("flow:") {
            Some(flow) => {
                event::valid_flow(flow)?;
                &["writer", "appender", "reader"]
            }
            None => {
                ensure!(self.object == DATASHED, "no such object: {:?}", self.object);
                &["admin", "writer", "appender", "reader"]
            }
        };
        ensure!(
            relations.contains(&self.relation.as_str()),
            "{:?} has no relation {:?} to grant",
            self.object,
            self.relation
        );
        let id = self.user.strip_prefix("key:");
        id.filter(|id| is_hex(id, 16))
            .with_context(|| format!("not a key: {:?}", self.user))
    }
}

/// One numbered change, whose exact bytes both Timelines carry.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Intent {
    pub number: u64,
    pub change: Change,
    bytes: Bytes,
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
    number: u64,
    writes: Vec<Triple>,
}
impl Intent {
    pub fn new(number: u64, change: Change) -> Result<Self> {
        let triples = |grants: &[Grant]| {
            let grants = grants.iter().cloned();
            grants.map(|g| (g.object, g.relation, g.user)).collect()
        };
        let wire = Wire {
            deletes: triples(&change.deletes),
            keys: change.keys.clone(),
            number,
            writes: triples(&change.writes),
        };
        let bytes = flexbuffer::command(COMMAND, &wire, &[])?.into();
        Ok(Self {
            number,
            change,
            bytes,
        })
    }
    pub fn decode(bytes: impl Into<Bytes>) -> Result<Self> {
        let bytes = bytes.into();
        let query = event::tuple(&bytes)?;
        ensure!(query.index(2)?.get_str()? == COMMAND, "not an authintent");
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
            number: wire.number,
            change: Change {
                keys: wire.keys,
                deletes: grants(wire.deletes),
                writes: grants(wire.writes),
            },
            bytes,
        })
    }
    pub fn bytes(&self) -> &Bytes {
        &self.bytes
    }
}

/// One version of the rows in `auth.turso` or in a preview of it, read as needed.
struct Rows {
    conn: Arc<Connection>,
    prepared: Mutex<HashMap<String, Statement>>,
}
impl Rows {
    fn select<T>(
        &self,
        sql: &str,
        values: impl IntoIterator<Item = Cell>,
        mut read: impl FnMut(&Row) -> Result<T>,
    ) -> Result<Vec<T>> {
        let mut prepared = self.prepared.lock().unwrap();
        // One that fails is prepared anew.
        let mut statement = match prepared.remove(sql) {
            Some(statement) => statement,
            None => self.conn.prepare(sql)?,
        };
        for (index, value) in values.into_iter().enumerate() {
            statement.bind_at((index + 1).try_into()?, value)?;
        }
        let (mut found, mut failed) = (vec![], None);
        statement.run_with_row_callback(|row| {
            match read(row) {
                Ok(value) => found.push(value),
                Err(error) => failed = Some(error),
            }
            Ok(())
        })?;
        statement.reset()?;
        prepared.insert(sql.to_owned(), statement);
        failed.map_or(Ok(found), Err)
    }
}
fn read_key(row: &Row) -> Result<(String, AuthKey)> {
    let key = AuthKey {
        verifier: row.get(1)?,
        name: row.get(2)?,
        attributes: serde_json::from_str(&row.get::<String>(3)?)?,
        expires: optional(row, 4)?,
        disabled: row.get::<i64>(5)? != 0,
    };
    Ok((row.get(0)?, key))
}
fn read_grant(row: &Row) -> Result<Grant> {
    Ok(Grant {
        object: row.get(0)?,
        relation: row.get(1)?,
        user: row.get(2)?,
    })
}
fn optional(row: &Row, index: usize) -> Result<Option<String>> {
    Ok(match row.get_value(index) {
        Cell::Null => None,
        _ => Some(row.get(index)?),
    })
}

#[derive(Default)]
struct Known {
    keys: HashMap<String, Holder>,
    decisions: HashMap<(String, &'static str, String), bool>,
}

/// Which grants to list. What is empty matches all.
#[derive(Default)]
pub struct Filter {
    /// An object, or a type with its colon.
    pub object: String,
    pub relation: String,
    pub user: String,
}

/// What the changes through `number` leave.
#[derive(Default)]
pub struct Directory {
    pub number: u64,
    /// The last of its Reservoir's Milestones to change it.
    pub milestone: BigUint,
    /// None before a first change.
    rows: Option<Rows>,
    known: Mutex<Known>,
}
impl std::fmt::Debug for Directory {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "Directory({} at {})", self.number, self.milestone)
    }
}
impl Directory {
    /// The state that `conn` sees, which only this changes, if anything.
    pub(crate) fn open(conn: Arc<Connection>) -> Result<Self> {
        let owner = turso::owner(&conn)?.name();
        let rows = Rows {
            conn,
            prepared: Mutex::default(),
        };
        let state = rows.select(
            &format!("SELECT number, milestone FROM auth_state JOIN {owner} USING (id)"),
            [],
            |row| Ok((row.get::<i64>(0)?, row.get::<String>(1)?)),
        )?;
        let [(number, milestone)] = &state[..] else {
            anyhow::bail!("invalid auth state");
        };
        Ok(Self {
            number: u64::try_from(*number)?,
            milestone: milestone.parse()?,
            rows: Some(rows),
            known: Mutex::default(),
        })
    }
    fn select<T>(
        &self,
        sql: &str,
        values: impl IntoIterator<Item = Cell>,
        read: impl FnMut(&Row) -> Result<T>,
    ) -> Result<Vec<T>> {
        let rows = self.rows.as_ref();
        rows.map_or(Ok(vec![]), |rows| rows.select(sql, values, read))
    }
    /// Every key, by id.
    pub fn keys(&self) -> Result<Vec<(String, AuthKey)>> {
        let sql =
            "SELECT id, verifier, name, attributes, expires, disabled FROM api_keys ORDER BY id";
        self.select(sql, [], read_key)
    }
    pub fn key(&self, id: &str) -> Result<Option<AuthKey>> {
        let sql =
            "SELECT id, verifier, name, attributes, expires, disabled FROM api_keys WHERE id = ?1";
        let found = self.select(sql, [text(id)], read_key)?;
        Ok(found.into_iter().next().map(|(_, key)| key))
    }
    fn holder(&self, verifier: &str) -> Result<Option<Holder>> {
        let sql = "SELECT id, expires, disabled FROM api_keys WHERE verifier = ?1";
        let found = self.select(sql, [text(verifier)], |row| {
            Ok(Holder {
                id: row.get::<String>(0)?.into(),
                expires: optional(row, 1)?,
                disabled: row.get::<i64>(2)? != 0,
            })
        })?;
        Ok(found.into_iter().next())
    }
    fn has(&self, grant: &Grant) -> Result<bool> {
        let sql = "SELECT object, relation, user FROM grants WHERE object = ?1 AND relation = ?2 AND user = ?3";
        let found = self.select(sql, triple(grant), read_grant)?;
        Ok(!found.is_empty())
    }
    /// Every grant, in order.
    pub fn grants(&self) -> Result<Vec<Grant>> {
        self.grants_like(&Filter::default(), None, usize::MAX >> 1)
    }
    /// Those of key `id`, in order.
    pub fn grants_of(&self, id: &str) -> Result<Vec<Grant>> {
        let sql =
            "SELECT object, relation, user FROM grants WHERE user = ?1 ORDER BY object, relation";
        self.select(sql, [text(&format!("key:{id}"))], read_grant)
    }
    /// The first `limit` that match and come after one, in order.
    pub fn grants_like(
        &self,
        filter: &Filter,
        after: Option<&Grant>,
        limit: usize,
    ) -> Result<Vec<Grant>> {
        let mut values = vec![];
        let mut sql = "SELECT object, relation, user FROM grants WHERE 1".to_owned();
        let mut and = |terms: &str, given: &[&str]| {
            let mut terms = terms.to_owned();
            for value in given {
                values.push(text(value));
                terms = terms.replacen("??", &format!("?{}", values.len()), 1);
            }
            sql.push_str(&terms);
        };
        if let Some(kind) = filter.object.strip_suffix(':') {
            and(" AND object >= ??", &[&filter.object]);
            and(" AND object < ??", &[&format!("{kind};")]);
        } else if !filter.object.is_empty() {
            and(" AND object = ??", &[&filter.object]);
        }
        if !filter.relation.is_empty() {
            and(" AND relation = ??", &[&filter.relation]);
        }
        if !filter.user.is_empty() {
            and(" AND user = ??", &[&filter.user]);
        }
        if let Some(Grant {
            object,
            relation,
            user,
        }) = after
        {
            and(
                " AND object >= ?? AND (object > ?? OR relation > ?? OR (relation = ?? AND user > ??))",
                &[object, object, relation, relation, user],
            );
        }
        sql.push_str(&format!(" ORDER BY object, relation, user LIMIT {limit}"));
        self.select(&sql, values, read_grant)
    }

    pub(crate) fn is_empty(&self) -> Result<bool> {
        let nothing = Filter::default();
        Ok(self.number == 0
            && self.milestone == BigUint::ZERO
            && self.keys()?.is_empty()
            && self.grants_like(&nothing, None, 1)?.is_empty())
    }

    /// Why `change` can't be made next, if it can't.
    pub fn accepts(&self, change: &Change) -> Result<()> {
        Ahead::of(self).add(change)
    }

    /// The id of `key`, if it works now. What can't be looked up is refused.
    pub fn admits(&self, key: &Presented, now: OffsetDateTime) -> Option<Arc<str>> {
        let verifier = key.verifier();
        let known = self.known.lock().unwrap().keys.get(verifier).cloned();
        let holder = match known {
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
        };
        holder.works(now).then_some(holder.id)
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
        let draft = Draft {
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

/// A version with changes that follow it, by the rows they name.
pub(crate) struct Ahead<'a> {
    base: &'a Directory,
    number: u64,
    keys: BTreeMap<String, Option<AuthKey>>,
    verifiers: HashMap<String, String>,
    grants: BTreeMap<Grant, bool>,
}
impl<'a> Ahead<'a> {
    pub(crate) fn of(base: &'a Directory) -> Self {
        Self {
            base,
            number: base.number,
            keys: BTreeMap::new(),
            verifiers: HashMap::new(),
            grants: BTreeMap::new(),
        }
    }
    fn is_key(&self, id: &str) -> Result<bool> {
        Ok(match self.keys.get(id) {
            Some(key) => key.is_some(),
            None => self.base.key(id)?.is_some(),
        })
    }
    fn has(&self, grant: &Grant) -> Result<bool> {
        match self.grants.get(grant) {
            Some(has) => Ok(*has),
            None => self.base.has(grant),
        }
    }
    /// The other key that has this verifier.
    fn rival(&self, id: &str, verifier: &str) -> Result<bool> {
        if let Some(holder) = self.verifiers.get(verifier) {
            return Ok(holder != id);
        }
        let holder = self.base.holder(verifier)?;
        Ok(holder.is_some_and(|holder| *holder.id != *id && !self.keys.contains_key(&*holder.id)))
    }
    fn add(&mut self, change: &Change) -> Result<()> {
        ensure!(!change.is_empty(), "an empty change");
        for grant in &change.deletes {
            ensure!(self.has(grant)?, "no such grant: {grant:?}");
            self.grants.insert(grant.clone(), false);
        }
        for (id, key) in &change.keys {
            ensure!(is_hex(id, 16), "invalid key id");
            if let Some(key) = key {
                key.validate()?;
                ensure!(
                    !self.rival(id, &key.verifier)?,
                    "two keys with one verifier"
                );
            } else {
                ensure!(self.is_key(id)?, "no such key: {id}");
            }
            if let Some(Some(old)) = self.keys.insert(id.clone(), key.clone()) {
                self.verifiers.remove(&old.verifier);
            }
            if let Some(key) = key {
                self.verifiers.insert(key.verifier.clone(), id.clone());
            }
        }
        for grant in &change.writes {
            ensure!(self.is_key(grant.key()?)?, "no such key: {:?}", grant.user);
            ensure!(!self.has(grant)?, "granted: {grant:?}");
            self.grants.insert(grant.clone(), true);
        }
        for (id, _) in change.keys.iter().filter(|(_, key)| key.is_none()) {
            let user = format!("key:{id}");
            let mut left = self.grants.iter().filter(|(_, has)| **has);
            let mut before = self.base.grants_of(id)?.into_iter();
            ensure!(
                left.all(|(grant, _)| grant.user != user)
                    && before.all(|grant| self.grants.get(&grant) == Some(&false)),
                "key {id} is deleted before its grants"
            );
        }
        Ok(())
    }
    pub(crate) fn follow(&mut self, intents: &[Intent]) -> Result<()> {
        for intent in intents {
            ensure!(
                intent.number == self.number + 1,
                "authintent {} does not follow {}",
                intent.number,
                self.number
            );
            self.add(&intent.change)?;
            self.number = intent.number;
        }
        Ok(())
    }
    /// Whether `after` has the rows that these changes name as they leave them.
    pub(crate) fn led_to(&self, after: &Directory) -> Result<bool> {
        if after.number != self.number {
            return Ok(false);
        }
        for (id, key) in &self.keys {
            if after.key(id)? != *key {
                return Ok(false);
            }
        }
        for (grant, has) in &self.grants {
            if after.has(grant)? != *has {
                return Ok(false);
            }
        }
        Ok(true)
    }
}

/// A branch of `auth.turso` with the Basin's intents that are not in effect applied, for
/// its leader to check changes against. It can always be made again.
pub struct Preview {
    branch: turso::Branch,
    directory: Arc<Directory>,
}
impl Preview {
    /// From a version of `auth.turso`, or of an earlier preview.
    pub(crate) fn of(view: Arc<turso::cow::View>) -> Result<Self> {
        Ok(Self {
            directory: Arc::new(Directory::open(view.connect()?)?),
            branch: turso::Branch::of(view, PREVIEW)?,
        })
    }
    /// Apply intents that have been checked. If that fails, go back to a savepoint.
    pub(crate) fn add(&mut self, intents: &[Intent]) -> Result<()> {
        self.branch.transaction(|conn| store(conn, intents))?;
        self.directory = Arc::new(Directory::open(self.savepoint()?.connect()?)?);
        Ok(())
    }
    pub(crate) fn savepoint(&self) -> Result<Arc<turso::cow::View>> {
        self.branch.snapshot()
    }
    pub(crate) fn directory(&self) -> &Arc<Directory> {
        &self.directory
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
struct Draft<'a> {
    base: &'a Directory,
    change: RefCell<Change>,
}
impl Store for Draft<'_> {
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
impl StoreMut for Draft<'_> {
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

/// Bind text, or null, in order from the first parameter, and run.
fn run(conn: &Arc<Connection>, sql: &str, values: impl IntoIterator<Item = Cell>) -> Result<()> {
    let mut statement = conn.prepare(sql)?;
    for (index, value) in values.into_iter().enumerate() {
        statement.bind_at((index + 1).try_into()?, value)?;
    }
    statement.run_ignore_rows()?;
    Ok(())
}
fn text(text: &str) -> Cell {
    Cell::build_text(text.to_owned())
}

fn triple(grant: &Grant) -> [Cell; 3] {
    [&grant.object, &grant.relation, &grant.user].map(|part| text(part))
}

/// Make `intents` in `auth.turso`. Each must already have been checked.
pub(crate) fn store(conn: &Arc<Connection>, intents: &[Intent]) -> Result<()> {
    for intent in intents {
        for deleted in &intent.change.deletes {
            run(
                conn,
                "DELETE FROM grants WHERE object = ?1 AND relation = ?2 AND user = ?3",
                triple(deleted),
            )?;
        }
        for (id, key) in &intent.change.keys {
            run(conn, "DELETE FROM api_keys WHERE id = ?1", [text(id)])?;
            let Some(key) = key else { continue };
            run(
                conn,
                "INSERT INTO api_keys (id, verifier, name, attributes, expires, disabled) VALUES (?1, ?2, ?3, ?4, ?5, ?6)",
                [
                    text(id),
                    text(&key.verifier),
                    text(&key.name),
                    text(&serde_json::to_string(&key.attributes)?),
                    key.expires.as_deref().map_or(Cell::Null, text),
                    Cell::from_i64(key.disabled.into()),
                ],
            )?;
        }
        for written in &intent.change.writes {
            run(
                conn,
                "INSERT INTO grants (object, relation, user) VALUES (?1, ?2, ?3)",
                triple(written),
            )?;
        }
        run(
            conn,
            "UPDATE auth_state SET number = ?1 WHERE id = 1",
            [Cell::from_i64(intent.number.try_into()?)],
        )?;
    }
    Ok(())
}

/// Record `intents` in the Basin's `authintents`, not yet confirmed.
pub(crate) fn journal(conn: &Arc<Connection>, intents: &[Intent]) -> Result<()> {
    for intent in intents {
        run(
            conn,
            "INSERT INTO authintents (number, command) VALUES (?1, ?2)",
            [
                Cell::from_i64(intent.number.try_into()?),
                Cell::from_blob(intent.bytes.to_vec()),
            ],
        )?;
    }
    Ok(())
}
/// Record which Jet Milestone had the intents through `number`.
pub(crate) fn confirm(conn: &Arc<Connection>, number: u64, milestone: &str) -> Result<()> {
    run(
        conn,
        "UPDATE authintents SET confirmed = ?1 WHERE confirmed IS NULL AND number <= ?2",
        [text(milestone), Cell::from_i64(number.try_into()?)],
    )
}
/// The Basin's intents after `number`, confirmed or not, up to `limit`.
pub(crate) fn intents(conn: &Arc<Connection>, number: u64, limit: usize) -> Result<Vec<Intent>> {
    select_intents(conn, &format!("number > {number}"), limit)
}
/// Those not confirmed.
pub(crate) fn pending(conn: &Arc<Connection>, number: u64, limit: usize) -> Result<Vec<Intent>> {
    let which = format!("number > {number} AND confirmed IS NULL");
    select_intents(conn, &which, limit)
}
/// Those confirmed.
pub(crate) fn confirmed(conn: &Arc<Connection>, number: u64) -> Result<Vec<Intent>> {
    let which = format!("number > {number} AND confirmed IS NOT NULL");
    select_intents(conn, &which, usize::MAX >> 1)
}
fn select_intents(conn: &Arc<Connection>, which: &str, limit: usize) -> Result<Vec<Intent>> {
    let mut intents = vec![];
    let sql = format!(
        "SELECT command, number FROM authintents WHERE {which} ORDER BY number LIMIT {limit}"
    );
    turso::rows(conn, &sql, |row| {
        let Cell::Blob(command) = row.get_value(0) else {
            anyhow::bail!("an authintent that is no blob");
        };
        let intent = Intent::decode(command.to_vec())?;
        ensure!(
            i64::try_from(intent.number)? == row.get::<i64>(1)?,
            "misnumbered authintent"
        );
        intents.push(intent);
        Ok(())
    })?;
    Ok(intents)
}
/// The number of the last intent, none after `effect` being confirmed or missing.
fn last_intent(conn: &Arc<Connection>, effect: u64) -> Result<u64> {
    let mut last = effect;
    let sql = format!(
        "SELECT number, confirmed FROM authintents WHERE number > {effect} ORDER BY number"
    );
    turso::rows(conn, &sql, |row| {
        last += 1;
        ensure!(
            i64::try_from(last)? == row.get::<i64>(0)? && optional(row, 1)?.is_none(),
            "an authintent is missing, or confirmed but not in effect"
        );
        Ok(())
    })?;
    Ok(last)
}

/// What a Reservoir's prefix says of who may do what.
#[derive(Clone, Debug, Default)]
pub struct Auth {
    /// What requests are decided by.
    pub effect: Arc<Directory>,
    /// The Basin's last intent, though no Jet may be known to have it.
    pub tentative: u64,
}
impl PartialEq for Auth {
    fn eq(&self, other: &Self) -> bool {
        (self.effect.number, self.tentative) == (other.effect.number, other.tentative)
    }
}
impl Eq for Auth {}
impl Auth {
    /// From a Reservoir's databases, where `default` is the Basin's.
    pub(crate) fn load(
        auth: Option<&Arc<Connection>>,
        default: Option<&Arc<Connection>>,
    ) -> Result<Self> {
        let effect = auth.map(|conn| Directory::open(conn.clone())).transpose()?;
        let effect = Arc::new(effect.unwrap_or_default());
        let mut tentative = effect.number;
        if let Some(default) = default {
            tentative = last_intent(default, tentative)?;
        }
        Ok(Self { effect, tentative })
    }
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

/// How one Reservoir's server decides who may do what.
#[derive(Clone, Default)]
pub struct Gate {
    root: Option<Presented>,
    /// The Basin half beside a Jet, which may have changes the Jet does not yet.
    basin: Option<watch::Receiver<crate::timeline::Prefix>>,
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
            basin: None,
        })
    }
    pub fn beside(&self, basin: watch::Receiver<crate::timeline::Prefix>) -> Self {
        Self {
            root: self.root.clone(),
            basin: Some(basin),
        }
    }
    /// Whether requests need a key.
    pub fn on(&self, auth: &Auth) -> bool {
        self.root.is_some()
            || auth.tentative > 0
            || (self.basin.as_ref()).is_some_and(|basin| basin.borrow().auth().tentative > 0)
    }
    /// Whether `key` is one that works.
    pub fn admits(&self, auth: &Auth, key: Option<&Presented>) -> bool {
        !self.on(auth)
            || key.is_some_and(|key| {
                self.root.as_ref() == Some(key)
                    || (auth.effect)
                        .admits(key, OffsetDateTime::now_utc())
                        .is_some()
            })
    }
    /// Decide by the changes in effect whether `key` has each relation to its object.
    pub fn decide<'a>(
        &self,
        auth: &Auth,
        key: Option<&Presented>,
        needs: impl IntoIterator<Item = (&'static str, &'a str)>,
    ) -> Result<(), Refusal> {
        if !self.on(auth) {
            return Ok(());
        }
        let key = key.ok_or(Refusal::Unauthenticated)?;
        if self.root.as_ref() == Some(key) {
            return Ok(());
        }
        let id = (auth.effect)
            .admits(key, OffsetDateTime::now_utc())
            .ok_or(Refusal::Unauthenticated)?;
        for (relation, object) in needs {
            if !auth.effect.allows(&id, relation, object) {
                return Err(Refusal::Forbidden);
            }
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use proptest::prelude::*;

    const RELATIONS: [&str; 4] = ["admin", "writer", "appender", "reader"];
    /// The relations that having `relation` gives, on the same object.
    fn implied(relation: &str) -> &'static [&'static str] {
        match relation {
            "admin" => &["admin", "writer", "appender", "reader"],
            "writer" => &["writer", "appender", "reader"],
            "appender" => &["appender"],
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
        let genesis = turso::State::genesis_schema(ID, &schema(Reservoir::Basin))?.writable()?;
        let conn = genesis.connection();
        Directory::open(conn.clone())?.accepts(&change)?;
        store(conn, &[Intent::new(1, change)?])?;
        Directory::open(conn.clone())
    }

    proptest! {
        /// A key may do what its own grants give, on the object or on its Datashed.
        #[test]
        fn decisions_follow_the_model(
            granted in prop::collection::btree_set((0..2usize, 0..3usize, 0..4usize), 0..8),
        ) {
            let ids = ["00000000000000aa", "00000000000000bb"];
            let objects = [DATASHED, "flow:a", "flow:b"];
            let granted: Vec<_> = granted
                .into_iter()
                .map(|(id, object, relation)| (ids[id], objects[object], RELATIONS[relation]))
                .filter(|(_, object, relation)| *object == DATASHED || *relation != "admin")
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
            let effect = Arc::new(after(change).unwrap());
            let auth = Auth { effect, tentative: 1 };
            let gate = Gate::default();
            for id in ids {
                for object in objects {
                    for relation in RELATIONS {
                        if object != DATASHED && relation == "admin" {
                            continue;
                        }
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
        }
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
            written(grant("flow:a", "admin", &own)),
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
