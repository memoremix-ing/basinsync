//! What an event changes, as rows and schemas that any engine can take: `ingestrows`.
//!
//! In memory, collections and fields are known by their ids. An event has their names.
use crate::flexbuffer::Extension;
use anyhow::{Context, Result, bail, ensure};
use num_bigint::BigUint;
use std::{
    borrow::Cow,
    collections::{BTreeMap, BTreeSet, btree_map::Entry},
    sync::Arc,
};

mod digest;
pub mod flex;
#[cfg(test)]
mod tests;

pub use digest::{Digest, Tuple};

pub const COMMAND: &str = "sts/0/databasin/ingestrows";
/// The rules by which this build decides commands.
pub const RULES: &str = "1";

/// In the order of their tuple encoding.
#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub enum Value {
    Null,
    Bytes(Vec<u8>),
    Text(String),
    Int(i64),
}
impl Value {
    fn is(&self, kind: &str) -> bool {
        match self {
            Value::Null => true,
            Value::Bytes(_) => kind == "bytes",
            Value::Text(_) => kind == "text",
            Value::Int(_) => kind == "int",
        }
    }
    /// About how many bytes it takes.
    pub(crate) fn size(&self) -> usize {
        match self {
            Value::Null => 1,
            Value::Bytes(bytes) => 1 + bytes.len(),
            Value::Text(text) => 1 + text.len(),
            Value::Int(_) => 8,
        }
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Field {
    pub id: u32,
    pub name: String,
    pub kind: String,
    /// What a row that lacks the field has. It never changes.
    pub default: Value,
    pub dropped: bool,
}
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Index {
    pub id: u32,
    pub fields: Vec<u32>,
    pub unique: bool,
}
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Collection {
    pub id: u32,
    pub name: String,
    /// Which digest its rows count in.
    pub group: String,
    pub dropped: bool,
    pub key: Vec<u32>,
    pub fields: Vec<Field>,
    pub indexes: Vec<Index>,
}
pub type Schemas = BTreeMap<u32, Collection>;

impl Collection {
    pub(crate) fn field(&self, id: u32) -> Result<&Field> {
        let found = self.fields.iter().find(|field| field.id == id);
        found.with_context(|| format!("{} has no field {id}", self.name))
    }
    pub(crate) fn named(&self, name: &str) -> Result<&Field> {
        let found = self.fields.iter().find(|field| field.name == name);
        found.with_context(|| format!("{} has no field {name}", self.name))
    }
    fn names(&self) -> BTreeMap<&str, &Field> {
        self.fields.iter().map(|f| (f.name.as_str(), f)).collect()
    }
    /// What a schema of its own has to be, whatever came before it.
    fn check(&self) -> Result<()> {
        let ids: BTreeSet<_> = self.fields.iter().map(|field| field.id).collect();
        ensure!(
            ids.len() == self.fields.len() && !ids.contains(&0),
            "{}'s field ids aren't its own",
            self.name
        );
        ensure!(
            self.names().len() == ids.len(),
            "two fields of {} have one name",
            self.name
        );
        let names = self.fields.iter().map(|field| &*field.name);
        ensure!(
            names
                .chain([&*self.name, &*self.group])
                .all(|name| !name.contains('\0')),
            "{:?} or a field of it has a zero byte in its name",
            self.name
        );
        let key: BTreeSet<_> = self.key.iter().collect();
        ensure!(
            !key.is_empty() && key.len() == self.key.len(),
            "{} has no proper key",
            self.name
        );
        for id in &self.key {
            ensure!(!self.field(*id)?.dropped, "{}'s key is dropped", self.name);
        }
        for field in &self.fields {
            ensure!(
                matches!(field.kind.as_str(), "bytes" | "text" | "int")
                    && field.default.is(&field.kind),
                "{}.{} has no proper type",
                self.name,
                field.name
            );
        }
        let indexes: BTreeSet<_> = self.indexes.iter().map(|index| index.id).collect();
        ensure!(
            indexes.len() == self.indexes.len(),
            "two indexes of {} have one id",
            self.name
        );
        for id in self.indexes.iter().flat_map(|index| &index.fields) {
            self.field(*id)?;
        }
        Ok(())
    }
    /// Whether rows written before it still mean the same.
    fn follows(&self, before: &Self) -> Result<()> {
        ensure!(
            self.id == before.id && self.group == before.group && self.key == before.key,
            "{} is another collection",
            self.name
        );
        for old in &before.fields {
            let new = self.field(old.id)?;
            ensure!(
                new.kind == old.kind && new.default == old.default,
                "{}.{} changes what old rows have",
                self.name,
                new.name
            );
        }
        let last = before.fields.iter().map(|old| old.id).max();
        let known = |id| before.fields.iter().any(|old| old.id == id);
        let late = (self.fields.iter()).any(|new| Some(new.id) < last && !known(new.id));
        ensure!(!late, "{} has a new field with an old id", self.name);
        Ok(())
    }
}

/// A row's fields other than its key, without those that have their initial default.
pub type Row = BTreeMap<u32, Value>;
pub type Key = Vec<Value>;
/// What was there, and what is now.
pub type Change<T> = (Option<T>, Option<T>);

/// A net change of schemas, by collection, and of rows, by collection and key. Nothing in it is the same after as before.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct Changes {
    pub schema: BTreeMap<u32, Change<Collection>>,
    pub rows: BTreeMap<(u32, Key), Change<Row>>,
}
fn compose<K: Ord, T: PartialEq>(
    all: &mut BTreeMap<K, Change<T>>,
    next: BTreeMap<K, Change<T>>,
) -> Result<()> {
    for (key, (before, after)) in next {
        match all.entry(key) {
            Entry::Vacant(entry) => {
                if before != after {
                    entry.insert((before, after));
                }
            }
            Entry::Occupied(mut entry) => {
                ensure!(
                    entry.get().1 == before,
                    "a change of something else than what was there"
                );
                if entry.get().0 == after {
                    entry.remove();
                } else {
                    entry.get_mut().1 = after;
                }
            }
        }
    }
    Ok(())
}
impl Changes {
    /// This, and then `next`.
    pub fn then(&mut self, next: Self) -> Result<()> {
        compose(&mut self.schema, next.schema)?;
        compose(&mut self.rows, next.rows)
    }
    /// What takes it back.
    pub fn inverse(self) -> Self {
        let swap = |(before, after)| (after, before);
        Self {
            schema: self
                .schema
                .into_iter()
                .map(|(at, change)| (at, swap(change)))
                .collect(),
            rows: self
                .rows
                .into_iter()
                .map(|(at, change)| (at, (change.1, change.0)))
                .collect(),
        }
    }
}

/// The schemas, and a digest of each group of collections with all of its rows.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct Summary {
    schemas: Arc<Schemas>,
    digests: BTreeMap<String, Digest>,
}
impl Summary {
    /// Take `schemas` as they are, without any row.
    pub fn with(mut self, schemas: Schemas) -> Result<Self> {
        let schema = schemas
            .into_iter()
            .map(|(id, it)| (id, (None, Some(it))))
            .collect();
        self = self.after(&Changes {
            schema,
            ..Default::default()
        })?;
        Ok(self)
    }
    /// Count a row that is there.
    pub fn count(&mut self, collection: &Collection, key: &[Value], row: &Row) {
        let digest = self.digests.entry(collection.group.clone()).or_default();
        digest.change_row(collection, key, None, Some(row));
    }
    pub fn schemas(&self) -> &Schemas {
        &self.schemas
    }
    pub fn is_empty(&self) -> bool {
        self.schemas.is_empty()
    }
    /// The digest of each group, in hexadecimal.
    pub fn state(&self) -> BTreeMap<String, String> {
        (self.digests.iter())
            .map(|(group, digest)| (group.clone(), digest.hex()))
            .collect()
    }
    /// What it is after `changes`, whose old rows someone else compares with those that are there.
    pub fn after(&self, changes: &Changes) -> Result<Self> {
        let mut next = self.clone();
        if !changes.schema.is_empty() {
            let schemas = Arc::make_mut(&mut next.schemas);
            for (id, (before, after)) in &changes.schema {
                ensure!(
                    schemas.get(id) == before.as_ref(),
                    "a change of another schema"
                );
                match after {
                    Some(after) => schemas.insert(*id, after.clone()),
                    None => schemas.remove(id),
                };
                let group = &before
                    .as_ref()
                    .or(after.as_ref())
                    .context("no schema")?
                    .group;
                let digest = next.digests.entry(group.clone()).or_default();
                digest.change_schema(before.as_ref(), after.as_ref());
            }
        }
        for ((id, key), (before, after)) in &changes.rows {
            // Those of a collection that is taken back go before it does.
            let collection =
                (next.schemas.get(id).or(self.schemas.get(id))).context("no such collection")?;
            let digest = next.digests.entry(collection.group.clone()).or_default();
            digest.change_row(collection, key, before.as_ref(), after.as_ref());
        }
        next.digests
            .retain(|group, _| next.schemas.values().any(|it| it.group == *group));
        Ok(next)
    }
    /// The groups that `changes`, made to it, changes.
    fn groups(&self, changes: &Changes) -> BTreeSet<&str> {
        let ids = changes
            .schema
            .keys()
            .chain(changes.rows.keys().map(|at| &at.0));
        ids.filter_map(|id| self.schemas.get(id))
            .map(|it| it.group.as_str())
            .collect()
    }
}

/// Where in the Timeline an event is, and what it changes.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Event {
    pub milestone: BigUint,
    /// The digest of the event before.
    pub parent: Option<String>,
    pub changes: Changes,
}

fn value(value: &Value) -> flex::Value<'_> {
    match value {
        Value::Null => flex::Value::Null,
        Value::Bytes(bytes) => flex::Value::Blob(Cow::Borrowed(bytes)),
        Value::Text(text) => flex::Value::Text(Cow::Borrowed(text)),
        Value::Int(n) => flex::Value::Int(*n),
    }
}
fn text(text: &str) -> flex::Value<'_> {
    flex::Value::Text(Cow::Borrowed(text))
}
fn list<'a>(all: impl IntoIterator<Item = flex::Value<'a>>) -> flex::Value<'a> {
    flex::Value::Vector(all.into_iter().collect())
}
fn number<'a>(n: impl Into<i64>) -> flex::Value<'a> {
    flex::Value::Int(n.into())
}
fn ids<'a>(all: &[u32]) -> flex::Value<'a> {
    list(all.iter().map(|id| number(*id)))
}
fn field(it: &Field) -> flex::Value<'_> {
    flex::Value::Map(BTreeMap::from([
        ("id", number(it.id)),
        ("name", text(&it.name)),
        ("type", text(&it.kind)),
        ("default", value(&it.default)),
        ("dropped", flex::Value::Bool(it.dropped)),
    ]))
}
fn index(it: &Index) -> flex::Value<'_> {
    flex::Value::Map(BTreeMap::from([
        ("id", number(it.id)),
        ("fields", ids(&it.fields)),
        ("unique", flex::Value::Bool(it.unique)),
    ]))
}
fn collection(it: &Collection) -> flex::Value<'_> {
    flex::Value::Map(BTreeMap::from([
        ("id", number(it.id)),
        ("name", text(&it.name)),
        ("group", text(&it.group)),
        ("dropped", flex::Value::Bool(it.dropped)),
        ("key", ids(&it.key)),
        ("fields", list(it.fields.iter().map(field))),
        ("indexes", list(it.indexes.iter().map(index))),
    ]))
}

const BODY: &[&str] = &["rules", "milestone", "parent", "state", "schema", "edits"];
fn parent_in(body: &Map) -> Result<Option<String>> {
    let parent = body.get("parent")?;
    Ok(match parent.flexbuffer_type().is_null() {
        true => None,
        false => Some(parent.get_str()?.to_owned()),
    })
}
/// The digest of the event before the one with this command.
pub fn parent(bytes: &[u8]) -> Result<Option<String>> {
    let body = crate::event::tuple(bytes)?.index(3)?;
    parent_in(&Map::of(body, BODY)?)
}
impl Event {
    /// The command, for what is `after` it.
    pub fn encode(&self, after: &Summary) -> Result<Vec<u8>> {
        let state = after.state();
        let groups = after.groups(&self.changes);
        let state = (state.iter()).filter(|(group, _)| groups.contains(group.as_str()));
        let schema = self.changes.schema.values().map(|(before, new)| {
            let pair = [before, new];
            list(pair.map(|it| it.as_ref().map_or(flex::Value::Null, collection)))
        });
        let pairs = self.changes.rows.iter().map(|((id, key), (before, new))| {
            let it = after.schemas.get(id).context("no such collection")?;
            let pair = match (before, new) {
                (None, Some(new)) => [flex::Value::Null, whole(it, key, new)?],
                (Some(old), None) => [whole(it, key, old)?, flex::Value::Null],
                (Some(old), Some(new)) => {
                    let mut was = BTreeMap::new();
                    for id in old.keys().chain(new.keys()) {
                        if old.get(id) != new.get(id) {
                            let field = it.field(*id)?;
                            was.insert(
                                field.name.as_str(),
                                value(old.get(id).unwrap_or(&field.default)),
                            );
                        }
                    }
                    [flex::Value::Map(was), whole(it, key, new)?]
                }
                (None, None) => bail!("a change of nothing"),
            };
            Ok((it, pair))
        });
        let edits = edits(pairs)?;
        let milestone = self.milestone.to_string();
        let body = flex::Value::Map(BTreeMap::from([
            ("rules", text(RULES)),
            ("milestone", text(&milestone)),
            (
                "parent",
                self.parent.as_deref().map_or(flex::Value::Null, text),
            ),
            (
                "state",
                flex::Value::Map(
                    state
                        .map(|(group, digest)| (group.as_str(), text(digest)))
                        .collect(),
                ),
            ),
            ("schema", list(schema)),
            ("edits", edits),
        ]));
        Ok(flex::encode(&list([
            flex::Value::Extension(Extension::WellKnownSymbol("species".into()).payload()?),
            text(crate::event::NAMESPACE),
            text(COMMAND),
            body,
        ])))
    }
    /// The event that `bytes` has, and what is after it, if `before` was before it.
    pub fn decode(bytes: &[u8], before: &Summary) -> Result<(Self, Summary)> {
        let tuple = crate::event::tuple(bytes)?;
        ensure!(tuple.index(2)?.get_str()? == COMMAND, "expected ingestrows");
        let body = Map::of(tuple.index(3)?, BODY)?;
        ensure!(
            body.text("rules")? == RULES,
            "rules that this build doesn't know"
        );
        let milestone: BigUint = body.text("milestone")?.parse()?;
        ensure!(
            milestone.to_string() == body.text("milestone")?,
            "noncanonical Milestone"
        );
        let parent = parent_in(&body)?;
        let mut changes = Changes::default();
        let mut schemas = Cow::Borrowed(before.schemas());
        for pair in body.get("schema")?.get_vector()?.iter() {
            let (old, new) = pair_of(pair)?;
            let old = old.map(read_collection).transpose()?;
            let new = read_collection(new.context("a schema that is gone")?)?;
            ensure!(
                schemas.get(&new.id) == old.as_ref(),
                "a change of another schema"
            );
            ensure!(old.as_ref() != Some(&new), "a change of nothing");
            new.check()?;
            old.as_ref().map_or(Ok(()), |old| new.follows(old))?;
            schemas.to_mut().insert(new.id, new.clone());
            let again = changes.schema.insert(new.id, (old, Some(new)));
            ensure!(again.is_none(), "a schema changes twice");
        }
        read_edits(&schemas, body.get("edits")?, |at, change| {
            changes.rows.insert(at, change);
            Ok(())
        })?;
        let after = before.after(&changes)?;
        let groups = after.groups(&changes);
        let mut state = after.state();
        state.retain(|group, _| groups.contains(group.as_str()));
        let stated = body.get("state")?.get_map()?;
        let stated = (stated.iter_keys().zip(stated.iter_values()))
            .map(|(group, digest)| Ok((group.to_owned(), digest.get_str()?.to_owned())))
            .collect::<Result<BTreeMap<_, _>>>()?;
        ensure!(stated == state, "the rows come to another state");
        Ok((
            Self {
                milestone,
                parent,
                changes,
            },
            after,
        ))
    }
}

/// Pairs of what rows were and are, by their collections' names.
fn edits<'a>(
    pairs: impl Iterator<Item = Result<(&'a Collection, [flex::Value<'a>; 2])>>,
) -> Result<flex::Value<'a>> {
    let mut edits = BTreeMap::<&str, (&Collection, Vec<flex::Value>)>::new();
    for pair in pairs {
        let (it, pair) = pair?;
        let (_, rows) = edits.entry(&it.name).or_insert((it, vec![]));
        rows.push(list(pair));
    }
    let edits = edits.into_iter().map(|(name, (it, rows))| {
        let key = it.key.iter().map(|id| Ok(text(&it.field(*id)?.name)));
        let key = flex::Value::Vector(key.collect::<Result<_>>()?);
        let edits = [("key", key), ("rows", flex::Value::Vector(rows))];
        Ok((name, flex::Value::Map(BTreeMap::from(edits))))
    });
    Ok(flex::Value::Map(edits.collect::<Result<_>>()?))
}
/// Pass every change that `edits` has, those of a collection in the order of their keys.
fn read_edits(
    schemas: &Schemas,
    edits: Reader,
    mut take: impl FnMut((u32, Key), Change<Row>) -> Result<()>,
) -> Result<()> {
    let names: BTreeMap<_, _> = schemas.values().map(|it| (it.name.as_str(), it)).collect();
    ensure!(
        names.len() == schemas.len(),
        "two collections have one name"
    );
    let edits = edits.get_map()?;
    for (name, edit) in edits.iter_keys().zip(edits.iter_values()) {
        let it = names
            .get(name)
            .with_context(|| format!("no collection {name}"))?;
        let edit = Map::of(edit, &["key", "rows"])?;
        let key: Vec<_> = (edit.get("key")?.get_vector()?.iter())
            .map(|name| Ok(name.get_str()?.to_owned()))
            .collect::<Result<_>>()?;
        for (n, id) in it.key.iter().enumerate() {
            ensure!(
                key.get(n) == Some(&it.field(*id)?.name) && key.len() == it.key.len(),
                "another key of {name}"
            );
        }
        let fields = it.names();
        let mut last = None;
        let rows = edit.get("rows")?.get_vector()?;
        ensure!(!rows.is_empty(), "no rows of {name}");
        for pair in rows.iter() {
            let (key, change) =
                read_row(it, &fields, pair).with_context(|| format!("a row of {name}"))?;
            ensure!(last.as_ref() < Some(&key), "rows of {name} out of order");
            last = Some(key.clone());
            take((it.id, key), change)?;
        }
    }
    Ok(())
}
/// Which rows an event changes, or none if it changes a schema too.
pub(crate) fn touched(bytes: &[u8], schemas: &Schemas) -> Result<Option<Vec<(u32, Key)>>> {
    let body = Map::of(crate::event::tuple(bytes)?.index(3)?, BODY)?;
    if !body.get("schema")?.get_vector()?.is_empty() {
        return Ok(None);
    }
    let mut touched = vec![];
    read_edits(schemas, body.get("edits")?, |at, _| {
        touched.push(at);
        Ok(())
    })?;
    Ok(Some(touched))
}

/// What some rows are, or that they aren't there, whatever they were before.
pub type Latest = BTreeMap<(u32, Key), Option<Row>>;
pub(crate) fn encode_latest(schemas: &Schemas, latest: &Latest) -> Result<Vec<u8>> {
    let none = Row::new();
    let pairs = latest.iter().map(|((id, key), now)| {
        let it = schemas.get(id).context("no such collection")?;
        let pair = match now {
            Some(now) => [flex::Value::Null, whole(it, key, now)?],
            None => [whole(it, key, &none)?, flex::Value::Null],
        };
        Ok((it, pair))
    });
    let edits = edits(pairs)?;
    Ok(flex::encode(&flex::Value::Map(BTreeMap::from([(
        "edits", edits,
    )]))))
}
pub(crate) fn decode_latest(schemas: &Schemas, bytes: &[u8]) -> Result<Latest> {
    crate::flexbuffer::check_layout(bytes)?;
    let body = Map::of(flexbuffers::Reader::get_root(bytes)?, &["edits"])?;
    let mut latest = Latest::new();
    read_edits(schemas, body.get("edits")?, |at, (before, now)| {
        ensure!(
            before.is_none_or(|row| row.is_empty() && now.is_none()),
            "more than what a row is"
        );
        latest.insert(at, now);
        Ok(())
    })?;
    Ok(latest)
}

/// A row by its fields' names.
fn whole<'a>(it: &'a Collection, key: &'a [Value], row: &'a Row) -> Result<flex::Value<'a>> {
    let fields = it.key.iter().zip(key).chain(row);
    let named = fields.map(|(id, one)| Ok((it.field(*id)?.name.as_str(), value(one))));
    Ok(flex::Value::Map(named.collect::<Result<_>>()?))
}

type Reader<'a> = flexbuffers::Reader<&'a [u8]>;
/// A map with these fields and no other.
struct Map<'a>(flexbuffers::MapReader<&'a [u8]>);
impl<'a> Map<'a> {
    fn of(reader: Reader<'a>, fields: &[&str]) -> Result<Self> {
        let map = reader.get_map()?;
        let known = map.iter_keys().all(|key| fields.contains(&key));
        ensure!(map.len() == fields.len() && known, "unexpected fields");
        Ok(Self(map))
    }
    fn get(&self, field: &str) -> Result<Reader<'a>> {
        self.0.index(field).with_context(|| format!("no {field}"))
    }
    fn text(&self, field: &str) -> Result<String> {
        Ok(self.get(field)?.get_str()?.to_owned())
    }
    fn id(&self, field: &str) -> Result<u32> {
        Ok(self.get(field)?.get_i64()?.try_into()?)
    }
    fn flag(&self, field: &str) -> Result<bool> {
        Ok(self.get(field)?.get_bool()?)
    }
    fn ids(&self, field: &str) -> Result<Vec<u32>> {
        let all = self.get(field)?.get_vector()?;
        all.iter().map(|id| Ok(id.get_i64()?.try_into()?)).collect()
    }
}
/// Neither, either, or both of what was and what is.
fn pair_of(reader: Reader<'_>) -> Result<(Option<Reader<'_>>, Option<Reader<'_>>)> {
    let pair = reader.get_vector()?;
    ensure!(pair.len() == 2, "not a before and an after");
    let one = |n| -> Result<_> {
        let one = pair.index(n)?;
        Ok((!one.flexbuffer_type().is_null()).then_some(one))
    };
    Ok((one(0)?, one(1)?))
}
fn read_value(reader: Reader) -> Result<Value> {
    use flexbuffers::FlexBufferType::*;
    Ok(match reader.flexbuffer_type() {
        Null => Value::Null,
        Int | UInt => Value::Int(reader.get_i64()?),
        String => Value::Text(reader.get_str()?.into()),
        Blob => Value::Bytes(reader.get_blob()?.0.into()),
        other => bail!("a value of type {other:?}"),
    })
}
fn read_collection(reader: Reader) -> Result<Collection> {
    let it = Map::of(
        reader,
        &["id", "name", "group", "dropped", "key", "fields", "indexes"],
    )?;
    let mut fields = vec![];
    for reader in it.get("fields")?.get_vector()?.iter() {
        let field = Map::of(reader, &["id", "name", "type", "default", "dropped"])?;
        fields.push(Field {
            id: field.id("id")?,
            name: field.text("name")?,
            kind: field.text("type")?,
            default: read_value(field.get("default")?)?,
            dropped: field.flag("dropped")?,
        });
    }
    let mut indexes = vec![];
    for reader in it.get("indexes")?.get_vector()?.iter() {
        let index = Map::of(reader, &["id", "fields", "unique"])?;
        indexes.push(Index {
            id: index.id("id")?,
            fields: index.ids("fields")?,
            unique: index.flag("unique")?,
        });
    }
    Ok(Collection {
        id: it.id("id")?,
        name: it.text("name")?,
        group: it.text("group")?,
        dropped: it.flag("dropped")?,
        key: it.ids("key")?,
        fields,
        indexes,
    })
}
/// A row's change by ids, with its key, from one by names.
fn read_row(
    it: &Collection,
    names: &BTreeMap<&str, &Field>,
    pair: Reader,
) -> Result<(Key, Change<Row>)> {
    let fields = |reader: Reader| -> Result<Row> {
        let map = reader.get_map()?;
        let mut row = Row::new();
        for (name, reader) in map.iter_keys().zip(map.iter_values()) {
            let field = names
                .get(name)
                .with_context(|| format!("no field {name}"))?;
            let value = read_value(reader)?;
            ensure!(value.is(&field.kind), "{name} is of another type");
            ensure!(
                row.insert(field.id, value).is_none(),
                "{name} is there twice"
            );
        }
        Ok(row)
    };
    let whole = |reader: Reader| -> Result<(Key, Row)> {
        let mut row = fields(reader)?;
        let key = it
            .key
            .iter()
            .map(|id| row.remove(id).context("no key"))
            .collect::<Result<Key>>()?;
        for (id, value) in &row {
            ensure!(
                *value != it.field(*id)?.default,
                "a default that isn't left out"
            );
        }
        Ok((key, row))
    };
    Ok(match pair_of(pair)? {
        (None, Some(new)) => {
            let (key, new) = whole(new)?;
            (key, (None, Some(new)))
        }
        (Some(old), None) => {
            let (key, old) = whole(old)?;
            (key, (Some(old), None))
        }
        (Some(was), Some(new)) => {
            let (key, new) = whole(new)?;
            let was = fields(was)?;
            ensure!(!was.is_empty(), "a change of nothing");
            let mut old = new.clone();
            for (id, value) in was {
                let default = &it.field(id)?.default;
                ensure!(!it.key.contains(&id), "another key");
                ensure!(
                    *new.get(&id).unwrap_or(default) != value,
                    "a field that doesn't change"
                );
                if value == *default {
                    old.remove(&id);
                } else {
                    old.insert(id, value);
                }
            }
            (key, (Some(old), Some(new)))
        }
        (None, None) => bail!("a change of nothing"),
    })
}
