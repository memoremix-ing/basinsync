//! The collections that the Basin has, and where an engine has their rows.
//!
//! An engine's key begins with the collection's id, and then 0 for a row or the id of an index for one of its
//! entries. After those come the row's key, or the index's fields and then what they lack of it, as a tuple.
use crate::{
    database::Database,
    engine::{Edits, Image, Kind, Layers, Version},
    later::Later,
    rows::{Changes, Collection, Field, Index, Key, Latest, Row, Schemas, Summary, Tuple, Value},
    store::{Read, Record, Scan, Unread, texts, whole},
};
use anyhow::{Context, Result, ensure};
use num_bigint::BigUint;
use std::{
    collections::{BTreeMap, BTreeSet},
    hash::{Hash, Hasher},
    sync::{Arc, LazyLock},
};

/// What a client that reads an event may learn the digest of.
pub const BASIN: &str = "basin";
/// Keys and grants. No client may learn anything of them from an event.
pub const AUTH: &str = "auth";

/// Of every collection: its id, its group, its name, its fields, and its indexes.
///
/// A field has `*` before it if it is part of the key, `?` after it if it may be null, `:` before a type other
/// than text, and `=` before what a row that lacks it has, if that isn't null. An index has `!` before it if no
/// two rows have the same there.
type Described = (
    u32,
    &'static str,
    &'static str,
    &'static str,
    &'static [&'static str],
);
const COLLECTIONS: &[Described] = &[
    (
        1,
        BASIN,
        "flows",
        "*id viewpoint revision source? source_milestone? source_strength?:bytes",
        &["source source_milestone id"],
    ),
    (
        2,
        BASIN,
        "flow_tails",
        "*flow milestone update_id:bytes strength:bytes coordinate crc32c compacted=0zg0 compacted_coordinate=0 compacted_crc32c=00000000",
        &[],
    ),
    (
        3,
        BASIN,
        "bulk_orders",
        "*flow *lowest highest coordinate bulkmanifest_start:int base_crc32c crc32c update_id:bytes etag=",
        &["etag flow lowest"],
    ),
    (
        4,
        BASIN,
        "flow_locks",
        "*holder target milestone created",
        &["target milestone holder"],
    ),
    (
        5,
        BASIN,
        "marker_ranges",
        "*flow *downstream upstream blob_offset:int content_length:int sha384 covers weakest?:bytes strongest?:bytes",
        &["upstream"],
    ),
    (
        6,
        BASIN,
        "userspace_nodes",
        "*id content_length:int reserved etag promoted revision freed= marked= context={}",
        &["promoted marked", "freed id"],
    ),
    (
        7,
        BASIN,
        "sweeping_tasks",
        "*flow *viewpoint prioritized",
        &["prioritized flow viewpoint"],
    ),
    (
        8,
        BASIN,
        "marking_tasks",
        "*flow *viewpoint upstream prioritized",
        &["prioritized flow viewpoint"],
    ),
    (
        9,
        BASIN,
        "userspace_edges",
        "*node *retainer",
        &["retainer node"],
    ),
    (
        10,
        BASIN,
        "staging_areas",
        "*flow viewpoint opened heartbeat",
        &["heartbeat flow"],
    ),
    (
        11,
        BASIN,
        "flow_compactions",
        "*flow viewpoint finished floor:bytes",
        &[],
    ),
    (
        12,
        BASIN,
        "compaction_tasks",
        "*flow viewpoint prioritized",
        &["prioritized flow"],
    ),
    (
        13,
        BASIN,
        "kept_ranges",
        "*flow *viewpoint after through weakest?:bytes strongest?:bytes",
        &[],
    ),
    (
        14,
        BASIN,
        "erasure_tasks",
        "*flow *viewpoint until after through prioritized",
        &["prioritized flow viewpoint"],
    ),
    (
        15,
        BASIN,
        "bulk_manifests",
        "*flow *lowest manifest:bytes",
        &[],
    ),
    (
        20,
        BASIN,
        "kernel_state",
        "*id:int next_viewpoint activity",
        &[],
    ),
    (
        21,
        BASIN,
        "kernelspace_nodes",
        "*id content_length:int reserved etag= promoted= revision freed= marked= context={} sha384",
        &["freed id", "promoted marked"],
    ),
    (
        22,
        BASIN,
        "kernelspace_edges",
        "*node *retainer",
        &["retainer node"],
    ),
    (
        23,
        BASIN,
        "kernel_marking_tasks",
        "*flow *viewpoint upstream prioritized",
        &["prioritized flow viewpoint"],
    ),
    (
        24,
        BASIN,
        "kernel_commits",
        "*viewpoint upstream covered sha384",
        &[],
    ),
    (
        25,
        BASIN,
        "kernel_compactions",
        "*id:int requested through finished viewpoint recheck",
        &[],
    ),
    (
        26,
        BASIN,
        "kernel_bulk_orders",
        "*lowest highest coordinate bulkmanifest_start:int base_crc32c crc32c etag=",
        &[],
    ),
    (
        30,
        AUTH,
        "api_keys",
        "*id verifier name attributes expires? disabled:int",
        &["!verifier"],
    ),
    (
        31,
        AUTH,
        "grants",
        "*object *relation *user",
        &["user object relation"],
    ),
];

/// A collection, and which of its fields may be null.
struct Known {
    collection: Collection,
    nullable: BTreeSet<u32>,
}
static ALL: LazyLock<Vec<Known>> = LazyLock::new(|| COLLECTIONS.iter().map(describe).collect());
fn describe((id, group, name, fields, indexes): &Described) -> Known {
    let (mut all, mut key, mut nullable) = (vec![], vec![], BTreeSet::new());
    for (id, field) in (1..).zip(fields.split(' ')) {
        let (field, default) = field
            .split_once('=')
            .map_or((field, None), |(field, default)| (field, Some(default)));
        let (field, kind) = field.split_once(':').unwrap_or((field, "text"));
        if field.starts_with('*') {
            key.push(id);
        }
        if field.ends_with('?') {
            nullable.insert(id);
        }
        all.push(Field {
            id,
            name: field.trim_matches(['*', '?']).into(),
            kind: kind.into(),
            default: default.map_or(Value::Null, |text| Value::Text(text.into())),
            dropped: false,
        });
    }
    let named = |name: &str| {
        let found = all.iter().find(|field| field.name == name);
        found.expect("a field").id
    };
    let index = |(id, fields): (u32, &&str)| Index {
        id,
        unique: fields.starts_with('!'),
        fields: fields
            .trim_start_matches('!')
            .split(' ')
            .map(named)
            .collect(),
    };
    let indexes = (1..).zip(*indexes).map(index).collect();
    Known {
        collection: Collection {
            id: *id,
            name: (*name).into(),
            group: (*group).into(),
            dropped: false,
            key,
            fields: all,
            indexes,
        },
        nullable,
    }
}
/// The groups that an event may change, if it is about keys or grants and if not.
pub(crate) fn groups(auth: bool) -> &'static [&'static str] {
    match auth {
        true => &[BASIN, AUTH],
        false => &[BASIN],
    }
}
/// The collection of this name.
pub(crate) fn collection(name: &str) -> Result<&'static Collection> {
    let found = ALL.iter().find(|it| it.collection.name == name);
    Ok(&found
        .with_context(|| format!("no collection {name}"))?
        .collection)
}
fn known(id: u32) -> Result<&'static Known> {
    let found = ALL.iter().find(|it| it.collection.id == id);
    found.with_context(|| format!("no collection {id}"))
}
/// The schemas of a group, which its first event has.
pub(crate) fn schemas(group: &str) -> Schemas {
    let all = ALL.iter().map(|it| it.collection.clone());
    let all = all.filter(|it| it.group == group);
    all.map(|it| (it.id, it)).collect()
}
/// What the first event of a group adds, whatever else it does.
pub(crate) fn genesis(group: &str) -> Result<Changes> {
    let schema = schemas(group).into_iter();
    let mut changes = Changes {
        schema: schema.map(|(id, it)| (id, (None, Some(it)))).collect(),
        ..Default::default()
    };
    if group == BASIN {
        for record in crate::kernel::genesis()? {
            let at = (record.of.id, record.key);
            changes.rows.insert(at, (None, Some(record.row)));
        }
    }
    Ok(changes)
}

/// The start of each key of a row, or of each entry of an index.
fn prefix(of: &Collection, order: u32) -> Result<Vec<u8>> {
    let id = u8::try_from(of.id)?;
    ensure!(id != META, "a collection without an id");
    Ok(vec![id, u8::try_from(order)?])
}
fn at<'a>(prefix: Vec<u8>, values: impl IntoIterator<Item = &'a Value>) -> Vec<u8> {
    let mut key = Tuple::after(prefix);
    for value in values {
        key.value(value);
    }
    key.into_bytes()
}
/// What comes after everything that begins so. No value begins with this byte, nor with the one that stands for a
/// zero within a text or bytes.
fn past(mut key: Vec<u8>) -> Vec<u8> {
    key.push(0xff);
    key
}
fn write(row: &Row) -> Vec<u8> {
    let mut out = Tuple::default();
    for (id, value) in row {
        out.int((*id).into()).value(value);
    }
    out.into_bytes()
}
fn read(bytes: &[u8]) -> Result<Row> {
    let mut values = Tuple::read(bytes)?.into_iter();
    let mut row = Row::new();
    while let Some(id) = values.next() {
        let Value::Int(id) = id else {
            anyhow::bail!("a field without an id");
        };
        let value = values.next().context("a field without a value")?;
        row.insert(id.try_into()?, value);
    }
    Ok(row)
}

/// The rows of one version.
#[derive(Clone, Default)]
pub struct Rows(Layers);
impl Rows {
    pub(crate) fn of(layers: Layers) -> Self {
        Self(layers)
    }
    /// These, once `edits` are made.
    pub(crate) fn with(&self, edits: Arc<Edits>) -> Self {
        Self(self.0.with(edits))
    }
    /// The Milestone of the last event, for the Basin's own group, or of the last that changed another, if any.
    pub(crate) fn changed(&self, group: &str) -> Result<Option<BigUint>> {
        let found = self.0.get(&changed(group))?;
        let found = found.map(|text| anyhow::Ok(String::from_utf8(text)?.parse()?));
        found.transpose()
    }
}
/// The first byte of what isn't rows.
const META: u8 = 0;
fn changed(group: &str) -> Vec<u8> {
    at(vec![META], &texts([group]))
}

impl Read for Rows {
    fn get(&self, of: &str, key: &[Value]) -> Result<Option<Record>> {
        self.one(of, key).context(Unread)
    }
    fn first(&self, scan: &Scan, limit: usize) -> Result<Vec<Record>> {
        self.scan(scan, limit).context(Unread)
    }
}
impl Rows {
    fn one(&self, of: &str, key: &[Value]) -> Result<Option<Record>> {
        let of = collection(of)?;
        let found = self.0.get(&at(prefix(of, 0)?, key))?;
        let record = |row: Vec<u8>| -> Result<Record> {
            let (key, row) = (key.into(), read(&row)?);
            Ok(Record { of, key, row })
        };
        found.map(record).transpose()
    }
    fn scan(&self, scan: &Scan, limit: usize) -> Result<Vec<Record>> {
        let of = scan.of;
        let index = of
            .indexes
            .iter()
            .find(|it| whole(of, &it.fields) == scan.by);
        ensure!(
            index.is_some() || scan.by == of.key,
            "a scan that no index has"
        );
        let all = at(prefix(of, index.map_or(0, |it| it.id))?, &scan.with);
        let start = at(all.clone(), &scan.start);
        // All that begin with `start` are between it and what is past it.
        let (begin, end) = match (scan.back, scan.inclusive) {
            (false, true) => (start, past(all)),
            (false, false) => (past(start), past(all)),
            (true, true) => (all, past(start)),
            (true, false) => (all, start),
        };
        let found = match scan.back {
            true => self.0.last(&*begin..&*end, limit),
            false => self.0.first(&*begin..&*end, limit),
        };
        let record = |(key, row): (Vec<u8>, Vec<u8>)| -> Result<Record> {
            let key = Tuple::read(&key[2..])?;
            if index.is_none() {
                let row = read(&row)?;
                return Ok(Record { of, key, row });
            }
            let place = |id| scan.by.iter().position(|by| by == id);
            let key = of.key.iter().map(|id| key.get(place(id)?).cloned());
            let key = key.collect::<Option<Key>>().context("a short entry")?;
            let found = self.get(&of.name, &key)?;
            found.with_context(|| format!("no row of {} for an entry", of.name))
        };
        found?.into_iter().map(record).collect()
    }
}

/// What to change in an engine for an event, of whose rows each has to be what it was.
pub(crate) fn edits(rows: &Rows, milestone: &BigUint, changes: &Changes) -> Result<Edits> {
    let (mut edits, unique) = entries(rows, changes)?;
    let mut groups = BTreeSet::from([BASIN]);
    for it in changes.schema.values().filter_map(|(_, new)| new.as_ref()) {
        groups.insert(it.group.as_str());
    }
    for (id, _) in changes.rows.keys() {
        groups.insert(&known(*id)?.collection.group);
    }
    for group in groups {
        edits.insert(changed(group), Some(milestone.to_string().into_bytes()));
    }
    if !unique.is_empty() {
        let after = rows.with(Arc::new(edits.clone()));
        for place in unique {
            let end = past(place.clone());
            ensure!(
                after.0.first(&*place..&*end, 2)?.len() == 1,
                "two rows that may not have the same"
            );
        }
    }
    Ok(edits)
}
/// The entries of changed rows and of their indexes, and the places that only one row may have.
fn entries(rows: &Rows, changes: &Changes) -> Result<(Edits, Vec<Vec<u8>>)> {
    let mut edits = Edits::new();
    let mut unique = vec![];
    for ((id, key), (before, after)) in &changes.rows {
        let it = known(*id)?;
        let of = &it.collection;
        let was = rows.get(&of.name, key)?;
        ensure!(
            was.as_ref().map(|was| &was.row) == before.as_ref(),
            "{} has another row than was there",
            of.name
        );
        let now = after.clone().map(|row| Record {
            of,
            key: key.clone(),
            row,
        });
        if let Some(now) = &now {
            it.check(now)?;
        }
        for index in &of.indexes {
            let by = whole(of, &index.fields);
            let entry = |record: &Option<Record>| {
                let record = record
                    .as_ref()
                    .map(|it| anyhow::Ok(at(prefix(of, index.id)?, &it.place(&by)?)));
                record.transpose()
            };
            let (was, entry) = (entry(&was)?, entry(&now)?);
            if was == entry {
                continue;
            }
            edits.extend(was.map(|was| (was, None)));
            if let (Some(entry), Some(now)) = (entry, &now) {
                if index.unique {
                    unique.push(at(prefix(of, index.id)?, &now.place(&index.fields)?));
                }
                edits.insert(entry, Some(vec![]));
            }
        }
        let now = now.map(|now| write(&now.row));
        edits.insert(at(prefix(of, 0)?, key), now);
    }
    Ok((edits, unique))
}
impl Known {
    /// What every row has to be, whichever rule made it.
    fn check(&self, record: &Record) -> Result<()> {
        let of = &self.collection;
        ensure!(
            record.key.len() == of.key.len(),
            "a key of another collection"
        );
        for field in &of.fields {
            let value = record.value(field.id)?;
            let sound = match value {
                Value::Null => self.nullable.contains(&field.id),
                Value::Int(n) => {
                    let least = match &*field.name {
                        // Of a collection with one row.
                        "id" => 1..=1,
                        "bulkmanifest_start" => 1..=i64::MAX,
                        _ => 0..=i64::MAX,
                    };
                    field.kind == "int" && least.contains(n)
                }
                Value::Text(text) => {
                    field.kind == "text" && !(text.is_empty() && field.name == "revision")
                }
                Value::Bytes(_) => field.kind == "bytes",
            };
            ensure!(sound, "{}.{} can't be {value:?}", of.name, field.name);
        }
        // So nothing retains itself, however many are between.
        let points =
            of.name.ends_with("_edges") && record.text("retainer")? >= record.text("node")?;
        ensure!(!points, "an edge that doesn't point onwards");
        Ok(())
    }
}
/// Count every row, as if each were new, and pass each entry to `take` for as long as that says.
fn count(rows: &Rows, mut take: impl FnMut(Vec<u8>, Vec<u8>) -> bool) -> Result<Summary> {
    let mut summary = Summary::default();
    for group in groups(true) {
        // One that no event has changed has only what its first will say.
        if rows.changed(group)?.is_some() {
            summary = summary.with(schemas(group))?;
        }
    }
    // Sums of digests, of the entries that the rows should have and of those that there are.
    let (mut due, mut found) = (0u64, 0u64);
    let digest = |key: &[u8]| {
        let mut hasher = std::hash::DefaultHasher::new();
        key.hash(&mut hasher);
        hasher.finish()
    };
    let all = (&[][..], &[0xff][..]);
    rows.0.pass(all.0..all.1, |key, value| {
        let [id, order, rest @ ..] = &*key else {
            anyhow::bail!("an entry of no collection");
        };
        if *id != META && *order == 0 {
            let of = &known(u32::from(*id))?.collection;
            let (key, row) = (Tuple::read(rest)?, read(&value)?);
            summary.count(of, &key, &row);
            let record = Record { of, key, row };
            for index in &of.indexes {
                let entry = at(
                    prefix(of, index.id)?,
                    &record.place(&whole(of, &index.fields))?,
                );
                due = due.wrapping_add(digest(&entry));
            }
        } else if *id != META {
            found = found.wrapping_add(digest(&key));
        }
        Ok(take(key, value))
    })?;
    ensure!(due == found, "an index that doesn't have just its rows");
    Ok(summary)
}
pub(crate) fn summarize(rows: &Rows) -> Result<Summary> {
    count(rows, |_, _| true)
}
/// What a backup has in these files: the last Milestone, and every row by its fields' names.
pub fn show(
    graph: &crate::kernel::Graph,
    image: Image,
    later: &[Later],
) -> Result<serde_json::Value> {
    use serde_json::json;
    let state = crate::timeline::State::load(image, later, graph)?;
    let rows = state.rows();
    let mut tables = serde_json::Map::new();
    for group in groups(true) {
        if rows.changed(group)?.is_none() {
            continue;
        }
        for of in schemas(group).into_values() {
            let by = of.key.iter().map(|id| Ok(&*of.field(*id)?.name));
            let scan = Scan::of(&of.name, &by.collect::<Result<Vec<_>>>()?.join(" "))?;
            let mut shown: Vec<serde_json::Value> = vec![];
            rows.pass(&scan, |row| {
                let value = |field: &crate::rows::Field| {
                    let value = match row.value(field.id)? {
                        Value::Null => json!(null),
                        Value::Int(n) => json!(n),
                        Value::Text(text) => json!(text),
                        Value::Bytes(bytes) => json!({ "bytes": crate::lexidecimal::hex(bytes) }),
                    };
                    Ok((field.name.clone(), value))
                };
                let row: Result<serde_json::Map<_, _>> = of.fields.iter().map(value).collect();
                shown.push(row?.into());
                Ok(true)
            })?;
            tables.insert(of.name, shown.into());
        }
    }
    let milestone = rows.changed(BASIN)?.context("no Milestone")?;
    Ok(json!({ "milestone": milestone.to_string(), "tables": tables }))
}
/// How many entries, or how many bytes of them, to write at once.
const WRITTEN: (usize, usize) = (1 << 14, 1 << 22);
/// How many pieces of changes to lay over an image at once, each of about 64 KB.
const PIECES: usize = if cfg!(test) { 3 } else { 32 };
/// Write every row to a file of its own, and count them anew.
pub(crate) fn copy(rows: &Rows) -> Result<(Image, Summary)> {
    copy_to(Kind::chosen()?, rows)
}
fn copy_to(kind: Kind, rows: &Rows) -> Result<(Image, Summary)> {
    let mut engine = kind.create()?;
    let (mut edits, mut bytes, mut written) = (Edits::new(), 0, Ok(()));
    let summary = count(rows, |key, value| {
        bytes += key.len() + value.len();
        edits.insert(key, Some(value));
        if edits.len() >= WRITTEN.0 || bytes >= WRITTEN.1 {
            bytes = 0;
            written = engine.apply(&std::mem::take(&mut edits));
        }
        written.is_ok()
    });
    written?;
    let summary = summary.context(crate::timeline::Damaged)?;
    engine.apply(&edits)?;
    Ok((engine.close()?, summary))
}
/// What an image has after these changes, in the engine that this process uses, whichever wrote it. `groups` has the
/// Milestone of the last event that changed each.
pub(crate) fn load(
    image: Image,
    later: &[Later],
    groups: &BTreeMap<String, String>,
) -> Result<Database> {
    let image = match later {
        [] => image,
        later => lay(image, later, groups)?,
    };
    Database::over(moved(image, Kind::chosen()?)?.open()?)
}
/// Change an image.
fn lay(image: Image, later: &[Later], groups: &BTreeMap<String, String>) -> Result<Image> {
    let mut engine = image.open()?;
    let mut write = |some: Latest| -> Result<()> {
        let rows = Rows::of(Layers::of(engine.version()?));
        let mut changes = Changes::default();
        for ((id, key), now) in some {
            let was = rows.one(&known(id)?.collection.name, &key)?;
            let was = was.map(|was| was.row);
            if was != now {
                changes.rows.insert((id, key), (was, now));
            }
        }
        // Two rows may have the same until later ones change the other.
        let (edits, _) = entries(&rows, &changes)?;
        drop(rows);
        engine.apply(&edits)
    };
    // Each time takes an engine about as long however little it is, and most files are small.
    let (mut some, mut pieces) = (Latest::new(), 0);
    for piece in later.iter().flat_map(Later::pieces) {
        some.extend(piece?);
        pieces += 1;
        if pieces == PIECES {
            write(std::mem::take(&mut some))?;
            pieces = 0;
        }
    }
    write(some)?;
    let groups = groups.iter();
    let groups = groups.map(|(group, at)| (changed(group), Some(at.clone().into_bytes())));
    engine.apply(&groups.collect())?;
    engine.close()
}
/// An image with the same rows that is of this engine.
fn moved(image: Image, kind: Kind) -> Result<Image> {
    if image.kind() == kind {
        return Ok(image);
    }
    let database = Database::over(image.open()?)?;
    Ok(copy_to(kind, &Rows::of(database.layers().clone()))?.0)
}
/// Check that `changes` have the schemas of the groups that are new, and no others.
pub(crate) fn validate(rows: &Rows, changes: &Changes, auth: bool) -> Result<()> {
    let mut schema = BTreeMap::new();
    for group in groups(auth) {
        if rows.changed(group)?.is_none() {
            schema.extend(genesis(group)?.schema);
        }
    }
    ensure!(
        changes.schema == schema,
        "schemas other than those this server has"
    );
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{
        store::Draft,
        testing::{Table, all},
    };
    use proptest::{collection::vec, prelude::*};
    use std::collections::BTreeSet;

    proptest! {
        #![proptest_config(ProptestConfig::with_cases(std::env::var("PROPTEST_CASES").ok().and_then(|c| c.parse().ok()).unwrap_or(32)))]
        /// An image and files of what changed since have just what a new image would, whichever engine wrote the
        /// image, however the changes are split into files, and whichever of those files are merged.
        #[test]
        fn an_image_and_what_changed_since_have_what_a_new_image_has(
            kind in prop::sample::select(Kind::ALL), before in vec(step(), 0..8),
            rounds in vec(vec(step(), 1..8), 1..5), merged in any::<prop::sample::Index>(),
        ) {
            (|| -> Result<()> {
                let table = Table::new()?;
                for step in before {
                    step.make(&table)?;
                }
                let (image, _) = copy_to(kind, &table.rows())?;
                let mut files = vec![];
                for round in rounds {
                    let keys = round.into_iter().map(|step| step.make(&table));
                    let keys = keys.collect::<Result<BTreeSet<_>>>()?;
                    files.push(Later::of(&table.rows(), keys.into_iter().map(Ok))?);
                }
                let last = files.split_off(merged.index(files.len()));
                files.push(Later::of(&table.rows(), Later::touched(&last))?);
                let groups = groups(true).iter().map(|group| (group.to_string(), "7".into()));
                let loaded = load(image, &files, &groups.collect())?;
                let has = |rows: &Rows| -> Result<_> {
                    let mut entries = Edits::new();
                    rows.0.pass(&[][..]..&[0xff][..], |key, value| {
                        entries.insert(key, Some(value));
                        Ok(true)
                    })?;
                    Ok(entries)
                };
                let mut now = has(&table.rows())?;
                for group in super::groups(true) {
                    now.insert(changed(group), Some(b"7".to_vec()));
                }
                ensure!(has(&Rows::of(loaded.layers().clone()))? == now, "other rows");
                Ok(())
            })().map_err(|error| TestCaseError::fail(format!("{error:#}")))?;
        }
    }
    /// Put or delete a row, unless another has what only one may have.
    #[derive(Clone, Debug)]
    enum Step {
        Edge(u8, u8, bool),
        Key(u8, Option<u8>),
    }
    fn step() -> impl Strategy<Value = Step> {
        prop_oneof![
            (0..4u8, 1..4u8, any::<bool>())
                .prop_map(|(from, by, there)| Step::Edge(from, by, there)),
            (0..4u8, prop::option::of(0..5u8)).prop_map(|(id, verifier)| Step::Key(id, verifier)),
        ]
    }
    impl Step {
        /// The row that it may have changed.
        fn make(self, table: &Table) -> Result<(u32, crate::rows::Key)> {
            let (record, there) = match self {
                Self::Edge(from, by, there) => {
                    let ends = [&*(from + by).to_string(), &*from.to_string()];
                    let edge = Record::new("userspace_edges", texts(ends))?;
                    (edge, there)
                }
                Self::Key(id, verifier) => {
                    let mut key = Record::new("api_keys", texts([&*id.to_string()]))?;
                    key.set("verifier", &verifier.unwrap_or(0).to_string())?;
                    key.set("name", "")?;
                    key.set("attributes", "{}")?;
                    key.set_int("disabled", 0)?;
                    (key, verifier.is_some())
                }
            };
            let at = (record.of.id, record.key.clone());
            let _ = table.decide(|draft| {
                if there {
                    draft.put(record)
                } else {
                    draft.delete(&record)
                }
            });
            Ok(at)
        }
    }

    /// However sure a rule is, no row gets in that its collection can't have.
    #[test]
    fn no_rule_can_put_a_row_that_its_collection_cant_have() -> Result<()> {
        let table = Table::new()?;
        let key = |id: &str, verifier: &str| -> Result<Record> {
            let mut key = Record::new("api_keys", texts([id]))?;
            for (field, text) in [("verifier", verifier), ("name", ""), ("attributes", "{}")] {
                key.set(field, text)?;
            }
            key.set_int("disabled", 0)?;
            Ok(key)
        };
        let flow = || crate::commits::flow("f", &Default::default());
        let edge = |node, retainer| Record::new("userspace_edges", texts([node, retainer]));
        let changed = |mut record: Record, change: &dyn Fn(&mut Record) -> Result<()>| {
            change(&mut record).map(|()| record)
        };
        let refused = [
            // Another key has it.
            key("c", "1")?,
            // It has to have one.
            changed(key("c", "3")?, &|key| {
                key.row.remove(&key.of.named("name")?.id);
                Ok(())
            })?,
            changed(key("c", "3")?, &|key| {
                let name = key.of.named("name")?.id;
                key.row.insert(name, Value::Bytes(b"text".to_vec()));
                Ok(())
            })?,
            changed(key("c", "3")?, &|key| key.set_int("disabled", -1))?,
            changed(flow()?, &|flow| flow.set("revision", ""))?,
            edge("a", "b")?,
            edge("a", "a")?,
            // It can have but one row, and an order can't start before what comes first in it.
            changed(
                Record::new("kernel_state", vec![Value::Int(2)])?,
                &|state| {
                    state.set("next_viewpoint", "1")?;
                    state.set("activity", "0")
                },
            )?,
            changed(Record::new("kernel_bulk_orders", texts(["1"]))?, &|order| {
                for field in ["highest", "coordinate", "base_crc32c", "crc32c"] {
                    order.set(field, "1")?;
                }
                order.set_int("bulkmanifest_start", 0)
            })?,
        ];
        table.decide(|draft| {
            draft.put(key("a", "1")?)?;
            draft.put(key("b", "2")?)
        })?;
        for record in refused {
            let shown = format!("{record:?}");
            assert!(table.decide(|draft| draft.put(record)).is_err(), "{shown}");
        }
        // Two can change places, and one have what another had.
        table.decide(|draft| {
            draft.put(key("a", "2")?)?;
            draft.put(key("b", "1")?)
        })?;
        table.decide(|draft| {
            draft.delete(&key("a", "2")?)?;
            draft.put(key("c", "2")?)?;
            draft.put(flow()?)?;
            draft.put(edge("b", "a")?)
        })
    }
    /// A server with another engine goes on from a backup with just what it has.
    #[test]
    fn rows_move_between_engines() -> Result<()> {
        let table = Table::new()?;
        table.decide(|draft: &mut Draft<Rows>| {
            draft.put(Record::new("userspace_edges", texts(["b", "a"]))?)
        })?;
        for from in Kind::ALL {
            for to in Kind::ALL {
                let (image, summary) = copy_to(*from, &table.rows())?;
                let image = moved(image, *to)?;
                assert_eq!(image.kind(), *to);
                let database = Database::over(image.open()?)?;
                let rows = Rows::of(database.layers().clone());
                assert_eq!(summarize(&rows)?, summary);
                assert_eq!(all(&rows, "userspace_edges")?.len(), 1);
            }
        }
        Ok(())
    }
    /// An index that lacks an entry, or has one too many, is found before anyone relies on it.
    #[test]
    fn an_index_that_lacks_a_row_is_no_copy() -> Result<()> {
        let table = Table::new()?;
        table.decide(|draft: &mut Draft<Rows>| {
            draft.put(Record::new("userspace_edges", texts(["b", "a"]))?)
        })?;
        let rows = table.rows();
        assert_eq!(copy(&rows)?.1, summarize(&rows)?);
        let edge = all(&rows, "userspace_edges")?.remove(0);
        let entry = |values: [&str; 2]| -> Result<_> {
            Ok(at(prefix(edge.of, edge.of.indexes[0].id)?, &texts(values)))
        };
        let lacks = (entry(["a", "b"])?, None);
        let has = (entry(["a", "c"])?, Some(vec![]));
        for edits in [vec![lacks.clone()], vec![has.clone()], vec![lacks, has]] {
            let altered = rows.with(Arc::new(edits.into_iter().collect()));
            assert!(copy(&altered).is_err());
        }
        Ok(())
    }
}
