//! What is in the Basin's tables as rows that any engine can take.
use super::{Rows, writer::Writer};
use crate::{
    rows::{Change, Changes, Collection, Field, Index, Key, Row, Schemas, Summary, Value},
    store::{Draft, Read, Record, Scan},
};
use anyhow::{Context, Result, bail, ensure};
use std::{
    collections::{BTreeMap, BTreeSet},
    sync::{Arc, LazyLock},
};
use turso_core::Connection;

/// A collection, as the constant below describes it.
type Described = (
    u32,
    &'static str,
    &'static str,
    &'static str,
    &'static str,
    &'static [&'static str],
);
/// Of every collection: its id, its database, its table, its name, its fields, and its indexes.
///
/// A field has `*` before it if it is part of the key, `:` before a type other than text, and `=` before what a
/// row that lacks it has, if that isn't null. What each database has in `basin` is its own record of the Milestone.
const COLLECTIONS: &[Described] = &[
    (
        1,
        super::ID,
        "flows",
        "flows",
        "*id viewpoint revision source source_milestone source_strength:bytes",
        &["source source_milestone id"],
    ),
    (
        2,
        super::ID,
        "flow_tails",
        "flow_tails",
        "*flow milestone update_id:bytes strength:bytes coordinate crc32c compacted=0zg0 compacted_coordinate=0 compacted_crc32c=00000000",
        &[],
    ),
    (
        3,
        super::ID,
        "bulk_orders",
        "bulk_orders",
        "*flow *lowest highest coordinate bulkmanifest_start:int base_crc32c crc32c update_id:bytes manifest:bytes etag=",
        &["etag flow lowest"],
    ),
    (
        4,
        super::ID,
        "flow_locks",
        "flow_locks",
        "*holder target milestone created",
        &["target milestone holder"],
    ),
    (
        5,
        super::ID,
        "marker_ranges",
        "marker_ranges",
        "*flow *downstream upstream blob_offset:int content_length:int sha384 covers weakest:bytes strongest:bytes",
        &["upstream"],
    ),
    (
        6,
        super::ID,
        "userspace_nodes",
        "userspace_nodes",
        "*id content_length:int reserved etag promoted revision freed= marked= context={}",
        &["promoted marked", "freed id"],
    ),
    (
        7,
        super::ID,
        "sweeping_tasks",
        "sweeping_tasks",
        "*flow *viewpoint prioritized",
        &["prioritized flow viewpoint"],
    ),
    (
        8,
        super::ID,
        "marking_tasks",
        "marking_tasks",
        "*flow *viewpoint upstream prioritized",
        &["prioritized flow viewpoint"],
    ),
    (
        9,
        super::ID,
        "userspace_edges",
        "userspace_edges",
        "*node *retainer",
        &["retainer node"],
    ),
    (
        10,
        super::ID,
        "staging_areas",
        "staging_areas",
        "*flow viewpoint opened heartbeat",
        &["heartbeat flow"],
    ),
    (
        11,
        super::ID,
        "flow_compactions",
        "flow_compactions",
        "*flow viewpoint finished floor:bytes",
        &[],
    ),
    (
        12,
        super::ID,
        "compaction_tasks",
        "compaction_tasks",
        "*flow viewpoint prioritized",
        &["prioritized flow"],
    ),
    (
        13,
        super::ID,
        "kept_ranges",
        "kept_ranges",
        "*flow *viewpoint after through weakest:bytes strongest:bytes",
        &[],
    ),
    (
        14,
        super::ID,
        "erasure_tasks",
        "erasure_tasks",
        "*flow *viewpoint until after through prioritized",
        &["prioritized flow viewpoint"],
    ),
    (
        20,
        KERNEL,
        "kernel_state",
        "kernel_state",
        "*id:int next_viewpoint activity",
        &[],
    ),
    (
        21,
        KERNEL,
        "kernelspace_nodes",
        "kernelspace_nodes",
        "*id content_length:int reserved etag= promoted= revision freed= marked= context={} sha384",
        &["freed id", "promoted marked"],
    ),
    (
        22,
        KERNEL,
        "kernelspace_edges",
        "kernelspace_edges",
        "*node *retainer",
        &["retainer node"],
    ),
    (
        23,
        KERNEL,
        "marking_tasks",
        "kernel_marking_tasks",
        "*flow *viewpoint upstream prioritized",
        &["prioritized flow viewpoint"],
    ),
    (
        24,
        KERNEL,
        "kernel_commits",
        "kernel_commits",
        "*viewpoint upstream covered sha384",
        &[],
    ),
    (
        25,
        KERNEL,
        "kernel_compactions",
        "kernel_compactions",
        "*id:int requested through finished viewpoint recheck",
        &[],
    ),
    (
        26,
        KERNEL,
        "bulk_orders",
        "kernel_bulk_orders",
        "*lowest highest coordinate bulkmanifest_start:int base_crc32c crc32c etag=",
        &[],
    ),
    (
        30,
        AUTH,
        "api_keys",
        "api_keys",
        "*id verifier name attributes expires disabled:int",
        &["!verifier"],
    ),
    (
        31,
        AUTH,
        "grants",
        "grants",
        "*object *relation *user",
        &["user object relation"],
    ),
];
const KERNEL: &str = crate::kernel::ID;
const AUTH: &str = crate::auth::ID;

/// A collection, and the table of its database that has it.
struct Table {
    database: &'static str,
    name: &'static str,
    collection: Collection,
    /// To read one row, or all.
    one: String,
    all: String,
    put: String,
    delete: String,
}
static TABLES: LazyLock<Vec<Table>> = LazyLock::new(|| {
    let table = |(id, database, table, name, fields, indexes): &(
        u32,
        &'static str,
        &'static str,
        &str,
        &str,
        &[&str],
    )| {
        let mut all: Vec<Field> = vec![];
        let mut key = vec![];
        for (id, field) in (1..).zip(fields.split(' ')) {
            let (field, default) = field
                .split_once('=')
                .map_or((field, None), |(f, d)| (f, Some(d)));
            let (field, kind) = field.split_once(':').unwrap_or((field, "text"));
            if field.starts_with('*') {
                key.push(id);
            }
            all.push(Field {
                id,
                name: field.trim_start_matches('*').into(),
                kind: kind.into(),
                default: default.map_or(Value::Null, |text| Value::Text(text.into())),
                dropped: false,
            });
        }
        let named = |name: &str| {
            all.iter()
                .find(|field| field.name == name)
                .expect("a field")
                .id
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
        let columns: Vec<_> = all.iter().map(|field| field.name.as_str()).collect();
        let columns = columns.join(",");
        let wanted: Vec<_> = (1..)
            .zip(&key)
            .map(|(n, id)| format!("{}=?{n}", all[*id as usize - 1].name))
            .collect();
        let wanted = wanted.join(" AND ");
        let values: Vec<_> = all.iter().map(|field| format!("?{}", field.id)).collect();
        Table {
            database,
            name: table,
            one: format!("SELECT {columns} FROM {table} WHERE {wanted}"),
            all: format!("SELECT {columns} FROM {table}"),
            put: format!(
                "INSERT INTO {table} ({columns}) VALUES ({})",
                values.join(",")
            ),
            delete: format!("DELETE FROM {table} WHERE {wanted}"),
            collection: Collection {
                id: *id,
                name: (*name).into(),
                // A client that reads an event may learn its digests, but none that says anything of keys or grants.
                group: if *database == AUTH { "auth" } else { "basin" }.into(),
                dropped: false,
                key,
                fields: all,
                indexes,
            },
        }
    };
    COLLECTIONS.iter().map(table).collect()
});
fn tables(database: &str) -> impl Iterator<Item = &'static Table> {
    TABLES
        .iter()
        .filter(move |table| table.database == database)
}
/// The collection of this name.
pub(crate) fn collection(name: &str) -> Result<&'static Collection> {
    Ok(&table(name)?.collection)
}
fn table(name: &str) -> Result<&'static Table> {
    let found = TABLES.iter().find(|table| table.collection.name == name);
    found.with_context(|| format!("no collection {name}"))
}
/// The schemas that a database has from its first edit on.
pub(crate) fn schemas(database: &str) -> Schemas {
    tables(database)
        .map(|table| (table.collection.id, table.collection.clone()))
        .collect()
}

fn value(value: &turso_core::Value) -> Result<Value> {
    use turso_core::Value as Turso;
    Ok(match value {
        Turso::Null => Value::Null,
        Turso::Blob(bytes) => Value::Bytes(bytes.clone()),
        Turso::Text(text) => Value::Text(text.as_str().into()),
        other => Value::Int(other.as_int().context("a number that isn't an integer")?),
    })
}
fn bound(value: &Value) -> turso_core::Value {
    use turso_core::Value as Turso;
    match value {
        Value::Null => Turso::Null,
        Value::Bytes(bytes) => Turso::from_blob(bytes.clone()),
        Value::Text(text) => Turso::build_text(text.clone()),
        Value::Int(n) => Turso::from_i64(*n),
    }
}
impl Table {
    fn read(&self, row: &turso_core::Row) -> Result<(Key, Row)> {
        let mut found = Row::new();
        let mut key = vec![];
        for (n, field) in self.collection.fields.iter().enumerate() {
            let value = value(row.get_value(n))?;
            if self.collection.key.contains(&field.id) {
                key.push(value);
            } else if value != field.default {
                found.insert(field.id, value);
            }
        }
        Ok((key, found))
    }
    fn get(&self, rows: &Rows, key: &[Value]) -> Result<Option<Row>> {
        let found = rows.select(&self.one, key.iter().map(bound), |row| {
            Ok(self.read(row)?.1)
        })?;
        ensure!(found.len() < 2, "two rows of {} with one key", self.name);
        Ok(found.into_iter().next())
    }
}

impl Read for Rows {
    fn get(&self, of: &str, key: &[Value]) -> Result<Option<Record>> {
        let table = table(of)?;
        let row = table.get(self, key)?;
        Ok(row.map(|row| Record {
            of: &table.collection,
            key: key.into(),
            row,
        }))
    }
    fn first(&self, scan: &Scan, limit: usize) -> Result<Vec<Record>> {
        let table = table(&scan.of.name)?;
        let names = scan.by.iter().map(|id| Ok(&*scan.of.field(*id)?.name));
        let names = names.collect::<Result<Vec<_>>>()?;
        let values: Vec<_> = scan.with.iter().chain(&scan.start).collect();
        ensure!(
            values.len() <= names.len() && !values.contains(&&Value::Null),
            "a scan that no index has"
        );
        let order = names
            .iter()
            .map(|name| format!("{name}{}", if scan.back { " DESC" } else { "" }));
        let order: Vec<_> = order.collect();
        let mut found = vec![];
        // After (a, b) is first what has a and is after b, and then what is after a, and likewise before it. One
        // query for both would look at every row.
        let (most, least) = (values.len(), (scan.with.len() + 1).min(values.len()));
        for some in (least..=most).rev() {
            let mut wanted = vec![];
            for (at, name) in names[..some].iter().enumerate() {
                let last = at + 1 == some && !scan.start.is_empty();
                let sign = match (last, scan.back, scan.inclusive && some == most) {
                    (false, ..) => "=",
                    (_, false, false) => ">",
                    (_, false, true) => ">=",
                    (_, true, false) => "<",
                    (_, true, true) => "<=",
                };
                wanted.push(format!("{name}{sign}?{}", at + 1));
            }
            let fields = scan.of.fields.iter();
            let columns: Vec<_> = fields
                .map(|field| match scan.without {
                    Some(without) if without == field.id => "NULL",
                    _ => &field.name,
                })
                .collect();
            let sql = format!(
                "SELECT {} FROM {}{}{} ORDER BY {} LIMIT ?{}",
                columns.join(","),
                table.name,
                if wanted.is_empty() { "" } else { " WHERE " },
                wanted.join(" AND "),
                order.join(","),
                some + 1,
            );
            // One text of it for any limit, as each is kept.
            let most = i64::try_from(limit - found.len()).unwrap_or(i64::MAX);
            let values = values[..some].iter().map(|value| bound(value));
            let values = values.chain([turso_core::Value::from_i64(most)]);
            found.extend(self.select(&sql, values, |row| {
                let (key, row) = table.read(row)?;
                let of = &table.collection;
                Ok(Record { of, key, row })
            })?);
            if found.len() == limit {
                break;
            }
        }
        Ok(found)
    }
}

/// Every row that `conn` sees of a database, as if it had none before.
pub(crate) fn all(database: &str, conn: &Arc<Connection>) -> Result<Changes> {
    let rows = Rows::of(conn.clone());
    let mut found = Changes::default();
    for table in tables(database) {
        let it = &table.collection;
        found.schema.insert(it.id, (None, Some(it.clone())));
        for (key, row) in rows.select(&table.all, [], |row| table.read(row))? {
            found.rows.insert((it.id, key), (None, Some(row)));
        }
    }
    Ok(found)
}
/// `summary` with all that `conn` sees of a database, which had nothing in it before.
pub(crate) fn summarize(
    summary: Summary,
    database: &str,
    conn: &Arc<Connection>,
) -> Result<Summary> {
    let mut summary = summary.with(schemas(database))?;
    let rows = Rows::of(conn.clone());
    for table in tables(database) {
        rows.each(&table.all, [], |row| {
            let (key, row) = table.read(row)?;
            summary.count(&table.collection, &key, &row);
            Ok(true)
        })?;
    }
    Ok(summary)
}
/// What a transaction changed: what `before` and `after` have for each key that it logged in `frame`.
pub(crate) fn between(
    database: &str,
    frame: &[u8],
    before: &Rows,
    after: &Rows,
) -> Result<Changes> {
    let mut changes = Changes::default();
    for (name, key) in touched(database, frame)? {
        let Some(table) = tables(database).find(|table| table.name == name) else {
            ensure!(
                name == "basin",
                "a change of {name}, which has no collection"
            );
            continue;
        };
        let at = (table.collection.id, key);
        let change = (table.get(before, &at.1)?, table.get(after, &at.1)?);
        if change.0 != change.1 {
            changes.rows.insert(at, change);
        }
    }
    Ok(changes)
}
/// Check that `changes` are of these databases alone, and have the schemas of those that are new.
pub(crate) fn validate(changes: &Changes, databases: &[&mut Writer]) -> Result<()> {
    let new = databases.iter().filter(|database| database.is_new());
    let schema: BTreeMap<_, _> = new
        .flat_map(|database| schemas(database.name()))
        .map(|(id, it)| (id, (None, Some(it))))
        .collect();
    ensure!(
        changes.schema == schema,
        "schemas other than those this server has"
    );
    let known: BTreeSet<_> = (databases.iter())
        .flat_map(|database| tables(database.name()))
        .map(|table| table.collection.id)
        .collect();
    ensure!(
        changes.rows.keys().all(|(id, _)| known.contains(id)),
        "rows of a database that the event doesn't change"
    );
    Ok(())
}
/// Delete every row of a database.
pub(super) fn clear(database: &str, rows: &Rows) -> Result<()> {
    for table in tables(database) {
        rows.each(&format!("DELETE FROM {}", table.name), [], |_| Ok(true))?;
    }
    Ok(())
}
/// Make the changes of a database to its rows, each of which has to be what it was.
pub(super) fn replay(changes: &Changes, database: &str, rows: &Rows) -> Result<()> {
    // First all that goes, so that nothing unique is there twice in between.
    let change = |table: &'static Table| {
        let id = table.collection.id;
        let range = changes.rows.range((id, vec![])..(id + 1, vec![]));
        range.map(move |((_, key), change): (_, &Change<Row>)| (table, key, change))
    };
    for (table, key, (old, _)) in tables(database).flat_map(change) {
        ensure!(
            table.get(rows, key)? == *old,
            "{} has another row than was there",
            table.name
        );
        if old.is_some() {
            rows.each(&table.delete, key.iter().map(bound), |_| Ok(true))?;
        }
    }
    for (table, key, (_, new)) in tables(database).flat_map(change) {
        let Some(new) = new else { continue };
        let mut key = key.iter();
        let mut values = vec![];
        for field in &table.collection.fields {
            values.push(match table.collection.key.contains(&field.id) {
                true => bound(key.next().context("a short key")?),
                false => bound(new.get(&field.id).unwrap_or(&field.default)),
            });
        }
        rows.each(&table.put, values, |_| Ok(true))?;
    }
    Ok(())
}
/// Have a rule change rows of a database in the transaction that `conn` is in.
pub(crate) fn decide(
    database: &str,
    conn: &Arc<Connection>,
    rule: impl FnOnce(&mut Draft<Rows>) -> Result<()>,
) -> Result<()> {
    let rows = Rows::of(conn.clone());
    let mut draft = Draft::over(&rows);
    rule(&mut draft)?;
    replay(&draft.finish(), database, &rows)
}
// Turso's logical frames, as far as they say which rows a transaction touched.

fn take<'a>(bytes: &mut &'a [u8], n: usize) -> Result<&'a [u8]> {
    let (some, rest) = bytes.split_at_checked(n).context("a short frame")?;
    *bytes = rest;
    Ok(some)
}
fn varint(bytes: &mut &[u8]) -> Result<u64> {
    let (mut n, mut shift) = (0, 0);
    loop {
        let byte = take(bytes, 1)?[0];
        ensure!(shift < 64, "a long varint");
        n |= u64::from(byte & 0x7f) << shift;
        if byte & 0x80 == 0 {
            return Ok(n);
        }
        shift += 7;
    }
}
/// As SQLite's records have them.
fn sqlite_varint(bytes: &mut &[u8]) -> Result<u64> {
    let mut n = 0;
    for _ in 0..8 {
        let byte = take(bytes, 1)?[0];
        n = n << 7 | u64::from(byte & 0x7f);
        if byte & 0x80 == 0 {
            return Ok(n);
        }
    }
    Ok(n << 8 | u64::from(take(bytes, 1)?[0]))
}
fn record(bytes: &[u8]) -> Result<Vec<Value>> {
    let mut head = bytes;
    let size = usize::try_from(sqlite_varint(&mut head)?)?;
    let used = bytes.len() - head.len();
    let mut head = bytes.get(used..size).context("a short record")?;
    let mut body = &bytes[size..];
    let mut values = vec![];
    while !head.is_empty() {
        let kind = usize::try_from(sqlite_varint(&mut head)?)?;
        let mut int = |n| -> Result<Value> {
            let bytes = take(&mut body, n)?;
            let sign = if bytes[0] & 0x80 == 0 { 0 } else { -1 };
            Ok(Value::Int(
                bytes.iter().fold(sign, |n, byte| n << 8 | i64::from(*byte)),
            ))
        };
        values.push(match kind {
            0 => Value::Null,
            1..=4 => int(kind)?,
            5 => int(6)?,
            6 => int(8)?,
            8 => Value::Int(0),
            9 => Value::Int(1),
            12.. if kind % 2 == 0 => Value::Bytes(take(&mut body, (kind - 12) / 2)?.into()),
            13.. => Value::Text(std::str::from_utf8(take(&mut body, (kind - 13) / 2)?)?.into()),
            _ => bail!("a value of serial type {kind}"),
        });
    }
    Ok(values)
}
/// The table and key of each row that the frame's transaction wrote or deleted.
fn touched(database: &str, frame: &[u8]) -> Result<BTreeSet<(String, Key)>> {
    const HEAD: usize = 40;
    ensure!(frame.len() >= HEAD, "a short frame");
    let word = |at: usize| u32::from_le_bytes(frame[at..at + 4].try_into().expect("four bytes"));
    let long = |at: usize| u64::from_le_bytes(frame[at..at + 8].try_into().expect("eight bytes"));
    ensure!(word(0) == 0x5845_564D, "a frame without portable changes");
    let mut rest = &frame[HEAD..];
    let mut extension = take(&mut rest, long(24).try_into()?)?;
    let mut operations = take(&mut rest, long(4).try_into()?)?;
    let mut names = BTreeMap::new();
    while !extension.is_empty() {
        let head = take(&mut extension, 8)?;
        let size = u32::from_le_bytes(head[4..].try_into()?);
        let mut message = take(&mut extension, size.try_into()?)?;
        ensure!(
            varint(&mut message)? as usize == message.len(),
            "another length of a message"
        );
        // Field 12 is a string, and field 13 a table: its id, and which string is its name.
        let (mut strings, mut tables) = (vec![], vec![]);
        while !message.is_empty() {
            let tag = varint(&mut message)?;
            if tag & 7 != 2 {
                varint(&mut message)?;
                continue;
            }
            let size = varint(&mut message)?;
            let mut field = take(&mut message, size.try_into()?)?;
            match tag >> 3 {
                12 => strings.push(std::str::from_utf8(field)?),
                13 => {
                    varint(&mut field)?;
                    let id = varint(&mut field)?;
                    let id = (id >> 1) as i64 ^ -((id & 1) as i64);
                    varint(&mut field)?;
                    tables.push((id as i32, varint(&mut field)? as usize));
                }
                _ => {}
            }
        }
        for (id, name) in tables {
            names.insert(id, *strings.get(name).context("a table without a name")?);
        }
    }
    let mut touched = BTreeSet::new();
    for _ in 0..word(12) {
        let head = take(&mut operations, 6)?;
        let id = i32::from_le_bytes(head[2..].try_into()?);
        let size = sqlite_varint(&mut operations)?;
        let mut payload = take(&mut operations, size.try_into()?)?;
        let mut more: &[u8] = &[];
        if head[1] & 2 != 0 {
            let size = sqlite_varint(&mut operations)?;
            more = take(&mut operations, size.try_into()?)?;
        }
        // The others are of indexes, or of the database's header.
        if head[0] > 1 {
            continue;
        }
        let name = *names.get(&id).context("a table without a name")?;
        let table = tables(database).find(|table| table.name == name);
        let key = if head[0] == 0 {
            let rowid = sqlite_varint(&mut payload)? as i64;
            let row = record(payload)?;
            // An integer key is the row's number, so the row has it as null.
            match table {
                None => vec![],
                Some(table) => (table.collection.key.iter())
                    .map(|id| match row.get(*id as usize - 1) {
                        Some(Value::Null) => Ok(Value::Int(rowid)),
                        Some(value) => Ok(value.clone()),
                        None => bail!("a row of {name} without its key"),
                    })
                    .collect::<Result<_>>()?,
            }
        } else {
            let mut key = None;
            while !more.is_empty() {
                let tag = varint(&mut more)?;
                let value = varint(&mut more)?;
                if tag & 7 == 2 {
                    let field = take(&mut more, value.try_into()?)?;
                    if tag >> 3 == 2 {
                        key = Some(record(field)?);
                    }
                }
            }
            key.context("a delete without its key")?
        };
        touched.insert((name.to_owned(), key));
    }
    Ok(touched)
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Threads may read one version at once, as reads of a Flow do, though it has one connection.
    #[test]
    fn threads_share_a_version() -> Result<()> {
        let mut writer = Writer::genesis(super::super::ID, super::super::SCHEMA)?;
        let flows: Vec<_> = (0..600)
            .map(|n| format!("{n}-{}", "x".repeat(200)))
            .collect();
        let first = crate::lexidecimal::Viewpoint::first();
        writer.decide(&0u8.into(), |draft| {
            let mut flows = flows.iter().map(|id| crate::commits::flow(id, &first));
            flows.try_for_each(|flow| draft.put(flow?))
        })?;
        for _ in 0..4 {
            let rows = Rows::of(writer.snapshot()?.connect()?);
            std::thread::scope(|scope| {
                for n in 0..8 {
                    let (rows, flows) = (&rows, &flows);
                    scope.spawn(move || {
                        for id in flows.iter().skip(n).step_by(4) {
                            let found = crate::commits::latest(rows, id).unwrap();
                            assert_eq!(
                                found.as_ref(),
                                Some(&crate::lexidecimal::Viewpoint::first())
                            );
                        }
                    });
                }
            });
        }
        Ok(())
    }

    /// Each collection has the columns, key, defaults, and indexes of its table, and each table is one.
    #[test]
    fn collections_are_what_the_tables_have() -> Result<()> {
        let kernel = crate::kernel::schema();
        let databases = [
            (super::super::ID, super::super::SCHEMA),
            (KERNEL, &kernel),
            (AUTH, crate::auth::SCHEMA),
        ];
        for (database, schema) in databases {
            let state = super::super::State::genesis_schema(database, schema)?;
            let rows = Rows::of(state.connection().clone());
            let text = |row: &turso_core::Row, n| Ok(row.get::<String>(n)?);
            let sql = "SELECT name FROM sqlite_master WHERE type='table' AND name NOT LIKE 'sqlite_%' AND name NOT LIKE '__turso%'";
            let mut found: BTreeSet<_> = rows
                .select(sql, [], |row| text(row, 0))?
                .into_iter()
                .collect();
            assert!(found.remove("basin"));
            assert_eq!(
                found,
                tables(database)
                    .map(|table| table.name.to_owned())
                    .collect()
            );
            for table in tables(database) {
                let it = &table.collection;
                let name = |id: &u32| it.fields[*id as usize - 1].name.clone();
                let sql = format!("PRAGMA table_info({})", table.name);
                let columns = rows.select(&sql, [], |row| {
                    let kind = match text(row, 2)?.as_str() {
                        "INTEGER" => "int",
                        "BLOB" => "bytes",
                        _ => "text",
                    };
                    // One that is worked out anew for each row is none.
                    let default = match row.get_value(4) {
                        turso_core::Value::Text(text) if text.as_str().starts_with('\'') => {
                            Value::Text(text.as_str().trim_matches('\'').into())
                        }
                        _ => Value::Null,
                    };
                    Ok((text(row, 1)?, kind.to_owned(), default, row.get::<i64>(5)?))
                })?;
                let place = |id| {
                    it.key
                        .iter()
                        .position(|key| *key == id)
                        .map_or(0, |n| n as i64 + 1)
                };
                let fields = it.fields.iter().map(|f| {
                    (
                        f.name.clone(),
                        f.kind.clone(),
                        f.default.clone(),
                        place(f.id),
                    )
                });
                assert_eq!(columns, fields.collect::<Vec<_>>(), "{}", table.name);
                let sql = format!("PRAGMA index_list({})", table.name);
                let mut indexes = BTreeSet::new();
                for (index, unique, origin) in rows.select(&sql, [], |row| {
                    Ok((text(row, 1)?, row.get::<i64>(2)?, text(row, 3)?))
                })? {
                    if origin != "pk" {
                        let columns =
                            rows.select(&format!("PRAGMA index_info({index})"), [], |row| {
                                text(row, 2)
                            })?;
                        indexes.insert((unique == 1, columns));
                    }
                }
                let known = it
                    .indexes
                    .iter()
                    .map(|index| (index.unique, index.fields.iter().map(name).collect()));
                assert_eq!(indexes, known.collect(), "{}", table.name);
            }
        }
        Ok(())
    }
}
