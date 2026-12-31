use super::*;
use proptest::{prelude::*, sample::Index as Pick};

/// What a server would have on disk.
type Rows = BTreeMap<(u32, Key), Row>;
#[derive(Clone, Debug, Default, PartialEq)]
struct Store {
    summary: Summary,
    rows: Rows,
}
impl Store {
    /// Make changes, if what they say was there is.
    fn make(&self, changes: &Changes) -> Result<Self> {
        let mut rows = self.rows.clone();
        for (at, (old, new)) in &changes.rows {
            let had = match new {
                Some(new) => rows.insert(at.clone(), new.clone()),
                None => rows.remove(at),
            };
            ensure!(had == *old, "another row than was there");
        }
        let summary = self.summary.after(changes)?;
        Ok(Self { summary, rows })
    }
    /// The digests, from nothing but what is there.
    fn counted(&self) -> Summary {
        let schemas = self.summary.schemas().clone();
        let mut summary = Summary::default().with(schemas.clone()).unwrap();
        for ((id, key), row) in &self.rows {
            summary.count(&schemas[id], key, row);
        }
        summary
    }
}
/// The net change between two states.
fn between(a: &Store, b: &Store) -> Changes {
    fn net<K: Ord + Clone, T: PartialEq + Clone>(
        a: &BTreeMap<K, T>,
        b: &BTreeMap<K, T>,
    ) -> BTreeMap<K, Change<T>> {
        let keys: BTreeSet<_> = a.keys().chain(b.keys()).collect();
        let pairs = keys.into_iter().map(|key| (key, (a.get(key), b.get(key))));
        let changed = pairs.filter(|(_, (old, new))| old != new);
        changed
            .map(|(key, (old, new))| (key.clone(), (old.cloned(), new.cloned())))
            .collect()
    }
    Changes {
        schema: net(a.summary.schemas(), b.summary.schemas()),
        rows: net(&a.rows, &b.rows),
    }
}
fn event(changes: Changes) -> Event {
    Event {
        milestone: 7u8.into(),
        parent: Some("ab".into()),
        changes,
    }
}

/// Something that an application does to its schemas or rows, and to which collection.
type Step = (Pick, What);
#[derive(Clone, Debug)]
enum What {
    Create {
        name: usize,
        group: bool,
    },
    Add {
        name: usize,
        kind: usize,
        default: Value,
    },
    Drop {
        field: Pick,
    },
    Restore {
        field: Pick,
    },
    Rename {
        field: Pick,
        name: usize,
    },
    RenameAll {
        name: usize,
    },
    Index {
        field: Pick,
    },
    Put {
        key: u8,
        values: Vec<(Pick, Value)>,
    },
    Delete {
        key: u8,
    },
}
/// Few names, so that they come back.
const NAMES: [&str; 5] = ["a", "b", "c", "d", "e"];
const KINDS: [&str; 3] = ["int", "text", "bytes"];
fn values() -> impl Strategy<Value = Value> {
    prop_oneof![
        Just(Value::Null),
        prop_oneof![-300i64..300, any::<i64>()].prop_map(Value::Int),
        "[a\0é]{0,3}".prop_map(Value::Text),
        prop::collection::vec(prop_oneof![Just(0), Just(255), any::<u8>()], 0..4)
            .prop_map(Value::Bytes),
    ]
}
/// Values that often start or end as others do.
fn alike() -> impl Strategy<Value = Value> {
    prop_oneof![
        values(),
        "[a\0]{0,2}".prop_map(Value::Text),
        prop::collection::vec(prop_oneof![Just(0), Just(255)], 0..3).prop_map(Value::Bytes),
        (-2i64..2).prop_map(Value::Int),
    ]
}
fn steps() -> impl Strategy<Value = Step> {
    let pick = any::<Pick>;
    let name = || 0..NAMES.len();
    let what = prop_oneof![
        1 => (name(), any::<bool>()).prop_map(|(name, group)| What::Create { name, group }),
        3 => (name(), 0..KINDS.len(), values()).prop_map(|(name, kind, default)| What::Add { name, kind, default }),
        2 => pick().prop_map(|field| What::Drop { field }),
        1 => pick().prop_map(|field| What::Restore { field }),
        1 => (pick(), name()).prop_map(|(field, name)| What::Rename { field, name }),
        1 => name().prop_map(|name| What::RenameAll { name }),
        1 => pick().prop_map(|field| What::Index { field }),
        8 => (0..4u8, prop::collection::vec((pick(), values()), 0..4)).prop_map(|(key, values)| What::Put { key, values }),
        3 => (0..4u8).prop_map(|key| What::Delete { key }),
    ];
    (pick(), what)
}
impl Store {
    /// Do what a step says, unless a rule forbids it.
    fn step(&mut self, (of, step): &Step) {
        let mut schemas = self.summary.schemas().clone();
        let named = |schemas: &Schemas, name: &str| schemas.values().any(|it| it.name == name);
        if let What::Create { name, group } = step {
            let id = schemas.len() as u32 + 1;
            if !named(&schemas, NAMES[*name]) {
                let key = Field {
                    id: 1,
                    name: "id".into(),
                    kind: "int".into(),
                    default: Value::Null,
                    dropped: false,
                };
                let group = if *group { "auth" } else { "basin" };
                let (name, group) = (NAMES[*name].into(), group.into());
                let it = Collection {
                    id,
                    name,
                    group,
                    dropped: false,
                    key: vec![1],
                    fields: vec![key],
                    indexes: vec![],
                };
                schemas.insert(id, it);
            }
            return self.adopt(schemas);
        }
        if schemas.is_empty() {
            return;
        }
        let id = of.index(schemas.len()) as u32 + 1;
        let taken = named(
            &schemas,
            NAMES[match step {
                What::RenameAll { name, .. } => *name,
                _ => 0,
            }],
        );
        let it = schemas.get_mut(&id).unwrap();
        let has = |it: &Collection, name: &str| it.fields.iter().any(|field| field.name == name);
        match step {
            What::Create { .. } => {}
            What::Add {
                name,
                kind,
                default,
                ..
            } => {
                if !has(it, NAMES[*name]) {
                    let kind = KINDS[*kind].to_owned();
                    let default = if default.is(&kind) {
                        default.clone()
                    } else {
                        Value::Null
                    };
                    it.fields.push(Field {
                        id: it.fields.len() as u32 + 1,
                        name: NAMES[*name].into(),
                        kind,
                        default,
                        dropped: false,
                    });
                }
            }
            What::Drop { field, .. } | What::Restore { field, .. } => {
                let field = field
                    .get(&(0..it.fields.len()).collect::<Vec<_>>())
                    .to_owned();
                it.fields[field].dropped = field > 0 && matches!(step, What::Drop { .. });
            }
            What::Rename { field, name, .. } => {
                if !has(it, NAMES[*name]) {
                    let field = field.index(it.fields.len());
                    it.fields[field].name = NAMES[*name].into();
                }
            }
            What::RenameAll { name, .. } => {
                if !taken {
                    it.name = NAMES[*name].into();
                }
            }
            What::Index { field, .. } => {
                let id = it.indexes.len() as u32 + 1;
                it.indexes.push(Index {
                    id,
                    fields: vec![field.get(&it.fields).id, 1],
                    unique: false,
                });
            }
            What::Put { key, values, .. } => {
                // A writer keeps what it doesn't know, here all that is dropped.
                let row = self
                    .rows
                    .entry((id, vec![Value::Int((*key).into())]))
                    .or_default();
                for (field, value) in values {
                    let field = field.get(&it.fields);
                    if field.id == 1 || field.dropped || !value.is(&field.kind) {
                        continue;
                    }
                    if *value == field.default {
                        row.remove(&field.id);
                    } else {
                        row.insert(field.id, value.clone());
                    }
                }
            }
            What::Delete { key, .. } => {
                self.rows.remove(&(id, vec![Value::Int((*key).into())]));
            }
        }
        self.adopt(schemas);
    }
    fn adopt(&mut self, schemas: Schemas) {
        self.summary = Summary::default().with(schemas).unwrap();
        self.summary = self.counted();
    }
}

proptest! {
    #![proptest_config(ProptestConfig::with_cases(std::env::var("PROPTEST_CASES").ok().and_then(|c| c.parse().ok()).unwrap_or(128)))]
    /// Whoever has only the events comes to the same rows, schemas, and digests, one by one or added up, and
    /// back again. No row that an event leaves out reads differently after it.
    #[test]
    fn schemas_and_rows_replay_undo_and_add_up(events in prop::collection::vec(prop::collection::vec(steps(), 1..8), 1..16), cut in any::<Pick>()) {
        let mut states = vec![Store::default()];
        let mut all = vec![];
        for steps in &events {
            let before = states.last().unwrap();
            let mut after = before.clone();
            steps.iter().for_each(|step| after.step(step));
            let made = event(between(before, &after));
            let bytes = made.encode(&after.summary).unwrap();
            crate::flexbuffer::check_layout(&bytes).unwrap();
            let (read, summary) = Event::decode(&bytes, &before.summary).unwrap();
            prop_assert_eq!(&read, &made);
            prop_assert_eq!(&summary, &after.summary);
            prop_assert_eq!(&before.make(&read.changes).unwrap(), &after);
            prop_assert_eq!(&after.make(&read.changes.clone().inverse()).unwrap(), before);
            prop_assert_eq!(&after.counted(), &after.summary);
            for ((id, key), row) in &before.rows {
                if read.changes.rows.contains_key(&(*id, key.clone())) {
                    continue;
                }
                let [old, new] = [before, &after].map(|state| &state.summary.schemas()[id]);
                for field in &old.fields {
                    let now = new.field(field.id).unwrap();
                    prop_assert_eq!(row.get(&field.id).unwrap_or(&field.default), row.get(&field.id).unwrap_or(&now.default));
                }
            }
            all.push(read.changes);
            states.push(after);
        }
        let from = cut.index(all.len());
        let mut net = Changes::default();
        for changes in &all[from..] {
            net.then(changes.clone()).unwrap();
        }
        let (first, last) = (&states[from], states.last().unwrap());
        prop_assert_eq!(&net, &between(first, last));
        prop_assert_eq!(&first.make(&net).unwrap(), last);
        // One event can say it all, by the last names.
        let bytes = event(net.clone()).encode(&last.summary).unwrap();
        prop_assert_eq!(Event::decode(&bytes, &first.summary).unwrap().0.changes, net);
    }
    /// Any reader finds in a document what was written, whatever its size.
    #[test]
    fn documents_read_as_written(tree in documents(), long in 0usize..70_000) {
        let long = "x".repeat(long);
        let tree = Tree::List(vec![tree.clone(), Tree::Text(long), tree]);
        let bytes = flex::encode(&tree.written());
        prop_assert!(tree.is(crate::flexbuffer::root(&bytes).unwrap()));
    }
    /// The encoding of a tuple sorts as its values do.
    #[test]
    fn tuples_sort_as_their_values(a in prop::collection::vec(alike(), 0..4), b in prop::collection::vec(alike(), 0..4)) {
        let encoded = |all: &[Value]| {
            let mut tuple = Tuple::default();
            all.iter().for_each(|one| { tuple.value(one); });
            tuple.bytes().to_vec()
        };
        prop_assert_eq!(encoded(&a).cmp(&encoded(&b)), a.cmp(&b));
    }
}

#[derive(Clone, Debug)]
enum Tree {
    Null,
    Bool(bool),
    Int(i64),
    Text(String),
    Blob(Vec<u8>),
    List(Vec<Tree>),
    Map(BTreeMap<String, Tree>),
}
fn documents() -> impl Strategy<Value = Tree> {
    let leaf = prop_oneof![
        Just(Tree::Null),
        any::<bool>().prop_map(Tree::Bool),
        any::<i64>().prop_map(Tree::Int),
        (-300i64..300).prop_map(Tree::Int),
        "[a-c]{0,2}".prop_map(Tree::Text),
        prop::collection::vec(any::<u8>(), 0..300).prop_map(Tree::Blob),
    ];
    leaf.prop_recursive(4, 64, 8, |inner| {
        prop_oneof![
            prop::collection::vec(inner.clone(), 0..8).prop_map(Tree::List),
            prop::collection::btree_map("[a-c]{0,2}", inner, 0..6).prop_map(Tree::Map),
        ]
    })
}
impl Tree {
    fn written(&self) -> flex::Value<'_> {
        match self {
            Tree::Null => flex::Value::Null,
            Tree::Bool(yes) => flex::Value::Bool(*yes),
            Tree::Int(n) => flex::Value::Int(*n),
            Tree::Text(text) => flex::Value::Text(text.into()),
            Tree::Blob(blob) => flex::Value::Blob(blob.into()),
            Tree::List(all) => flex::Value::Vector(all.iter().map(Self::written).collect()),
            Tree::Map(all) => flex::Value::Map(
                all.iter()
                    .map(|(key, one)| (key.as_str(), one.written()))
                    .collect(),
            ),
        }
    }
    fn is(&self, found: Reader) -> bool {
        match self {
            Tree::Null => found.flexbuffer_type().is_null(),
            Tree::Bool(yes) => found.get_bool() == Ok(*yes),
            Tree::Int(n) => found.get_i64() == Ok(*n),
            Tree::Text(text) => found.get_str() == Ok(text),
            Tree::Blob(blob) => found.get_blob().is_ok_and(|found| found.0 == blob),
            Tree::List(all) => {
                let found = found.get_vector().unwrap();
                found.len() == all.len()
                    && all
                        .iter()
                        .zip(found.iter())
                        .all(|(one, found)| one.is(found))
            }
            Tree::Map(all) => {
                let found = found.get_map().unwrap();
                found.len() == all.len()
                    && all.iter().all(|(key, one)| one.is(found.idx(key.as_str())))
            }
        }
    }
}

/// A collection of two fields, and an event that changes one of its rows.
fn small() -> (Summary, Collection, Event) {
    let field = |id, name: &str, default| Field {
        id,
        name: name.into(),
        kind: "text".into(),
        default,
        dropped: false,
    };
    let it = Collection {
        id: 1,
        name: "a".into(),
        group: "basin".into(),
        dropped: false,
        key: vec![1],
        fields: vec![
            field(1, "id", Value::Null),
            field(3, "b", Value::Text("d".into())),
        ],
        indexes: vec![],
    };
    let mut summary = Summary::default()
        .with(BTreeMap::from([(1, it.clone())]))
        .unwrap();
    let key = vec![Value::Text("k".into())];
    let old = Row::from([(3, Value::Text("old".into()))]);
    summary.count(&it, &key, &old);
    let rows = BTreeMap::from([((1, key), (Some(old), Some(Row::new())))]);
    (
        summary,
        it,
        event(Changes {
            rows,
            ..Default::default()
        }),
    )
}
/// Rows from before a change of a schema have to mean the same after it.
#[test]
fn schemas_that_break_a_rule_are_refused() {
    let (before, it, _) = small();
    let altered = |alter: &dyn Fn(&mut Collection)| {
        let mut new = it.clone();
        alter(&mut new);
        let schema =
            BTreeMap::from([(new.id, (before.schemas().get(&new.id).cloned(), Some(new)))]);
        let changes = Changes {
            schema,
            ..Default::default()
        };
        let after = before.after(&changes).unwrap();
        Event::decode(&event(changes).encode(&after).unwrap(), &before).map(drop)
    };
    let add = |id| Field {
        id,
        name: "c".into(),
        ..it.fields[1].clone()
    };
    altered(&|it| it.fields[1].dropped = true).unwrap();
    altered(&|it| it.fields.push(add(4))).unwrap();
    type Rule<'a> = (&'a str, &'a dyn Fn(&mut Collection));
    let rules: [Rule; 13] = [
        ("a new field has an older id", &|it| it.fields.push(add(2))),
        ("an id is zero", &|it| it.fields.push(add(0))),
        ("two have one id", &|it| it.fields.push(add(3))),
        ("the default changes", &|it| {
            it.fields[1].default = Value::Null
        }),
        ("the type changes", &|it| it.fields[0].kind = "int".into()),
        ("a type and its default change", &|it| {
            (it.fields[1].kind, it.fields[1].default) = ("int".into(), Value::Null)
        }),
        ("a field is gone", &|it| drop(it.fields.pop())),
        ("two fields have one name", &|it| {
            it.fields[1].name = "id".into()
        }),
        ("two collections have one name", &|it| it.id = 2),
        ("a zero byte is in a name", &|it| it.name = "a\0b".into()),
        ("a zero byte is in a field's name", &|it| {
            it.fields[1].name = "a\0b".into()
        }),
        ("the key changes", &|it| it.key = vec![3]),
        ("its group changes", &|it| it.group = "auth".into()),
    ];
    for (rule, alter) in rules {
        assert!(altered(alter).is_err(), "{rule}");
    }
}
/// A row has one form in an event, and an event one state.
#[test]
fn rows_have_one_form() {
    let (before, it, made) = small();
    let after = before.after(&made.changes).unwrap();
    let text = |text: &'static str| flex::Value::Text(text.into());
    let row = |fields: &[(&'static str, &'static str)]| {
        flex::Value::Map(
            fields
                .iter()
                .map(|(name, value)| (*name, text(value)))
                .collect(),
        )
    };
    let state = |state: &Summary| state.state()["basin"].clone();
    let written = |rows: Vec<[flex::Value<'static>; 2]>, state: String| {
        let map = |all: Vec<(&'static str, flex::Value<'static>)>| {
            flex::Value::Map(all.into_iter().collect())
        };
        let rows = flex::Value::Vector(
            rows.into_iter()
                .map(|pair| flex::Value::Vector(pair.into()))
                .collect(),
        );
        let edits = map(vec![(
            "a",
            map(vec![
                ("key", flex::Value::Vector(vec![text("id")])),
                ("rows", rows),
            ]),
        )]);
        let species = Extension::WellKnownSymbol("species".into())
            .payload()
            .unwrap();
        flex::encode(&flex::Value::Vector(vec![
            flex::Value::Extension(species),
            text(crate::event::NAMESPACE),
            text(COMMAND),
            map(vec![
                ("rules", text(RULES)),
                ("milestone", text("7")),
                ("parent", text("ab")),
                (
                    "state",
                    map(vec![("basin", flex::Value::Text(state.into()))]),
                ),
                ("schema", flex::Value::Vector(vec![])),
                ("edits", edits),
            ]),
        ]))
    };
    let (old, new) = (|| row(&[("b", "old")]), || row(&[("id", "k")]));
    let bytes = written(vec![[old(), new()]], state(&after));
    assert_eq!(bytes, made.encode(&after).unwrap());
    assert_eq!(
        Event::decode(&bytes, &before).unwrap(),
        (made, after.clone())
    );

    let nothing = || flex::Value::Null;
    let key = vec![Value::Text("k".into())];
    let default = Row::from([(3, it.fields[1].default.clone())]);
    let change = (
        Some(Row::from([(3, Value::Text("old".into()))])),
        Some(default),
    );
    let spelled = before
        .after(&Changes {
            rows: BTreeMap::from([((1, key), change)]),
            ..Default::default()
        })
        .unwrap();
    let mut more = after.clone();
    more.count(&it, &[Value::Text("l".into())], &Row::new());
    let bad = [
        (
            "a default spelled out",
            vec![[old(), row(&[("id", "k"), ("b", "d")])]],
            &spelled,
        ),
        (
            "a field that is the same",
            vec![[row(&[("b", "d")]), new()]],
            &before,
        ),
        ("no field that changes", vec![[row(&[]), new()]], &before),
        (
            "no such field",
            vec![[old(), row(&[("id", "k"), ("c", "x")])]],
            &after,
        ),
        ("no key", vec![[old(), row(&[])]], &after),
        (
            "nothing before or after",
            vec![[old(), new()], [nothing(), nothing()]],
            &after,
        ),
        ("no row", vec![], &before),
        ("another state", vec![[old(), new()]], &before),
        (
            "out of order",
            vec![[nothing(), row(&[("id", "l")])], [old(), new()]],
            &more,
        ),
        (
            "one row twice",
            vec![[old(), new()], [old(), new()]],
            &after,
        ),
    ];
    for (what, rows, after) in bad {
        assert!(
            Event::decode(&written(rows, state(after)), &before).is_err(),
            "{what}"
        );
    }
    let good = vec![[old(), new()], [nothing(), row(&[("id", "l")])]];
    assert_eq!(
        Event::decode(&written(good, state(&more)), &before)
            .unwrap()
            .1,
        more
    );
}

#[derive(serde::Deserialize)]
struct Vectors {
    /// Values and their encoding, from FoundationDB's own description or by its rules.
    tuples: Vec<(serde_json::Value, String)>,
    /// `ingestrows` commands of a Timeline, and the state after each.
    events: Vec<(String, BTreeMap<String, String>)>,
}
/// Digests shared with the TypeScript tests.
#[test]
fn shared_digests() {
    let vectors: Vectors =
        serde_json::from_str(include_str!("../../tests/vectors/rows.json")).unwrap();
    let bytes = |hex: &str| -> Vec<u8> {
        (0..hex.len())
            .step_by(2)
            .map(|at| u8::from_str_radix(&hex[at..at + 2], 16).unwrap())
            .collect()
    };
    for (value, encoded) in vectors.tuples {
        let value = match &value {
            serde_json::Value::Null => Value::Null,
            serde_json::Value::String(text) => Value::Text(text.clone()),
            other if other["int"].is_string() => {
                Value::Int(other["int"].as_str().unwrap().parse().unwrap())
            }
            other => Value::Bytes(bytes(other["bytes"].as_str().unwrap())),
        };
        assert_eq!(
            Tuple::default().value(&value).bytes(),
            bytes(&encoded),
            "{value:?}"
        );
    }
    let mut summary = Summary::default();
    for (event, state) in vectors.events {
        summary = Event::decode(&bytes(&event), &summary).unwrap().1;
        assert_eq!(summary.state(), state);
    }
}
