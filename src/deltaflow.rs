//! The Jet's `deltaflow` command: requests, the Flow positions they are checked
//! against, and replies.
use crate::{
    auth::Refusal,
    checksum, envbuf, event,
    flexbuffer::{self, Extension},
    lexidecimal, turso,
};
use anyhow::{Context, Result, ensure};
use bytes::Bytes;
use flexbuffers::{FlexBufferType, MapReader, Reader};
use num_bigint::{BigInt, BigUint};
use serde::Serialize;
use std::{collections::BTreeMap, num::NonZeroUsize, ops::Range, sync::Arc};
use turso_core::{Connection, Value};
use uuid::Uuid;

pub const COMMAND: &str = "sts/0/databasin/deltaflow";
const SCHEMA: &str = "CREATE TABLE jet (id INTEGER PRIMARY KEY CHECK (id = 1), milestone TEXT NOT NULL); CREATE TABLE flows (id TEXT PRIMARY KEY NOT NULL, revision TEXT NOT NULL CHECK (revision <> ''), milestone TEXT NOT NULL, update_id BLOB NOT NULL, strength BLOB NOT NULL DEFAULT x'', coordinate TEXT NOT NULL, crc32c TEXT NOT NULL); INSERT INTO jet VALUES (1, '0');";
pub fn schema() -> String {
    format!("{SCHEMA} {}", crate::flow_orders::SCHEMA)
}
const MAX_UPDATE_ID: usize = 64;
pub const MAX_STRENGTH: usize = 64;
/// The nested, eight-byte-aligned EnvBuf that each event must be.
const EVENT_DESCRIPTOR: u8 = envbuf::NESTED << 5 | 3;

/// A Flow's last DeltaEvent: zero with an empty id when it has none.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct Position {
    pub milestone: BigUint,
    pub update: Vec<u8>,
}

/// A Flow as its last DeltaEvent left it.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct Latest {
    pub at: Position,
    pub strength: Vec<u8>,
}

#[derive(Clone, Debug, PartialEq, Eq)]
struct Delta {
    at: Position,
    /// Its own id, which is empty if it has no events.
    update: Vec<u8>,
    /// Where the request holds each event.
    events: Vec<Range<usize>>,
    weakness: Vec<u8>,
    strength: Vec<u8>,
}

/// A valid request, whose exact bytes its Jet journals. Clones share them.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Request {
    bytes: Bytes,
    deltas: Arc<BTreeMap<String, Delta>>,
}

/// One client event, as its Flow's BulkOrders hold it.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Event<'a> {
    /// Its delta's.
    pub update: &'a [u8],
    /// The strength that its delta leaves the Flow at, if this is the last of it.
    pub strength: Option<&'a [u8]>,
    /// Where the request has it.
    pub start: usize,
    pub bytes: &'a [u8],
}

fn exactly(map: &MapReader<&[u8]>, fields: &[&str]) -> Result<()> {
    ensure!(
        map.iter_keys().eq(fields.iter().copied()),
        "expected only the fields {fields:?}"
    );
    Ok(())
}

fn blob<'a>(reader: Reader<&'a [u8]>, what: &str) -> Result<&'a [u8]> {
    ensure!(
        reader.flexbuffer_type() == FlexBufferType::Blob,
        "{what} must be a blob"
    );
    Ok(reader.get_blob()?.0)
}

impl Request {
    pub fn decode(bytes: impl Into<Bytes>) -> Result<Self> {
        let bytes = bytes.into();
        let deltas = Self::deltas(&bytes)?;
        Ok(Self {
            bytes,
            deltas: deltas.into(),
        })
    }

    fn deltas(bytes: &[u8]) -> Result<BTreeMap<String, Delta>> {
        let tuple = flexbuffer::root(bytes)?.get_vector()?;
        ensure!(
            tuple.len() == 4
                && flexbuffer::read(tuple.index(0)?)?
                    == Extension::WellKnownSymbol("species".into())
                && tuple.index(1)?.get_str()? == event::NAMESPACE
                && tuple.index(2)?.get_str()? == COMMAND,
            "expected a deltaflow tuple"
        );
        let query = tuple.index(3)?.get_map()?;
        exactly(&query, &["deltas"])?;
        let flows = query.index("deltas")?.get_map()?;
        ensure!(!flows.is_empty(), "a request must name a Flow");
        let mut deltas = BTreeMap::<String, Delta>::new();
        for flow in flows.iter_keys() {
            event::valid_flow(flow)?;
            ensure!(
                deltas
                    .last_key_value()
                    .is_none_or(|(last, _)| last.as_str() < flow),
                "Flow ids must be unique and sorted"
            );
            let delta = Self::delta(bytes, flows.index(flow)?)
                .with_context(|| format!("invalid delta for Flow {flow:?}"))?;
            deltas.insert(flow.into(), delta);
        }
        Ok(deltas)
    }

    fn delta(bytes: &[u8], reader: Reader<&[u8]>) -> Result<Delta> {
        let map = reader.get_map()?;
        let fields = ["events", "milestone", "strength", "updates", "weakness"];
        exactly(&map, &fields)?;
        let level = |field| {
            let level = blob(map.index(field)?, field)?;
            ensure!(
                level.len() <= MAX_STRENGTH,
                "`{field}` has at most {MAX_STRENGTH} bytes"
            );
            Ok::<_, anyhow::Error>(level.to_vec())
        };
        let milestone = lexidecimal::decode(map.index("milestone")?.get_str()?)?
            .to_biguint()
            .context("a Milestone cannot be negative")?;
        let mut updates = vec![];
        for update in map.index("updates")?.get_vector()?.iter() {
            let update = blob(update, "an update id")?;
            ensure!(
                update.len() <= MAX_UPDATE_ID,
                "an update id has at most {MAX_UPDATE_ID} bytes"
            );
            updates.push(update.to_vec());
        }
        ensure!(
            updates.len() <= 2,
            "a delta has one update id, after the last one's"
        );
        let mut updates = updates.into_iter();
        let last = updates.next().context("missing the last update id")?;
        ensure!(
            last.is_empty() == (milestone == BigUint::ZERO),
            "only Milestone zero has an empty update id"
        );
        let feed = map.index("events")?;
        let events = if feed.flexbuffer_type() == FlexBufferType::Null {
            vec![]
        } else {
            Self::feed(bytes, blob(feed, "a feed")?)?
        };
        let update = updates.next();
        ensure!(
            update.is_some() != events.is_empty(),
            "a delta has an update id exactly when it has events"
        );
        ensure!(
            update.as_ref().is_none_or(|update| !update.is_empty()),
            "a delta's update id cannot be empty"
        );
        Ok(Delta {
            at: Position {
                milestone,
                update: last,
            },
            update: update.unwrap_or_default(),
            events,
            weakness: level("weakness")?,
            strength: level("strength")?,
        })
    }

    fn feed(bytes: &[u8], feed: &[u8]) -> Result<Vec<Range<usize>>> {
        ensure!(!feed.is_empty(), "a feed without events must be null");
        // The reader returns a checked slice of this exact FlexBuffer.
        let base = (feed.as_ptr() as usize)
            .checked_sub(bytes.as_ptr() as usize)
            .context("feed outside its request")?;
        ensure!(base + feed.len() <= bytes.len(), "feed outside its request");
        let events = envbuf::all(feed)?;
        ensure!(
            events
                .iter()
                .all(|event| feed[event.start + 3] == EVENT_DESCRIPTOR),
            "each event must be one nested EnvBuf with eight-byte alignment"
        );
        Ok(events
            .iter()
            .map(|event| base + event.start..base + event.end)
            .collect())
    }

    pub fn bytes(&self) -> &[u8] {
        &self.bytes
    }
    /// The same request, with its bytes counted by `hold`.
    pub fn held_by(mut self, hold: impl FnOnce(Bytes) -> Bytes) -> Self {
        self.bytes = hold(self.bytes);
        self
    }
    pub fn flows(&self) -> impl Iterator<Item = &String> {
        self.deltas.keys()
    }
    /// Each Flow's position before this request, and the events it appends.
    pub fn appends(
        &self,
    ) -> impl Iterator<Item = (&String, &Position, impl Iterator<Item = Event<'_>>)> {
        self.deltas.iter().map(move |(flow, delta)| {
            let last = delta.events.last();
            let events = delta.events.iter().map(move |range| Event {
                update: &delta.update,
                strength: (Some(range) == last).then_some(&delta.strength),
                start: range.start,
                bytes: &self.bytes[range.clone()],
            });
            (flow, &delta.at, events)
        })
    }
    /// Whether it appends anything, rather than only confirming.
    pub fn writes(&self) -> bool {
        self.deltas.values().any(|delta| !delta.events.is_empty())
    }
}

/// What the Jet records of a Flow.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Row {
    pub revision: Uuid,
    pub at: Position,
    pub strength: Vec<u8>,
    /// The end of the Flow's coordinate run, and its checksum.
    pub coordinate: BigUint,
    pub crc32c: u32,
}

impl Row {
    pub fn new(revision: Uuid) -> Self {
        Self {
            revision,
            at: Position::default(),
            strength: vec![],
            coordinate: BigUint::ZERO,
            crc32c: 0,
        }
    }
    pub fn append(&mut self, event: Event) {
        self.at.milestone += 1u8;
        self.at.update = event.update.to_vec();
        if let Some(strength) = event.strength {
            self.strength = strength.to_vec();
        }
        self.coordinate += event.bytes.len();
        self.crc32c = checksum::append(self.crc32c, event.bytes);
    }

    pub(crate) fn load(conn: &Arc<Connection>, flow: &str) -> Result<Option<Self>> {
        let mut query = conn.prepare(
            "SELECT revision, milestone, update_id, strength, coordinate, crc32c FROM flows WHERE id = ?1",
        )?;
        query.bind_at(
            NonZeroUsize::new(1).unwrap(),
            Value::build_text(flow.to_owned()),
        )?;
        let mut found = None;
        query.run_with_row_callback(|row| {
            let blob = |n| match row.get::<&Value>(n)? {
                Value::Blob(bytes) => Ok(bytes.to_vec()),
                _ => Err(turso_core::LimboError::InternalError(
                    "an update id or a strength must be a blob".into(),
                )),
            };
            found = Some((
                row.get::<String>(0)?,
                row.get::<String>(1)?,
                blob(2)?,
                blob(3)?,
                row.get::<String>(4)?,
                row.get::<String>(5)?,
            ));
            Ok(())
        })?;
        found
            .map(
                |(revision, milestone, update, strength, coordinate, crc32c)| {
                    let decimal: BigUint = coordinate.parse()?;
                    ensure!(decimal.to_string() == coordinate, "invalid coordinate");
                    Ok(Self {
                        revision: turso::revision(&revision)?,
                        at: Position {
                            milestone: lexidecimal::decode(&milestone)?
                                .to_biguint()
                                .context("negative Flow Milestone")?,
                            update,
                        },
                        strength,
                        coordinate: decimal,
                        crc32c: checksum::parse(&crc32c)?,
                    })
                },
            )
            .transpose()
    }

    fn store(&self, conn: &Arc<Connection>, flow: &str) -> Result<()> {
        let mut query = conn.prepare("INSERT INTO flows (id, revision, milestone, update_id, strength, coordinate, crc32c) VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7) ON CONFLICT (id) DO UPDATE SET milestone = excluded.milestone, update_id = excluded.update_id, strength = excluded.strength, coordinate = excluded.coordinate, crc32c = excluded.crc32c")?;
        for (index, value) in [
            Value::build_text(flow.to_owned()),
            Value::build_text(self.revision.to_string()),
            Value::build_text(positive(&self.at.milestone)),
            Value::from_blob(self.at.update.clone()),
            Value::from_blob(self.strength.clone()),
            Value::build_text(self.coordinate.to_string()),
            Value::build_text(checksum::format(self.crc32c)),
        ]
        .into_iter()
        .enumerate()
        {
            query.bind_at(NonZeroUsize::new(index + 1).unwrap(), value)?;
        }
        query.run_ignore_rows()?;
        Ok(())
    }
}

pub fn positive(milestone: &BigUint) -> String {
    lexidecimal::encode(&BigInt::from(milestone.clone()))
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Verdict {
    Accepted,
    /// The Basin has no such Flow.
    Missing(String),
    /// Every named Flow's latest.
    Conflict(BTreeMap<String, Latest>),
}

/// Requests accepted for one event, each checked against those before it.
#[derive(Default)]
pub struct Draft {
    rows: BTreeMap<String, Row>,
    /// How strong each Flow that the requests append to was before them.
    strengths: BTreeMap<String, Vec<u8>>,
    requests: Vec<Request>,
}

impl Draft {
    /// Accept the request if every Flow it names is where it expects, and no stronger
    /// than it allows for; `load` finds a Flow that this draft has not touched.
    pub fn decide(
        &mut self,
        request: Request,
        mut load: impl FnMut(&str) -> Result<Option<Row>>,
    ) -> Result<Verdict> {
        let mut rows = BTreeMap::new();
        for flow in request.flows() {
            let row = match self.rows.get(flow) {
                Some(row) => row.clone(),
                None => match load(flow)? {
                    Some(row) => row,
                    None => return Ok(Verdict::Missing(flow.clone())),
                },
            };
            rows.insert(flow.clone(), row);
        }
        let differs = |(flow, delta): (&String, &Delta)| {
            let row = &rows[flow];
            row.at != delta.at || row.strength > delta.weakness || row.strength > delta.strength
        };
        if request.deltas.iter().any(differs) {
            let latest = rows.into_iter().map(|(flow, row)| {
                let Row { at, strength, .. } = row;
                (flow, Latest { at, strength })
            });
            return Ok(Verdict::Conflict(latest.collect()));
        }
        for (flow, at, events) in request.appends() {
            let row = rows.get_mut(flow).expect("every named Flow was found");
            let strength = row.strength.clone();
            for event in events {
                row.append(event);
            }
            // A Flow that is only confirmed is not recorded.
            if row.at != *at {
                self.rows.insert(flow.clone(), row.clone());
                self.strengths.entry(flow.clone()).or_insert(strength);
            }
        }
        if request.writes() {
            self.requests.push(request);
        }
        Ok(Verdict::Accepted)
    }
    /// The requests to journal: null feeds alone append nothing.
    pub fn requests(&self) -> &[Request] {
        &self.requests
    }
    pub(crate) fn strengths(&self) -> &BTreeMap<String, Vec<u8>> {
        &self.strengths
    }
    pub(crate) fn store(&self, conn: &Arc<Connection>) -> Result<()> {
        for (flow, row) in &self.rows {
            row.store(conn, flow)?;
        }
        Ok(())
    }

    /// Check that replaying these requests on `before` gives `after`.
    pub(crate) fn verify(
        requests: Vec<Request>,
        before: Option<&Arc<Connection>>,
        after: &Arc<Connection>,
    ) -> Result<()> {
        let mut draft = Self::default();
        for request in requests {
            ensure!(request.writes(), "journaled deltaflow appends nothing");
            let verdict = draft.decide(request, |flow| {
                if let Some(conn) = before
                    && let Some(row) = Row::load(conn, flow)?
                {
                    return Ok(Some(row));
                }
                // The first event records the revision the Basin gave; until then
                // a Flow can only have been confirmed at Milestone zero.
                let revision = Row::load(after, flow)?.map_or(Uuid::nil(), |row| row.revision);
                Ok(Some(Row::new(revision)))
            })?;
            ensure!(
                verdict == Verdict::Accepted,
                "journaled deltaflow does not follow its Flows: {verdict:?}"
            );
        }
        for (flow, row) in &draft.rows {
            ensure!(
                Row::load(after, flow)?.as_ref() == Some(row),
                "recovered Flow {flow:?} disagrees with its deltaflow"
            );
        }
        Ok(())
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Code {
    Malformed,
    Unauthenticated,
    Forbidden,
    FlowNotFound,
    Conflict,
    Internal,
    Stopped,
}
impl From<Refusal> for Code {
    fn from(refusal: Refusal) -> Self {
        match refusal {
            Refusal::Unauthenticated => Self::Unauthenticated,
            Refusal::Forbidden => Self::Forbidden,
        }
    }
}
impl Code {
    fn name(self) -> &'static str {
        match self {
            Self::Malformed => "malformed",
            Self::Unauthenticated => Refusal::Unauthenticated.code(),
            Self::Forbidden => Refusal::Forbidden.code(),
            Self::FlowNotFound => "flow_not_found",
            Self::Conflict => "conflict",
            Self::Internal => "internal",
            Self::Stopped => "stopped",
        }
    }
}

/// An answer, without the Milestone it was given at.
#[derive(Clone, Debug)]
pub enum Outcome {
    Success,
    Conflict(BTreeMap<String, Latest>),
    Failure(Code, String),
}

#[derive(Serialize)]
struct Problem<'a> {
    code: &'a str,
    message: &'a str,
}
/// A Flow's latest, in a reply.
#[derive(Serialize)]
pub(crate) struct Told<'a> {
    milestone: String,
    #[serde(with = "serde_bytes")]
    strength: &'a [u8],
    #[serde(with = "serde_bytes")]
    update: &'a [u8],
}
impl<'a> From<&'a Latest> for Told<'a> {
    fn from(latest: &'a Latest) -> Self {
        Self {
            milestone: positive(&latest.at.milestone),
            strength: &latest.strength,
            update: &latest.at.update,
        }
    }
}
#[derive(Serialize)]
struct Observed {
    milestone: String,
}
#[derive(Serialize)]
struct Reply<'a> {
    error: Option<Problem<'a>>,
    latest: Option<BTreeMap<&'a str, Told<'a>>>,
    timelines: BTreeMap<&'a str, Observed>,
}

impl Outcome {
    pub fn code(&self) -> Option<Code> {
        match self {
            Self::Success => None,
            Self::Conflict(_) => Some(Code::Conflict),
            Self::Failure(code, _) => Some(*code),
        }
    }
    /// Encode the reply; `milestone` is the Jet's published one, or a success's own.
    pub fn encode(&self, milestone: &BigUint) -> Result<Vec<u8>> {
        let (message, latest) = match self {
            Self::Success => ("", None),
            Self::Conflict(latest) => (
                "a Flow has a different last event, or is stronger",
                Some(latest.iter().map(|(f, l)| (f.as_str(), l.into())).collect()),
            ),
            Self::Failure(_, message) => (message.as_str(), None),
        };
        let milestone = positive(milestone);
        Ok(flexbuffers::to_vec(Reply {
            error: self.code().map(|code| Problem {
                code: code.name(),
                message,
            }),
            latest,
            timelines: BTreeMap::from([("jet", Observed { milestone })]),
        })?)
    }
}

/// Whether an encoded reply is `stopped`.
pub fn is_stopped(reply: &[u8]) -> bool {
    flexbuffer::root(reply).is_ok_and(|reply| {
        let error = reply.as_map().idx("error").as_map();
        error.idx("code").as_str() == Code::Stopped.name()
    })
}

/// What a client asks of one Flow.
#[derive(Clone, Debug, Default)]
pub struct Append {
    /// The last event it knows of.
    pub at: Position,
    /// The id of what it appends, if it has events.
    pub update: Vec<u8>,
    /// Complete DeltaEvents.
    pub events: Vec<Vec<u8>>,
    pub weakness: Vec<u8>,
    pub strength: Vec<u8>,
}

/// Encode a client's request. Decoding checks it.
pub fn encode(appends: &BTreeMap<String, Append>) -> Result<Vec<u8>> {
    #[derive(Serialize)]
    struct Fields {
        events: Option<serde_bytes::ByteBuf>,
        milestone: String,
        strength: serde_bytes::ByteBuf,
        updates: Vec<serde_bytes::ByteBuf>,
        weakness: serde_bytes::ByteBuf,
    }
    #[derive(Serialize)]
    struct Query<'a> {
        deltas: BTreeMap<&'a str, Fields>,
    }
    let deltas = appends
        .iter()
        .map(|(flow, append)| {
            let writes = !append.events.is_empty();
            let updates = [Some(&append.at.update), writes.then_some(&append.update)];
            let updates = updates.into_iter().flatten();
            let fields = Fields {
                events: writes.then(|| append.events.concat().into()),
                milestone: positive(&append.at.milestone),
                strength: append.strength.clone().into(),
                updates: updates.map(|id| id.clone().into()).collect(),
                weakness: append.weakness.clone().into(),
            };
            (flow.as_str(), fields)
        })
        .collect();
    let species = Extension::WellKnownSymbol("species".into()).payload()?;
    Ok(flexbuffers::to_vec((
        species,
        event::NAMESPACE,
        COMMAND,
        Query { deltas },
    ))?)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{reservoir::Reservoir, timeline};
    use proptest::prelude::*;

    const REVISION: Uuid = uuid::uuid!("00000000-0000-4000-8000-000000000007");
    const FLOWS: [&str; 3] = ["a", "b", "c"];

    /// What a request says it last saw of a Flow.
    #[derive(Clone, Copy, Debug)]
    enum Seen {
        Latest,
        /// The Milestone before the latest, or after none.
        OtherMilestone,
        /// Another client's event where the sender's own would be.
        OtherUpdate,
    }

    fn event(n: u32) -> Vec<u8> {
        let message = vec![n as u8; n as usize % 40];
        envbuf::nest(&envbuf::wrap(&message).unwrap()).unwrap()
    }
    /// Strengths in order, where one may begin another.
    fn level(n: u8) -> Vec<u8> {
        match n {
            0 => vec![],
            n if n % 2 == 0 => vec![n / 2],
            n => vec![n / 2, 0],
        }
    }

    #[derive(Default)]
    struct Flow {
        events: Vec<Vec<u8>>,
        update: Vec<u8>,
        level: u8,
    }
    impl Flow {
        fn latest(&self) -> Latest {
            Latest {
                at: Position {
                    milestone: self.events.len().into(),
                    update: self.update.clone(),
                },
                strength: level(self.level),
            }
        }
        fn row(&self) -> Option<Row> {
            let bytes = self.events.concat();
            let Latest { at, strength } = self.latest();
            (!self.events.is_empty()).then(|| Row {
                revision: REVISION,
                at,
                strength,
                coordinate: bytes.len().into(),
                crc32c: checksum::append(0, &bytes),
            })
        }
    }
    type Model = BTreeMap<&'static str, Flow>;

    /// What a request gives for one Flow: what it saw, how many events it feeds, and by
    /// how much its weakness and strength differ from the Flow's strength.
    type Asked = (Seen, u32, i8, i8);
    type Shape = BTreeMap<usize, Asked>;
    fn request() -> impl Strategy<Value = Shape> {
        let seen = prop_oneof![
            8 => Just(Seen::Latest),
            1 => Just(Seen::OtherMilestone),
            1 => Just(Seen::OtherUpdate),
        ];
        let level = || prop_oneof![4 => Just(0i8), 4 => 1..3i8, 1 => Just(-1i8)];
        let asked = (seen, 0u32..4, level(), level());
        prop::collection::btree_map(0..FLOWS.len(), asked, 1..=FLOWS.len())
    }

    proptest! {
        #![proptest_config(ProptestConfig::with_cases(std::env::var("PROPTEST_CASES").ok().and_then(|c| c.parse().ok()).unwrap_or(32)))]
        /// Requests append to every Flow they name or to none, whichever batches
        /// they fall into, and replay agrees at every prefix. None appends to a Flow
        /// that is stronger than it allows for, and a Flow never gets weaker.
        #[test]
        fn batches_append_atomically_and_replay(
            batches in prop::collection::vec(prop::collection::vec(request(), 1..5), 1..12)
        ) {
            let jet = || timeline::State { reservoir: Reservoir::Jet, ..Default::default() };
            let mut producer = jet().into_stager();
            let mut follower = jet();
            let mut model = Model::new();
            let mut made = 0;
            for batch in batches {
                let mut draft = Draft::default();
                let mut journaled = vec![];
                for shape in batch {
                    let mut appends = BTreeMap::new();
                    let mut matches = true;
                    let mut levels = BTreeMap::new();
                    for (index, (seen, count, weakness, strength)) in shape {
                        let flow = model.entry(FLOWS[index]).or_default();
                        let mut at = flow.latest().at;
                        match seen {
                            Seen::Latest => {}
                            Seen::OtherMilestone => {
                                at.milestone = match flow.events.len() {
                                    0 | 1 => 2u8.into(),
                                    n => BigUint::from(n - 1),
                                };
                                at.update = b"other".to_vec();
                                if !flow.events.is_empty() {
                                    at.update = flow.update.clone();
                                }
                            }
                            Seen::OtherUpdate => {
                                at.milestone = at.milestone.max(1u8.into());
                                at.update = b"other".to_vec();
                            }
                        }
                        matches &= matches!(seen, Seen::Latest);
                        let [weakness, strength] = [weakness, strength].map(|by| flow.level.saturating_add_signed(by));
                        matches &= flow.level <= weakness.min(strength);
                        levels.insert(FLOWS[index], strength);
                        let events = (0..count).map(|_| { made += 1; event(made) }).collect();
                        appends.insert(FLOWS[index].to_owned(), Append {
                            at,
                            update: format!("update {made}").into_bytes(),
                            events,
                            weakness: level(weakness),
                            strength: level(strength),
                        });
                    }
                    let bytes = encode(&appends).unwrap();
                    let request = Request::decode(bytes.clone()).unwrap();
                    prop_assert_eq!(request.bytes(), &bytes);
                    let verdict = draft.decide(request, |flow| {
                        Ok(Some(producer.flow(flow)?.unwrap_or_else(|| Row::new(REVISION))))
                    }).unwrap();
                    if matches {
                        prop_assert_eq!(verdict, Verdict::Accepted);
                        if appends.values().any(|append| !append.events.is_empty()) {
                            journaled.push(bytes);
                        }
                        for (name, append) in appends {
                            let flow = model.get_mut(name.as_str()).unwrap();
                            if !append.events.is_empty() {
                                flow.events.extend(append.events);
                                flow.update = append.update;
                                flow.level = levels[name.as_str()];
                            }
                        }
                    } else {
                        let current = appends.keys().map(|flow| (flow.clone(), model[flow.as_str()].latest())).collect();
                        prop_assert_eq!(verdict, Verdict::Conflict(current));
                    }
                }
                prop_assert_eq!(draft.requests().iter().map(Request::bytes).collect::<Vec<_>>(), journaled.iter().map(Vec::as_slice).collect::<Vec<_>>());
                if journaled.is_empty() {
                    continue;
                }
                let prepared = producer.prepare_deltaflow(&draft).unwrap();
                let event::Entry::Wal { deltas, .. } = event::decode_entry(prepared.bytes()).unwrap() else { panic!("not a journaled edit") };
                prop_assert_eq!(deltas.iter().map(|(_, request)| request.bytes()).collect::<Vec<_>>(), journaled);
                follower.apply_entry(prepared.milestone().clone(), prepared.bytes()).unwrap();
                prop_assert_eq!(follower.prefix(), producer.prefix());
                let conn = follower.snapshot().unwrap().unwrap().view.connect().unwrap();
                for flow in FLOWS {
                    let expected = model.get(flow).and_then(Flow::row);
                    prop_assert_eq!(&Row::load(&conn, flow).unwrap(), &expected);
                    prop_assert_eq!(&producer.flow(flow).unwrap(), &expected);
                }
            }
        }
    }

    fn append(at: &Position, update: &[u8], events: Vec<Vec<u8>>) -> BTreeMap<String, Append> {
        let append = Append {
            at: at.clone(),
            update: update.to_vec(),
            events,
            strength: vec![1; MAX_STRENGTH],
            ..Default::default()
        };
        BTreeMap::from([("flow".into(), append)])
    }
    fn drafted(appends: &BTreeMap<String, Append>) -> Draft {
        let mut draft = Draft::default();
        let request = Request::decode(encode(appends).unwrap()).unwrap();
        let verdict = draft.decide(request, |_| Ok(Some(Row::new(REVISION))));
        assert_eq!(verdict.unwrap(), Verdict::Accepted);
        draft
    }

    /// Replay refuses an event whose edit does not do what its deltaflow says.
    #[test]
    fn replay_checks_edits_against_their_deltaflow() -> Result<()> {
        type Tamper = fn(&mut Row);
        let tampers: [(Option<Tamper>, bool); 5] = [
            (None, true),
            (Some(|row| row.at.milestone += 1u8), false),
            (Some(|row| row.at.update = b"other".to_vec()), false),
            (Some(|row| row.strength.push(0)), false),
            (Some(|row| row.coordinate += 8u8), false),
        ];
        for (tamper, valid) in tampers {
            let jet = || timeline::State {
                reservoir: Reservoir::Jet,
                ..Default::default()
            };
            let mut draft = drafted(&append(&Position::default(), b"id", vec![event(1)]));
            if let Some(tamper) = tamper {
                tamper(draft.rows.get_mut("flow").unwrap());
            }
            let prepared = jet().into_stager().prepare_deltaflow(&draft)?;
            let applied = jet().apply_entry(1u8.into(), prepared.bytes());
            assert_eq!(applied.is_ok(), valid, "{applied:?}");
        }
        // The Basin's Timeline never holds one.
        let draft = drafted(&append(&Position::default(), b"id", vec![event(1)]));
        let jet = timeline::State {
            reservoir: Reservoir::Jet,
            ..Default::default()
        };
        let prepared = jet.into_stager().prepare_deltaflow(&draft)?;
        let mut basin = timeline::State::default();
        assert!(basin.apply_entry(1u8.into(), prepared.bytes()).is_err());
        Ok(())
    }

    #[test]
    fn requests_that_break_a_rule_are_malformed() -> Result<()> {
        let zero = Position::default();
        let one = Position {
            milestone: 1u8.into(),
            update: b"id".to_vec(),
        };
        let accepts = |appends: &BTreeMap<String, Append>| Request::decode(encode(appends)?);
        accepts(&append(&zero, b"", vec![]))?;
        accepts(&append(&one, b"two", vec![event(1), event(2)]))?;
        // The smallest event, and the longest update id.
        accepts(&append(&zero, &[1; 64], vec![envbuf::nest(&[])?]))?;

        let bytes = event(1);
        let id = b"two";
        let margined = [envbuf::nest(&[])?, {
            let mut margin = vec![];
            envbuf::append(&mut margin, b"margin", envbuf::MARGIN)?;
            margin
        }]
        .concat();
        let mut unnested = vec![];
        envbuf::append(&mut unnested, b"bare", envbuf::FLEXBUFFERS)?;
        let cases = [
            ("no Flows", BTreeMap::new()),
            (
                "an update id at zero",
                append(
                    &Position {
                        update: b"id".to_vec(),
                        ..zero.clone()
                    },
                    b"",
                    vec![],
                ),
            ),
            (
                "no update id after zero",
                append(
                    &Position {
                        update: vec![],
                        ..one.clone()
                    },
                    b"",
                    vec![],
                ),
            ),
            (
                "a long update id",
                append(&zero, &[1; 65], vec![bytes.clone()]),
            ),
            (
                "events without an id",
                append(&zero, b"", vec![bytes.clone()]),
            ),
            (
                "a long strength",
                append(&zero, id, vec![bytes.clone()])
                    .into_iter()
                    .map(|(flow, mut append)| {
                        append.strength.push(0);
                        (flow, append)
                    })
                    .collect(),
            ),
            ("a margin", append(&zero, id, vec![margined])),
            ("a bare envelope", append(&zero, id, vec![unnested])),
            (
                "a cut event",
                append(&zero, id, vec![bytes[..bytes.len() - 8].to_vec()]),
            ),
            ("an empty feed", append(&zero, id, vec![vec![]])),
            (
                "an uppercase Flow id",
                BTreeMap::from([("Flow".into(), Append::default())]),
            ),
        ];
        for (what, appends) in cases {
            assert!(accepts(&appends).is_err(), "accepted {what}");
        }

        // Replace text of the same length, to reach what `encode` cannot say.
        let valid = encode(&append(&one, b"two", vec![event(1)]))?;
        for (what, from, to) in [
            ("another command", "deltaflow", "deltaflew"),
            ("another namespace", "memoremix", "memoremax"),
            ("an unknown field", "updates", "updatez"),
            ("no weakness", "weakness", "weakmess"),
            ("an unknown query", "deltas", "deltaz"),
            ("a negative Milestone", "0zg1", "0zF1"),
        ] {
            let at = valid
                .windows(from.len())
                .position(|window| window == from.as_bytes())
                .context(what)?;
            let mut bytes = valid.clone();
            bytes[at..at + to.len()].copy_from_slice(to.as_bytes());
            assert!(Request::decode(bytes).is_err(), "accepted {what}");
        }
        for end in 0..valid.len() {
            let _ = Request::decode(valid[..end].to_vec());
        }
        Ok(())
    }
}
