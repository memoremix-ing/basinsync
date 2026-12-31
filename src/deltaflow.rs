//! The Basin's `deltaflow` command: requests, the Flow positions they are checked
//! against, and replies.
use crate::{
    auth::Refusal,
    checksum, envbuf, event,
    flexbuffer::{self, Extension},
    lexidecimal,
    turso::{self, Rows},
};
use anyhow::{Context, Result, ensure};
use bytes::Bytes;
use flexbuffers::{FlexBufferType, MapReader, Reader};
use num_bigint::{BigInt, BigUint};
use serde::{Serialize, ser::SerializeSeq};
use std::{collections::BTreeMap, num::NonZeroUsize, ops::Range, sync::Arc};
use turso_core::{Connection, Value};

pub const COMMAND: &str = "sts/0/databasin/deltaflow";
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

/// How strong the weakest and the strongest leases are that something relies on.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Leases {
    pub min: Vec<u8>,
    pub max: Vec<u8>,
}
impl Leases {
    pub fn new(min: Vec<u8>, max: Vec<u8>) -> Result<Self> {
        ensure!(
            max.len().max(min.len()) <= MAX_STRENGTH,
            "a strength has at most {MAX_STRENGTH} bytes"
        );
        ensure!(
            min <= max,
            "the weakest lease is stronger than the strongest"
        );
        Ok(Self { min, max })
    }
    /// What a client gives: one strength, or the weakest and the strongest.
    pub(crate) fn given(mut ends: Vec<Vec<u8>>) -> Result<Self> {
        let max = ends.pop().context("no strength")?;
        let min = ends.pop().unwrap_or_else(|| max.clone());
        ensure!(ends.is_empty(), "more than two strengths");
        Self::new(min, max)
    }
    /// The shortest way to say it.
    fn ends(&self) -> impl Iterator<Item = &serde_bytes::Bytes> {
        let min = Some(&self.min).filter(|min| **min != self.max);
        let ends = min.into_iter().chain([&self.max]);
        ends.map(|end| serde_bytes::Bytes::new(end))
    }
    /// Those of both.
    pub(crate) fn with(self, other: Self) -> Self {
        Self {
            min: self.min.min(other.min),
            max: self.max.max(other.max),
        }
    }
}

impl Serialize for Leases {
    fn serialize<S: serde::Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        serializer.collect_seq(self.ends())
    }
}
impl<'de> serde::Deserialize<'de> for Leases {
    fn deserialize<D: serde::Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        let ends = Vec::<serde_bytes::ByteBuf>::deserialize(deserializer)?;
        let ends = ends.into_iter().map(serde_bytes::ByteBuf::into_vec);
        Self::given(ends.collect()).map_err(serde::de::Error::custom)
    }
}
/// The least strength above another, or that itself if there is none.
pub(crate) fn above(strength: &[u8]) -> Vec<u8> {
    let mut next = strength.to_vec();
    if next.len() < MAX_STRENGTH {
        next.push(0);
        return next;
    }
    while next.last() == Some(&u8::MAX) {
        next.pop();
    }
    match next.last_mut() {
        Some(last) => *last += 1,
        None => return strength.to_vec(),
    }
    next
}

#[derive(Clone, Debug, PartialEq, Eq)]
struct Delta {
    at: Position,
    /// Its own id, which is empty if it has no events.
    update: Vec<u8>,
    /// Where the request holds each event.
    events: Vec<Range<usize>>,
    leases: Option<Leases>,
    strength: Vec<u8>,
}

/// A valid request, whose exact bytes the Basin journals. Clones share them.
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
    /// Its delta's.
    pub leases: Option<&'a Leases>,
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
            let delta = Self::delta(bytes, flow, flows.index(flow)?)
                .with_context(|| format!("invalid delta for Flow {flow:?}"))?;
            deltas.insert(flow.into(), delta);
        }
        Ok(deltas)
    }

    fn delta(bytes: &[u8], flow: &str, reader: Reader<&[u8]>) -> Result<Delta> {
        let map = reader.get_map()?;
        let fields = ["events", "leases", "milestone", "strength", "updates"];
        exactly(&map, &fields)?;
        let level = |reader| {
            let level = blob(reader, "a strength")?;
            ensure!(
                level.len() <= MAX_STRENGTH,
                "a strength has at most {MAX_STRENGTH} bytes"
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
        let leases = map.index("leases")?;
        let leases = if leases.flexbuffer_type() == FlexBufferType::Null {
            None
        } else {
            let leases = leases.get_vector()?;
            ensure!(leases.len() <= 3, "`leases` has a Flow and two strengths");
            ensure!(
                leases.index(0)?.get_str()? == flow,
                "events rely only on leases of their own Flow"
            );
            let ends = (1..leases.len()).map(|at| level(leases.index(at)?));
            Some(Leases::given(ends.collect::<Result<_>>()?)?)
        };
        ensure!(
            leases.is_none() || !events.is_empty(),
            "a delta without events relies on no lease"
        );
        Ok(Delta {
            at: Position {
                milestone,
                update: last,
            },
            update: update.unwrap_or_default(),
            events,
            leases,
            strength: level(map.index("strength")?)?,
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
                leases: delta.leases.as_ref(),
                strength: (Some(range) == last).then_some(&delta.strength),
                start: range.start,
                bytes: &self.bytes[range.clone()],
            });
            (flow, &delta.at, events)
        })
    }
    /// The latest of every Flow that it names, by `rows`, unless it can be accepted: each
    /// must be where it expects, and no stronger than it allows for.
    pub(crate) fn conflict(
        &self,
        rows: &BTreeMap<String, Row>,
    ) -> Option<BTreeMap<String, Latest>> {
        let differs = |(flow, delta): (&String, &Delta)| {
            let row = &rows[flow];
            row.at != delta.at
                || row.strength > delta.strength
                || (delta.leases.as_ref()).is_some_and(|leases| row.strength > leases.min)
        };
        let latest = |flow: &String| {
            let Row { at, strength, .. } = rows[flow].clone();
            (flow.clone(), Latest { at, strength })
        };
        (self.deltas.iter().any(differs)).then(|| self.flows().map(latest).collect())
    }
    /// Whether it appends anything, rather than only confirming.
    pub fn writes(&self) -> bool {
        self.deltas.values().any(|delta| !delta.events.is_empty())
    }
}

/// Where a Flow's own events end.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct Row {
    pub at: Position,
    pub strength: Vec<u8>,
    /// The end of the Flow's coordinate run, and its checksum.
    pub coordinate: BigUint,
    pub crc32c: u32,
}

impl Row {
    pub fn append(&mut self, event: Event) {
        self.at.milestone += 1u8;
        self.at.update = event.update.to_vec();
        if let Some(strength) = event.strength {
            self.strength = strength.to_vec();
        }
        self.coordinate += event.bytes.len();
        self.crc32c = checksum::append(self.crc32c, event.bytes);
    }

    /// `None` if there is no such Flow.
    pub(crate) fn load(conn: &Arc<Connection>, flow: &str) -> Result<Option<Self>> {
        let sql = "SELECT milestone, update_id, strength, coordinate, crc32c FROM flow_tails WHERE flow = ?1";
        let flow_id = Value::build_text(flow.to_owned());
        let found = Rows::of(conn.clone()).select(sql, [flow_id], |row| {
            let blob = |n| match row.get_value(n) {
                Value::Blob(bytes) => Ok(bytes.to_vec()),
                _ => anyhow::bail!("an update id or a strength must be a blob"),
            };
            let coordinate: BigUint = row.get::<&str>(3)?.parse()?;
            ensure!(
                coordinate.to_string() == row.get::<&str>(3)?,
                "invalid coordinate"
            );
            Ok(Self {
                at: Position {
                    milestone: lexidecimal::decode(row.get::<&str>(0)?)?
                        .to_biguint()
                        .context("negative Flow Milestone")?,
                    update: blob(1)?,
                },
                strength: blob(2)?,
                coordinate,
                crc32c: checksum::parse(row.get::<&str>(4)?)?,
            })
        })?;
        Ok(match found.into_iter().next() {
            // One that nothing has been appended to has no row.
            None => turso::opening(conn, flow)?.map(|strength| Self {
                strength,
                ..Self::default()
            }),
            found => found,
        })
    }

    pub(crate) fn store(&self, conn: &Arc<Connection>, flow: &str) -> Result<()> {
        let mut query = conn.prepare("INSERT INTO flow_tails (flow, milestone, update_id, strength, coordinate, crc32c) VALUES (?1, ?2, ?3, ?4, ?5, ?6) ON CONFLICT (flow) DO UPDATE SET milestone = excluded.milestone, update_id = excluded.update_id, strength = excluded.strength, coordinate = excluded.coordinate, crc32c = excluded.crc32c")?;
        for (index, value) in [
            Value::build_text(flow.to_owned()),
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
    /// There is no such Flow.
    Missing(String),
    /// Every named Flow's latest.
    Conflict(BTreeMap<String, Latest>),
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
    /// Encode the reply; `milestone` is the Basin's published one, or a success's own.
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
            timelines: BTreeMap::from([("basin", Observed { milestone })]),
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
    pub leases: Option<Leases>,
    pub strength: Vec<u8>,
}

/// Encode a client's request. Decoding checks it.
pub fn encode(appends: &BTreeMap<String, Append>) -> Result<Vec<u8>> {
    struct Named<'a>(&'a str, &'a Leases);
    impl Serialize for Named<'_> {
        fn serialize<S: serde::Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
            let mut all = serializer.serialize_seq(None)?;
            all.serialize_element(self.0)?;
            self.1
                .ends()
                .try_for_each(|end| all.serialize_element(end))?;
            all.end()
        }
    }
    #[derive(Serialize)]
    struct Fields<'a> {
        events: Option<serde_bytes::ByteBuf>,
        leases: Option<Named<'a>>,
        milestone: String,
        strength: serde_bytes::ByteBuf,
        updates: Vec<serde_bytes::ByteBuf>,
    }
    #[derive(Serialize)]
    struct Query<'a> {
        deltas: BTreeMap<&'a str, Fields<'a>>,
    }
    let deltas = appends
        .iter()
        .map(|(flow, append)| {
            let writes = !append.events.is_empty();
            let updates = [Some(&append.at.update), writes.then_some(&append.update)];
            let updates = updates.into_iter().flatten();
            let fields = Fields {
                events: writes.then(|| append.events.concat().into()),
                leases: append.leases.as_ref().map(|leases| Named(flow, leases)),
                milestone: positive(&append.at.milestone),
                strength: append.strength.clone().into(),
                updates: updates.map(|id| id.clone().into()).collect(),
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
pub(crate) mod tests {
    use super::*;
    use crate::json0;
    use proptest::prelude::*;
    fn event(n: u32) -> Vec<u8> {
        let message = vec![n as u8; n as usize % 40];
        envbuf::nest(&envbuf::wrap(&message).unwrap()).unwrap()
    }
    fn append(at: &Position, update: &[u8], events: Vec<Vec<u8>>) -> BTreeMap<String, Append> {
        let leases = Leases {
            min: vec![1],
            max: vec![2],
        };
        let append = Append {
            at: at.clone(),
            update: update.to_vec(),
            leases: (!events.is_empty()).then_some(leases),
            events,
            strength: vec![1; MAX_STRENGTH],
        };
        BTreeMap::from([("flow".into(), append)])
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
            (
                "leases that end before they begin",
                append(&zero, id, vec![bytes.clone()])
                    .into_iter()
                    .map(|(flow, mut append)| {
                        append.leases.as_mut().unwrap().max.clear();
                        (flow, append)
                    })
                    .collect(),
            ),
            (
                "leases without events",
                append(&zero, b"", vec![])
                    .into_iter()
                    .map(|(flow, mut append)| {
                        append.leases = Some(Leases {
                            min: vec![],
                            max: vec![],
                        });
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
            ("no leases", "leases", "leasez"),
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

    #[derive(serde::Deserialize)]
    pub(crate) struct GivenLeases {
        pub(crate) flow: String,
        pub(crate) min: Vec<u8>,
        pub(crate) max: Vec<u8>,
        /// As JSON0. This is the short form, and those in `read` say the same.
        pub(crate) written: serde_json::Value,
        #[serde(default)]
        pub(crate) read: Vec<serde_json::Value>,
    }
    /// JSON0 as a FlexBuffer.
    struct Flex<'a>(&'a serde_json::Value);
    impl Serialize for Flex<'_> {
        fn serialize<S: serde::Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
            match self.0 {
                serde_json::Value::String(text) => match json0::decode_scalar(text) {
                    Ok(json0::Scalar::Bytes(bytes)) => serializer.serialize_bytes(&bytes),
                    Ok(json0::Scalar::Text(text)) => serializer.serialize_str(&text),
                    _ => serializer.serialize_str(text),
                },
                serde_json::Value::Array(all) => serializer.collect_seq(all.iter().map(Flex)),
                other => other.serialize(serializer),
            }
        }
    }
    /// The same table as the TypeScript client's: one strength stands for both, and what is
    /// written is the shorter form.
    #[test]
    fn leases_name_their_flow_and_one_strength_or_two() -> Result<()> {
        #[derive(serde::Deserialize)]
        struct Vectors {
            valid: Vec<GivenLeases>,
            invalid: Vec<serde_json::Value>,
        }
        #[derive(Serialize)]
        struct Fields<'a> {
            events: serde_bytes::ByteBuf,
            leases: Flex<'a>,
            milestone: &'a str,
            strength: serde_bytes::ByteBuf,
            updates: [serde_bytes::ByteBuf; 2],
        }
        let request = |flow: &str, leases: &serde_json::Value| {
            let fields = Fields {
                events: event(1).into(),
                leases: Flex(leases),
                milestone: "0zg0",
                strength: vec![].into(),
                updates: [vec![].into(), b"id".to_vec().into()],
            };
            let query = BTreeMap::from([("deltas", BTreeMap::from([(flow, fields)]))]);
            let species = Extension::WellKnownSymbol("species".into()).payload()?;
            anyhow::Ok(flexbuffers::to_vec((
                species,
                event::NAMESPACE,
                COMMAND,
                query,
            ))?)
        };
        let vectors: Vectors = serde_json::from_str(include_str!("../tests/vectors/leases.json"))?;
        for valid in vectors.valid {
            let leases = Leases::new(valid.min, valid.max)?;
            for given in valid.read.iter().chain([&valid.written]) {
                let given = Request::decode(request(&valid.flow, given)?)?;
                let (_, _, mut events) = given.appends().next().context("no delta")?;
                assert_eq!(events.next().context("no event")?.leases, Some(&leases));
            }
            let append = Append {
                update: b"id".to_vec(),
                events: vec![event(1)],
                leases: Some(leases),
                ..Default::default()
            };
            let written = encode(&BTreeMap::from([(valid.flow.clone(), append)]))?;
            assert_eq!(written, request(&valid.flow, &valid.written)?);
            // They are of another Flow.
            assert!(Request::decode(request("another", &valid.written)?).is_err());
        }
        for leases in vectors.invalid {
            assert!(Request::decode(request("f", &leases)?).is_err(), "{leases}");
        }
        Ok(())
    }
    fn strength() -> impl Strategy<Value = Vec<u8>> {
        let byte = || prop_oneof![Just(0u8), Just(1), Just(254), Just(255)];
        let long = MAX_STRENGTH - 1..=MAX_STRENGTH;
        // Those as long as can be, which differ at their ends.
        let full = (byte(), prop::collection::vec(byte(), 0..3)).prop_map(|(most, end)| {
            let mut full = vec![most; MAX_STRENGTH - end.len()];
            full.extend(end);
            full
        });
        prop_oneof![
            prop::collection::vec(byte(), 0..4),
            prop::collection::vec(byte(), long),
            full
        ]
    }
    proptest! {
        /// No strength is between one and the least above it.
        #[test]
        fn the_least_strength_above_another_is_next(one in strength(), other in strength()) {
            let next = above(&one);
            prop_assert!(next.len() <= MAX_STRENGTH);
            prop_assert!(next > one || one == [u8::MAX; MAX_STRENGTH]);
            prop_assert!(other <= one || other >= next);
        }
    }
}
