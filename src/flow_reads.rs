//! Reading Flows from a Jet: the `readflow` command, what one version of the Jet's
//! databases has for it, and replies. Nothing here reads S3.
use crate::{
    auth::{Auth, Refusal},
    deltaflow::{self, Position, positive},
    event::{self, NAMESPACE},
    feeds::{self, Touched},
    flexbuffer::{self, Extension},
    flow_orders, lexidecimal,
    range_get::Access,
    spool::Spool,
    timeline::Snapshot,
    turso::{self, Rows, cow},
};
use anyhow::{Context, Result, ensure};
use flexbuffers::{FlexBufferType, Reader};
use num_bigint::BigUint;
use serde::Serialize;
use std::{
    collections::{BTreeMap, BTreeSet, HashMap},
    sync::{Arc, Mutex, OnceLock},
};
use turso_core::Value;

pub const COMMAND: &str = "sts/0/databasin/readflow";
/// Bytes that the events of a reply may take, unless it has only one.
pub const SIZE: usize = 1 << 20;
/// Bytes that the rest of a reply may take, such as its URL.
pub const REST: usize = 16 << 10;
/// Bytes that an event's update id may take beyond its own, in memory or in a reply.
const ID: usize = 32;
/// Bytes of events that are kept for others who want them, and how many such replies.
const SHORT: usize = 16 << 10;
const SHARED: usize = 1024;
/// Characters of a Milestone. An object's key could not have as many.
const DIGITS: usize = 1024;

/// What a client asks for.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Request {
    pub flow: String,
    /// The last Milestone that the client has.
    pub after: BigUint,
    /// The last that it wants, or every one.
    pub through: Option<BigUint>,
    /// Whether it waits for events still to come.
    pub tail: bool,
}

fn milestone(reader: Reader<&[u8]>) -> Result<BigUint> {
    let text = reader.get_str()?;
    ensure!(
        text.len() <= DIGITS,
        "a Milestone has at most {DIGITS} characters"
    );
    lexidecimal::decode(text)?
        .to_biguint()
        .context("a Milestone cannot be negative")
}

impl Request {
    pub fn decode(bytes: &[u8]) -> Result<Self> {
        let tuple = flexbuffer::root(bytes)?.get_vector()?;
        ensure!(
            tuple.len() == 4
                && flexbuffer::read(tuple.index(0)?)?
                    == Extension::WellKnownSymbol("species".into())
                && tuple.index(1)?.get_str()? == NAMESPACE
                && tuple.index(2)?.get_str()? == COMMAND,
            "expected a readflow tuple"
        );
        let query = tuple.index(3)?.get_map()?;
        let fields = ["after", "flow", "tail", "through"];
        ensure!(
            query.iter_keys().eq(fields),
            "expected only the fields {fields:?}"
        );
        let through = query.index("through")?;
        let request = Self {
            flow: query.index("flow")?.get_str()?.into(),
            after: milestone(query.index("after")?)?,
            through: match through.flexbuffer_type() {
                FlexBufferType::Null => None,
                _ => Some(milestone(through)?),
            },
            tail: query.index("tail")?.get_bool()?,
        };
        event::valid_flow(&request.flow)?;
        ensure!(
            (request.through.as_ref()).is_none_or(|through| *through >= request.after),
            "`through` is before `after`"
        );
        Ok(request)
    }
    pub fn encode(&self) -> Result<Vec<u8>> {
        #[derive(Serialize)]
        struct Query<'a> {
            after: String,
            flow: &'a str,
            tail: bool,
            through: Option<String>,
        }
        let species = Extension::WellKnownSymbol("species".into()).payload()?;
        let query = Query {
            after: positive(&self.after),
            flow: &self.flow,
            tail: self.tail,
            through: self.through.as_ref().map(positive),
        };
        Ok(flexbuffers::to_vec((species, NAMESPACE, COMMAND, query))?)
    }
}

/// Consecutive events of one Flow.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct Feed {
    pub updates: Vec<Vec<u8>>,
    pub events: Vec<u8>,
}
impl Feed {
    /// Bytes that it takes, at most, once encoded.
    fn size(&self) -> usize {
        let ids = self.updates.iter().map(|update| update.len() + ID);
        ids.sum::<usize>() + self.events.len()
    }
}

/// Consecutive events, or where they are.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Part {
    Feed(Feed),
    Link(flow_orders::Part),
}
impl Part {
    fn is_short(&self) -> bool {
        matches!(self, Self::Feed(feed) if feed.size() <= SHORT)
    }
    pub fn updates(&self) -> &[Vec<u8>] {
        match self {
            Self::Feed(feed) => &feed.updates,
            Self::Link(part) => &part.updates,
        }
    }
}

/// What a Jet has of a Flow for a request.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Found {
    /// The Flow's last event, or Milestone zero.
    pub last: Position,
    /// The next events, or none if it has no more that are wanted.
    pub part: Option<Part>,
}
/// What there is, or the room that its next event needs, which is more than there was.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Look {
    Unrecorded,
    Found(Arc<Found>),
    Larger(usize),
}

/// Filled by whoever looks for it first, while others wait.
type Shared = Arc<Mutex<Option<Arc<Found>>>>;

/// One version of a Jet, for any number of readers.
#[derive(Default)]
pub struct Edition {
    pub milestone: BigUint,
    pub auth: Auth,
    view: Option<Arc<cow::View>>,
    rows: OnceLock<Rows>,
    feeds: feeds::Index,
    spool: Spool,
    touched: Touched,
    /// What tails that wait for the same event find, by their Flow and their last event.
    /// Only so much is kept, and only if it is short.
    found: Mutex<HashMap<(String, BigUint), Shared>>,
}
impl Edition {
    pub fn of(snapshot: &Snapshot) -> Self {
        Self {
            milestone: snapshot.prefix.milestone().clone(),
            auth: snapshot.prefix.auth().clone(),
            view: Some(snapshot.view.clone()),
            rows: OnceLock::new(),
            feeds: snapshot.feeds.clone(),
            spool: snapshot.spool.clone(),
            touched: snapshot.touched.clone(),
            found: Mutex::default(),
        }
    }
    /// Find the events after `after` that `request` wants, for a reply of up to `room`
    /// bytes besides its `REST`, which is `SIZE` or what this last asked for.
    pub fn find(&self, request: &Request, after: &BigUint, room: usize) -> Result<Look> {
        if !request.tail || request.through.is_some() || room > SIZE {
            return self.look(request, after, room);
        }
        let shared = {
            let mut found = self.found.lock().unwrap();
            let key = (request.flow.clone(), after.clone());
            match found.get(&key) {
                Some(shared) => shared.clone(),
                None if found.len() < SHARED => found.entry(key).or_default().clone(),
                None => {
                    drop(found);
                    return self.look(request, after, room);
                }
            }
        };
        let mut shared = shared.lock().unwrap();
        if let Some(found) = &*shared {
            return Ok(Look::Found(found.clone()));
        }
        let look = self.look(request, after, room)?;
        if let Look::Found(found) = &look
            && found.part.as_ref().is_none_or(Part::is_short)
        {
            *shared = Some(found.clone());
        }
        Ok(look)
    }
    fn look(&self, request: &Request, after: &BigUint, room: usize) -> Result<Look> {
        let Some(view) = &self.view else {
            return Ok(Look::Unrecorded);
        };
        if self.rows.get().is_none() {
            let _ = self.rows.set(Rows::of(view.connect()?));
        }
        let rows = self.rows.get().context("just set")?;
        let flow = request.flow.as_str();
        let sql = "SELECT revision, milestone, update_id FROM flows WHERE id = ?1";
        let found = rows.select(sql, [Value::build_text(flow.to_owned())], |row| {
            let Value::Blob(update) = row.get_value(2) else {
                anyhow::bail!("an update id must be a blob");
            };
            let milestone = lexidecimal::decode(row.get::<&str>(1)?)?;
            let last = Position {
                milestone: milestone.to_biguint().context("negative Milestone")?,
                update: update.clone(),
            };
            Ok((turso::revision(row.get::<&str>(0)?)?, last))
        })?;
        let Some((revision, last)) = found.into_iter().next() else {
            return Ok(Look::Unrecorded);
        };
        let found = |last, part| Ok(Look::Found(Arc::new(Found { last, part })));
        let through = request.through.as_ref();
        if *after >= last.milestone || through.is_some_and(|through| after >= through) {
            return found(last, None);
        }
        if let Some(part) = flow_orders::find(rows, (flow, &revision), after, through)? {
            return found(last, Some(Part::Link(part)));
        }
        let end = through.map_or(&last.milestone, |through| through.min(&last.milestone));
        let (mut feed, mut length) = (Feed::default(), 0);
        let mut larger = None;
        let next = (self.feeds).walk(&self.spool, flow, after, room, |event| {
            let with = length + event.update.len() + ID + event.bytes.len();
            if feed.updates.is_empty() {
                larger = (with > room).then_some(with);
            } else if with > SIZE {
                return Ok(false);
            }
            if larger.is_some() {
                return Ok(false);
            }
            length = with;
            feed.updates.push(event.update.to_vec());
            feed.events.extend_from_slice(event.bytes);
            Ok(event.milestone < end)
        })?;
        // The walk does not say how long its update id is.
        let larger = larger.or(next.map(|length| length + deltaflow::MAX_UPDATE_ID + ID));
        if let (true, Some(larger)) = (feed.updates.is_empty(), larger) {
            return Ok(Look::Larger(larger));
        }
        ensure!(
            !feed.updates.is_empty(),
            "event {} of Flow {flow:?} is neither in a BulkOrder nor on disk",
            after + 1u8
        );
        found(last, Some(Part::Feed(feed)))
    }
    /// The Flows that events since `edition` append to, or `None` if any may be.
    pub fn touched(&self, edition: &Self) -> Option<BTreeSet<String>> {
        self.touched.since(&edition.milestone)
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Code {
    Malformed,
    Refused(Refusal),
    FlowNotFound,
    Conflict,
    Internal,
    Stopped,
}
impl Code {
    pub fn name(self) -> &'static str {
        match self {
            Self::Malformed => "malformed",
            Self::Refused(refusal) => refusal.code(),
            Self::FlowNotFound => "flow_not_found",
            Self::Conflict => "conflict",
            Self::Internal => "internal",
            Self::Stopped => "stopped",
        }
    }
}

/// One payload of a read.
#[derive(Default)]
pub struct Reply<'a> {
    pub error: Option<(Code, String)>,
    pub after: BigUint,
    pub part: Option<&'a Part>,
    /// Where `part` is, if it is a link.
    pub access: Option<Access>,
    /// The Flow's last event, if it has one.
    pub latest: Option<&'a Position>,
    pub milestone: BigUint,
}
impl Reply<'_> {
    pub fn encode(self) -> Result<Vec<u8>> {
        #[derive(Serialize)]
        struct Problem {
            code: &'static str,
            message: String,
        }
        #[derive(Serialize)]
        struct Latest<'a> {
            milestone: String,
            update: &'a serde_bytes::Bytes,
        }
        #[derive(Serialize)]
        struct Link {
            headers: BTreeMap<String, String>,
            url: String,
        }
        #[derive(Serialize)]
        struct Observed {
            milestone: String,
        }
        #[derive(Serialize)]
        struct Fields<'a> {
            after: String,
            error: Option<Problem>,
            events: Option<&'a serde_bytes::Bytes>,
            latest: Option<Latest<'a>>,
            link: Option<Link>,
            timelines: BTreeMap<&'a str, Observed>,
            updates: Vec<&'a serde_bytes::Bytes>,
        }
        let updates = self.part.map(Part::updates).unwrap_or_default();
        let milestone = positive(&self.milestone);
        Ok(flexbuffers::to_vec(Fields {
            after: positive(&self.after),
            error: self.error.map(|(code, message)| Problem {
                code: code.name(),
                message,
            }),
            events: match self.part {
                Some(Part::Feed(feed)) => Some(serde_bytes::Bytes::new(&feed.events)),
                _ => None,
            },
            latest: (self.latest)
                .filter(|last| last.milestone > BigUint::ZERO)
                .map(|last| Latest {
                    milestone: positive(&last.milestone),
                    update: serde_bytes::Bytes::new(&last.update),
                }),
            link: self.access.map(|access| Link {
                headers: access.headers,
                url: access.url,
            }),
            timelines: BTreeMap::from([("jet", Observed { milestone })]),
            updates: updates
                .iter()
                .map(|id| serde_bytes::Bytes::new(id))
                .collect(),
        })?)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// What a client asks for takes little, for as long as it reads, and what tails share
    /// is bounded however many different ones ask.
    #[test]
    fn requests_take_little() -> Result<()> {
        let request = |after: BigUint| Request {
            flow: "a".into(),
            after,
            through: None,
            tail: true,
        };
        let known = request(BigUint::from(1u8) << 512);
        assert_eq!(Request::decode(&known.encode()?)?, known);
        let long = request(BigUint::from(1u8) << (4 * DIGITS));
        assert!(Request::decode(&long.encode()?).is_err());

        let edition = Edition::default();
        for after in 0..2 * SHARED {
            let request = request(after.into());
            let look = edition.find(&request, &request.after, SIZE)?;
            assert_eq!(look, Look::Unrecorded);
        }
        assert!(edition.found.lock().unwrap().len() <= SHARED);
        Ok(())
    }
}
