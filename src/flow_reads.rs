//! Reading Flows: the `readflow` command, what one version of the Basin's databases has for
//! it, and replies. Nothing here reads S3.
use crate::{
    auth::{Directory, Refusal},
    deltaflow::{Latest, Position, Told, positive},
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
    /// The last of them.
    pub through: BigUint,
    pub events: Vec<u8>,
}

/// Consecutive events, or where they are.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Part {
    Feed(Feed),
    Link(flow_orders::Part),
}
impl Part {
    fn is_short(&self) -> bool {
        matches!(self, Self::Feed(feed) if feed.events.len() <= SHORT)
    }
    /// The last Milestone that it has.
    pub fn through(&self) -> &BigUint {
        match self {
            Self::Feed(feed) => &feed.through,
            Self::Link(part) => &part.through,
        }
    }
}

/// What the Basin has of a Flow for a request.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Found {
    /// The Flow as it is, with its last event or Milestone zero.
    pub last: Latest,
    /// The next events, or none if it has no more that are wanted.
    pub part: Option<Part>,
}
/// What there is, or the room that its next event needs, which is more than there was.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Look {
    Unrecorded,
    /// The first of what is asked for is erased.
    Compacted(BigUint),
    Found(Arc<Found>),
    Larger(usize),
}

/// Filled by whoever looks for it first, while others wait.
type Shared = Arc<Mutex<Option<Arc<Found>>>>;

/// One version of the Basin, for any number of readers.
#[derive(Default)]
pub struct Edition {
    pub milestone: BigUint,
    pub auth: Arc<Directory>,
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
        let sql = "SELECT f.revision, t.milestone, t.update_id, coalesce(t.strength, f.source_strength, x''), t.compacted FROM flows f LEFT JOIN flow_tails t ON t.flow = f.id WHERE f.id = ?1";
        let found = rows.select(sql, [Value::build_text(flow.to_owned())], |row| {
            let revision = crate::commits::canonical(row.get::<&str>(0)?)?;
            let strength = turso::strength(row.get_value(3))?.unwrap_or_default();
            // Nothing has been appended yet.
            if matches!(row.get_value(1), Value::Null) {
                let at = Position::default();
                return Ok((revision, Latest { at, strength }, BigUint::ZERO));
            }
            let Value::Blob(update) = row.get_value(2) else {
                anyhow::bail!("an update id must be a blob");
            };
            let milestone = lexidecimal::decode(row.get::<&str>(1)?)?;
            let last = Latest {
                at: Position {
                    milestone: milestone.to_biguint().context("negative Milestone")?,
                    update: update.clone(),
                },
                strength,
            };
            let compacted = lexidecimal::decode(row.get::<&str>(4)?)?;
            let compacted = compacted.to_biguint().context("negative Milestone")?;
            Ok((revision, last, compacted))
        })?;
        let Some((revision, last, compacted)) = found.into_iter().next() else {
            return Ok(Look::Unrecorded);
        };
        let found = |last, part| Ok(Look::Found(Arc::new(Found { last, part })));
        let through = request.through.as_ref();
        if *after >= last.at.milestone || through.is_some_and(|through| after >= through) {
            return found(last, None);
        }
        if let Some(part) = flow_orders::find(rows, (flow, &revision), after, through)? {
            return found(last, Some(Part::Link(part)));
        }
        // Some of what is before that may be kept, and then a BulkOrder has it.
        if *after < compacted {
            return Ok(Look::Compacted(compacted));
        }
        let end = through.map_or(&last.at.milestone, |through| {
            through.min(&last.at.milestone)
        });
        let mut feed = Feed::default();
        let mut larger = None;
        let next = (self.feeds).walk(&self.spool, flow, after, room, |event| {
            let with = feed.events.len() + event.bytes.len();
            if feed.events.is_empty() {
                larger = (with > room).then_some(with);
            } else if with > SIZE {
                return Ok(false);
            }
            if larger.is_some() {
                return Ok(false);
            }
            feed.through.clone_from(event.milestone);
            feed.events.extend_from_slice(event.bytes);
            Ok(event.milestone < end)
        })?;
        if let (true, Some(larger)) = (feed.events.is_empty(), larger.or(next)) {
            return Ok(Look::Larger(larger));
        }
        ensure!(
            !feed.events.is_empty(),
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
    Compacted,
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
            Self::Compacted => "compacted",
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
    /// The Flow as it is.
    pub latest: Option<&'a Latest>,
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
            latest: Option<Told<'a>>,
            link: Option<Link>,
            through: String,
            timelines: BTreeMap<&'a str, Observed>,
        }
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
                .filter(|last| last.at.milestone > BigUint::ZERO)
                .map(Into::into),
            link: self.access.map(|access| Link {
                headers: access.headers,
                url: access.url,
            }),
            through: positive(self.part.map_or(&self.after, Part::through)),
            timelines: BTreeMap::from([("basin", Observed { milestone })]),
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
