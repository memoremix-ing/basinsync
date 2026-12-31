//! Immutable, indexed feeds of complete Timeline events.
use crate::object_read::Retrying;
use crate::{
    deltaflow::{Leases, MAX_STRENGTH},
    envbuf, event,
    flexbuffer::{self, Extension},
    lexidecimal,
    spool::{Body, Piece},
};
use anyhow::{Context, Result, ensure};
use num_bigint::{BigInt, BigUint};
use s3::Bucket;
use serde::Serialize;
use std::{ops::Range, time::Duration};

pub const PREFIX: &str = "kernelspace/basin/analogue/";
pub const COMMAND: &str = "sts/0/databasin/bulkmanifest";
pub const RANGE_HEADER: &str = "x-amz-meta-bulkmanifest-range";
pub const UPDATE_HEADER: &str = "x-amz-meta-update-id";

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Order {
    pub lowest: BigUint,
    pub highest: BigUint,
}
impl Order {
    /// Its key in an Analogue whose keys start with `prefix`.
    pub fn key(&self, prefix: &str, start: usize, coordinate: &BigUint) -> Result<String> {
        ensure!(
            self.lowest > 0u8.into() && self.highest > self.lowest,
            "invalid BulkOrder interval"
        );
        ensure!(start >= 16 && start.is_multiple_of(8), "invalid event end");
        let key = format!(
            "{prefix}{}/{}/v0/{start}/{coordinate}",
            lexidecimal::encode(&!BigInt::from(self.lowest.clone())),
            lexidecimal::encode(&!BigInt::from(self.highest.clone()))
        );
        ensure!(key.len() <= 1024, "BulkOrder exceeds S3 key limit");
        Ok(key)
    }
    pub fn from_key(prefix: &str, key: &str) -> Result<Self> {
        let parts = key
            .strip_prefix(prefix)
            .context("invalid Analogue prefix")?
            .split('/')
            .collect::<Vec<_>>();
        ensure!(
            parts.len() == 5 && parts[2] == "v0",
            "invalid BulkOrder key"
        );
        let (low, high) = (parts[0], parts[1]);
        let start = manifest_start(key)?;
        let order = Self {
            lowest: (!lexidecimal::decode(low)?)
                .to_biguint()
                .context("invalid lower bound")?,
            highest: (!lexidecimal::decode(high)?)
                .to_biguint()
                .context("invalid upper bound")?,
        };
        ensure!(
            order.key(prefix, start, &key_coordinate(key)?)? == key,
            "noncanonical BulkOrder key"
        );
        Ok(order)
    }
    pub fn covers(&self, milestone: &BigUint) -> bool {
        &self.lowest <= milestone && milestone < &self.highest
    }
}

/// v0 records only the exclusive end of the concatenated event bytes.
pub fn manifest_start(key: &str) -> Result<usize> {
    let (_, suffix) = key.rsplit_once("/v0/").context("missing v0 event end")?;
    let (suffix, _) = suffix.split_once('/').context("missing coordinate")?;
    let start = suffix.parse::<usize>()?;
    ensure!(
        start >= 16 && start.is_multiple_of(8) && start.to_string() == suffix,
        "invalid event end"
    );
    Ok(start)
}

pub fn key_coordinate(key: &str) -> Result<BigUint> {
    let text = key.rsplit('/').next().context("missing coordinate")?;
    let value: BigUint = text.parse()?;
    ensure!(value.to_string() == text, "noncanonical coordinate");
    Ok(value)
}

pub fn seek(prefix: &str, milestone: &BigUint) -> String {
    format!(
        "{prefix}{}/",
        lexidecimal::encode(&!BigInt::from(milestone.clone()))
    )
}

/// Where BulkOrders end, or are to start: zero before the first event.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct End {
    /// Of the last event before it.
    pub milestone: BigUint,
    pub coordinate: BigUint,
    pub crc32c: u32,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Index {
    pub coordinate: BigUint,
    pub lowest: BigUint,
    /// Exclusive event ends, shared by logical coordinates and physical offsets.
    pub ends: Vec<usize>,
    /// How many events in a row leave their Flow at each strength, in a Flow's; otherwise
    /// none.
    pub strengths: Vec<(usize, Vec<u8>)>,
    /// How many events in a row rely on the same leases, or on none, in a Flow's; otherwise
    /// none.
    pub leases: Vec<(usize, Option<Leases>)>,
}
/// Add an event to runs of those with the same `value`.
fn extend<T: PartialEq + Clone>(runs: &mut Vec<(usize, T)>, value: &T) {
    match runs.last_mut() {
        Some((count, last)) if last == value => *count += 1,
        _ => runs.push((1, value.clone())),
    }
}
/// The runs of the events in this range alone.
fn within<T: Clone>(runs: &[(usize, T)], range: &Range<usize>) -> Vec<(usize, T)> {
    let mut start = 0;
    let mut found = vec![];
    for (count, value) in runs {
        let end = start + count;
        let common = end.min(range.end).saturating_sub(start.max(range.start));
        if common > 0 {
            found.push((common, value.clone()));
        }
        start = end;
    }
    found
}
impl Index {
    /// That of a BulkOrder without any event yet.
    pub(crate) fn begin(start: End) -> Self {
        Self {
            lowest: start.milestone + 1u8,
            coordinate: start.coordinate,
            ends: vec![],
            strengths: vec![],
            leases: vec![],
        }
    }
    pub fn order(&self) -> Order {
        Order {
            lowest: self.lowest.clone(),
            highest: &self.lowest + self.ends.len(),
        }
    }
    /// Add what the next event leaves its Flow at, and the leases it relies on.
    pub fn describe(&mut self, strength: &[u8], leases: Option<&Leases>) {
        extend(&mut self.strengths, &strength.to_vec());
        extend(&mut self.leases, &leases.cloned());
    }
    /// Whether it says both of each event.
    pub fn describes_all(&self) -> bool {
        let strengths = self.strengths.iter().map(|(count, _)| count);
        let leases = self.leases.iter().map(|(count, _)| count);
        strengths.sum::<usize>() == self.ends.len() && leases.sum::<usize>() == self.ends.len()
    }
    /// The weakest and the strongest of the leases that its events after `after` and through
    /// `through` rely on.
    pub fn band(&self, after: &BigUint, through: &BigUint) -> Option<Leases> {
        let at = |milestone: &BigUint| {
            let highest = &self.lowest + self.ends.len() - 1u8;
            let milestone = milestone.clone().min(highest) + 1u8;
            let past = milestone.max(self.lowest.clone()) - &self.lowest;
            usize::try_from(past).expect("no more than it has events")
        };
        let runs = within(&self.leases, &(at(after)..at(through)));
        let leases = runs.into_iter().filter_map(|(_, leases)| leases);
        leases.reduce(Leases::with)
    }
    /// What its Flow was at after one of its events.
    pub fn strength_at(&self, milestone: &BigUint) -> Option<&[u8]> {
        if *milestone < self.lowest {
            return None;
        }
        let place = milestone - &self.lowest;
        let mut left = usize::try_from(place).ok()?;
        for (count, strength) in &self.strengths {
            match left.checked_sub(*count) {
                Some(rest) => left = rest,
                None => return Some(strength),
            }
        }
        None
    }
    /// Where its last event ends.
    pub fn length(&self) -> usize {
        self.ends.last().copied().unwrap_or(0)
    }
    pub fn boundary(&self, index: usize) -> usize {
        if index == 0 { 0 } else { self.ends[index - 1] }
    }
    pub fn coordinate_at(&self, milestone: &BigUint) -> Result<BigUint> {
        ensure!(
            milestone >= &self.lowest && milestone <= &self.order().highest,
            "coordinate outside BulkOrder"
        );
        Ok(&self.coordinate + self.boundary(usize::try_from(milestone - &self.lowest)?))
    }
    pub fn range(&self, lowest: &BigUint, highest: &BigUint) -> Result<Range<usize>> {
        ensure!(
            self.order().covers(lowest) && highest > lowest && highest <= &self.order().highest,
            "range outside BulkOrder"
        );
        Ok(self.boundary(usize::try_from(lowest - &self.lowest)?)
            ..self.boundary(usize::try_from(highest - &self.lowest)?))
    }
    /// That of a BulkOrder with only its events after `after` and through `through`.
    pub fn part(&self, after: &BigUint, through: &BigUint) -> Result<Self> {
        let lowest = after + 1u8;
        let events = self.range(&lowest, &(through + 1u8))?;
        let kept = usize::try_from(&lowest - &self.lowest)?
            ..usize::try_from(through + 1u8 - &self.lowest)?;
        let ends = self.ends[kept.clone()].iter();
        Ok(Self {
            coordinate: &self.coordinate + events.start,
            lowest,
            ends: ends.map(|end| end - events.start).collect(),
            strengths: within(&self.strengths, &kept),
            leases: within(&self.leases, &kept),
        })
    }
    /// Its message, a BulkManifest.
    pub fn encode(&self) -> Result<Vec<u8>> {
        let query = Query {
            lowest: flexbuffer::bigint_payload(&self.lowest)?,
            coordinate: flexbuffer::bigint_payload(&self.coordinate)?,
            ends: self
                .ends
                .iter()
                .map(|end| Ok(i64::try_from(*end)?))
                .collect::<Result<_>>()?,
            strengths: Runs::of_strengths(&self.strengths)?,
            leases: LeaseRuns::of(&self.leases)?,
        };
        let extensions = [("lowest", &self.lowest), ("coordinate", &self.coordinate)];
        flexbuffer::command(COMMAND, &query, &extensions)
    }
    pub fn decode(message: &[u8]) -> Result<Self> {
        let tuple = crate::flexbuffer::root(message)?.get_vector()?;
        ensure!(
            tuple.len() == 4
                && flexbuffer::read(tuple.index(0)?)?
                    == Extension::WellKnownSymbol("species".into())
                && tuple.index(1)?.get_str()? == event::NAMESPACE
                && tuple.index(2)?.get_str()? == COMMAND,
            "invalid BulkOrder tuple"
        );
        let query = tuple.index(3)?.get_map()?;
        let fields: Vec<_> = query.iter_keys().collect();
        ensure!(
            matches!(
                fields[..],
                ["coordinate", "ends", "lowest"]
                    | ["coordinate", "ends", "leases", "lowest", "strengths"]
            ),
            "invalid BulkOrder query"
        );
        let Extension::BigInt(lowest) = flexbuffer::read(query.index("lowest")?)? else {
            anyhow::bail!("lowest must be a bigint")
        };
        let lowest = lowest.to_biguint().context("negative lower bound")?;
        ensure!(lowest > 0u8.into(), "Milestones begin at one");
        let Extension::BigInt(coordinate) = flexbuffer::read(query.index("coordinate")?)? else {
            anyhow::bail!("coordinate must be bigint")
        };
        let coordinate = coordinate.to_biguint().context("negative coordinate")?;
        let vector = query.index("ends")?;
        ensure!(
            vector.flexbuffer_type() != flexbuffers::FlexBufferType::VectorUInt,
            "ends must not use the reserved extension type"
        );
        let mut ends = vec![];
        let mut previous = 0;
        for value in vector.get_vector()?.iter() {
            let end = usize::try_from(value.get_i64()?)?;
            ensure!(
                end > previous && end.is_multiple_of(8),
                "invalid BulkOrder ends"
            );
            previous = end;
            ends.push(end);
        }
        ensure!(!ends.is_empty(), "empty BulkOrder ends");
        let mut index = Self {
            lowest,
            coordinate,
            ends,
            strengths: vec![],
            leases: vec![],
        };
        if fields.contains(&"strengths") {
            index.strengths = Runs::strengths(query.index("strengths")?)?;
            index.leases = LeaseRuns::leases(query.index("leases")?)?;
            ensure!(
                index.describes_all(),
                "a run of more or fewer events than there are"
            );
        }
        Ok(index)
    }
}

/// Strengths, each without what it has in common with one before.
#[derive(Default, Serialize)]
struct Runs<T = serde_bytes::ByteBuf> {
    counts: Vec<i64>,
    shared: Vec<i64>,
    suffixes: Vec<T>,
}
/// Two for each run, and none for one without leases.
type LeaseRuns = Runs<Option<serde_bytes::ByteBuf>>;

fn in_common(one: &[u8], other: &[u8]) -> usize {
    one.iter().zip(other).take_while(|(a, b)| a == b).count()
}
impl<T: From<serde_bytes::ByteBuf>> Runs<T> {
    /// Add a strength, without what it has in common with `last`.
    fn push(&mut self, strength: &[u8], last: &[u8]) -> Result<()> {
        let shared = in_common(strength, last);
        self.shared.push(i64::try_from(shared)?);
        self.suffixes
            .push(serde_bytes::ByteBuf::from(&strength[shared..]).into());
        Ok(())
    }
}
/// What a strength has in common with the one before, and the rest of it.
type Given<'a> = (usize, Option<&'a [u8]>);
/// The fields of some runs, with `width` strengths each.
fn read_runs(
    reader: flexbuffers::Reader<&[u8]>,
    width: usize,
) -> Result<Vec<(usize, Vec<Given<'_>>)>> {
    use flexbuffers::FlexBufferType;
    let map = reader.get_map()?;
    ensure!(
        map.iter_keys().eq(["counts", "shared", "suffixes"]),
        "invalid runs"
    );
    let numbers = |field| {
        let vector = map.index(field)?;
        ensure!(
            vector.flexbuffer_type() != FlexBufferType::VectorUInt,
            "`{field}` must not use the reserved extension type"
        );
        let numbers = vector.get_vector()?;
        let numbers = numbers.iter().map(|n| Ok(usize::try_from(n.get_i64()?)?));
        numbers.collect::<Result<Vec<_>>>()
    };
    let (counts, shared) = (numbers("counts")?, numbers("shared")?);
    let suffixes = map.index("suffixes")?.get_vector()?;
    let suffixes = suffixes
        .iter()
        .map(|suffix| match suffix.flexbuffer_type() {
            FlexBufferType::Null => Ok(None),
            FlexBufferType::Blob => Ok(Some(suffix.get_blob()?.0)),
            _ => anyhow::bail!("a strength must be a blob"),
        });
    let suffixes = suffixes.collect::<Result<Vec<_>>>()?;
    ensure!(
        shared.len() == counts.len() * width && suffixes.len() == shared.len(),
        "runs of different lengths"
    );
    ensure!(!counts.contains(&0), "a run of no events");
    let strengths: Vec<_> = shared.into_iter().zip(suffixes).collect();
    let strengths = strengths.chunks(width).map(<[_]>::to_vec);
    Ok(counts.into_iter().zip(strengths).collect())
}
/// A strength from what it has in common with `last`, which must be all that it does.
fn whole(last: &[u8], (shared, suffix): Given<'_>) -> Result<Vec<u8>> {
    let suffix = suffix.context("a run without a strength")?;
    let common = last.get(..shared);
    let strength = [
        common.context("more in common than there is to have")?,
        suffix,
    ]
    .concat();
    ensure!(
        strength.len() <= MAX_STRENGTH && in_common(&strength, last) == shared,
        "invalid run of strengths"
    );
    Ok(strength)
}
impl Runs {
    fn of_strengths(strengths: &[(usize, Vec<u8>)]) -> Result<Option<Self>> {
        let mut runs = Self::default();
        let mut last: &[u8] = &[];
        for (count, strength) in strengths {
            runs.counts.push(i64::try_from(*count)?);
            runs.push(strength, last)?;
            last = strength;
        }
        Ok((!strengths.is_empty()).then_some(runs))
    }
    fn strengths(reader: flexbuffers::Reader<&[u8]>) -> Result<Vec<(usize, Vec<u8>)>> {
        let mut runs: Vec<(usize, Vec<u8>)> = vec![];
        for (count, given) in read_runs(reader, 1)? {
            let last = runs.last().map(|(_, last)| last.as_slice());
            let strength = whole(last.unwrap_or_default(), given[0])?;
            ensure!(
                last.is_none_or(|last| *last < strength[..]),
                "a Flow never gets weaker"
            );
            runs.push((count, strength));
        }
        Ok(runs)
    }
}
impl LeaseRuns {
    fn of(leases: &[(usize, Option<Leases>)]) -> Result<Option<Self>> {
        let mut runs = Self::default();
        let mut last: &[u8] = &[];
        for (count, leases) in leases {
            runs.counts.push(i64::try_from(*count)?);
            if let Some(Leases { min, max }) = leases {
                runs.push(min, last)?;
                runs.push(max, min)?;
                last = min;
            } else {
                runs.shared.extend([0, 0]);
                runs.suffixes.extend([None, None]);
            }
        }
        Ok((!leases.is_empty()).then_some(runs))
    }
    fn leases(reader: flexbuffers::Reader<&[u8]>) -> Result<Vec<(usize, Option<Leases>)>> {
        let mut runs: Vec<(usize, Option<Leases>)> = vec![];
        let mut last = vec![];
        for (count, given) in read_runs(reader, 2)? {
            let leases = if given == [(0, None), (0, None)] {
                None
            } else {
                let min = whole(&last, given[0])?;
                let max = whole(&min, given[1])?;
                ensure!(
                    min <= max,
                    "the weakest lease is stronger than the strongest"
                );
                last.clone_from(&min);
                Some(Leases { min, max })
            };
            ensure!(
                runs.last().is_none_or(|(_, before)| *before != leases),
                "two runs of the same leases"
            );
            runs.push((count, leases));
        }
        Ok(runs)
    }
}

#[derive(Serialize)]
struct Query {
    coordinate: Vec<u8>,
    lowest: Vec<u8>,
    ends: Vec<i64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    strengths: Option<Runs>,
    #[serde(skip_serializing_if = "Option::is_none")]
    leases: Option<LeaseRuns>,
}

/// A BulkOrder in the making.
pub struct Builder {
    index: Index,
    body: Body,
}
impl Builder {
    /// It begins with the event after `start`.
    pub fn new(start: End) -> Self {
        Self {
            body: Body::new(start.crc32c),
            index: Index::begin(start),
        }
    }
    pub fn len(&self) -> usize {
        self.body.len()
    }
    pub fn is_empty(&self) -> bool {
        self.body.is_empty()
    }
    pub fn append(&mut self, milestone: &BigUint, bytes: &[u8]) -> Result<()> {
        let trimmed = event::trim_margins(bytes)?;
        self.add(milestone, &trimmed, trimmed.to_vec().into())
    }
    /// Add an event without margins, which is where `piece` says.
    pub(crate) fn add(&mut self, milestone: &BigUint, bytes: &[u8], piece: Piece) -> Result<()> {
        ensure!(
            milestone == &self.index.order().highest,
            "noncontiguous BulkOrder append"
        );
        event::envelope(bytes)?;
        if let Some(coordinate) = event::coordinate(bytes)? {
            ensure!(
                coordinate == &self.index.coordinate + self.body.len(),
                "BulkOrder coordinate gap"
            );
        }
        ensure!(
            self.body.len().is_multiple_of(1usize << (bytes[3] & 31)),
            "event alignment incompatible with BulkOrder boundary"
        );
        self.body.push(piece, bytes);
        self.index.ends.push(self.body.len());
        Ok(())
    }
    pub fn finish(self) -> Result<Sealed> {
        seal(self.index, self.body, None)
    }
}

/// A BulkOrder that is ready to upload.
pub struct Sealed {
    pub index: Index,
    pub body: Body,
    /// Where its footer is.
    pub footer: Range<usize>,
    /// Of its events.
    md5: [u8; 16],
    /// The last event's, in a Flow's that ends with a delta.
    pub(crate) update: Option<Vec<u8>>,
}

/// Add the footer that indexes these events.
pub fn seal(index: Index, mut body: Body, update: Option<Vec<u8>>) -> Result<Sealed> {
    let start = body.len();
    ensure!(
        start > 0 && index.ends.last() == Some(&start),
        "BulkOrder index must end with its events"
    );
    let message = index.encode()?;
    // Events end at a multiple of its alignment.
    let mut footer = vec![];
    envbuf::append(&mut footer, &message, envbuf::FLEXBUFFERS)?;
    let md5 = body.md5();
    body.close(footer);
    Ok(Sealed {
        index,
        footer: start..body.len(),
        body,
        md5,
        update,
    })
}

pub fn footer(bytes: &[u8]) -> Result<(Index, Range<usize>)> {
    let mut end = bytes.len();
    while end > 0 {
        let frame = envbuf::before(bytes, end)?;
        if frame.format != envbuf::MARGIN {
            ensure!(
                frame.format == envbuf::FLEXBUFFERS,
                "invalid BulkOrder footer format"
            );
            let index = Index::decode(frame.content)?;
            ensure!(
                index.ends.last() == Some(&frame.start),
                "BulkOrder index does not meet its footer"
            );
            return Ok((index, frame.start..frame.end));
        }
        end = frame.start;
    }
    anyhow::bail!("missing BulkOrder footer")
}

pub fn decode(bytes: &[u8], order: &Order) -> Result<Index> {
    let (index, _) = footer(bytes)?;
    ensure!(index.order() == *order, "BulkOrder key/index mismatch");
    let mut previous = 0;
    for end in &index.ends {
        let event = &bytes[previous..*end];
        envbuf::nested_message(event)?;
        ensure!(
            event::coordinate_length(event)? == event.len(),
            "BulkOrder event has trailing margins"
        );
        if let Some(coordinate) = event::coordinate(event)? {
            ensure!(
                coordinate == &index.coordinate + previous,
                "BulkOrder event coordinate mismatch"
            );
        }
        previous = *end;
    }
    Ok(index)
}

/// Create a BulkOrder under `prefix`, or find the same one there, and return its ETag.
pub async fn create(bucket: &Bucket, prefix: &str, sealed: &Sealed) -> Result<String> {
    let Sealed {
        index,
        body,
        footer: range,
        ..
    } = sealed;
    let key = index.order().key(prefix, range.start, &index.coordinate)?;
    let mut headers = crate::epilogue::conditional_headers();
    headers.insert(
        RANGE_HEADER,
        format!("bytes={}-{}", range.start, range.end - 1).parse()?,
    );
    headers.insert(
        "x-amz-meta-coordinate",
        index.coordinate.to_string().parse()?,
    );
    let update = sealed.update.as_deref().map(lexidecimal::hex);
    if let Some(update) = &update {
        headers.insert(UPDATE_HEADER, update.parse()?);
    }
    body.run.headers(&mut headers)?;
    let sent = crate::range_get::put_stream(bucket, &key, headers, body).await;
    let failure = match sent {
        Ok(etag) => return Ok(etag),
        Err(error) => error,
    };
    // An earlier attempt, or an earlier leader, may have written it.
    ensure!(
        crate::sequence::present(bucket, &key).await?,
        "BulkOrder not uploaded: {failure:#}"
    );
    let existing = crate::object_read::if_present(bucket)?
        .get_retrying(&key)
        .await?;
    ensure!(
        existing.status_code() == 200,
        "existing BulkOrder GET returned HTTP {}",
        existing.status_code()
    );
    let (found, footer) = footer(existing.as_slice())?;
    let headers = existing.headers();
    let header = |name: &str| {
        let found = headers.iter().find(|(k, _)| k.eq_ignore_ascii_case(name));
        found.map(|(_, value)| value.clone())
    };
    ensure!(
        found == *index
            && header(UPDATE_HEADER) == update
            && md5::compute(&existing.as_slice()[..footer.start]).0 == sealed.md5
            && crate::checksum::Run::from_headers(&headers)? == Some(body.run),
        "conflicting BulkOrder at {key}"
    );
    header("etag")
        .filter(|etag| !etag.is_empty())
        .context("BulkOrder has no ETag")
}

#[derive(Clone)]
pub struct Config {
    pub target_bytes: usize,
    /// How long an event of the Basin's may go without a BulkOrder, or zero to make none.
    pub max_age: Duration,
}
impl Default for Config {
    fn default() -> Self {
        Self {
            target_bytes: 5 * 1024 * 1024,
            max_age: Duration::from_secs(30),
        }
    }
}

/// GETs a catch-up from the state covering `covered` to `tail` would need:
/// one per BulkOrder in `chain`, given as `(lowest, highest)`, past `covered`, then one per later event.
pub fn gets_after(chain: &[(BigUint, BigUint)], covered: &BigUint, tail: &BigUint) -> BigUint {
    let mut next = covered + 1u8;
    let mut gets = BigUint::from(0u8);
    for (lowest, highest) in chain {
        if *highest > next && *lowest <= next && next <= *tail {
            gets += 1u8;
            next = highest.clone();
        }
    }
    if *tail >= next {
        gets += tail + 1u8 - next;
    }
    gets
}

#[cfg(test)]
mod tests {
    use super::*;

    /// A Flow's manifests carry an update id for each event, and others none.
    #[test]
    fn shared_manifest_vectors() -> Result<()> {
        #[derive(serde::Deserialize)]
        struct Vectors {
            manifests: Vec<Manifest>,
            invalid: Vec<Invalid>,
        }
        #[derive(serde::Deserialize)]
        struct Manifest {
            message: String,
            lowest: String,
            coordinate: String,
            ends: Vec<usize>,
            /// How many events in a row left the Flow at which strength.
            #[serde(default)]
            strengths: Vec<(usize, String)>,
            /// How many in a row rely on the same leases, if on any.
            #[serde(default)]
            leases: Vec<(usize, Option<(String, String)>)>,
        }
        #[derive(serde::Deserialize)]
        struct Invalid {
            why: String,
            message: String,
        }
        let bytes = |hex: &str| -> Vec<u8> {
            let digits = (0..hex.len()).step_by(2);
            digits
                .map(|at| u8::from_str_radix(&hex[at..at + 2], 16).unwrap())
                .collect()
        };
        let vectors: Vectors =
            serde_json::from_str(include_str!("../tests/vectors/bulk-manifest.json"))?;
        for vector in vectors.manifests {
            let index = Index {
                lowest: vector.lowest.parse()?,
                coordinate: vector.coordinate.parse()?,
                ends: vector.ends,
                strengths: vector
                    .strengths
                    .iter()
                    .map(|(count, strength)| (*count, bytes(strength)))
                    .collect(),
                leases: (vector.leases.into_iter())
                    .map(|(count, leases)| {
                        let leases = leases.map(|(min, max)| Leases {
                            min: bytes(&min),
                            max: bytes(&max),
                        });
                        (count, leases)
                    })
                    .collect(),
            };
            assert_eq!(Index::decode(&bytes(&vector.message))?, index);
            let events = vec![0; *index.ends.last().unwrap()];
            let mut body = Body::new(0);
            body.push(events.clone().into(), &events);
            let sealed = seal(index.clone(), body, None)?;
            let bytes = sealed.body.read()?;
            let frame = envbuf::before(&bytes, sealed.footer.end)?;
            assert_eq!(Index::decode(frame.content)?, index);
        }
        for Invalid { why, message } in vectors.invalid {
            assert!(Index::decode(&bytes(&message)).is_err(), "{why}");
        }
        Ok(())
    }

    fn chain(links: &[(u32, u32)]) -> Vec<(BigUint, BigUint)> {
        links.iter().map(|&(l, h)| (l.into(), h.into())).collect()
    }

    #[test]
    fn catch_up_gets_count_orders_then_loose_events() {
        let n = |v: u32| BigUint::from(v);
        // No orders: one GET per event past the covered Milestone.
        assert_eq!(gets_after(&[], &n(0), &n(5)), n(5));
        assert_eq!(gets_after(&[], &n(5), &n(5)), n(0));
        // Orders [1,4) and [4,9) cover Milestones 1..=8; 9 and 10 are loose.
        let links = chain(&[(1, 4), (4, 9)]);
        assert_eq!(gets_after(&links, &n(0), &n(10)), n(4));
        // Past Milestone 5, only the order reaching 9 still helps.
        assert_eq!(gets_after(&links, &n(5), &n(10)), n(3));
        // Past the chain, every event is loose.
        assert_eq!(gets_after(&links, &n(8), &n(10)), n(2));
        // A tail inside an order still costs that one GET.
        assert_eq!(gets_after(&links, &n(5), &n(6)), n(1));
    }
}
