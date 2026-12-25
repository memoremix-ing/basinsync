//! Immutable, indexed feeds of complete Timeline events.
use crate::object_read::Retrying;
use crate::{
    envbuf, event,
    flexbuffer::{self, Extension},
    lexidecimal,
    reservoir::Site,
    spool::{Body, Piece, Spool},
    timeline,
};
use anyhow::{Context, Result, ensure};
use num_bigint::{BigInt, BigUint};
use s3::Bucket;
use serde::Serialize;
use std::{ops::Range, time::Duration};
use tokio::sync::{mpsc, watch};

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

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Index {
    pub coordinate: BigUint,
    pub lowest: BigUint,
    /// Exclusive event ends, shared by logical coordinates and physical offsets.
    pub ends: Vec<usize>,
    /// How many events in a row leave their Flow at each strength, in a Flow's; otherwise
    /// none.
    pub strengths: Vec<(usize, Vec<u8>)>,
}
impl Index {
    pub fn order(&self) -> Order {
        Order {
            lowest: self.lowest.clone(),
            highest: &self.lowest + self.ends.len(),
        }
    }
    /// Add what the next event leaves its Flow at.
    pub fn strengthen(&mut self, strength: &[u8]) {
        match self.strengths.last_mut() {
            Some((count, last)) if last == strength => *count += 1,
            _ => self.strengths.push((1, strength.to_vec())),
        }
    }
    /// Whether it says what each event leaves its Flow at.
    pub fn has_strengths(&self) -> bool {
        let counts = self.strengths.iter().map(|(count, _)| count);
        counts.sum::<usize>() == self.ends.len()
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
            strengths: Runs::of(&self.strengths)?,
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
                ["coordinate", "ends", "lowest"] | ["coordinate", "ends", "lowest", "strengths"]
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
        };
        if fields.contains(&"strengths") {
            index.strengths = Runs::read(query.index("strengths")?)?;
            ensure!(index.has_strengths(), "each event needs one strength");
        }
        Ok(index)
    }
}

/// Strengths, each without what it has in common with the one before.
#[derive(Serialize)]
struct Runs {
    counts: Vec<i64>,
    shared: Vec<i64>,
    suffixes: Vec<serde_bytes::ByteBuf>,
}
impl Runs {
    fn of(strengths: &[(usize, Vec<u8>)]) -> Result<Option<Self>> {
        let mut runs = Self {
            counts: vec![],
            shared: vec![],
            suffixes: vec![],
        };
        let mut last: &[u8] = &[];
        for (count, strength) in strengths {
            let common = strength.iter().zip(last).take_while(|(a, b)| a == b);
            let shared = common.count();
            runs.counts.push(i64::try_from(*count)?);
            runs.shared.push(i64::try_from(shared)?);
            runs.suffixes.push(strength[shared..].to_vec().into());
            last = strength;
        }
        Ok((!strengths.is_empty()).then_some(runs))
    }
    fn read(reader: flexbuffers::Reader<&[u8]>) -> Result<Vec<(usize, Vec<u8>)>> {
        use flexbuffers::FlexBufferType;
        let map = reader.get_map()?;
        ensure!(
            map.iter_keys().eq(["counts", "shared", "suffixes"]),
            "invalid strengths"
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
        ensure!(
            counts.len() == suffixes.len() && shared.len() == suffixes.len(),
            "strengths of different lengths"
        );
        let mut runs: Vec<(usize, Vec<u8>)> = vec![];
        for ((count, shared), suffix) in counts.into_iter().zip(shared).zip(suffixes.iter()) {
            ensure!(
                suffix.flexbuffer_type() == FlexBufferType::Blob,
                "a strength must be a blob"
            );
            let suffix = suffix.get_blob()?.0;
            let last = runs.last().map(|(_, last)| last.as_slice());
            let common = (last.unwrap_or_default().get(..shared))
                .context("more in common than there is to have")?;
            let strength = [common, suffix].concat();
            ensure!(
                count > 0
                    && strength.len() <= crate::deltaflow::MAX_STRENGTH
                    && last.is_none_or(|last| {
                        *last < strength[..] && last.get(shared) != suffix.first()
                    }),
                "invalid run of strengths"
            );
            runs.push((count, strength));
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
}

/// A BulkOrder in the making.
pub struct Builder {
    index: Index,
    body: Body,
}
impl Builder {
    /// It begins with event `lowest`, where the coordinate run has this end and checksum.
    pub fn new(lowest: BigUint, coordinate: BigUint, crc32c: u32) -> Result<Self> {
        ensure!(lowest > 0u8.into(), "Milestones begin at one");
        Ok(Self {
            index: Index {
                lowest,
                coordinate,
                ends: vec![],
                strengths: vec![],
            },
            body: Body::new(crc32c),
        })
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
    fn add(&mut self, milestone: &BigUint, bytes: &[u8], piece: Piece) -> Result<()> {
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
    /// The last event's, in a Flow's.
    update: Option<Vec<u8>>,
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

/// The contiguous chain of BulkOrders this server found or published, from
/// Milestone 1, as `(lowest, highest)` intervals: what a catch-up could fetch
/// in one GET each.
pub type Coverage = std::sync::Arc<std::sync::Mutex<Vec<(BigUint, BigUint)>>>;

/// GETs a catch-up from the state covering `covered` to `tail` would need:
/// one per BulkOrder in `chain` past `covered`, then one per later event.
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

/// The end of a coordinate run, and what comes next.
struct Next {
    milestone: BigUint,
    coordinate: BigUint,
    crc32c: u32,
}
impl Next {
    fn genesis() -> Self {
        Self {
            milestone: 1u8.into(),
            coordinate: BigUint::ZERO,
            crc32c: 0,
        }
    }
}

async fn resume(bucket: &Site, target: &BigUint, coverage: &Coverage) -> Result<Next> {
    let prefix = bucket.reservoir.analogue();
    let (mut crc32c, mut coordinate) = (0, BigUint::ZERO);
    let mut next = BigUint::from(1u8);
    while &next <= target {
        let mut after = Some(seek(&prefix, &next));
        let mut candidates = vec![];
        loop {
            let (page, status) = bucket
                .list_page(prefix.clone(), None, None, after.clone(), Some(128))
                .await?;
            ensure!(status == 200, "Analogue resume LIST failed");
            for object in &page.contents {
                ensure!(
                    after.as_ref().is_none_or(|key| object.key > *key),
                    "Analogue LIST did not advance"
                );
                after = Some(object.key.clone());
                if object.size >= 16
                    && let Ok(order) = Order::from_key(&prefix, &object.key)
                    && order.covers(&next)
                {
                    candidates.push((order, object.key.clone()));
                }
            }
            if !page.is_truncated {
                break;
            }
            ensure!(!page.contents.is_empty(), "truncated empty Analogue LIST");
        }
        candidates.sort_by(|(a, _), (b, _)| b.highest.cmp(&a.highest));
        let mut found = None;
        for (order, key) in candidates {
            let result = async {
                let response = crate::object_read::if_present(bucket)?
                    .get_retrying(&key)
                    .await?;
                ensure!(response.status_code() == 200, "BulkOrder resume GET failed");
                let index = decode(response.as_slice(), &order)?;
                ensure!(
                    index.coordinate == key_coordinate(&key)?,
                    "BulkOrder coordinate/key mismatch"
                );
                ensure!(
                    footer(response.as_slice())?.1.start == manifest_start(&key)?,
                    "BulkManifest range/key mismatch"
                );
                let high = order.highest.clone().min(target + 1u8);
                let start = index.boundary(usize::try_from(&next - &order.lowest)?);
                ensure!(
                    &index.coordinate + start == coordinate,
                    "BulkOrder coordinate gap"
                );
                if let Some(record) = crate::checksum::Run::from_headers(&response.headers())? {
                    record.verify(&response.as_slice()[..manifest_start(&key)?])?;
                    ensure!(
                        crate::checksum::append(record.before, &response.as_slice()[..start])
                            == crc32c,
                        "BulkOrder CRC32C prefix mismatch"
                    );
                }
                let end = index.boundary(usize::try_from(&high - &order.lowest)?);
                let crc = crate::checksum::append(crc32c, &response.as_slice()[start..end]);
                Ok::<_, anyhow::Error>((&index.coordinate + end, crc))
            }
            .await;
            if let Ok((end, crc)) = result {
                found = Some((order.highest, end, crc));
                break;
            }
        }
        let Some((highest, end, crc)) = found else {
            break;
        };
        if let Ok(mut chain) = coverage.lock() {
            chain.push((next.clone(), highest.clone()));
        }
        next = highest.min(target + 1u8);
        coordinate = end;
        crc32c = crc;
    }
    Ok(Next {
        milestone: next,
        coordinate,
        crc32c,
    })
}

/// Gathers events into BulkOrders.
struct Gathering {
    next: Next,
    builder: Option<Builder>,
    /// The latest events, and those that had to be read from the Timeline again.
    latest: Spool,
    older: Spool,
}
impl Gathering {
    /// Add events through `target` for as long as the BulkOrder has less than `size`
    /// bytes and the next is on disk. Whether it is not.
    fn gather(&mut self, target: &timeline::Prefix, size: usize) -> Result<bool> {
        let Next {
            milestone,
            coordinate,
            crc32c,
        } = &mut self.next;
        while *milestone <= *target.milestone()
            && self.builder.as_ref().is_none_or(|b| b.len() < size)
        {
            let spool = [&self.latest, &self.older];
            let Some(spool) = spool.into_iter().find(|spool| spool.has(coordinate)) else {
                return Ok(true);
            };
            let (piece, bytes) = spool.event(coordinate)?;
            if self.builder.is_none() {
                let builder = Builder::new(milestone.clone(), coordinate.clone(), *crc32c)?;
                self.builder = Some(builder);
            }
            let builder = self.builder.as_mut().context("just made")?;
            builder.add(milestone, &bytes, piece)?;
            *milestone += 1u8;
            *coordinate += bytes.len();
            *crc32c = builder.body.run.after;
        }
        // The BulkOrder has its own hold on what it is made of.
        self.latest.covered(coordinate);
        self.older.covered(coordinate);
        ensure!(
            *milestone != target.milestone() + 1u8
                || (&*coordinate, *crc32c) == (target.coordinate(), target.crc32c()),
            "events on disk are not what was published"
        );
        Ok(false)
    }
    /// Read the next event from the Timeline.
    async fn fetch(&mut self, bucket: &Site) -> Result<()> {
        let key = timeline::key(bucket.reservoir, &self.next.milestone)?;
        let response = crate::object_read::if_present(bucket)?
            .get_retrying(key)
            .await?;
        ensure!(
            response.status_code() == 200,
            "BulkOrder source GET returned HTTP {}",
            response.status_code()
        );
        let bytes = event::trim_margins(response.as_slice())?;
        self.older.put(&self.next.coordinate, &bytes)
    }
}

/// Archive what is published. It never holds up the publisher, which lets go of the other
/// side of `ended` when it ends, though `targets` may outlive it.
pub async fn run(
    bucket: Site,
    mut targets: watch::Receiver<Option<timeline::Snapshot>>,
    config: Config,
    mut ended: mpsc::Receiver<()>,
    coverage: Coverage,
) {
    let prefix = bucket.reservoir.analogue();
    let operation = bucket.reservoir.operation("analogue", "jet_analogue");
    let target = targets
        .borrow()
        .as_ref()
        .map(|s| s.prefix.milestone().clone());
    let next = match resume(&bucket, &target.unwrap_or_default(), &coverage).await {
        Ok(next) => next,
        Err(error) => {
            tracing::warn!(%error, "Analogue resume failed; reconstructing from Timeline");
            if let Ok(mut chain) = coverage.lock() {
                chain.clear();
            }
            Next::genesis()
        }
    };
    let mut gathering = Gathering {
        next,
        builder: None,
        latest: Spool::default(),
        older: Spool::default(),
    };
    let mut started = tokio::time::Instant::now();
    let mut pending: Option<Sealed> = None;
    let mut closing = false;
    loop {
        let target = targets.borrow_and_update().clone();
        if let Some(snapshot) = &target {
            gathering.latest.follow(&snapshot.spool);
        }
        let target = target.map(|snapshot| snapshot.prefix);
        if let (None, Some(target)) = (&pending, &target)
            && gathering.next.milestone <= *target.milestone()
        {
            if gathering.builder.is_none() {
                started = tokio::time::Instant::now();
            }
            let (through, size) = (target.clone(), config.target_bytes);
            let gathered = tokio::task::spawn_blocking(move || {
                let missing = gathering.gather(&through, size);
                (gathering, missing)
            });
            let missing;
            (gathering, missing) = match gathered.await {
                Ok(gathered) => gathered,
                Err(error) => {
                    tracing::error!(%error, "gathering events panicked");
                    return;
                }
            };
            let missing = match missing {
                Ok(missing) => missing,
                Err(error) => {
                    tracing::error!(error = format!("{error:#}"), "BulkOrder encoding stopped");
                    return;
                }
            };
            if missing {
                if let Err(error) = gathering.fetch(&bucket).await {
                    tracing::warn!(%error, milestone=%gathering.next.milestone, "BulkOrder source will retry");
                    if closing || ended.is_closed() {
                        return;
                    }
                    tokio::time::sleep(Duration::from_secs(1)).await;
                }
                continue;
            }
        }
        let builder = &mut gathering.builder;
        metrics::gauge!("basinsync_analogue_buffer_bytes", "reservoir"=>bucket.reservoir.name())
            .set(
                builder.as_ref().map_or(0, |b| b.len()) as f64
                    + pending.as_ref().map_or(0, |sealed| sealed.body.len()) as f64,
            );
        let more =
            (target.as_ref()).is_some_and(|target| gathering.next.milestone <= *target.milestone());
        if let Some(due) = builder.take_if(|b| {
            b.len() >= config.target_bytes
                || started.elapsed() >= config.max_age
                || closing && !more
        }) {
            match due.finish() {
                Ok(sealed) => pending = Some(sealed),
                Err(error) => {
                    tracing::error!(%error, "BulkOrder encoding stopped");
                    return;
                }
            }
        }
        if let Some(sealed) = &pending {
            let order = sealed.index.order();
            match crate::observability::measured(
                "publish",
                operation,
                create(&bucket, &prefix, sealed),
            )
            .await
            {
                Ok(_) => {
                    tracing::info!(lowest=%order.lowest, highest=%order.highest, bytes=sealed.body.len(), "BulkOrder published");
                    if let Ok(mut chain) = coverage.lock() {
                        chain.push((order.lowest, order.highest));
                    }
                    metrics::gauge!("basinsync_last_success_timestamp_seconds", "operation"=>operation).set(time::OffsetDateTime::now_utc().unix_timestamp() as f64);
                    pending = None;
                }
                Err(error) => {
                    tracing::warn!(%error, "BulkOrder upload will retry");
                    if closing || ended.is_closed() {
                        return;
                    }
                    tokio::time::sleep(Duration::from_secs(1)).await;
                    continue;
                }
            }
        }
        if more {
            continue;
        }
        if closing {
            return;
        }
        tokio::select! {
            changed = targets.changed() => closing = changed.is_err(),
            _ = ended.recv() => closing = true,
            _ = tokio::time::sleep_until(started + config.max_age), if gathering.builder.is_some() => {},
        }
    }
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

    /// A worker keeps no file whose events it has gathered, once no snapshot does.
    #[test]
    fn gathering_lets_go_of_events() -> Result<()> {
        let mut stager = timeline::State::default().into_stager();
        let mut gathering = Gathering {
            next: Next::genesis(),
            builder: None,
            latest: Spool::default(),
            older: Spool::default(),
        };
        let mut starts = vec![];
        for n in 0..8 {
            let marker = event::Marker {
                covers: None,
                viewpoint: (n + 1).to_string(),
                sha384: event::digest(&[n]),
                blob: vec![n],
                edges: Default::default(),
                context: Default::default(),
                verified: Default::default(),
            };
            let markers = [("f".into(), marker)].into();
            let prepared = stager.prepare(vec![event::FlowCommand { markers }])?;
            let snapshot = prepared.snapshot().context("no snapshot")?;
            gathering.latest.follow(&snapshot.spool);
            starts.push(gathering.next.coordinate.clone());
            assert!(!gathering.gather(&snapshot.prefix, usize::MAX)?);
            let held = |start| gathering.latest.has(start) || gathering.older.has(start);
            assert!(!starts.iter().any(held), "events up to {n} are kept");
        }
        // They can still be uploaded.
        let sealed = gathering.builder.context("no BulkOrder")?.finish()?;
        assert_eq!(
            decode(&sealed.body.read()?, &sealed.index.order())?
                .ends
                .len(),
            8
        );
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
