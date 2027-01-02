//! What a commit changes, and where Flows' markers are.
use crate::{
    branching,
    deltaflow::{Leases, positive},
    event::{BlobRange, Marker, Place},
    heap,
    lexidecimal::{self, Viewpoint},
    promotion::upstream_key,
    reservation::{retain, verified},
    store::{Draft, Read, Record, Scan, texts},
};
use anyhow::{Context, Result, ensure};
use num_bigint::BigUint;
use std::collections::BTreeMap;
use uuid::Uuid;

/// Where a marker is, and what its state has.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Location {
    pub upstream: BigUint,
    pub offset: u64,
    pub length: u64,
    pub sha384: String,
    pub covers: BigUint,
    /// What its state relies on where it has no edge.
    pub leases: Option<Leases>,
}

/// A Flow that is new.
pub(crate) fn flow(id: &str, viewpoint: &Viewpoint) -> Result<Record> {
    let mut flow = Record::new("flows", texts([id]))?;
    flow.set("viewpoint", &viewpoint.decimal())?;
    flow.set("revision", &Uuid::new_v4().to_string())?;
    Ok(flow)
}
/// The Flow's latest committed Viewpoint, if it exists and has one.
pub(crate) fn latest(rows: &impl Read, flow: &str) -> Result<Option<Viewpoint>> {
    let Some(flow) = rows.get("flows", &texts([flow]))? else {
        return Ok(None);
    };
    let viewpoint = Viewpoint::parse(flow.text("viewpoint")?)?;
    Ok((!viewpoint.is_none()).then_some(viewpoint))
}
/// A Flow's canonical UUIDv4, if there is such a Flow.
pub(crate) fn revision(rows: &impl Read, flow: &str) -> Result<Option<Uuid>> {
    let Some(flow) = rows.get("flows", &texts([flow]))? else {
        return Ok(None);
    };
    let text = flow.text("revision")?;
    let uuid = Uuid::parse_str(text)?;
    ensure!(
        uuid.get_version_num() == 4 && uuid.to_string() == text,
        "noncanonical Flow UUIDv4"
    );
    Ok(Some(uuid))
}
/// How strong a Flow is before its first event, or none if there is no such Flow.
pub(crate) fn opening(rows: &impl Read, flow: &str) -> Result<Option<Vec<u8>>> {
    let flow = rows.get("flows", &texts([flow]))?;
    let strength = flow.as_ref().map(|flow| flow.bytes("source_strength"));
    Ok(strength
        .transpose()?
        .map(|strength| strength.unwrap_or_default().to_vec()))
}
fn milestone(record: &Record, field: &str) -> Result<BigUint> {
    let milestone = lexidecimal::decode(record.text(field)?)?.to_biguint();
    milestone.context("a negative Milestone")
}
/// Where a Flow's marker is, unless it was compacted.
pub(crate) fn location(
    rows: &impl Read,
    flow: &str,
    viewpoint: &Viewpoint,
) -> Result<Option<Location>> {
    let marker = rows.get("marker_ranges", &texts([flow, &viewpoint.lexidecimal()]))?;
    let Some(marker) = marker else {
        return Ok(None);
    };
    Ok(Some(Location {
        upstream: milestone(&marker, "upstream")?,
        offset: marker.int("blob_offset")?.try_into()?,
        length: marker.int("content_length")?.try_into()?,
        sha384: marker.text("sha384")?.into(),
        covers: milestone(&marker, "covers")?,
        leases: Leases::of(&marker)?,
    }))
}

/// Where a Flow's latest marker is, and what it covers.
pub(crate) fn place(rows: &impl Read, flow: &str) -> Result<Place> {
    let Some(viewpoint) = latest(rows, flow)? else {
        return Ok(Default::default());
    };
    let found = location(rows, flow, &viewpoint)?;
    let covers = found.context("a marker without a location")?.covers;
    Ok(Place { viewpoint, covers })
}
/// Every Flow, with zero for one that has no commit yet.
pub(crate) fn flows(rows: &impl Read) -> Result<BTreeMap<String, Viewpoint>> {
    let flows = rows.first(&Scan::of("flows", "id")?, usize::MAX)?;
    let flow = |flow: &Record| {
        let viewpoint = Viewpoint::parse(flow.text("viewpoint")?)?;
        Ok((flow.text("id")?.into(), viewpoint))
    };
    flows.iter().map(flow).collect()
}

/// Commit the markers of the event at `upstream`, each of which is where `ranges` has it.
pub(crate) fn commit<'a>(
    draft: &mut Draft<impl Read>,
    upstream: &BigUint,
    markers: impl IntoIterator<Item = (&'a String, &'a Marker)>,
    ranges: &[BlobRange],
    at: &str,
) -> Result<()> {
    for (id, marker) in markers {
        let viewpoint = marker.validate()?;
        let owner = heap::marker_retainer(id, &viewpoint);
        for node in &marker.edges {
            let found = marker.verified.get(node).context("an unverified edge")?;
            verified(draft, node, found)?;
            retain(draft, node, &owner)?;
        }
        let key = texts([id, &viewpoint.lexidecimal()]);
        if draft.get("marking_tasks", &key)?.is_none() {
            let mut task = Record::new("marking_tasks", key.clone())?;
            task.set("upstream", &upstream_key(upstream))?;
            task.set("prioritized", at)?;
            draft.put(task)?;
        }
        let latest = match draft.get("flows", &texts([id]))? {
            Some(mut latest) => {
                latest.set("viewpoint", &viewpoint.decimal())?;
                latest
            }
            None => flow(id, &viewpoint)?,
        };
        draft.put(latest)?;
        // What was staged for it is over.
        if let Some(area) = draft.get("staging_areas", &texts([id]))?
            && area.text("viewpoint")? == viewpoint.decimal()
        {
            draft.delete(&area)?;
        }
        if draft.get("sweeping_tasks", &key)?.is_none() {
            let mut task = Record::new("sweeping_tasks", key)?;
            task.set("prioritized", at)?;
            draft.put(task)?;
        }
    }
    for range in ranges {
        if range.viewpoint == Viewpoint::first() {
            branching::first_marker(draft, &range.flow, &range.covers, at)?;
        }
        let key = texts([&range.flow, &range.viewpoint.lexidecimal()]);
        ensure!(
            draft.get("marker_ranges", &key)?.is_none(),
            "a Viewpoint with two markers"
        );
        let mut place = Record::new("marker_ranges", key)?;
        place.set("upstream", &upstream_key(upstream))?;
        place.set_int("blob_offset", range.offset.try_into()?)?;
        place.set_int("content_length", range.length.try_into()?)?;
        place.set("sha384", &range.sha384)?;
        place.set("covers", &positive(&range.covers))?;
        if let Some(leases) = &range.leases {
            leases.store(&mut place)?;
        }
        draft.put(place)?;
    }
    Ok(())
}
