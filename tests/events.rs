use anyhow::Result;
use basinsync::{
    event::{self, Command, FlowCommand, Marker},
    lexidecimal::Viewpoint,
    timeline,
};
use num_bigint::BigUint;
use std::collections::BTreeMap;
fn command(flow: &str, vp: &str) -> FlowCommand {
    FlowCommand {
        markers: BTreeMap::from([(
            flow.into(),
            Marker {
                leases: None,
                covers: "0".into(),
                context: Default::default(),
                edges: Default::default(),
                verified: Default::default(),
                viewpoint: vp.into(),
                sha384: event::digest(&[0, 255, 128]),
                blob: vec![0, 255, 128],
            },
        )]),
    }
}

#[test]
fn concatenated_events_keep_boundaries_alignment_ranges_and_recovery() -> Result<()> {
    let mut stager = timeline::State::default().into_stager();
    let mut events = Vec::new();
    for n in 0..3 {
        events.push(
            stager
                .prepare(vec![command("f", &(n + 1).to_string())])?
                .bytes()
                .to_vec(),
        );
    }
    let mut feed = vec![];
    basinsync::envbuf::append(&mut feed, &[1], basinsync::envbuf::MARGIN)?;
    for bytes in &events {
        feed.extend_from_slice(bytes);
    }
    let mut recovered = timeline::State::default();
    let frames = basinsync::envbuf::all(&feed)?;
    assert_eq!(frames.len(), 4);
    let mut end = feed.len();
    for frame in frames.iter().rev() {
        assert_eq!(*frame, basinsync::envbuf::before(&feed, end)?);
        end = frame.start;
    }
    assert_eq!(end, 0);
    for (n, frame) in frames
        .iter()
        .filter(|frame| frame.format == basinsync::envbuf::NESTED)
        .enumerate()
    {
        assert_eq!(frame.format, basinsync::envbuf::NESTED);
        let bytes = &feed[frame.start..frame.end];
        let borrowed = basinsync::envbuf::nested_message(bytes)?;
        assert_eq!(borrowed.as_ptr(), frame.content.as_ptr());
        for inner in basinsync::envbuf::all(borrowed)? {
            assert_eq!((frame.content_start + inner.content_start) % 8, 0);
        }
        assert_eq!(
            event::entry_digest(bytes)?,
            event::entry_digest(&events[n])?
        );
        for range in event::blob_ranges(bytes)? {
            let start = frame.start + usize::try_from(range.offset)?;
            let blob = &feed[start..start + usize::try_from(range.length)?];
            assert_eq!(blob, &[0, 255, 128]);
        }
        recovered.apply_entry((n + 1).into(), bytes)?;
    }
    assert_eq!(recovered.prefix(), stager.prefix());
    assert_eq!(recovered.latest("f")?.unwrap().decimal(), "3");
    assert!(event::decode_entry(&feed).is_err());
    assert!(event::decode_entry(event::envelope(&events[0])?.content).is_err());
    Ok(())
}

#[test]
fn commands_out_of_order_or_of_another_kind_fail_atomically() -> Result<()> {
    let mut stager = timeline::State::default().into_stager();
    let first = stager.prepare(vec![command("f", "1")])?;
    let second = stager.prepare(vec![command("f", "2"), command("f", "3")])?;
    let mut reader = timeline::State::default();
    reader.apply_entry(1u8.into(), first.bytes())?;
    let prefix = reader.prefix();
    let entry = event::decode_entry(second.bytes())?;
    let with = |commands: Vec<&Command>| {
        let mut chunks = event::FlowChunks::new(&[])?;
        for command in commands {
            chunks.append_command(command)?;
        }
        chunks.finish(&entry.rows, &[], prefix.coordinate())
    };
    let commands = || entry.commands.iter().map(|(_, command)| command);
    assert_eq!(with(commands().collect())?, second.bytes());
    let reversed = with(commands().rev().collect())?;
    let short = with(commands().take(1).collect())?;
    let mut unknown = second.bytes().to_vec();
    for at in 0..unknown.len() {
        if unknown[at..].starts_with(b"/commitflow") {
            unknown[at + 1] = b'k';
        }
    }
    for bad in [reversed, short, unknown] {
        assert!(reader.apply_entry(2u8.into(), &bad).is_err());
        assert_eq!(reader.prefix(), prefix);
        assert_eq!(reader.latest("f")?.unwrap().decimal(), "1");
    }
    reader.apply_entry(2u8.into(), second.bytes())?;
    assert_eq!(reader.prefix(), stager.prefix());
    Ok(())
}

proptest::proptest! {
    // Each run draws new cases; set PROPTEST_CASES for a deeper search.
    #![proptest_config(proptest::test_runner::Config::with_cases(std::env::var("PROPTEST_CASES").ok().and_then(|c| c.parse().ok()).unwrap_or(32)))]
    #[test]
    fn batches_replay_at_every_prefix(batches in proptest::collection::vec(proptest::collection::vec(0u16..64, 1..20), 2..30)) {
        let mut stager = timeline::State::default().into_stager();
        let mut reader = timeline::State::default();
        let mut latest = BTreeMap::<String, Viewpoint>::new();
        for (index, batch) in batches.into_iter().enumerate() {
            let mut commands = vec![];
            for id in batch {
                let flow = format!("{id}-snow");
                let viewpoint = latest.get(&flow).map_or_else(Viewpoint::first, Viewpoint::next);
                commands.push(command(&flow, &viewpoint.decimal()));
                latest.insert(flow, viewpoint);
            }
            let event = stager.prepare(commands).unwrap();
            reader.apply_entry((index + 1).into(), event.bytes()).unwrap();
            proptest::prop_assert_eq!(reader.prefix(), stager.prefix());
            proptest::prop_assert_eq!(&reader.database.as_ref().unwrap().flows().unwrap(), &latest);
        }
    }
}

proptest::proptest! {
    #![proptest_config(proptest::test_runner::Config::with_cases(std::env::var("PROPTEST_CASES").ok().and_then(|c| c.parse().ok()).unwrap_or(32)))]
    /// Servers write no margins, but readers skip any that follow an event; none may
    /// change the entry's identity.
    #[test]
    fn trailing_margins_never_change_an_entry(
        counter in proptest::prelude::any::<u64>(),
        margins in proptest::collection::vec(proptest::collection::vec(proptest::prelude::any::<u8>(), 0..64), 0..4),
    ) {
        let mut stager = timeline::State::default().into_stager();
        let first = stager.prepare(vec![command("f", "1")]).unwrap();
        let second = stager.prepare(vec![command("f", "2")]).unwrap();
        let original = first.bytes();
        let mut stored = original.to_vec();
        proptest::prop_assert_eq!(event::envelope(original).unwrap().end, original.len());
        basinsync::envbuf::append(&mut stored, &counter.to_le_bytes(), basinsync::envbuf::MARGIN).unwrap();
        for margin in &margins {
            basinsync::envbuf::append(&mut stored, margin, basinsync::envbuf::MARGIN).unwrap();
        }
        proptest::prop_assert_eq!(event::coordinate_bytes(&stored).unwrap(), event::coordinate_bytes(original).unwrap());
        proptest::prop_assert_eq!(event::entry_digest(&stored).unwrap(), event::entry_digest(original).unwrap());
        proptest::prop_assert_eq!(event::blob_ranges(&stored).unwrap(), event::blob_ranges(original).unwrap());
        proptest::prop_assert_eq!(event::manifest_range(&stored).unwrap(), event::manifest_range(original).unwrap());
        proptest::prop_assert_eq!(basinsync::checksum::event(0, &stored).unwrap(), basinsync::checksum::event(0, original).unwrap());
        let mut recovered = timeline::State::default();
        recovered.apply_entry(1u8.into(), &stored).unwrap();
        recovered.apply_entry(2u8.into(), second.bytes()).unwrap();
        proptest::prop_assert_eq!(recovered.prefix(), stager.prefix());
        proptest::prop_assert_eq!(recovered.latest("f").unwrap().unwrap().decimal(), "2");
    }
}

#[test]
fn byte_coordinates_are_digest_bound_and_contiguous() -> Result<()> {
    let mut stager = timeline::State::default().into_stager();
    let first = stager.prepare(vec![command("f", "1")])?;
    let second = stager.prepare(vec![command("f", "2")])?;
    let original = first.bytes();
    let bytes = event::coordinate_bytes(original)?;
    assert_eq!(event::envelope(original)?.end, bytes.len());
    assert_eq!(event::entry_digest(original)?, event::digest(bytes));
    assert_eq!(
        basinsync::checksum::event(0, original)?,
        basinsync::checksum::append(0, bytes)
    );
    assert_eq!(event::coordinate(original)?, 0u8.into());
    assert_eq!(
        event::coordinate(second.bytes())?,
        event::coordinate_length(original)?.into()
    );
    assert_eq!(
        stager.prefix().coordinate(),
        &BigUint::from(
            event::coordinate_length(original)? + event::coordinate_length(second.bytes())?
        )
    );
    let entry = event::decode_entry(original)?;
    for wrong in [1u8.into(), BigUint::from(1u8) << 256usize] {
        let mut chunks = event::FlowChunks::new(&[])?;
        for (_, command) in &entry.commands {
            chunks.append_command(command)?;
        }
        let bad = chunks.finish(&entry.rows, &[], &wrong)?;
        assert_eq!(event::coordinate(&bad)?, wrong);
        assert_ne!(event::entry_digest(&bad)?, event::entry_digest(original)?);
        let mut recovered = timeline::State::default();
        assert!(recovered.apply_entry(1u8.into(), &bad).is_err());
        assert_eq!(recovered.milestone, 0u8.into());
        assert!(recovered.latest("f")?.is_none());
    }
    Ok(())
}

#[test]
fn entries_reject_non_margin_suffixes_truncation_and_internal_margins() -> Result<()> {
    let original = timeline::State::default()
        .into_stager()
        .prepare(vec![command("f", "1")])?;
    let original = original.bytes();
    for format in [basinsync::envbuf::NESTED, basinsync::envbuf::FLEXBUFFERS, 0] {
        let mut stored = original.to_vec();
        basinsync::envbuf::append(&mut stored, b"unexpected", format)?;
        assert!(event::decode_entry(&stored).is_err());
        assert!(event::coordinate_bytes(&stored).is_err());
    }
    let mut truncated = original.to_vec();
    truncated.pop();
    assert!(event::decode_entry(&truncated).is_err());
    // Margins within the command feed belong in its manifest; they cannot trail it.
    let mut internal = vec![0; 8];
    internal.extend_from_slice(event::envelope(original)?.content);
    basinsync::envbuf::append(
        &mut internal,
        &0u64.to_le_bytes(),
        basinsync::envbuf::MARGIN,
    )?;
    let internal = basinsync::envbuf::finish_nested(internal)?;
    assert!(event::decode_entry(&internal).is_err());
    Ok(())
}
