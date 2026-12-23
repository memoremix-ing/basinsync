//! Proofs of the frame codec, for every frame up to the sizes below.
//!
//! Lengths are what the codec branches on, and these sizes reach every branch;
//! the proptests in `connection/tests.rs` cover longer payloads. Run them with
//! `cargo kani -p basinsync-rsocket -j --output-format terse`.
use crate::frame::{Body, Content, Fragments, Frame, HEADER, MAX_N, SetupFrame};

fn any_bytes<const N: usize>(bytes: &[u8; N]) -> &[u8] {
    let len = kani::any_where(|n| *n <= N);
    &bytes[..len]
}

/// Decoding never panics, whatever the frame. The longest fixed part is a
/// SETUP's: 25 bytes with a resume token's and metadata's lengths.
#[kani::proof]
#[kani::unwind(6)]
#[kani::solver(cadical)]
fn decoding_is_total() {
    let bytes: [u8; 40] = kani::any();
    let frame = any_bytes(&bytes);
    if let Ok(decoded) = Frame::decode(frame) {
        // It holds no more than the frame did; only bytes after a frame
        // without a body are dropped.
        assert!(decoded.encoded_len() <= frame.len());
    }
}

/// What decoding accepts, it understands completely: encoding that and decoding
/// again changes nothing. 14 bytes hold every other type's fixed part and some
/// content; SETUP has its own proof below.
#[kani::proof]
#[kani::unwind(10)]
#[kani::solver(cadical)]
fn decoding_is_stable() {
    let bytes: [u8; 14] = kani::any();
    kani::assume(bytes[4] >> 2 != crate::frame::kind::SETUP);
    let frame = any_bytes(&bytes);
    let Ok(decoded) = Frame::decode(frame) else {
        return;
    };
    let len = decoded.encoded_len();
    let mut out = [0; 14];
    assert!(decoded.encode_into(&mut out[..len]).is_ok());
    assert!(Frame::decode(&out[..len]) == Ok(decoded));
}

/// A SETUP survives the wire with any values and flags. Its fields' lengths are
/// fixed and distinct: five symbolic ones are beyond the solver.
#[kani::proof]
#[kani::unwind(6)]
#[kani::solver(cadical)]
fn setups_round_trip() {
    let (token, metadata_mime, data_mime): ([u8; 2], [u8; 1], [u8; 3]) = kani::any();
    let (metadata, data): ([u8; 4], [u8; 1]) = kani::any();
    let interval = || kani::any_where(|n| *n <= MAX_N);
    let frame = Frame {
        stream: 0,
        body: Body::Setup(SetupFrame {
            version: kani::any(),
            keepalive: interval(),
            lifetime: interval(),
            lease: kani::any(),
            resume: kani::any::<bool>().then_some(&token[..]),
            metadata_mime: &metadata_mime,
            data_mime: &data_mime,
            content: Content {
                metadata: kani::any::<bool>().then_some(&metadata[..]),
                data: &data,
            },
        }),
    };
    let mut out = [0; 64];
    let len = frame.encoded_len();
    assert!(frame.encode_into(&mut out[..len]).is_ok());
    assert!(Frame::decode(&out[..len]) == Ok(frame));
}

/// Fragments fit the mtu, say truthfully whether more follow, end, and join to
/// the content they came from.
#[kani::proof]
#[kani::unwind(10)]
#[kani::solver(cadical)]
fn fragments_reassemble() {
    let (metadata, data): ([u8; 6], [u8; 6]) = kani::any();
    let content = Content {
        metadata: kani::any::<bool>().then(|| any_bytes(&metadata)),
        data: any_bytes(&data),
    };
    let header = if kani::any() { HEADER } else { HEADER + 4 };
    // Real mtus are larger; the least that holds a header, a metadata length,
    // and a byte makes the most fragments.
    let mtu = kani::any_where(|n| (HEADER + 4 + 4..=HEADER + 4 + 8).contains(n));
    let (mut m, mut d, mut more, mut first) = (0, 0, true, true);
    for (part, follows) in Fragments::new(content, mtu, header) {
        assert!(more);
        more = follows;
        let len = part.metadata.map_or(0, |p| 3 + p.len()) + part.data.len();
        let room = mtu - if first { header } else { HEADER };
        assert!(if follows { len == room } else { len <= room });
        assert!(!first || part.metadata.is_some() == content.metadata.is_some());
        if let Some(part) = part.metadata {
            // Metadata comes before any data.
            assert!(d == 0);
            assert!(part == &content.metadata.unwrap()[m..m + part.len()]);
            m += part.len();
        }
        assert!(part.data == &content.data[d..d + part.data.len()]);
        d += part.data.len();
        first = false;
    }
    assert!(!more && !first);
    assert!(m == content.metadata.map_or(0, <[u8]>::len) && d == content.data.len());
}

/// A payload's frame survives the wire whatever its flags.
#[kani::proof]
#[kani::unwind(10)]
#[kani::solver(cadical)]
fn payloads_round_trip() {
    let (metadata, data): ([u8; 6], [u8; 6]) = kani::any();
    let frame = Frame {
        stream: kani::any_where(|id| *id <= MAX_N),
        body: Body::Payload {
            follows: kani::any(),
            complete: kani::any(),
            next: kani::any(),
            content: Content {
                metadata: kani::any::<bool>().then(|| any_bytes(&metadata)),
                data: any_bytes(&data),
            },
        },
    };
    let mut out = [0; HEADER + 3 + 12];
    let len = frame.encoded_len();
    assert!(frame.encode_into(&mut out[..len]).is_ok());
    assert!(Frame::decode(&out[..len]) == Ok(frame));
}
