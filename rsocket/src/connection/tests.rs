//! What the spec abstracts from: sizes, encodings, limits, and refusals.
use super::*;
use proptest::prelude::*;

const SMALL: Limits = Limits {
    mtu: MIN_MTU,
    max_payload: 1000,
    max_streams: 1024,
    max_unfinished: 1 << 20,
};

fn events(c: &mut Connection) -> Vec<Event> {
    std::iter::from_fn(|| c.poll_event()).collect()
}

/// Deliver everything both sides have to say; the longest frame seen.
fn exchange(a: &mut Connection, b: &mut Connection) -> usize {
    let mut longest = 0;
    loop {
        let mut quiet = true;
        for flip in [false, true] {
            let (from, to) = if flip {
                (&mut *b, &mut *a)
            } else {
                (&mut *a, &mut *b)
            };
            while let Some(frame) = from.poll_frame() {
                longest = longest.max(frame.len());
                to.receive(&frame);
                if to.phase() == Phase::Deciding {
                    to.accept();
                }
                quiet = false;
            }
        }
        if quiet {
            return longest;
        }
    }
}

fn pair(client: Limits, server: Limits) -> (Connection, Connection) {
    let mut a = Connection::client(&Setup::default(), client).unwrap();
    let mut b = Connection::server(server).unwrap();
    exchange(&mut a, &mut b);
    events(&mut b);
    (a, b)
}

fn frame(stream: u32, body: Body) -> Bytes {
    Frame { stream, body }.encode().unwrap()
}

fn text(data: &'static str) -> Body<'static> {
    Body::Payload {
        follows: false,
        complete: false,
        next: true,
        content: Content {
            metadata: None,
            data: data.as_bytes(),
        },
    }
}

fn payload() -> impl Strategy<Value = Payload> {
    let bytes = || {
        prop_oneof![
            proptest::collection::vec(any::<u8>(), 0..8),
            proptest::collection::vec(any::<u8>(), 40..300),
        ]
    };
    (proptest::option::of(bytes()), bytes()).prop_map(|(metadata, data)| Payload {
        metadata: metadata.map(Into::into),
        data: data.into(),
    })
}

fn interaction() -> impl Strategy<Value = Interaction> {
    prop_oneof![
        Just(Interaction::FireAndForget),
        Just(Interaction::Response),
        Just(Interaction::Stream),
        Just(Interaction::Channel),
    ]
}

/// Any well-formed frame, on the streams a small conversation uses.
fn any_frame() -> impl Strategy<Value = Bytes> {
    let word = (0u16..0x10, any::<u16>()).prop_map(|(kind, flags)| kind << 10 | flags & 0x3ff);
    let rest = proptest::collection::vec(prop_oneof![3 => 0u8..4, 1 => any::<u8>()], 0..40);
    (0u32..6, word, rest).prop_map(|(stream, word, rest)| {
        let mut frame = stream.to_be_bytes().to_vec();
        frame.extend(word.to_be_bytes());
        frame.extend(rest);
        frame.into()
    })
}

proptest! {
    /// Requests and answers of any size arrive whole, in frames within the mtu.
    #[test]
    fn payloads_survive_fragmentation(
        interaction in interaction(),
        request in payload(),
        answer in payload(),
        mtu in MIN_MTU..200,
        last: bool,
    ) {
        let limits = Limits { mtu, ..Limits::default() };
        let (mut a, mut b) = pair(limits, limits);
        let id = a.request(interaction, 1, &request, false).unwrap();
        prop_assert!(exchange(&mut a, &mut b) <= mtu);
        prop_assert_eq!(
            &events(&mut b)[0],
            &Event::Request { id, interaction, payload: request }
        );
        if interaction != Interaction::FireAndForget {
            b.send(id, &answer, last).unwrap();
            prop_assert!(exchange(&mut a, &mut b) <= mtu);
            let mut expected = vec![Event::Payload { id, payload: answer }];
            if last || interaction == Interaction::Response {
                expected.push(Event::Complete { id });
            }
            prop_assert_eq!(events(&mut a), expected);
        }
    }

    /// No frame panics an endpoint, and one that closes says so once, last.
    #[test]
    fn hostile_frames_are_survived(
        server: bool,
        frames in proptest::collection::vec(any_frame(), 0..30),
    ) {
        let (mut a, mut b) = pair(SMALL, SMALL);
        a.request(Interaction::Channel, 2, &Payload::new("a"), false).unwrap();
        b.request(Interaction::Channel, 2, &Payload::new("b"), false).unwrap();
        exchange(&mut a, &mut b);
        let victim = if server { &mut b } else { &mut a };
        for frame in &frames {
            victim.receive(frame);
        }
        let events = events(victim);
        let closed: Vec<_> = (0..events.len())
            .filter(|&i| matches!(events[i], Event::Closed(_)))
            .collect();
        let expected = if victim.phase() == Phase::Closed { vec![events.len() - 1] } else { vec![] };
        prop_assert_eq!(closed, expected);
    }
}

#[test]
fn setups_are_refused_with_the_documented_codes() {
    let setup = crate::frame::SetupFrame {
        version: (1, 0),
        keepalive: 1,
        lifetime: 1,
        lease: false,
        resume: None,
        metadata_mime: b"a/b",
        data_mime: b"a/b",
        content: Content::default(),
    };
    type Edit = fn(&mut crate::frame::SetupFrame<'static>);
    let edits: [(Edit, u32); 5] = [
        (|s| s.version = (2, 0), code::INVALID_SETUP),
        (|s| s.lease = true, code::INVALID_SETUP),
        (|s| s.keepalive = 0, code::INVALID_SETUP),
        (|s| s.lifetime = 0, code::INVALID_SETUP),
        (|s| s.resume = Some(b"token"), code::REJECTED_SETUP),
    ];
    let mut cases: Vec<_> = edits
        .map(|(edit, code)| {
            let mut setup = setup;
            edit(&mut setup);
            (frame(0, Body::Setup(setup)), code)
        })
        .into();
    let other = |kind| Body::Other {
        kind,
        ignore: false,
    };
    cases.push((frame(0, other(kind::RESUME)), code::REJECTED_RESUME));
    cases.push((frame(1, Body::Cancel), code::INVALID_SETUP));
    cases.push((Bytes::from_static(b"\0"), code::INVALID_SETUP));
    for (first, expected) in cases {
        let mut server = Connection::server(Limits::default()).unwrap();
        server.receive(&first);
        let reply = server.poll_frame().expect("a refusal is explained");
        let Ok(Frame {
            stream: 0,
            body: Body::Error { code, .. },
        }) = Frame::decode(&reply)
        else {
            panic!("{first:?} was answered with {reply:?}");
        };
        assert_eq!((code, server.phase()), (expected, Phase::Closed));
    }
}

#[test]
fn unknown_and_malformed_frames_close_unless_ignorable() {
    for ignore in [true, false] {
        let flags = if ignore { 0x02 } else { 0 };
        // A type without a meaning, and a REQUEST_N without its n.
        for kind in [0x30, kind::REQUEST_N] {
            let (mut a, _) = pair(SMALL, SMALL);
            a.receive(&vec![0, 0, 0, 1, kind << 2 | flags, 0].into());
            assert_eq!(a.phase() == Phase::Closed, !ignore, "type {kind:#x}");
        }
    }
}

#[test]
fn the_largest_n_grants_without_limit() {
    let (mut a, mut b) = pair(SMALL, SMALL);
    let id = a
        .request(Interaction::Stream, MAX_N, &Payload::default(), false)
        .unwrap();
    exchange(&mut a, &mut b);
    // Granting more adds nothing to say.
    a.grant(id, 5).unwrap();
    assert!(a.poll_frame().is_none());
    let credit = events(&mut b)
        .into_iter()
        .filter_map(|e| match e {
            Event::Credit { n, .. } => Some(n),
            _ => None,
        })
        .sum::<u64>();
    assert!(credit > u32::MAX.into());
}

#[test]
fn payloads_beyond_the_limit_end_only_their_stream() {
    payloads_beyond_the_limit(SMALL);
    // Whole in one frame.
    payloads_beyond_the_limit(Limits {
        mtu: MAX_FRAME,
        ..SMALL
    });
}

fn payloads_beyond_the_limit(limits: Limits) {
    let big = Payload::new(vec![0; SMALL.max_payload]).with_metadata(vec![0]);
    let (mut a, mut b) = pair(limits, limits);
    let kept = a
        .request(Interaction::Stream, 1, &Payload::default(), false)
        .unwrap();
    let request = a.request(Interaction::Response, 0, &big, false).unwrap();
    exchange(&mut a, &mut b);
    let [
        Event::Error {
            id,
            error: Error::Peer(failure),
        },
    ] = &events(&mut a)[..]
    else {
        panic!("an oversized request was not refused");
    };
    assert_eq!((*id, failure.code), (request, code::CANCELED));

    events(&mut b);
    b.send(kept, &big, false).unwrap();
    exchange(&mut a, &mut b);
    assert_eq!(
        events(&mut a),
        [Event::Error {
            id: kept,
            error: Error::Overrun
        }]
    );
    assert_eq!(events(&mut b), [Event::Cancel { id: kept }]);
    assert_eq!((a.phase(), b.phase()), (Phase::Open, Phase::Open));
}

#[test]
fn stream_ids_are_not_reused() {
    let (mut a, _) = pair(SMALL, SMALL);
    a.next_id = MAX_N;
    let ask = |a: &mut Connection| a.request(Interaction::Response, 0, &Payload::default(), false);
    assert_eq!(ask(&mut a), Ok(MAX_N));
    assert!(ask(&mut a).is_err());
}

/// rsocket-java completes a channel's request separately, but a peer may do it
/// in the request itself.
#[test]
fn a_channel_request_can_be_its_last_payload() {
    let (mut a, mut b) = pair(SMALL, SMALL);
    let id = a
        .request(Interaction::Channel, 1, &Payload::new("only"), true)
        .unwrap();
    exchange(&mut a, &mut b);
    assert!(events(&mut b).contains(&Event::Complete { id }));
    a.receive(&frame(id, text("reply")));
    b.complete(id).unwrap();
    exchange(&mut a, &mut b);
    assert!(!a.is_live(id) && !b.is_live(id));
}

/// Reading never waits for writing, so what a peer leaves unread is bounded.
/// Payloads the application sends are its own to bound.
#[test]
fn a_peer_must_read_the_replies_it_provokes() {
    let (mut a, mut b) = pair(Limits::default(), Limits::default());
    let ping = frame(
        0,
        Body::KeepAlive {
            respond: true,
            position: 0,
            data: &[0; 1 << 20],
        },
    );
    b.metadata_push(&vec![0; MAX_FRAME - 100]).unwrap();
    b.metadata_push(&vec![0; MAX_FRAME - 100]).unwrap();
    for _ in 0..100 {
        b.receive(&ping);
        exchange(&mut b, &mut a);
    }
    assert_eq!(b.phase(), Phase::Open);
    let unread = (0..100)
        .take_while(|_| {
            b.receive(&ping);
            b.phase() == Phase::Open
        })
        .count();
    assert!((16..64).contains(&unread), "{unread}");
}

/// A peer cannot make this endpoint hold more by opening more streams, and one
/// refused request leaves the others and the connection alone.
#[test]
fn a_peer_can_hold_only_so_much_open() {
    let refusal = |b: &mut Connection| {
        let reply = b.poll_frame().expect("a refusal is explained");
        let Ok(Frame {
            stream,
            body: Body::Error { code, .. },
        }) = Frame::decode(&reply)
        else {
            panic!("unexpected {reply:?}");
        };
        (stream, code)
    };
    let request = |stream, follows, size| {
        let data = vec![7; size];
        Frame {
            stream,
            body: Body::Request {
                interaction: Interaction::Channel,
                n: 1,
                follows,
                complete: false,
                content: Content {
                    metadata: None,
                    data: &data,
                },
            },
        }
        .encode()
        .unwrap()
    };
    let limits = Limits {
        max_streams: 2,
        ..SMALL
    };
    let (_, mut b) = pair(SMALL, limits);
    // Its own streams do not count against the peer's.
    b.request(Interaction::Response, 0, &Payload::new("b"), false)
        .unwrap();
    b.poll_frame();
    for id in [1, 3, 5] {
        b.receive(&request(id, false, 1));
    }
    assert_eq!(refusal(&mut b), (5, code::REJECTED));
    b.receive(&frame(1, Body::Cancel));
    b.receive(&request(7, false, 1));
    assert!(b.is_live(3) && b.is_live(7) && b.poll_frame().is_none());

    let limits = Limits {
        max_unfinished: 1000,
        ..SMALL
    };
    let (_, mut b) = pair(SMALL, limits);
    for id in [1, 3] {
        b.receive(&request(id, true, 600));
    }
    assert_eq!(refusal(&mut b), (3, code::REJECTED));
    // Finishing the first makes room, also for its payloads.
    b.receive(&frame(1, text("!")));
    b.receive(&request(5, true, 1000));
    assert!(b.is_live(1) && b.is_live(5) && b.poll_frame().is_none());
    b.grant(1, 2).unwrap();
    b.poll_frame();
    let more = Body::Payload {
        follows: true,
        complete: false,
        next: true,
        content: Content {
            metadata: None,
            data: b"?",
        },
    };
    b.receive(&frame(1, more));
    assert_eq!(refusal(&mut b), (1, code::CANCELED));
    assert!(b.is_live(5));
}
