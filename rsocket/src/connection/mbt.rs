//! Model-based tests: replay traces of `specs/rsocket.qnt` against two
//! connections, comparing both and every frame in flight after each step.
//!
//! Payloads hold their number, and split ones are sized to need two fragments.
//! `BASINSYNC_MBT_TRACES` (default 40) deepens a run; `QUINT_SEED` reproduces
//! one.
use super::*;
use quint_connect::{Driver, Result, State as SpecState, Step, switch};
use serde::Deserialize;

const ENDS: [&str; 2] = ["client", "server"];
const IDS: [u32; 3] = [1, 2, 3];
const LIMITS: Limits = Limits {
    mtu: MIN_MTU,
    max_payload: 1 << 10,
    max_streams: 1024,
    max_unfinished: 1 << 20,
};

#[derive(Clone, Debug, PartialEq, Eq, Deserialize)]
struct Seen {
    kind: String,
    text: String,
    n: i64,
    part: i64,
    value: bool,
    last: bool,
}

#[derive(Clone, Debug, PartialEq, Eq, Deserialize)]
struct Signal {
    kind: String,
    n: i64,
    text: String,
}

#[derive(Debug, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "camelCase")]
struct Half {
    kind: String,
    in_open: bool,
    credit: i64,
    out_open: bool,
    demand: i64,
    part: bool,
    asked: bool,
    first: bool,
}

#[derive(Debug, PartialEq, Eq, Deserialize)]
struct End {
    phase: String,
    accepted: bool,
    ids: i64,
    streams: BTreeMap<i64, Half>,
    pings: i64,
    pongs: Vec<i64>,
}

/// The spec's observable variables.
#[derive(Debug, PartialEq, Eq, Deserialize)]
struct RSocketState {
    wire: BTreeMap<String, BTreeMap<i64, Vec<Seen>>>,
    ends: BTreeMap<String, End>,
    seen: BTreeMap<String, BTreeMap<i64, Vec<Signal>>>,
}

struct Peer {
    connection: Connection,
    pings: i64,
    pongs: Vec<i64>,
    /// Frames sent and not yet delivered, by stream.
    wire: BTreeMap<u32, VecDeque<Bytes>>,
    /// The specification's view of `wire`.
    seen_wire: BTreeMap<u32, VecDeque<Seen>>,
    seen: BTreeMap<u32, Vec<Signal>>,
    sent: BTreeMap<u32, i64>,
}

#[derive(Default)]
struct RSocketDriver {
    peers: BTreeMap<String, Peer>,
}

fn other(e: &str) -> &'static str {
    if e == "client" { "server" } else { "client" }
}

fn payload(n: i64, split: bool) -> Payload {
    Payload::new(vec![n as u8; if split { MIN_MTU + 6 } else { 1 }])
}

fn code_name(code: u32) -> &'static str {
    match code {
        code::INVALID_SETUP => "INVALID_SETUP",
        code::REJECTED_SETUP => "REJECTED_SETUP",
        code::CONNECTION_CLOSE => "CONNECTION_CLOSE",
        code::APPLICATION_ERROR => "APPLICATION_ERROR",
        code::REJECTED => "REJECTED",
        code::CANCELED => "CANCELED",
        _ => "?",
    }
}

fn code_of(name: &str) -> u32 {
    (0..0x300).find(|c| code_name(*c) == name).unwrap()
}

fn kind_name(interaction: Interaction) -> &'static str {
    match interaction {
        Interaction::FireAndForget => "fnf",
        Interaction::Response => "response",
        Interaction::Stream => "stream",
        Interaction::Channel => "channel",
    }
}

fn interaction(kind: &str) -> Interaction {
    use Interaction::*;
    [FireAndForget, Response, Stream, Channel]
        .into_iter()
        .find(|i| kind_name(*i) == kind)
        .unwrap()
}

/// A frame as the spec writes it; `rest` when it continues a fragment.
fn describe(frame: &Bytes, rest: bool) -> Seen {
    let number = |data: &[u8]| {
        assert!(data.iter().all(|b| *b == data[0]), "mixed payloads");
        data.first().copied().unwrap_or(0) as i64
    };
    let part = |follows| if follows { 1 } else { 2 * rest as i64 };
    let mut seen = Seen {
        kind: String::new(),
        text: String::new(),
        n: 0,
        part: 0,
        value: false,
        last: false,
    };
    let kind = match Frame::decode(frame).unwrap().body {
        Body::Setup(s) => {
            seen.text = if s.version != (1, 0) {
                "version"
            } else if s.resume.is_some() {
                "resume"
            } else if s.lease {
                "lease"
            } else {
                "valid"
            }
            .into();
            "SETUP"
        }
        Body::KeepAlive { respond, data, .. } => {
            seen.n = number(data);
            if seen.n == 0 {
                seen.text = "missing".into();
            }
            if respond { "PING" } else { "PONG" }
        }
        Body::Request {
            interaction,
            n,
            follows,
            complete,
            ..
        } => {
            seen.text = kind_name(interaction).into();
            (seen.n, seen.part) = (n as i64, part(follows));
            (seen.value, seen.last) = (true, complete);
            "REQUEST"
        }
        Body::Payload {
            follows,
            complete,
            next,
            content,
        } => {
            (seen.n, seen.part) = (number(content.data), part(follows));
            (seen.value, seen.last) = (next, complete);
            "PAYLOAD"
        }
        Body::RequestN(n) => {
            seen.n = n as i64;
            "REQUEST_N"
        }
        Body::Cancel => "CANCEL",
        Body::Error { code, .. } => {
            seen.text = code_name(code).into();
            "ERROR"
        }
        body => panic!("sent {body:?}"),
    };
    seen.kind = kind.into();
    seen
}

fn encode(id: u32, frame: &Seen) -> Bytes {
    let data = [frame.n as u8];
    let content = Content {
        metadata: None,
        data: &data,
    };
    let body = match frame.kind.as_str() {
        "SETUP" => {
            let mut client = Connection::client(&Setup::default(), LIMITS).unwrap();
            return client.poll_frame().unwrap();
        }
        "REQUEST" => Body::Request {
            interaction: interaction(&frame.text),
            n: frame.n as u32,
            follows: false,
            complete: false,
            content,
        },
        "PAYLOAD" => Body::Payload {
            follows: false,
            complete: false,
            next: true,
            content,
        },
        "REQUEST_N" => Body::RequestN(frame.n as u32),
        "CANCEL" => Body::Cancel,
        "ERROR" => Body::Error {
            code: code_of(&frame.text),
            data: b"",
        },
        kind => panic!("stray {kind}"),
    };
    Frame { stream: id, body }.encode().unwrap()
}

/// The client's first frame.
fn first_frame(setup: &str) -> Bytes {
    let mut client = Connection::client(&Setup::default(), LIMITS).unwrap();
    let valid = client.poll_frame().unwrap();
    let mut frame = Frame::decode(&valid).unwrap();
    let Body::Setup(s) = &mut frame.body else {
        unreachable!()
    };
    match setup {
        "version" => s.version = (2, 0),
        "resume" => s.resume = Some(b"token"),
        "lease" => s.lease = true,
        "missing" => {
            frame.body = Body::KeepAlive {
                respond: true,
                position: 0,
                data: &[],
            }
        }
        _ => {}
    }
    frame.encode().unwrap()
}

impl Peer {
    fn new(connection: Connection) -> Self {
        Self {
            connection,
            pings: 0,
            pongs: vec![],
            wire: BTreeMap::new(),
            seen_wire: BTreeMap::new(),
            seen: BTreeMap::new(),
            sent: BTreeMap::new(),
        }
    }

    fn post(&mut self, frame: Bytes) {
        let id = Frame::decode(&frame).unwrap().stream;
        let queue = self.seen_wire.entry(id).or_default();
        // Only whole payloads are sent, so a fragment follows its first part.
        let rest = queue.back().is_some_and(|f| f.part == 1);
        queue.push_back(describe(&frame, rest));
        self.wire.entry(id).or_default().push_back(frame);
    }

    fn signal(&mut self, id: u32, kind: &str, n: i64, text: &str) {
        self.seen.entry(id).or_default().push(Signal {
            kind: kind.into(),
            n,
            text: text.into(),
        });
    }

    /// Collect what the last call produced.
    fn collect(&mut self) {
        while let Some(frame) = self.connection.poll_frame() {
            self.post(frame);
        }
        while let Some(event) = self.connection.poll_event() {
            match event {
                Event::Request {
                    id,
                    interaction,
                    payload,
                } => {
                    let n = payload.data[0] as i64;
                    self.signal(id, "request", n, kind_name(interaction));
                }
                Event::Payload { id, payload } => {
                    self.signal(id, "payload", payload.data[0] as i64, "")
                }
                Event::Complete { id } => self.signal(id, "complete", 0, ""),
                Event::Cancel { id } => self.signal(id, "cancel", 0, ""),
                Event::Error { id, error } => {
                    let text = match error {
                        Error::Peer(failure) => code_name(failure.code),
                        Error::Overrun => "OVERRUN",
                        Error::Closed(_) => "CLOSED",
                        error => panic!("{error}"),
                    };
                    self.signal(id, "error", 0, text);
                }
                Event::Setup(_) | Event::Credit { .. } | Event::Closed(_) => {}
                Event::MetadataPush(_) => panic!("no metadata was pushed"),
            }
        }
    }
}

impl RSocketDriver {
    fn connect(&mut self, setup: &str) {
        let mut client = Connection::client(&Setup::default(), LIMITS).unwrap();
        client.poll_frame();
        let mut client = Peer::new(client);
        client.post(first_frame(setup));
        let server = Peer::new(Connection::server(LIMITS).unwrap());
        self.peers = [("client".into(), client), ("server".into(), server)].into();
    }

    /// The spec's `start_channel`, reached by the steps that lead there.
    fn start_channel(&mut self) -> Result {
        self.connect("valid");
        self.deliver("server", 0)?;
        self.answer(true);
        self.request("client", "channel", 1, false, false)?;
        self.deliver("server", 1)?;
        self.grant("server", 1, 2)?;
        self.deliver("client", 1)
    }

    fn peer(&mut self, e: &str) -> &mut Peer {
        self.peers.get_mut(e).unwrap()
    }

    fn deliver(&mut self, e: &str, id: u32) -> Result {
        let from = self.peer(other(e));
        from.seen_wire.get_mut(&id).unwrap().pop_front();
        let frame = from.wire.get_mut(&id).unwrap().pop_front().unwrap();
        let peer = self.peer(e);
        if let Body::KeepAlive {
            respond: false,
            data,
            ..
        } = Frame::decode(&frame).unwrap().body
        {
            peer.pongs.push(data[0] as i64);
        }
        peer.connection.receive(&frame);
        peer.collect();
        Ok(())
    }

    fn answer(&mut self, accept: bool) {
        let server = self.peer("server");
        if accept {
            server.connection.accept();
        } else {
            server.connection.reject("no");
        }
        server.collect();
    }

    fn request(&mut self, e: &str, kind: &str, n: u32, split: bool, last: bool) -> Result {
        let peer = self.peer(e);
        peer.connection
            .request(interaction(kind), n, &payload(0, split), last)?;
        peer.collect();
        Ok(())
    }

    fn send(&mut self, e: &str, id: u32, split: bool, last: bool) -> Result {
        let peer = self.peer(e);
        let sent = peer.sent.entry(id).or_default();
        *sent += 1;
        let payload = payload(*sent, split);
        peer.connection.send(id, &payload, last)?;
        peer.collect();
        Ok(())
    }

    fn grant(&mut self, e: &str, id: u32, n: u32) -> Result {
        let peer = self.peer(e);
        peer.connection.grant(id, n)?;
        peer.collect();
        Ok(())
    }

    /// A local step on one stream.
    fn local(
        &mut self,
        e: &str,
        id: u32,
        stops: bool,
        step: impl FnOnce(&mut Connection) -> std::result::Result<(), Error>,
    ) -> Result {
        let peer = self.peer(e);
        step(&mut peer.connection)?;
        if stops {
            peer.signal(id, "stop", 0, "");
        }
        peer.collect();
        Ok(())
    }

    fn drain(&mut self, e: &str) {
        let peer = self.peer(e);
        peer.connection.drain();
        peer.collect();
    }

    fn ping(&mut self, e: &str) {
        let peer = self.peer(e);
        peer.pings += 1;
        peer.connection.keepalive(&[peer.pings as u8]);
        peer.collect();
    }

    fn inject(&mut self, e: &str, frame: Bytes) {
        let peer = self.peer(e);
        peer.connection.receive(&frame);
        peer.collect();
    }

    fn disconnect(&mut self, e: &str) {
        let peer = self.peer(e);
        peer.connection.disconnect("transport");
        peer.collect();
    }
}

impl Driver for RSocketDriver {
    type State = RSocketState;

    fn step(&mut self, step: &Step) -> Result {
        type At = (String, u32);
        switch!(step {
            init(setup: String) => self.connect(&setup),
            start_valid => self.connect("valid"),
            start_channel => self.start_channel()?,
            deliver(x: At) => self.deliver(&x.0, x.1)?,
            answer(accept: i64) => self.answer(accept > 0),
            request(e: String, kind: String, n: u32, split: bool, last: bool) =>
                self.request(&e, &kind, n, split, last)?,
            send(x: At, split: bool, last: bool) => self.send(&x.0, x.1, split, last)?,
            complete(x: At) => self.local(&x.0, x.1, false, |c| c.complete(x.1))?,
            abort(x: At) => self.local(&x.0, x.1, true, |c| c.abort(x.1, &Failure::application("no")))?,
            cancel(x: At) => self.local(&x.0, x.1, true, |c| c.cancel(x.1))?,
            grant(x: At, n: u32) => self.grant(&x.0, x.1, n)?,
            ping(e: String) => self.ping(&e),
            drain(e: String) => self.drain(&e),
            eof(e: String) => self.disconnect(&e),
            hangup => {
                for e in ENDS {
                    self.disconnect(e);
                    let peer = self.peer(e);
                    peer.wire.clear();
                    peer.seen_wire.clear();
                }
            },
            stray(e: String, f: (u32, Seen)) => self.inject(&e, encode(f.0, &f.1)),
            overrun(x: At) => {
                let frame = Body::Payload {
                    follows: false,
                    complete: false,
                    next: true,
                    content: Content { metadata: None, data: &[4] },
                };
                let frame = Frame { stream: x.1, body: frame }.encode().unwrap();
                self.inject(&x.0, frame)
            },
        })
    }
}

impl SpecState<RSocketDriver> for RSocketState {
    fn from_driver(driver: &RSocketDriver) -> Result<Self> {
        let half = |s: Option<&Stream>| match s {
            Some(s) => Half {
                kind: kind_name(s.interaction).into(),
                in_open: s.in_open,
                credit: s.credit as i64,
                out_open: s.out_open,
                demand: s.demand as i64,
                part: s.partial.is_some(),
                asked: s.asked,
                first: s.first,
            },
            None => Half {
                kind: "none".into(),
                in_open: false,
                credit: 0,
                out_open: false,
                demand: 0,
                part: false,
                asked: false,
                first: false,
            },
        };
        let end = |p: &Peer| End {
            phase: format!("{:?}", p.connection.phase).to_lowercase(),
            accepted: p.connection.accepted,
            ids: ((p.connection.next_id - 1) / 2) as i64,
            streams: IDS
                .map(|id| (id as i64, half(p.connection.streams.get(&id))))
                .into(),
            pings: p.pings,
            pongs: p.pongs.clone(),
        };
        let wire = |p: &Peer| {
            [0, 1, 2, 3]
                .map(|id| {
                    let queue = p.seen_wire.get(&id).cloned().unwrap_or_default();
                    (id as i64, queue.into())
                })
                .into()
        };
        let seen = |p: &Peer| {
            IDS.map(|id| (id as i64, p.seen.get(&id).cloned().unwrap_or_default()))
                .into()
        };
        let peers = || driver.peers.iter().map(|(e, p)| (e.clone(), p));
        Ok(Self {
            wire: peers().map(|(e, p)| (e, wire(p))).collect(),
            ends: peers().map(|(e, p)| (e, end(p))).collect(),
            seen: peers().map(|(e, p)| (e, seen(p))).collect(),
        })
    }
}

fn replay(init: &str) {
    // The runner directly rather than #[quint_run], whose seed is fixed at compile time.
    let env = |name: &str| std::env::var(name).ok();
    let config = quint_connect::runner::Config {
        test_name: format!("rsocket_{init}"),
        gen_config: quint_connect::runner::RunConfig {
            spec: concat!(env!("CARGO_MANIFEST_DIR"), "/../specs/rsocket.qnt").into(),
            main: Some("rsocket".into()),
            init: Some(init.into()),
            step: None,
            max_samples: Some(
                env("BASINSYNC_MBT_TRACES")
                    .map_or(Ok(40), |n| n.parse())
                    .unwrap(),
            ),
            max_steps: Some(60),
            seed: env("QUINT_SEED").unwrap_or_else(quint_connect::runner::gen_random_seed),
        },
    };
    if let Err(error) = quint_connect::runner::run_test(RSocketDriver::default(), config) {
        panic!("{error:#}");
    }
}

#[test]
fn traces_from_connecting() {
    replay("init");
}

#[test]
fn traces_from_a_valid_setup() {
    replay("start_valid");
}

#[test]
fn traces_from_an_open_channel() {
    replay("start_channel");
}
