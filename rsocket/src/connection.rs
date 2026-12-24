//! One endpoint of a connection, without I/O.
//!
//! Feed it frames with [`Connection::receive`] and the application's requests
//! with its other methods; it answers with frames ([`Connection::poll_frame`])
//! and events ([`Connection::poll_event`]). Names and transitions follow
//! `specs/rsocket.qnt`; change the spec first.
use crate::frame::{Body, Content, Fragments, Frame, Interaction, MAX_FRAME, MAX_N, MIN_MTU};
use crate::{Error, Failure, Payload, Setup, code, frame::kind};
use bytes::{Bytes, BytesMut};
use std::collections::{BTreeMap, VecDeque};

/// Credit that never runs out: granted by an `n` of `MAX_N`, or by reaching it.
const UNLIMITED: u64 = 1 << 60;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Role {
    Client,
    Server,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Phase {
    /// A client that has seen no sign of acceptance yet; it may already ask.
    Opening,
    /// A server that has received no SETUP.
    Awaiting,
    /// A server whose application has the SETUP. Feed it nothing more until
    /// `accept` or `reject`.
    Deciding,
    Open,
    /// Finishing the live streams, then closing.
    Draining,
    /// Send the remaining frames, then close the transport.
    Closed,
}

#[derive(Clone, Copy, Debug)]
pub struct Limits {
    /// The longest frame to send, 64 to 16,777,215 bytes; longer payloads are
    /// fragmented.
    pub mtu: usize,
    /// The largest payload to accept, metadata included.
    pub max_payload: usize,
    /// Streams the peer may have open at once.
    pub max_streams: usize,
    /// Bytes to hold of all the peer's payloads whose fragments are still
    /// arriving.
    pub max_unfinished: usize,
}

impl Default for Limits {
    fn default() -> Self {
        Self {
            mtu: MAX_FRAME,
            max_payload: 64 << 20,
            max_streams: 1024,
            max_unfinished: 64 << 20,
        }
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Event {
    /// Server: answer with `accept` or `reject`.
    Setup(Setup),
    /// The peer asks. A channel's receiving half has no credit yet.
    Request {
        id: u32,
        interaction: Interaction,
        payload: Payload,
    },
    Payload {
        id: u32,
        payload: Payload,
    },
    /// The peer sends no more payloads.
    Complete {
        id: u32,
    },
    /// The stream ended abnormally.
    Error {
        id: u32,
        error: Error,
    },
    /// The peer wants no more payloads. This ends the stream unless this
    /// endpoint requested a channel it is still receiving from.
    Cancel {
        id: u32,
    },
    /// The peer accepts `n` more payloads.
    Credit {
        id: u32,
        n: u64,
    },
    MetadataPush(Bytes),
    /// The connection ended, with an error unless it was drained.
    Closed(Option<Error>),
}

#[derive(Debug, Default)]
struct Partial {
    metadata: Option<BytesMut>,
    data: BytesMut,
}

impl Partial {
    fn push(&mut self, content: Content, limit: usize) -> bool {
        if let Some(metadata) = content.metadata {
            self.metadata
                .get_or_insert_default()
                .extend_from_slice(metadata);
        }
        self.data.extend_from_slice(content.data);
        self.len() <= limit
    }
    fn len(&self) -> usize {
        self.metadata.as_ref().map_or(0, |m| m.len()) + self.data.len()
    }
    fn finish(self) -> Payload {
        Payload {
            metadata: self.metadata.map(BytesMut::freeze),
            data: self.data.freeze(),
        }
    }
}

#[derive(Debug)]
struct Stream {
    interaction: Interaction,
    /// The peer may still send payloads, `credit` more of them.
    in_open: bool,
    credit: u64,
    /// This endpoint may still send payloads, `demand` more of them.
    out_open: bool,
    demand: u64,
    partial: Option<Partial>,
    /// The request is whole, so the application knows the stream.
    asked: bool,
    /// The responder of a channel has granted nothing yet: its first grant
    /// counts the request's own payload.
    first: bool,
}

pub struct Connection {
    role: Role,
    phase: Phase,
    accepted: bool,
    limits: Limits,
    next_id: u32,
    streams: BTreeMap<u32, Stream>,
    /// Each with what it adds to `unread`.
    frames: VecDeque<(Bytes, usize)>,
    events: VecDeque<Event>,
    receiving: bool,
    /// The size of the waiting frames.
    waiting: usize,
    /// The size of the waiting frames that only answer the peer's.
    unread: usize,
}

/// Replies a peer may leave unread, enough for two of the longest echoes.
const MAX_UNREAD: usize = 2 * MAX_FRAME;
/// What keeping one frame costs beside its bytes, about.
const FRAME_COST: usize = 64;

/// Payloads reference the frame they arrived in instead of copying it.
fn own(frame: &Bytes, content: Content) -> Payload {
    Payload {
        metadata: content.metadata.map(|m| frame.slice_ref(m)),
        data: frame.slice_ref(content.data),
    }
}

fn add(credit: &mut u64, n: u32) -> u64 {
    let before = *credit;
    *credit = if n == MAX_N {
        UNLIMITED
    } else {
        (before + n as u64).min(UNLIMITED)
    };
    *credit - before
}

fn spend(credit: &mut u64) {
    if *credit < UNLIMITED {
        *credit -= 1;
    }
}

fn is_setup_code(code: u32) -> bool {
    (code::INVALID_SETUP..=code::REJECTED_RESUME).contains(&code)
}

impl Connection {
    /// A client, which sends its SETUP at once.
    pub fn client(setup: &Setup, limits: Limits) -> Result<Self, Error> {
        let mut client = Self::new(Role::Client, Phase::Opening, limits)?;
        if setup.keepalive == 0 || setup.lifetime == 0 {
            return Err(Error::Invalid("keepalive and lifetime must be positive"));
        }
        client
            .push(
                0,
                Body::Setup(crate::frame::SetupFrame {
                    version: (1, 0),
                    keepalive: setup.keepalive,
                    lifetime: setup.lifetime,
                    lease: false,
                    resume: None,
                    metadata_mime: setup.metadata_mime.as_bytes(),
                    data_mime: setup.data_mime.as_bytes(),
                    content: setup.payload.content(),
                }),
            )
            .map_err(|_| Error::Invalid("SETUP does not fit a frame"))?;
        Ok(client)
    }

    pub fn server(limits: Limits) -> Result<Self, Error> {
        Self::new(Role::Server, Phase::Awaiting, limits)
    }

    fn new(role: Role, phase: Phase, limits: Limits) -> Result<Self, Error> {
        if !(MIN_MTU..=MAX_FRAME).contains(&limits.mtu) {
            return Err(Error::Invalid("mtu must be 64 to 16777215"));
        }
        Ok(Self {
            role,
            phase,
            accepted: false,
            limits,
            next_id: if role == Role::Client { 1 } else { 2 },
            streams: BTreeMap::new(),
            frames: VecDeque::new(),
            events: VecDeque::new(),
            receiving: false,
            waiting: 0,
            unread: 0,
        })
    }

    pub fn phase(&self) -> Phase {
        self.phase
    }
    /// Whether the stream exists: either side may still send on it.
    pub fn is_live(&self, id: u32) -> bool {
        self.streams.contains_key(&id)
    }
    pub fn poll_frame(&mut self) -> Option<Bytes> {
        let (frame, unread) = self.frames.pop_front()?;
        self.unread -= unread;
        self.waiting -= frame.len();
        Some(frame)
    }
    pub fn frames_waiting(&self) -> usize {
        self.frames.len()
    }
    pub fn bytes_waiting(&self) -> usize {
        self.waiting
    }
    pub fn poll_event(&mut self) -> Option<Event> {
        self.events.pop_front()
    }

    fn mine(&self, id: u32) -> bool {
        (id % 2 == 1) == (self.role == Role::Client)
    }
    fn running(&self) -> bool {
        matches!(self.phase, Phase::Opening | Phase::Open | Phase::Draining)
    }

    fn push(&mut self, stream: u32, body: Body) -> Result<(), crate::frame::TooLong> {
        let frame = Frame { stream, body }.encode()?;
        let unread = if self.receiving {
            frame.len() + FRAME_COST
        } else {
            0
        };
        self.unread += unread;
        self.waiting += frame.len();
        self.frames.push_back((frame, unread));
        Ok(())
    }

    /// An ERROR frame, its message cut to fit one frame.
    fn push_error(&mut self, stream: u32, code: u32, message: &str) {
        let room = self.limits.mtu - crate::frame::HEADER - 4;
        let data = &message.as_bytes()[..message.floor_char_boundary(room)];
        self.push(stream, Body::Error { code, data })
            .expect("an error frame fits the mtu");
    }

    fn push_small(&mut self, stream: u32, body: Body) {
        self.push(stream, body).expect("a bodiless frame fits");
    }

    /// Forget streams on which neither side may send, and finish draining.
    fn settle(&mut self, id: u32) {
        if self
            .streams
            .get(&id)
            .is_some_and(|s| !s.in_open && !s.out_open && s.partial.is_none())
        {
            self.streams.remove(&id);
        }
        if self.phase == Phase::Draining && self.streams.is_empty() {
            self.close(None);
        }
    }

    /// End every stream and the connection.
    fn close(&mut self, error: Option<Error>) {
        if self.phase == Phase::Closed {
            return;
        }
        self.phase = Phase::Closed;
        let why = match &error {
            Some(Error::Closed(why)) => why.clone(),
            Some(error) => error.to_string(),
            None => "drained".into(),
        };
        for (id, stream) in std::mem::take(&mut self.streams) {
            self.signal_end(id, &stream, Error::Closed(why.clone()));
        }
        self.events.push_back(Event::Closed(error));
    }

    fn fatal(&mut self, code: u32, message: &str) {
        self.push_error(0, code, message);
        self.close(Some(Error::Closed(message.into())));
    }

    /// Tell the application that a whole stream ended.
    fn signal_end(&mut self, id: u32, stream: &Stream, error: Error) {
        if !stream.asked {
        } else if stream.in_open {
            self.events.push_back(Event::Error { id, error });
        } else {
            self.events.push_back(Event::Cancel { id });
        }
    }

    // ---------------------------------------------------------- receiving

    /// Handle one frame from the peer, without a length prefix. A peer that
    /// provokes replies without reading them loses the connection.
    pub fn receive(&mut self, bytes: &Bytes) {
        self.receiving = true;
        self.receive_frame(bytes);
        self.receiving = false;
        if self.unread > MAX_UNREAD && self.phase != Phase::Closed {
            self.fatal(code::CONNECTION_ERROR, "too many replies are unread");
        }
    }

    fn receive_frame(&mut self, bytes: &Bytes) {
        match self.phase {
            Phase::Closed => return,
            Phase::Awaiting => return self.receive_setup(bytes),
            Phase::Deciding => unreachable!("receive before the SETUP was answered"),
            _ => {}
        }
        let Frame { stream: id, body } = match Frame::decode(bytes) {
            Ok(frame) => frame,
            Err(malformed) if malformed.ignore => return,
            Err(_) => return self.fatal(code::CONNECTION_ERROR, "malformed frame"),
        };
        // Everything but a refusal tells a client that it was accepted.
        let refusal = matches!(body, Body::Error { code, .. } if id == 0 && is_setup_code(code));
        if self.role == Role::Client && !refusal {
            self.accepted = true;
            if self.phase == Phase::Opening {
                self.phase = Phase::Open;
            }
        }
        match body {
            Body::Other { ignore: true, .. } => {}
            Body::Other {
                kind: kind::RESUME, ..
            } if self.role == Role::Server => {
                self.fatal(code::CONNECTION_ERROR, "RESUME after SETUP")
            }
            Body::Other {
                kind: kind::LEASE | kind::RESUME | kind::RESUME_OK,
                ..
            } => {}
            Body::Other { .. } => self.fatal(code::CONNECTION_ERROR, "unknown frame type"),
            body if id == 0 => self.receive_connection(bytes, body),
            body => self.receive_stream(bytes, id, body),
        }
    }

    fn receive_setup(&mut self, bytes: &Bytes) {
        let refused = match Frame::decode(bytes) {
            Ok(Frame {
                stream: 0,
                body: Body::Setup(s),
            }) => {
                if s.version != (1, 0) {
                    (code::INVALID_SETUP, "unsupported version")
                } else if s.resume.is_some() {
                    (code::REJECTED_SETUP, "resume is not supported")
                } else if s.lease {
                    (code::INVALID_SETUP, "lease is not supported")
                } else if s.keepalive == 0 || s.lifetime == 0 {
                    (
                        code::INVALID_SETUP,
                        "keepalive and lifetime must be positive",
                    )
                } else {
                    self.phase = Phase::Deciding;
                    self.events.push_back(Event::Setup(Setup {
                        keepalive: s.keepalive,
                        lifetime: s.lifetime,
                        metadata_mime: String::from_utf8_lossy(s.metadata_mime).into(),
                        data_mime: String::from_utf8_lossy(s.data_mime).into(),
                        payload: own(bytes, s.content),
                    }));
                    return;
                }
            }
            Ok(Frame {
                stream: 0,
                body: Body::Other {
                    kind: kind::RESUME, ..
                },
            }) => (code::REJECTED_RESUME, "resume is not supported"),
            _ => (code::INVALID_SETUP, "the first frame must be SETUP"),
        };
        self.fatal(refused.0, refused.1);
    }

    fn receive_connection(&mut self, bytes: &Bytes, body: Body) {
        match body {
            Body::KeepAlive {
                respond: true,
                data,
                ..
            } => {
                let echo = Body::KeepAlive {
                    respond: false,
                    position: 0,
                    data,
                };
                self.push(0, echo).expect("an echo is as long as its frame");
            }
            Body::MetadataPush(metadata) => {
                let metadata = bytes.slice_ref(metadata);
                self.events.push_back(Event::MetadataPush(metadata));
            }
            Body::Error { code, .. } if is_setup_code(code) && self.accepted => {}
            Body::Error {
                code: code::CONNECTION_CLOSE,
                ..
            } => {
                self.phase = Phase::Draining;
                self.settle(0);
            }
            Body::Error { code, data } => {
                let message = String::from_utf8_lossy(data).into();
                self.close(Some(Error::Peer(Failure { code, message })));
            }
            _ => {}
        }
    }

    fn receive_stream(&mut self, bytes: &Bytes, id: u32, body: Body) {
        let mine = self.mine(id);
        match body {
            Body::Request {
                interaction,
                n,
                follows,
                complete,
                content,
            } => self.receive_request(bytes, id, interaction, n, follows, complete, content),
            Body::Payload {
                follows,
                complete,
                next,
                content,
            } => self.receive_payload(bytes, id, follows, complete, next, content),
            Body::RequestN(n) => {
                if let Some(s) = self.streams.get_mut(&id)
                    && s.out_open
                    && s.interaction != Interaction::Response
                {
                    let n = add(&mut s.demand, n);
                    if n > 0 && s.asked {
                        self.events.push_back(Event::Credit { id, n });
                    }
                }
            }
            Body::Error { code, data } => {
                if let Some(s) = self.streams.remove(&id) {
                    let message = String::from_utf8_lossy(data).into();
                    self.signal_end(id, &s, Error::Peer(Failure { code, message }));
                }
            }
            Body::Cancel if !mine => {
                if let Some(s) = self.streams.remove(&id)
                    && s.asked
                {
                    self.events.push_back(Event::Cancel { id });
                }
            }
            // A responder stops only a channel's payloads to it.
            Body::Cancel => {
                if let Some(s) = self.streams.get_mut(&id)
                    && s.out_open
                {
                    s.out_open = false;
                    self.events.push_back(Event::Cancel { id });
                }
            }
            _ => {}
        }
        self.settle(id);
    }

    #[allow(clippy::too_many_arguments)]
    fn receive_request(
        &mut self,
        bytes: &Bytes,
        id: u32,
        interaction: Interaction,
        n: u32,
        follows: bool,
        complete: bool,
        content: Content,
    ) {
        if self.mine(id) || self.is_live(id) {
            return;
        }
        let answered = interaction != Interaction::FireAndForget;
        if self.phase == Phase::Draining {
            if answered {
                self.push_error(id, code::REJECTED, "the connection is closing");
            }
            return;
        }
        if self.streams.keys().filter(|&&id| !self.mine(id)).count() >= self.limits.max_streams {
            if answered {
                self.push_error(id, code::REJECTED, "too many open streams");
            }
            return;
        }
        let credited = matches!(interaction, Interaction::Stream | Interaction::Channel);
        if credited && n == 0 {
            return self.push_error(id, code::INVALID, "the initial request n must be positive");
        }
        let mut stream = Stream {
            interaction,
            in_open: interaction == Interaction::Channel,
            credit: 0,
            out_open: answered,
            demand: 0,
            partial: None,
            asked: false,
            first: interaction == Interaction::Channel,
        };
        add(
            &mut stream.demand,
            if credited { n } else { answered as u32 },
        );
        if follows {
            // A request that is both fragmented and complete has no payload
            // but its own.
            stream.in_open &= !complete;
            stream.partial = Some(Partial::default());
            self.streams.insert(id, stream);
            self.reassemble(id, content, None);
        } else {
            self.streams.insert(id, stream);
            if content.size() > self.limits.max_payload {
                return self.overrun(id);
            }
            self.ask(id, own(bytes, content), complete);
        }
    }

    /// The request is whole: tell the application.
    fn ask(&mut self, id: u32, payload: Payload, last: bool) {
        let s = self.streams.get_mut(&id).expect("the stream was inserted");
        let channel = s.interaction == Interaction::Channel;
        s.asked = true;
        s.in_open &= !last;
        let (interaction, demand, complete) = (s.interaction, s.demand, channel && !s.in_open);
        self.events.push_back(Event::Request {
            id,
            interaction,
            payload,
        });
        if interaction != Interaction::FireAndForget {
            self.events.push_back(Event::Credit { id, n: demand });
        }
        if complete {
            self.events.push_back(Event::Complete { id });
        }
    }

    fn receive_payload(
        &mut self,
        bytes: &Bytes,
        id: u32,
        follows: bool,
        complete: bool,
        next: bool,
        content: Content,
    ) {
        let Some(s) = self.streams.get_mut(&id) else {
            return;
        };
        // COMPLETE overrides FOLLOWS, and a response is always the last.
        let last =
            (complete || !follows).then_some(complete || s.interaction == Interaction::Response);
        if !s.asked {
            return self.reassemble(id, content, last);
        }
        if !s.in_open {
            return;
        }
        // COMPLETE alone, even amid fragments.
        if !next && last == Some(true) {
            s.in_open = false;
            s.partial = None;
            return self.events.push_back(Event::Complete { id });
        }
        if s.partial.is_none() {
            if !next && !follows {
                return; // neither NEXT nor COMPLETE
            }
            if s.credit == 0 {
                return self.overrun(id);
            }
            spend(&mut s.credit);
            if let Some(last) = last {
                if content.size() > self.limits.max_payload {
                    return self.overrun(id);
                }
                return self.deliver(id, own(bytes, content), last);
            }
            s.partial = Some(Partial::default());
        }
        self.reassemble(id, content, last);
    }

    /// The bytes held of payloads that are not whole yet.
    pub fn unfinished(&self) -> usize {
        self.streams
            .values()
            .filter_map(|s| s.partial.as_ref())
            .map(Partial::len)
            .sum()
    }

    /// Add a fragment. `last` is set on the final one, to whether it also
    /// completes the peer's side.
    fn reassemble(&mut self, id: u32, content: Content, last: Option<bool>) {
        let s = self.streams.get_mut(&id).expect("the stream is live");
        let partial = s.partial.as_mut().expect("fragments are missing");
        if !partial.push(content, self.limits.max_payload) {
            return self.overrun(id);
        }
        let (asked, interaction) = (s.asked, s.interaction);
        if self.unfinished() > self.limits.max_unfinished {
            if asked {
                return self.overrun(id);
            }
            self.streams.remove(&id);
            if interaction != Interaction::FireAndForget {
                self.push_error(id, code::REJECTED, "too many unfinished requests");
            }
            return;
        }
        if let Some(last) = last {
            let s = self.streams.get_mut(&id).expect("the stream is live");
            let payload = s.partial.take().expect("just used").finish();
            if asked {
                self.deliver(id, payload, last);
            } else {
                self.ask(id, payload, last);
            }
        }
    }

    fn deliver(&mut self, id: u32, payload: Payload, last: bool) {
        self.events.push_back(Event::Payload { id, payload });
        if last {
            self.streams
                .get_mut(&id)
                .expect("the stream is live")
                .in_open = false;
            self.events.push_back(Event::Complete { id });
        }
    }

    /// The peer sent more than it may, which ends the stream.
    fn overrun(&mut self, id: u32) {
        let s = self.streams.remove(&id).expect("the stream is live");
        if self.mine(id) {
            self.push_small(id, Body::Cancel);
        } else if s.interaction != Interaction::FireAndForget {
            self.push_error(id, code::CANCELED, &Error::Overrun.to_string());
        }
        if s.asked {
            let error = Error::Overrun;
            self.events.push_back(Event::Error { id, error });
        }
    }

    // -------------------------------------------------------- application

    /// Accept the client's SETUP.
    pub fn accept(&mut self) {
        assert_eq!(self.phase, Phase::Deciding, "no SETUP to accept");
        self.phase = Phase::Open;
        self.accepted = true;
    }

    /// Refuse the client's SETUP and close. Once it was accepted, only close.
    pub fn reject(&mut self, message: &str) {
        let code = match self.phase {
            Phase::Deciding => code::REJECTED_SETUP,
            Phase::Closed => return,
            _ => code::CONNECTION_ERROR,
        };
        self.fatal(code, message);
    }

    /// Ask the peer. `n` is the initial credit of a stream or channel;
    /// `last` opens a channel without further payloads.
    pub fn request(
        &mut self,
        interaction: Interaction,
        n: u32,
        payload: &Payload,
        last: bool,
    ) -> Result<u32, Error> {
        if !matches!(self.phase, Phase::Opening | Phase::Open) {
            return Err(Error::Closed("the connection is closing".into()));
        }
        let credited = matches!(interaction, Interaction::Stream | Interaction::Channel);
        if credited && !(1..=MAX_N).contains(&n) {
            return Err(Error::Invalid("n must be 1 to 2147483647"));
        }
        let channel = interaction == Interaction::Channel;
        if last && !channel {
            return Err(Error::Invalid("only a channel's request can be the last"));
        }
        let id = self.next_id;
        if id > MAX_N {
            // Reuse is only recommended with resumption.
            return Err(Error::Invalid(
                "stream ids are exhausted; open a new connection",
            ));
        }
        self.next_id += 2;
        let mut stream = Stream {
            interaction,
            in_open: interaction != Interaction::FireAndForget,
            credit: 0,
            out_open: channel && !last,
            demand: 0,
            partial: None,
            asked: true,
            first: false,
        };
        let n = if credited { n } else { 0 };
        add(&mut stream.credit, n.max(1));
        for (i, (content, follows)) in
            Fragments::new(payload.content(), self.limits.mtu, interaction.header()).enumerate()
        {
            let complete = last && !follows;
            let body = if i == 0 {
                Body::Request {
                    interaction,
                    n,
                    follows,
                    complete,
                    content,
                }
            } else {
                Body::Payload {
                    follows,
                    complete,
                    next: true,
                    content,
                }
            };
            self.push(id, body).expect("fragments fit the mtu");
        }
        self.streams.insert(id, stream);
        self.settle(id);
        Ok(id)
    }

    fn known(&mut self, id: u32) -> Result<&mut Stream, Error> {
        if !self.running() {
            return Err(Error::Closed("the connection is closed".into()));
        }
        match self.streams.get_mut(&id) {
            Some(s) if s.asked => Ok(s),
            _ => Err(Error::Invalid("the stream has ended")),
        }
    }

    fn sending(&mut self, id: u32) -> Result<&mut Stream, Error> {
        let s = self.known(id)?;
        if !s.out_open {
            return Err(Error::Invalid("this side of the stream has ended"));
        }
        Ok(s)
    }

    /// Send a payload for one credit. `last` completes this side with it, as a
    /// response always does.
    pub fn send(&mut self, id: u32, payload: &Payload, last: bool) -> Result<(), Error> {
        let mtu = self.limits.mtu;
        let s = self.sending(id)?;
        if s.demand == 0 {
            return Err(Error::Invalid("no credit"));
        }
        spend(&mut s.demand);
        let last = last || s.interaction == Interaction::Response;
        s.out_open = !last;
        for (content, follows) in Fragments::new(payload.content(), mtu, crate::frame::HEADER) {
            let body = Body::Payload {
                follows,
                complete: last && !follows,
                next: true,
                content,
            };
            self.push(id, body).expect("fragments fit the mtu");
        }
        self.settle(id);
        Ok(())
    }

    /// Send no more payloads.
    pub fn complete(&mut self, id: u32) -> Result<(), Error> {
        self.sending(id)?.out_open = false;
        self.push_small(
            id,
            Body::Payload {
                follows: false,
                complete: true,
                next: false,
                content: Content::default(),
            },
        );
        self.settle(id);
        Ok(())
    }

    /// Fail this side, which ends the stream.
    pub fn abort(&mut self, id: u32, failure: &Failure) -> Result<(), Error> {
        self.sending(id)?;
        self.streams.remove(&id);
        self.push_error(id, failure.code, &failure.message);
        self.settle(id);
        Ok(())
    }

    /// Accept no more payloads. A requester ends the stream; a channel's
    /// responder can go on sending.
    pub fn cancel(&mut self, id: u32) -> Result<(), Error> {
        let mine = self.mine(id);
        let s = self.known(id)?;
        if !s.in_open {
            return Err(Error::Invalid("the peer has completed"));
        }
        if mine {
            self.streams.remove(&id);
        } else {
            s.in_open = false;
            s.partial = None;
        }
        self.push_small(id, Body::Cancel);
        self.settle(id);
        Ok(())
    }

    /// Accept `n` more payloads. A channel's responder first grants for the
    /// payload the request carried.
    pub fn grant(&mut self, id: u32, n: u32) -> Result<(), Error> {
        if !(1..=MAX_N).contains(&n) {
            return Err(Error::Invalid("n must be 1 to 2147483647"));
        }
        let s = self.known(id)?;
        if !s.in_open || s.interaction == Interaction::Response {
            return Err(Error::Invalid("the peer has no more payloads to grant"));
        }
        let first = std::mem::replace(&mut s.first, false);
        let n = if first && n < MAX_N { n - 1 } else { n };
        // Unlimited credit needs no further grants.
        if n > 0 && add(&mut s.credit, n) > 0 {
            self.push_small(id, Body::RequestN(n));
        }
        Ok(())
    }

    pub fn metadata_push(&mut self, metadata: &[u8]) -> Result<(), Error> {
        if !self.running() {
            return Err(Error::Closed("the connection is closed".into()));
        }
        self.push(0, Body::MetadataPush(metadata))
            .map_err(|_| Error::Invalid("metadata does not fit a frame"))
    }

    /// Ask the peer to prove it is alive by echoing `data`.
    pub fn keepalive(&mut self, data: &[u8]) {
        if self.running() {
            let body = Body::KeepAlive {
                respond: true,
                position: 0,
                data,
            };
            self.push(0, body).expect("keepalive data fits a frame");
        }
    }

    /// Refuse new requests, finish the live streams, then close.
    pub fn drain(&mut self) {
        if matches!(self.phase, Phase::Opening | Phase::Open) {
            self.push_error(0, code::CONNECTION_CLOSE, "closing");
            self.phase = Phase::Draining;
            self.settle(0);
        }
    }

    /// The peer stopped responding.
    pub fn expire(&mut self) {
        if self.phase != Phase::Closed {
            self.fatal(code::CONNECTION_ERROR, "no keepalive within the lifetime");
        }
    }

    /// The transport ended.
    pub fn disconnect(&mut self, why: &str) {
        self.close(Some(Error::Closed(why.into())));
    }
}

#[cfg(test)]
mod mbt;
#[cfg(test)]
mod tests;
