//! The frame codec: `docs/rsocket.md` lists what it accepts.
//!
//! Decoding borrows from the frame and never allocates, so Kani can prove the
//! properties in `kani_proofs.rs`.

/// The longest frame, header included.
pub const MAX_FRAME: usize = 0xff_ffff;
/// The largest credit a frame carries, which grants without limit.
pub const MAX_N: u32 = 0x7fff_ffff;
pub const HEADER: usize = 6;

const IGNORE: u16 = 0x200;
const METADATA: u16 = 0x100;
const FOLLOWS: u16 = 0x80;
const COMPLETE: u16 = 0x40;
const NEXT: u16 = 0x20;
const RESPOND: u16 = 0x80;
const RESUME: u16 = 0x80;
const LEASE: u16 = 0x40;

/// Frame types, as numbered on the wire.
pub mod kind {
    pub const SETUP: u8 = 0x01;
    pub const LEASE: u8 = 0x02;
    pub const KEEPALIVE: u8 = 0x03;
    pub const REQUEST_RESPONSE: u8 = 0x04;
    pub const REQUEST_FNF: u8 = 0x05;
    pub const REQUEST_STREAM: u8 = 0x06;
    pub const REQUEST_CHANNEL: u8 = 0x07;
    pub const REQUEST_N: u8 = 0x08;
    pub const CANCEL: u8 = 0x09;
    pub const PAYLOAD: u8 = 0x0a;
    pub const ERROR: u8 = 0x0b;
    pub const METADATA_PUSH: u8 = 0x0c;
    pub const RESUME: u8 = 0x0d;
    pub const RESUME_OK: u8 = 0x0e;
}

/// Error codes; applications may use others above `0x300`.
pub mod code {
    pub const INVALID_SETUP: u32 = 0x001;
    pub const UNSUPPORTED_SETUP: u32 = 0x002;
    pub const REJECTED_SETUP: u32 = 0x003;
    pub const REJECTED_RESUME: u32 = 0x004;
    pub const CONNECTION_ERROR: u32 = 0x101;
    pub const CONNECTION_CLOSE: u32 = 0x102;
    pub const APPLICATION_ERROR: u32 = 0x201;
    pub const REJECTED: u32 = 0x202;
    pub const CANCELED: u32 = 0x203;
    pub const INVALID: u32 = 0x204;
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum Interaction {
    FireAndForget,
    Response,
    Stream,
    Channel,
}

/// Metadata and data within a frame. Absent and empty metadata differ.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct Content<'a> {
    pub metadata: Option<&'a [u8]>,
    pub data: &'a [u8],
}
impl Content<'_> {
    /// The bytes of its payload, without what frames them.
    pub(crate) fn size(&self) -> usize {
        self.metadata.map_or(0, <[u8]>::len) + self.data.len()
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct SetupFrame<'a> {
    pub version: (u16, u16),
    /// Milliseconds between the client's keepalives.
    pub keepalive: u32,
    /// Milliseconds without a keepalive after which a peer is dead.
    pub lifetime: u32,
    pub lease: bool,
    pub resume: Option<&'a [u8]>,
    pub metadata_mime: &'a [u8],
    pub data_mime: &'a [u8],
    pub content: Content<'a>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Body<'a> {
    Setup(SetupFrame<'a>),
    KeepAlive {
        respond: bool,
        position: u64,
        data: &'a [u8],
    },
    /// `n` is 0 for interactions without credit; only a channel's request can
    /// be `complete`.
    Request {
        interaction: Interaction,
        n: u32,
        follows: bool,
        complete: bool,
        content: Content<'a>,
    },
    RequestN(u32),
    Cancel,
    Payload {
        follows: bool,
        complete: bool,
        next: bool,
        content: Content<'a>,
    },
    Error {
        code: u32,
        data: &'a [u8],
    },
    MetadataPush(&'a [u8]),
    /// A type this crate does not implement, with its ignore flag.
    Other {
        kind: u8,
        ignore: bool,
    },
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Frame<'a> {
    pub stream: u32,
    pub body: Body<'a>,
}

/// A frame whose lengths contradict its size. `ignore` is its ignore flag.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Malformed {
    pub ignore: bool,
}

/// A field too large for its place in the frame.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct TooLong;

struct Reader<'a>(&'a [u8]);

impl<'a> Reader<'a> {
    fn take(&mut self, n: usize) -> Option<&'a [u8]> {
        if n > self.0.len() {
            return None;
        }
        let (head, rest) = self.0.split_at(n);
        self.0 = rest;
        Some(head)
    }
    fn u8(&mut self) -> Option<u8> {
        Some(self.take(1)?[0])
    }
    fn u16(&mut self) -> Option<u16> {
        let b = self.take(2)?;
        Some(u16::from_be_bytes([b[0], b[1]]))
    }
    fn u24(&mut self) -> Option<usize> {
        let b = self.take(3)?;
        Some(u32::from_be_bytes([0, b[0], b[1], b[2]]) as usize)
    }
    fn u32(&mut self) -> Option<u32> {
        let b = self.take(4)?;
        Some(u32::from_be_bytes([b[0], b[1], b[2], b[3]]))
    }
    /// A 31-bit integer; its reserved high bit is ignored.
    fn u31(&mut self) -> Option<u32> {
        Some(self.u32()? & MAX_N)
    }
    fn rest(&mut self) -> &'a [u8] {
        std::mem::take(&mut self.0)
    }
    fn content(&mut self, metadata: bool) -> Option<Content<'a>> {
        let metadata = if metadata {
            let n = self.u24()?;
            Some(self.take(n)?)
        } else {
            None
        };
        Some(Content {
            metadata,
            data: self.rest(),
        })
    }
}

impl<'a> Frame<'a> {
    /// Decode one frame, without the length prefix some transports need. Flags
    /// and reserved bits the frame's type does not define are ignored.
    pub fn decode(frame: &'a [u8]) -> Result<Self, Malformed> {
        let mut r = Reader(frame);
        let (Some(stream), Some(word)) = (r.u31(), r.u16()) else {
            return Err(Malformed { ignore: false });
        };
        let ignore = word & IGNORE != 0;
        let body = Self::body((word >> 10) as u8, word, &mut r).ok_or(Malformed { ignore })?;
        Ok(Self { stream, body })
    }

    fn body(kind: u8, flags: u16, r: &mut Reader<'a>) -> Option<Body<'a>> {
        let is = |flag| flags & flag != 0;
        let request = |interaction, n, r: &mut Reader<'a>| {
            Some(Body::Request {
                interaction,
                n,
                follows: is(FOLLOWS),
                complete: interaction == Interaction::Channel && is(COMPLETE),
                content: r.content(is(METADATA))?,
            })
        };
        match kind {
            kind::SETUP => {
                let version = (r.u16()?, r.u16()?);
                let (keepalive, lifetime) = (r.u31()?, r.u31()?);
                let resume = if is(RESUME) {
                    let n = r.u16()?;
                    Some(r.take(n as usize)?)
                } else {
                    None
                };
                let n = r.u8()?;
                let metadata_mime = r.take(n as usize)?;
                let n = r.u8()?;
                let data_mime = r.take(n as usize)?;
                Some(Body::Setup(SetupFrame {
                    version,
                    keepalive,
                    lifetime,
                    lease: is(LEASE),
                    resume,
                    metadata_mime,
                    data_mime,
                    content: r.content(is(METADATA))?,
                }))
            }
            kind::KEEPALIVE => {
                let (high, low) = (r.u31()?, r.u32()?);
                Some(Body::KeepAlive {
                    respond: is(RESPOND),
                    position: (high as u64) << 32 | low as u64,
                    data: r.rest(),
                })
            }
            kind::REQUEST_RESPONSE => request(Interaction::Response, 0, r),
            kind::REQUEST_FNF => request(Interaction::FireAndForget, 0, r),
            kind::REQUEST_STREAM => {
                let n = r.u31()?;
                request(Interaction::Stream, n, r)
            }
            kind::REQUEST_CHANNEL => {
                let n = r.u31()?;
                request(Interaction::Channel, n, r)
            }
            kind::REQUEST_N => Some(Body::RequestN(r.u31()?)),
            kind::CANCEL => Some(Body::Cancel),
            kind::PAYLOAD => Some(Body::Payload {
                follows: is(FOLLOWS),
                complete: is(COMPLETE),
                next: is(NEXT),
                content: r.content(is(METADATA))?,
            }),
            kind::ERROR => Some(Body::Error {
                code: r.u32()?,
                data: r.rest(),
            }),
            kind::METADATA_PUSH => Some(Body::MetadataPush(r.rest())),
            kind => Some(Body::Other {
                kind,
                ignore: is(IGNORE),
            }),
        }
    }

    /// The bytes `encode_into` writes.
    pub fn encoded_len(&self) -> usize {
        HEADER
            + match self.body {
                Body::Setup(s) => {
                    let resume = s.resume.map_or(0, |token| 2 + token.len());
                    14 + resume + s.metadata_mime.len() + s.data_mime.len() + s.content.len()
                }
                Body::KeepAlive { data, .. } => 8 + data.len(),
                Body::Request {
                    interaction,
                    content,
                    ..
                } => interaction.n_len() + content.len(),
                Body::RequestN(_) => 4,
                Body::Payload { content, .. } => content.len(),
                Body::Error { data, .. } => 4 + data.len(),
                Body::MetadataPush(metadata) => metadata.len(),
                Body::Cancel | Body::Other { .. } => 0,
            }
    }

    /// Write the frame at the start of `out`, which holds `encoded_len` bytes.
    pub fn encode_into(&self, out: &mut [u8]) -> Result<(), TooLong> {
        if self.stream > MAX_N || self.encoded_len() > MAX_FRAME {
            return Err(TooLong);
        }
        let flag = |on: bool, flag: u16| if on { flag } else { 0 };
        let (kind, flags) = match self.body {
            Body::Setup(s) => (
                kind::SETUP,
                flag(s.resume.is_some(), RESUME) | flag(s.lease, LEASE) | s.content.flag(),
            ),
            Body::KeepAlive { respond, .. } => (kind::KEEPALIVE, flag(respond, RESPOND)),
            Body::Request {
                interaction,
                follows,
                complete,
                content,
                ..
            } => (
                interaction.kind(),
                flag(follows, FOLLOWS) | flag(complete, COMPLETE) | content.flag(),
            ),
            Body::RequestN(_) => (kind::REQUEST_N, 0),
            Body::Cancel => (kind::CANCEL, 0),
            Body::Payload {
                follows,
                complete,
                next,
                content,
            } => (
                kind::PAYLOAD,
                flag(follows, FOLLOWS)
                    | flag(complete, COMPLETE)
                    | flag(next, NEXT)
                    | content.flag(),
            ),
            Body::Error { .. } => (kind::ERROR, 0),
            Body::MetadataPush(_) => (kind::METADATA_PUSH, METADATA),
            Body::Other { kind, ignore } => (kind, flag(ignore, IGNORE)),
        };
        let mut w = Writer { out, at: 0 };
        w.put(&self.stream.to_be_bytes());
        w.put(&((kind as u16) << 10 | flags).to_be_bytes());
        match self.body {
            Body::Setup(s) => {
                if s.keepalive > MAX_N || s.lifetime > MAX_N {
                    return Err(TooLong);
                }
                w.put(&s.version.0.to_be_bytes());
                w.put(&s.version.1.to_be_bytes());
                w.put(&s.keepalive.to_be_bytes());
                w.put(&s.lifetime.to_be_bytes());
                if let Some(token) = s.resume {
                    w.put(
                        &u16::try_from(token.len())
                            .map_err(|_| TooLong)?
                            .to_be_bytes(),
                    );
                    w.put(token);
                }
                for mime in [s.metadata_mime, s.data_mime] {
                    w.put(&[u8::try_from(mime.len()).map_err(|_| TooLong)?]);
                    w.put(mime);
                }
                w.content(s.content);
            }
            Body::KeepAlive { position, data, .. } => {
                if position > i64::MAX as u64 {
                    return Err(TooLong);
                }
                w.put(&position.to_be_bytes());
                w.put(data);
            }
            Body::Request {
                interaction,
                n,
                content,
                ..
            } => {
                if n > MAX_N {
                    return Err(TooLong);
                }
                if interaction.n_len() > 0 {
                    w.put(&n.to_be_bytes());
                }
                w.content(content);
            }
            Body::RequestN(n) => {
                if n > MAX_N {
                    return Err(TooLong);
                }
                w.put(&n.to_be_bytes());
            }
            Body::Payload { content, .. } => w.content(content),
            Body::Error { code, data } => {
                w.put(&code.to_be_bytes());
                w.put(data);
            }
            Body::MetadataPush(metadata) => w.put(metadata),
            Body::Cancel | Body::Other { .. } => {}
        }
        Ok(())
    }

    pub fn encode(&self) -> Result<bytes::Bytes, TooLong> {
        let mut out = vec![0; self.encoded_len()];
        self.encode_into(&mut out)?;
        Ok(out.into())
    }
}

impl Interaction {
    fn kind(self) -> u8 {
        match self {
            Self::FireAndForget => kind::REQUEST_FNF,
            Self::Response => kind::REQUEST_RESPONSE,
            Self::Stream => kind::REQUEST_STREAM,
            Self::Channel => kind::REQUEST_CHANNEL,
        }
    }
    /// The size of the request's initial credit.
    fn n_len(self) -> usize {
        match self {
            Self::Stream | Self::Channel => 4,
            Self::FireAndForget | Self::Response => 0,
        }
    }
    /// The header of a request frame, up to its metadata length.
    pub(crate) fn header(self) -> usize {
        HEADER + self.n_len()
    }
}

impl Content<'_> {
    fn len(&self) -> usize {
        self.metadata.map_or(0, |m| 3 + m.len()) + self.data.len()
    }
    fn flag(&self) -> u16 {
        if self.metadata.is_some() { METADATA } else { 0 }
    }
}

struct Writer<'a> {
    out: &'a mut [u8],
    at: usize,
}

impl Writer<'_> {
    fn put(&mut self, bytes: &[u8]) {
        self.out[self.at..self.at + bytes.len()].copy_from_slice(bytes);
        self.at += bytes.len();
    }
    fn content(&mut self, content: Content) {
        if let Some(metadata) = content.metadata {
            // `encoded_len` keeps this within 24 bits.
            self.put(&(metadata.len() as u32).to_be_bytes()[1..]);
            self.put(metadata);
        }
        self.put(content.data);
    }
}

/// The smallest `mtu`: rsocket-java refuses shorter fragments.
pub const MIN_MTU: usize = 64;

/// A payload cut into frames of at most `mtu` bytes, metadata first. Every
/// fragment but the last fills its frame.
pub struct Fragments<'a> {
    metadata: Option<&'a [u8]>,
    data: &'a [u8],
    mtu: usize,
    header: usize,
    done: bool,
}

impl<'a> Fragments<'a> {
    /// `header` is the first frame's length without content; the rest are
    /// PAYLOAD frames.
    pub fn new(content: Content<'a>, mtu: usize, header: usize) -> Self {
        Self {
            metadata: content.metadata,
            data: content.data,
            mtu,
            header,
            done: false,
        }
    }
}

impl<'a> Iterator for Fragments<'a> {
    /// A fragment, and whether more follow.
    type Item = (Content<'a>, bool);

    fn next(&mut self) -> Option<Self::Item> {
        if self.done {
            return None;
        }
        let mut room = self.mtu - self.header;
        self.header = HEADER;
        let metadata = self.metadata.take().map(|metadata| {
            room -= 3;
            let (now, later) = metadata.split_at(room.min(metadata.len()));
            room -= now.len();
            self.metadata = (!later.is_empty()).then_some(later);
            now
        });
        let (data, later) = self.data.split_at(room.min(self.data.len()));
        self.data = later;
        let follows = self.metadata.is_some() || !later.is_empty();
        self.done = !follows;
        Some((Content { metadata, data }, follows))
    }
}
