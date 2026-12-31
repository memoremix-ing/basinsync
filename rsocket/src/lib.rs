//! RSocket 1.0 endpoints over WebSockets, without LEASE or RESUME.
//!
//! - [`frame`] encodes and decodes single frames;
//! - [`connection`] is one endpoint's protocol state, with no I/O: it follows
//!   `specs/rsocket.qnt`, which its tests replay against it;
//! - [`socket`] runs a connection over any message transport with Tokio;
//! - [`memory`] bounds what a server's connections hold;
//! - [`websocket`] supplies that transport.

pub mod connection;
pub mod frame;
#[cfg(kani)]
mod kani_proofs;
pub mod memory;
pub mod socket;
pub mod websocket;

use bytes::Bytes;
pub use frame::{Interaction, code};

/// Metadata and data exchanged with a peer. Absent and empty metadata differ.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct Payload {
    pub metadata: Option<Bytes>,
    pub data: Bytes,
}

impl Payload {
    pub fn new(data: impl Into<Bytes>) -> Self {
        Self {
            metadata: None,
            data: data.into(),
        }
    }
    pub fn with_metadata(mut self, metadata: impl Into<Bytes>) -> Self {
        self.metadata = Some(metadata.into());
        self
    }
    fn content(&self) -> frame::Content<'_> {
        frame::Content {
            metadata: self.metadata.as_deref(),
            data: &self.data,
        }
    }
}

/// An ERROR frame's content.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Failure {
    pub code: u32,
    pub message: String,
}

impl Failure {
    pub fn new(code: u32, message: impl Into<String>) -> Self {
        Self {
            code,
            message: message.into(),
        }
    }
    /// The application failed.
    pub fn application(message: impl Into<String>) -> Self {
        Self::new(code::APPLICATION_ERROR, message)
    }
    /// The request was not processed.
    pub fn rejected(message: impl Into<String>) -> Self {
        Self::new(code::REJECTED, message)
    }
}

/// What a client tells the server about its connection.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Setup {
    /// Milliseconds between the client's keepalives.
    pub keepalive: u32,
    /// Milliseconds without a keepalive after which the peer is dead.
    pub lifetime: u32,
    pub metadata_mime: String,
    pub data_mime: String,
    pub payload: Payload,
}

impl Default for Setup {
    fn default() -> Self {
        Self {
            keepalive: 20_000,
            lifetime: 90_000,
            metadata_mime: "application/octet-stream".into(),
            data_mime: "application/octet-stream".into(),
            payload: Payload::default(),
        }
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Error {
    /// The peer ended the stream, or refused the connection, with an ERROR.
    Peer(Failure),
    /// The connection ended first.
    Closed(String),
    /// The peer wants no more payloads.
    Canceled,
    /// The peer sent more payloads than it was granted, or a larger one than
    /// `Limits::max_payload`.
    Overrun,
    /// The call does not fit the stream's state.
    Invalid(&'static str),
}

impl std::fmt::Display for Error {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Peer(e) => write!(f, "peer error {:#x}: {}", e.code, e.message),
            Self::Closed(why) => write!(f, "connection closed: {why}"),
            Self::Canceled => write!(f, "canceled by the peer"),
            Self::Overrun => write!(f, "the peer exceeded its credit or the payload limit"),
            Self::Invalid(why) => write!(f, "{why}"),
        }
    }
}

impl std::error::Error for Error {}
