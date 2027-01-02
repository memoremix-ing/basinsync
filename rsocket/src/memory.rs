//! Bounds what a server holds of its clients' messages.
//!
//! Credit counts payloads whatever their size, so it cannot bound their bytes.
//! A connection stops reading instead, which leaves the rest with its peer:
//!
//! - once whole payloads fill [`Memory`], until the application drops some;
//! - once more than [`SMALL`] bytes of its unfinished messages have arrived,
//!   until it has one of the few turns to go on, and there is still room then.
//!
//! Nor does one that takes nothing for a while keep what waits for it: it ends.
//!
//! No connection waits for the first while the application needs it to go on, nor
//! for a second turn, so they cannot block each other.
use bytes::Bytes;
use std::future::Future;
use std::pin::Pin;
use std::sync::{Arc, Mutex};
use std::task::{Context, Poll, ready};
use std::time::Duration;
use tokio::io::{AsyncRead, AsyncWrite, ReadBuf};
use tokio::sync::{OwnedSemaphorePermit, Semaphore, watch};
use tokio::time::{Sleep, sleep};

/// Bytes of unfinished messages a connection may hold without a turn.
pub const SMALL: usize = 128 << 10;
/// What keeping one payload costs beside its bytes, about.
const PAYLOAD_COST: usize = 128;

/// Memory shared by connections. Those with a turn may exceed it by one message each, and
/// others by [`SMALL`].
#[derive(Clone, Debug)]
pub struct Memory {
    held: Arc<watch::Sender<usize>>,
    limit: usize,
    turns: Arc<Semaphore>,
}

impl Memory {
    /// Hold about `limit` bytes of whole payloads, and at most `turns`
    /// connections' unfinished messages beyond [`SMALL`].
    pub fn new(limit: usize, turns: usize) -> Self {
        Self {
            held: Arc::new(watch::Sender::new(0)),
            limit,
            turns: Arc::new(Semaphore::new(turns)),
        }
    }

    /// The bytes held of whole payloads.
    pub fn held(&self) -> usize {
        *self.held.borrow()
    }

    /// Count `bytes` until every part of what this returns is dropped.
    pub fn hold(&self, bytes: Bytes) -> Bytes {
        self.held
            .send_modify(|held| *held += bytes.len() + PAYLOAD_COST);
        Bytes::from_owner(Held {
            bytes,
            memory: self.clone(),
        })
    }

    /// Whether there is no room for more payloads.
    pub fn full(&self) -> bool {
        self.held() >= self.limit
    }

    /// Wait until there is room for more payloads.
    pub async fn room(&self) {
        let mut held = self.held.subscribe();
        // It cannot close: `self` has the sender.
        let _ = held.wait_for(|held| *held < self.limit).await;
    }
}

struct Held {
    bytes: Bytes,
    memory: Memory,
}
impl AsRef<[u8]> for Held {
    fn as_ref(&self) -> &[u8] {
        &self.bytes
    }
}
impl Drop for Held {
    fn drop(&mut self) {
        let size = self.bytes.len() + PAYLOAD_COST;
        self.memory.held.send_modify(|held| *held -= size);
    }
}

/// One connection's share.
pub(crate) struct Meter {
    pub memory: Memory,
    input: Mutex<Input>,
}
#[derive(Default)]
struct Input {
    /// Bytes read of messages that are not whole payloads yet.
    unfinished: usize,
    turn: Option<OwnedSemaphorePermit>,
    waiting: bool,
    /// Whether it waited since someone last asked.
    waited: bool,
}

impl Meter {
    pub fn new(memory: Memory) -> Arc<Self> {
        Arc::new(Self {
            memory,
            input: Mutex::default(),
        })
    }
    fn input(&self) -> std::sync::MutexGuard<'_, Input> {
        self.input.lock().expect("no holder panics")
    }
    /// A message is whole, and `unfinished` bytes of payloads still are not.
    pub fn received(&self, unfinished: usize) {
        let mut input = self.input();
        input.unfinished = unfinished;
        if unfinished < SMALL {
            input.turn = None;
        }
    }
    /// Wait until there is room for more.
    pub async fn room(&self) {
        if self.memory.full() {
            self.input().waited = true;
            self.memory.room().await;
        }
    }
    /// Whether the connection didn't read at some time since this was last asked, so that silence until now means
    /// nothing. Its turn may have come just now, with the peer's message still to be read.
    pub fn waited(&self) -> bool {
        let mut input = self.input();
        let waited = std::mem::take(&mut input.waited);
        waited || input.waiting || self.memory.full()
    }
}

type Turn = Pin<Box<dyn Future<Output = OwnedSemaphorePermit> + Send>>;

/// A stream that waits for a turn to read a long message, and fails once its peer has
/// taken nothing for `patience`.
pub(crate) struct Metered<S> {
    stream: S,
    meter: Arc<Meter>,
    turn: Option<Turn>,
    patience: Duration,
    /// Set while something waits for the peer to take it.
    stalled: Option<Pin<Box<Sleep>>>,
}

impl<S> Metered<S> {
    pub fn new(stream: S, meter: Arc<Meter>, patience: Duration) -> Self {
        Self {
            stream,
            meter,
            turn: None,
            patience,
            stalled: None,
        }
    }
    fn poll_turn(&mut self, cx: &mut Context<'_>) -> Poll<()> {
        let mut input = self.meter.input();
        if input.turn.is_some() || input.unfinished < SMALL {
            return Poll::Ready(());
        }
        (input.waiting, input.waited) = (true, true);
        let turn = self.turn.get_or_insert_with(|| {
            let memory = self.meter.memory.clone();
            Box::pin(async move {
                let turn = memory.turns.clone().acquire_owned().await;
                memory.room().await;
                turn.expect("never closed")
            })
        });
        input.turn = Some(ready!(turn.as_mut().poll(cx)));
        input.waiting = false;
        self.turn = None;
        Poll::Ready(())
    }
}

impl<S: AsyncRead + Unpin> AsyncRead for Metered<S> {
    fn poll_read(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &mut ReadBuf<'_>,
    ) -> Poll<std::io::Result<()>> {
        ready!(self.poll_turn(cx));
        let before = buf.filled().len();
        ready!(Pin::new(&mut self.stream).poll_read(cx, buf))?;
        self.meter.input().unfinished += buf.filled().len() - before;
        Poll::Ready(Ok(()))
    }
}

impl<S: AsyncWrite + Unpin> AsyncWrite for Metered<S> {
    fn poll_write(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &[u8],
    ) -> Poll<std::io::Result<usize>> {
        if let Poll::Ready(written) = Pin::new(&mut self.stream).poll_write(cx, buf) {
            self.stalled = None;
            return Poll::Ready(written);
        }
        let patience = self.patience;
        let stalled = (self.stalled).get_or_insert_with(|| Box::pin(sleep(patience)));
        ready!(stalled.as_mut().poll(cx));
        let why = "the peer took nothing for too long";
        Poll::Ready(Err(std::io::Error::new(std::io::ErrorKind::TimedOut, why)))
    }
    fn poll_flush(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<std::io::Result<()>> {
        Pin::new(&mut self.stream).poll_flush(cx)
    }
    fn poll_shutdown(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<std::io::Result<()>> {
        Pin::new(&mut self.stream).poll_shutdown(cx)
    }
}
