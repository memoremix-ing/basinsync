//! Reads of Flows: ranges and tails, from what this server has published.
//!
//! Each published state becomes an `Edition`, shared by every reader. A reader takes a
//! reply's events and the grants for it from one edition, and says that there is no
//! more, or refuses, only from one that has caught up since it was asked.
use super::{
    server_rsocket::{Endpoint, stopped_by},
    *,
};
use basinsync::{
    flow_reads::{Code, Edition, Found, Look, Part, REST, Reply, Request, SIZE},
    range_get,
};
use basinsync_rsocket::{
    Error as SocketError, Failure as Refusal, Payload, frame::code, socket::Sender,
};
use num_bigint::BigUint;
use std::{collections::HashMap, sync::Mutex};
use tokio::time::{Instant, timeout};

#[cfg(test)]
pub(crate) mod tests;

/// Reads open at once, on all connections.
const READS: usize = 4096;
/// Bytes of replies held at once, until their connections take them.
const HELD_REPLIES: usize = 256 << 20;
/// Replies that one connection has yet to take.
pub const UNTAKEN_REPLIES: usize = 4;
/// How long a client may grant no credit while there may be something for it.
const UNGRANTED: Duration = Duration::from_secs(30);
/// How long a stopping server waits to say so.
const PARTING: Duration = Duration::from_millis(500);
/// How long a tail waits before it looks at the clock, which may be set, and its key again.
const RECHECK: Duration = Duration::from_secs(600);

/// The current edition, and who waits for which Flow.
#[derive(Default)]
pub struct Hub {
    current: watch::Sender<Arc<Edition>>,
    bells: Mutex<HashMap<String, watch::Sender<()>>>,
}
impl Hub {
    /// Keep up with what is published.
    pub async fn follow(
        self: Arc<Self>,
        mut snapshots: watch::Receiver<Option<timeline::Snapshot>>,
    ) {
        loop {
            let snapshot = snapshots.borrow_and_update().clone();
            if let Some(snapshot) = snapshot {
                let edition = Arc::new(Edition::of(&snapshot));
                let before = self.current.send_replace(edition.clone());
                self.ring(&before, &edition);
            }
            if snapshots.changed().await.is_err() {
                return;
            }
        }
    }
    /// Wake the tails that may have something to say. One that begins to wait after this
    /// looks for them has read the new edition.
    fn ring(&self, before: &Edition, edition: &Edition) {
        if self.bells.lock().unwrap().is_empty() {
            return;
        }
        // A change of who may read concerns them all.
        let touched = (before.auth == edition.auth)
            .then(|| edition.touched(before))
            .flatten();
        let bells = self.bells.lock().unwrap();
        match touched {
            Some(flows) => {
                for bell in flows.iter().filter_map(|flow| bells.get(flow)) {
                    bell.send_replace(());
                }
            }
            None => bells.values().for_each(|bell| bell.send_replace(())),
        }
    }
    fn listen(self: &Arc<Self>, flow: &str) -> Bell {
        let mut bells = self.bells.lock().unwrap();
        Bell {
            hub: self.clone(),
            flow: flow.into(),
            rung: Some(bells.entry(flow.into()).or_default().subscribe()),
        }
    }
    /// The first edition with everything through `milestone`.
    async fn edition(&self, milestone: &BigUint) -> Arc<Edition> {
        let mut current = self.current.subscribe();
        let found = current.wait_for(|edition| edition.milestone >= *milestone);
        // It cannot close: `self` has the sender.
        found.await.expect("the hub is here").clone()
    }
}

struct Bell {
    hub: Arc<Hub>,
    flow: String,
    rung: Option<watch::Receiver<()>>,
}
impl Bell {
    /// Hear only what comes after this.
    fn hush(&mut self) {
        if let Some(rung) = &mut self.rung {
            rung.mark_unchanged();
        }
    }
    async fn heard(&mut self) {
        if let Some(rung) = &mut self.rung {
            let _ = rung.changed().await;
        }
    }
}
impl Drop for Bell {
    fn drop(&mut self) {
        let mut bells = self.hub.bells.lock().unwrap();
        self.rung = None;
        if (bells.get(&self.flow)).is_some_and(|bell| bell.receiver_count() == 0) {
            bells.remove(&self.flow);
        }
    }
}

/// What all reads share.
pub struct Reads {
    pub hub: Arc<Hub>,
    places: Semaphore,
    held: Arc<Semaphore>,
    /// `UNGRANTED`, but for tests.
    patience: Mutex<Duration>,
}
impl Default for Reads {
    fn default() -> Self {
        Self {
            hub: Arc::default(),
            places: Semaphore::new(READS),
            held: Arc::new(Semaphore::new(HELD_REPLIES)),
            patience: Mutex::new(UNGRANTED),
        }
    }
}

/// Room for a reply, until its connection takes it.
struct Room {
    _turn: OwnedSemaphorePermit,
    held: OwnedSemaphorePermit,
}
struct Held {
    bytes: Vec<u8>,
    _room: Room,
}
impl AsRef<[u8]> for Held {
    fn as_ref(&self) -> &[u8] {
        &self.bytes
    }
}

/// What a request comes to by one edition.
enum Step {
    Refused(basinsync::auth::Refusal),
    Unrecorded,
    /// The Flow has let go of what comes next, through this Milestone.
    Compacted(BigUint),
    /// The Flow has no more that is wanted.
    Nothing(Arc<Found>),
    Next(Arc<Found>, Room),
    /// The next event needs so much room, besides the reply's `REST`.
    Larger(usize),
}

struct Read<'a> {
    endpoint: &'a Endpoint,
    request: Request,
    /// The last Milestone that the client has been given.
    after: BigUint,
    /// Whether anything was said.
    begun: bool,
    /// Whether it may be given more now.
    more: bool,
    /// Whether it granted no credit for too long.
    stalled: bool,
    /// What had been published once this server caught up after the request.
    fresh: Option<BigUint>,
    output: &'a mut Sender,
}

/// Answer one `readflow` request until it ends.
pub async fn serve(
    endpoint: &Endpoint,
    payload: Payload,
    output: &mut Sender,
) -> Result<(), Refusal> {
    let mut stop = endpoint.stop.clone();
    let Ok(_place) = endpoint.reads.places.try_acquire() else {
        return Err(Refusal::rejected("too many open reads"));
    };
    if *stop.borrow() {
        return Err(Refusal::rejected("the server is stopping"));
    }
    let request = match Request::decode(&payload.data) {
        Ok(request) => request,
        Err(error) => {
            let error = Some((Code::Malformed, format!("{error:#}")));
            let milestone = endpoint.milestone();
            let reply = Reply {
                error,
                milestone,
                ..Reply::default()
            };
            if output.ready().await.is_ok() {
                let _ = send(output, reply).await;
            }
            return Ok(());
        }
    };
    drop(payload);
    metrics::gauge!("basinsync_reads").increment(1.);
    let _open = Open;
    let mut read = Read {
        endpoint,
        after: request.after.clone(),
        request,
        begun: false,
        more: true,
        stalled: false,
        fresh: None,
        output,
    };
    let ended = tokio::select! {
        ended = read.run() => ended,
        // What was not sent by now was not counted in `after`.
        () = stopped_by(&mut stop) => {
            let parting = read.fail(Code::Stopped, "the server stopped; ask again");
            match timeout(PARTING, parting).await {
                Ok(ended) => ended,
                Err(_) => return Err(Refusal::rejected("the server is stopping")),
            }
        }
    };
    if read.stalled {
        let why = "no credit for too long; ask again from the last event received";
        return Err(Refusal::new(code::CANCELED, why));
    }
    // Otherwise the client wants no more.
    if let Err(error) = ended {
        tracing::debug!(%error, "read ended");
    }
    Ok(())
}

struct Open;
impl Drop for Open {
    fn drop(&mut self) {
        metrics::gauge!("basinsync_reads").decrement(1.);
    }
}

fn encode(reply: Reply<'_>) -> Result<Vec<u8>, SocketError> {
    let outcome = match (&reply.error, reply.part) {
        (Some((code, _)), _) => code.name(),
        (None, Some(Part::Feed(_))) => "feed",
        (None, Some(Part::Link(_))) => "link",
        (None, None) => "empty",
    };
    metrics::counter!("basinsync_read_replies_total", "outcome" => outcome).increment(1);
    let bytes = reply.encode();
    bytes.map_err(|error| SocketError::Closed(format!("encoding a reply: {error:#}")))
}
/// Send a reply without events.
async fn send(output: &mut Sender, reply: Reply<'_>) -> Result<(), SocketError> {
    output.send(Payload::new(encode(reply)?)).await
}

impl Read<'_> {
    async fn run(&mut self) -> Result<(), SocketError> {
        let hub = self.endpoint.reads.hub.clone();
        let mut bell = hub.listen(&self.request.flow);
        let mut size = SIZE;
        loop {
            // Choose events only for a client that will take them now.
            self.ready(&mut bell).await?;
            if let Some(milestone) = &self.fresh {
                hub.edition(milestone).await;
            }
            let room = self.room(size).await?;
            bell.hush();
            // Only `look` has the edition. One kept here would keep its files for as long
            // as the client is slow, or its Flow quiet.
            let edition = hub.current.borrow().clone();
            let milestone = edition.milestone.clone();
            let (step, lasts) = match self.look(edition, room, size).await {
                Ok(found) => found,
                Err(error) => {
                    tracing::error!(error = format!("{error:#}"), "read failed");
                    return self.fail(Code::Internal, "unable to read the Flow").await;
                }
            };
            let last = match step {
                Step::Next(found, room) => {
                    size = SIZE;
                    self.give(milestone, found, room).await?;
                    if self.request.through.as_ref() == Some(&self.after) {
                        return Ok(());
                    }
                    continue;
                }
                Step::Larger(larger) => {
                    size = larger;
                    continue;
                }
                // It never stops being so.
                Step::Compacted(through) => {
                    let through = basinsync::deltaflow::positive(&through);
                    let why = format!("the Flow is compacted through Milestone {through}");
                    return self.fail(Code::Compacted, &why).await;
                }
                // Another server may have more to say, or something else.
                _ if self.fresh.is_none() => match self.endpoint.door.caught_up().await {
                    Ok(milestone) => {
                        self.fresh = Some(milestone);
                        continue;
                    }
                    Err(error) => {
                        tracing::warn!(error = format!("{error:#}"), "unable to catch up");
                        let why = "unable to tell whether this is up to date; ask again";
                        return self.fail(Code::Stopped, why).await;
                    }
                },
                Step::Refused(refusal) => {
                    return self.fail(Code::Refused(refusal), refusal.message()).await;
                }
                Step::Unrecorded => {
                    let why = "nothing has created this Flow";
                    return self.fail(Code::FlowNotFound, why).await;
                }
                Step::Nothing(found) => found.last.clone(),
            };
            let reply = Reply {
                after: self.after.clone(),
                latest: Some(&last),
                milestone,
                ..Reply::default()
            };
            if last.at.milestone < self.after {
                let why = "the Flow has no such event".into();
                let error = Some((Code::Conflict, why));
                return send(self.output, Reply { error, ..reply }).await;
            }
            if !self.begun {
                self.begun = true;
                send(self.output, reply).await?;
            }
            if !self.request.tail || self.request.through.as_ref() == Some(&self.after) {
                return Ok(());
            }
            // The Flow may stay quiet for longer than the key works.
            let expired = tokio::time::sleep(lasts.unwrap_or(RECHECK).min(RECHECK));
            tokio::select! {
                () = bell.heard() => {}
                () = expired => {}
            }
        }
    }

    /// Wait for credit, but not for long once there may be something for the client.
    async fn ready(&mut self, bell: &mut Bell) -> Result<(), SocketError> {
        let patience = *self.endpoint.reads.patience.lock().unwrap();
        let mut due = self.more.then(|| Instant::now() + patience);
        loop {
            let over = async {
                match due {
                    Some(due) => tokio::time::sleep_until(due).await,
                    None => bell.heard().await,
                }
            };
            tokio::select! {
                biased;
                ready = self.output.ready() => return ready,
                () = over => {}
            }
            if due.is_some() {
                self.stalled = true;
                return Err(SocketError::Canceled);
            }
            due = Some(Instant::now() + patience);
        }
    }

    /// Wait for room for a reply, before there is one and without any other.
    async fn room(&self, size: usize) -> Result<Room, SocketError> {
        let closed = |_| SocketError::Closed("no more replies".into());
        let turn = self.endpoint.untaken.clone().acquire_owned().await;
        let held = self.endpoint.reads.held.clone();
        let held = held.acquire_many_owned((size + REST) as u32).await;
        Ok(Room {
            _turn: turn.map_err(closed)?,
            held: held.map_err(closed)?,
        })
    }

    /// Decide by `edition` alone, and say how long the key has, if it expires.
    async fn look(
        &self,
        edition: Arc<Edition>,
        room: Room,
        size: usize,
    ) -> Result<(Step, Option<Duration>)> {
        let (gate, key) = (self.endpoint.door.gate.clone(), self.endpoint.key.clone());
        let (request, after) = (self.request.clone(), self.after.clone());
        tokio::task::spawn_blocking(move || {
            let flow = format!("flow:{}", request.flow);
            if let Err(refusal) =
                gate.decide(&edition.auth, key.as_ref(), [("reader", flow.as_str())])
            {
                return Ok((Step::Refused(refusal), None));
            }
            let lasts = gate.lasts(&edition.auth, key.as_ref());
            let step = match edition.find(&request, &after, size)? {
                Look::Unrecorded => Step::Unrecorded,
                Look::Compacted(through) => Step::Compacted(through),
                Look::Larger(size) => Step::Larger(size),
                Look::Found(found) if found.part.is_none() => Step::Nothing(found),
                Look::Found(found) => Step::Next(found, room),
            };
            Ok((step, lasts))
        })
        .await
        .context("reading panicked")?
    }

    async fn give(
        &mut self,
        milestone: BigUint,
        found: Arc<Found>,
        mut room: Room,
    ) -> Result<(), SocketError> {
        let access = match &found.part {
            None | Some(Part::Feed(_)) => None,
            Some(Part::Link(link)) => {
                let bucket = &self.endpoint.door.bucket;
                let range = link.range.clone();
                match range_get::presign_exact(bucket, &link.key, &link.etag, range).await {
                    Ok(access) => Some(access),
                    Err(error) => {
                        tracing::error!(error = format!("{error:#}"), "presigning failed");
                        self.fail(Code::Internal, "unable to sign a URL").await?;
                        return Err(SocketError::Canceled);
                    }
                }
            }
        };
        let reply = Reply {
            error: None,
            after: self.after.clone(),
            part: found.part.as_ref(),
            access,
            latest: Some(&found.last),
            milestone,
        };
        let through = found.part.as_ref().map(|part| part.through().clone());
        let last = found.last.at.milestone.clone();
        let bytes = encode(reply)?;
        drop(found);
        debug_assert!(
            bytes.len() <= room.held.num_permits(),
            "a reply without room"
        );
        // Give back what it does not need.
        if let Some(excess) = room.held.num_permits().checked_sub(bytes.len()) {
            drop(room.held.split(excess));
        }
        let bytes = Bytes::from_owner(Held { bytes, _room: room });
        self.output.send(Payload::new(bytes)).await?;
        self.begun = true;
        self.after = through.unwrap_or_else(|| self.after.clone());
        self.more = self.after < last;
        Ok(())
    }

    async fn fail(&mut self, code: Code, why: &str) -> Result<(), SocketError> {
        let reply = Reply {
            error: Some((code, why.into())),
            after: self.after.clone(),
            milestone: self.endpoint.milestone(),
            ..Reply::default()
        };
        send(self.output, reply).await
    }
}
