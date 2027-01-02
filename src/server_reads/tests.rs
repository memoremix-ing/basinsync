//! Reads end to end: RSocket clients of whole servers that share an in-process S3,
//! from which the clients fetch what they get links to.
use super::*;
use crate::{
    fake_s3::CLIENT,
    server_auth::tests::{administered, api, create, grants},
    server_role::tests::{Server, until, with_servers},
    server_rsocket::tests::{
        Client, PATIENCE, STRENGTH, at, backing_up, covered, event, id, request, settings,
    },
};
use basinsync::{
    analogue,
    deltaflow::{Append, encode},
    envbuf,
};
use basinsync_rsocket::socket::Receiver;
use serde_json::json;
use std::collections::BTreeMap;
use time::{OffsetDateTime, format_description::well_known::Rfc3339};
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::TcpStream,
};

#[derive(Debug, Deserialize)]
struct Problem {
    code: String,
}
#[derive(Debug, Deserialize)]
struct Latest {
    milestone: String,
    update: serde_bytes::ByteBuf,
    strength: serde_bytes::ByteBuf,
}
#[derive(Debug, Deserialize)]
struct Link {
    url: String,
    headers: BTreeMap<String, String>,
}
#[derive(Debug, Deserialize)]
struct Observed {
    milestone: String,
}
#[derive(Debug, Deserialize)]
struct Payloaded {
    error: Option<Problem>,
    after: String,
    through: String,
    events: Option<serde_bytes::ByteBuf>,
    link: Option<Link>,
    latest: Option<Latest>,
    timelines: BTreeMap<String, Observed>,
}

fn number(lexidecimal: &str) -> u64 {
    let number = basinsync::lexidecimal::decode(lexidecimal).unwrap();
    number.try_into().unwrap()
}

/// What a client has got of a Flow, and how its read ended.
#[derive(Debug, Default)]
pub(crate) struct Got {
    pub(crate) events: Vec<Vec<u8>>,
    /// Payloads with links, with feeds, and with neither.
    by: [usize; 3],
    /// The code of its error, "end" if it completed, "gone" if a link led to nothing, or "open".
    pub(crate) end: String,
    pub(crate) latest: Option<(u64, Vec<u8>)>,
    /// The last of the Basin's events that a payload was made from.
    milestone: u64,
}

/// GET a link as a browser would, with exactly the headers it came with, if it is still there.
async fn fetch(link: &Link) -> Result<Option<Vec<u8>>> {
    let (host, path) = link
        .url
        .strip_prefix("http://")
        .unwrap()
        .split_once('/')
        .unwrap();
    let mut stream = TcpStream::connect(host).await?;
    let mut request =
        format!("GET /{path} HTTP/1.1\r\nhost: {host}\r\nconnection: close\r\n{CLIENT}: yes\r\n");
    for (name, value) in &link.headers {
        request += &format!("{name}: {value}\r\n");
    }
    stream.write_all((request + "\r\n").as_bytes()).await?;
    let mut response = vec![];
    stream.read_to_end(&mut response).await?;
    let head = response.windows(4).position(|w| w == b"\r\n\r\n").unwrap();
    let status = std::str::from_utf8(&response[..head])?
        .lines()
        .next()
        .unwrap();
    if status.contains("404") {
        return Ok(None);
    }
    anyhow::ensure!(status.contains("206"), "{status} for {path}");
    Ok(Some(response.split_off(head + 4)))
}

/// A read under way, checked as it goes.
struct Reading {
    receiver: Receiver,
    after: u64,
    /// What the Flow's events leave it at.
    strength: Vec<u8>,
    got: Got,
}
impl Reading {
    fn open(
        client: &Client,
        flow: &str,
        after: u64,
        through: Option<u64>,
        tail: bool,
    ) -> Result<Self> {
        let request = Request {
            flow: flow.into(),
            after: after.into(),
            through: through.map(Into::into),
            tail,
        };
        Self::send(client, request.encode()?, after)
    }
    fn send(client: &Client, request: Vec<u8>, after: u64) -> Result<Self> {
        let got = Got {
            end: "open".into(),
            ..Got::default()
        };
        let receiver = client.stream(request, 1)?.refill(1);
        Ok(Self {
            receiver,
            after,
            strength: STRENGTH.into(),
            got,
        })
    }
    /// Take one payload. `false` once there are no more.
    async fn step(&mut self) -> Result<bool> {
        let payload = timeout(PATIENCE, self.receiver.recv()).await?.transpose()?;
        let Some(payload) = payload else {
            if self.got.end == "open" {
                self.got.end = "end".into();
            }
            return Ok(false);
        };
        assert_eq!(self.got.end, "open", "a payload after an error");
        let reply: Payloaded = flexbuffers::from_slice(&payload.data)?;
        self.got.latest = reply.latest.map(|latest| {
            let milestone = number(&latest.milestone);
            let strength = if milestone > 0 {
                &self.strength[..]
            } else {
                b""
            };
            assert_eq!(latest.strength, strength);
            (milestone, latest.update.into_vec())
        });
        self.got.milestone = number(&reply.timelines["basin"].milestone);
        if let Some(error) = reply.error {
            self.got.end = error.code;
            assert_eq!(reply.through, reply.after);
            return Ok(true);
        }
        assert_eq!(number(&reply.after), self.after);
        let (kind, feed) = match (reply.link, reply.events) {
            (Some(link), None) => match fetch(&link).await? {
                Some(feed) => (0, feed),
                None => {
                    self.got.end = "gone".into();
                    return Ok(false);
                }
            },
            (None, Some(events)) => (1, events.into_vec()),
            (None, None) => (2, vec![]),
            both => panic!("{both:?}"),
        };
        self.got.by[kind] += 1;
        let events = envbuf::all(&feed)?;
        self.after += events.len() as u64;
        assert_eq!(
            (number(&reply.through), events.is_empty()),
            (self.after, kind == 2)
        );
        let events = events
            .iter()
            .map(|event| feed[event.start..event.end].to_vec());
        self.got.events.extend(events);
        Ok(true)
    }
    async fn finish(mut self) -> Result<Got> {
        while self.step().await? {}
        Ok(self.got)
    }
    /// Take payloads until it has the Flow's event `last`.
    async fn reach(&mut self, last: u64) -> Result<()> {
        while self.after < last {
            anyhow::ensure!(
                self.step().await? && self.got.end == "open",
                "{:?}",
                self.got
            );
        }
        Ok(())
    }
}
pub(crate) async fn read(
    client: &Client,
    flow: &str,
    after: u64,
    through: Option<u64>,
) -> Result<Got> {
    read_at(STRENGTH, client, flow, after, through).await
}
/// Read a Flow whose events leave it at some other strength.
pub(crate) async fn read_at(
    strength: &[u8],
    client: &Client,
    flow: &str,
    after: u64,
    through: Option<u64>,
) -> Result<Got> {
    let mut got = Got::default();
    let deadline = Instant::now() + PATIENCE;
    // A follower may not have heard yet that what it links to is compacted. Then a client asks again.
    while got.end.is_empty() || got.end == "gone" && Instant::now() < deadline {
        let after = after + got.events.len() as u64;
        let mut reading = Reading::open(client, flow, after, through, false)?;
        reading.strength = strength.into();
        let mut more = reading.finish().await?;
        got.events.append(&mut more.events);
        for (all, by) in got.by.iter_mut().zip(more.by) {
            *all += by;
        }
        got = Got {
            events: got.events,
            by: got.by,
            ..more
        };
    }
    Ok(got)
}

/// Append events `from..=to` to a Flow that has those before, `each` at a time.
async fn append(client: &mut Client, flow: &str, from: u64, to: u64, each: usize) -> Result<u64> {
    let numbers: Vec<_> = (from..=to).collect();
    let (mut last, mut milestone) = (from - 1, 0u64);
    for some in numbers.chunks(each) {
        let answer = client.ask(request(&[(flow, last, last, some)])).await?;
        anyhow::ensure!(answer.code() == "ok", "{answer:?}");
        last += some.len() as u64;
        milestone = answer.milestone().try_into()?;
    }
    Ok(milestone)
}
fn sent(from: u64, to: u64) -> Vec<Vec<u8>> {
    (from..=to).map(event).collect()
}
/// Wait for a backup through event `milestone`.
async fn backed_up(server: &Server, milestone: u64) -> Result<()> {
    let done = || covered(&server.fake).first() >= Some(&milestone);
    until("a backup", done).await
}
/// Backs up all the time, into BulkOrders of about three events.
fn archiving() -> Settings {
    Settings {
        archive: analogue::Config {
            target_bytes: event(80).len() * 2,
            ..backing_up().archive
        },
        ..backing_up()
    }
}

/// Every range has exactly its events, whether BulkOrders have them or not, from the
/// leader, a follower, and a server recovered from a backup. None of them reads S3 for
/// it.
#[test]
fn every_range_is_whole_everywhere() -> Result<()> {
    with_servers(async |[mut one, mut two, _]| {
        one.settings = archiving();
        one.start().await?;
        let mut client = one.client().await?;
        append(&mut client, "b", 1, 2, 1).await?;
        append(&mut client, "a", 60, 60, 1).await.unwrap_err();
        for (from, to) in [(1, 4), (5, 9)] {
            let last = append(&mut client, "a", from, to, 2).await?;
            backed_up(&one, last).await?;
        }
        one.crash();
        // The next events stay out of any BulkOrder.
        one.settings = Settings {
            backup_interval: Duration::ZERO,
            ..settings()
        };
        one.start().await?;
        until("a leader", || one.leads()).await?;
        let mut client = one.client().await?;
        append(&mut client, "a", 10, 14, 3).await?;
        one.commits("empty").await?;
        two.start().await?;
        until("a follower", || two.follows()).await?;
        // Whatever the servers still do on their own account ends first.
        tokio::time::sleep(Duration::from_millis(200)).await;
        let mut by = [0; 3];
        for server in [&one, &two] {
            let client = server.client().await?;
            // It knows of the last event only once it has caught up.
            assert_eq!(read(&client, "a", 13, None).await?.events, sent(14, 14));
            server.fake.store().got.clear();
            for after in 0..=14 {
                for through in (after..=16).map(Some).chain([None]) {
                    let got = read(&client, "a", after, through).await?;
                    let last = through.unwrap_or(14).min(14);
                    let range = format!("({after}, {through:?}]: {got:?}");
                    assert_eq!(got.events, sent(after + 1, last), "{range}");
                    assert_eq!((got.end.as_str(), got.latest), ("end", Some((14, id(14)))));
                    by = [0, 1, 2].map(|kind| by[kind] + got.by[kind]);
                }
            }
            assert_eq!(read(&client, "b", 1, None).await?.events, sent(2, 2));
            assert_eq!(server.fake.store().got, Vec::<String>::new());

            let empty = read(&client, "empty", 0, None).await?;
            assert_eq!(
                (empty.end.as_str(), empty.latest, empty.by),
                ("end", None, [0, 0, 1])
            );
            for (flow, after, code) in [
                ("a", 15, "conflict"),
                ("empty", 1, "conflict"),
                ("none", 0, "flow_not_found"),
            ] {
                let refused = read(&client, flow, after, None).await?;
                assert_eq!((refused.end.as_str(), refused.by), (code, [0; 3]));
            }
            let backwards = read(&client, "a", 5, Some(4)).await?;
            let deltaflow = Reading::send(&client, request(&[("a", 14, 14, &[])]), 0)?;
            for malformed in [backwards, deltaflow.finish().await?] {
                assert_eq!(malformed.end, "malformed");
            }
        }
        assert!(by.iter().all(|&n| n > 0), "{by:?}");
        Ok(())
    })
}

/// Tails get each event once, in order, through backups and a change of leader, and
/// one that is cut off goes on elsewhere. A clean stop says so.
#[test]
fn tails_go_on_through_everything() -> Result<()> {
    with_servers(async |[mut one, mut two, _]| {
        (one.settings, two.settings) = (archiving(), archiving());
        one.start().await?;
        // Its events tell the other server who leads.
        one.commits("c").await?;
        append(&mut one.client().await?, "c", 1, 1, 1).await?;
        two.start().await?;
        until("a follower", || two.follows()).await?;
        let (ours, theirs) = (one.client().await?, two.client().await?);
        let open = |client: &Client, flow| Reading::open(client, flow, 0, None, true);
        let (mut cut, mut kept, mut idle) =
            (open(&ours, "a")?, open(&theirs, "a")?, open(&theirs, "b")?);
        // Each first says that there is nothing.
        for tail in [&mut cut, &mut kept, &mut idle] {
            tail.step().await?;
            assert_eq!((tail.got.by, &tail.got.latest), ([0, 0, 1], &None));
        }
        let mut writer = one.client().await?;
        let mut last = 0;
        for from in (1..=12).step_by(4) {
            last = append(&mut writer, "a", from, from + 3, 2).await?;
            cut.reach(from + 3).await?;
        }
        backed_up(&one, last).await?;
        // One that begins behind, and only wants so much.
        let mut some = Reading::open(&theirs, "a", 3, Some(17), true)?;
        one.crash();
        assert!(cut.step().await.is_err(), "a lost connection");
        until("another leader", || two.leads()).await?;
        let mut writer = two.client().await?;
        append(&mut writer, "a", 13, 20, 3).await?;
        kept.reach(20).await?;
        let resumed = read(&theirs, "a", cut.after, None).await?;
        assert_eq!([cut.got.events, resumed.events].concat(), sent(1, 20));
        while some.step().await? {}
        assert_eq!(
            (some.got.events, some.got.end.as_str()),
            (sent(4, 17), "end")
        );

        // A tail that heard nothing still hears of the first event.
        append(&mut writer, "b", 1, 1, 1).await?;
        idle.reach(1).await?;
        two.stop().await?;
        for (tail, last) in [(kept, 20), (idle, 1)] {
            let got = tail.finish().await?;
            assert_eq!((got.events, got.end.as_str()), (sent(1, last), "stopped"));
        }
        Ok(())
    })
}

/// A server that others have left behind never says less than the bucket: it shows
/// events by a grant since revoked, but none from after that, and refuses or ends only
/// once it has caught up. A tail's grant is checked as long as it lasts.
#[test]
fn reads_never_mix_versions() -> Result<()> {
    with_servers(async |[mut one, mut two, _]| {
        administered(&mut [&mut one, &mut two]);
        // Neither hears of the other but through the bucket.
        one.advertise = vec!["127.0.0.1:9".into()];
        two.advertise = one.advertise.clone();
        one.start().await?;
        let reader = |flow: &str| grants(&[("reader", flow)]);
        let (lost, loser) = create(&one, reader("flow:a")).await?;
        let (gained, gainer) = create(&one, json!([])).await?;
        let (kept, keeper) = create(&one, reader("flow:a")).await?;
        append(&mut one.client().await?, "a", 1, 2, 1).await?;
        let mut client = async |key: &String| {
            one.key = Some(key.clone());
            one.client().await
        };
        let (loser, gainer, keeper) = (
            client(&loser).await?,
            client(&gainer).await?,
            client(&keeper).await?,
        );
        let mut tail = Reading::open(&loser, "a", 0, None, true)?;
        tail.reach(2).await?;

        two.start().await?;
        until("another leader", || two.leads()).await?;
        for (path, now) in [(&lost, json!([])), (&gained, reader("flow:a"))] {
            let (status, body) = api(&two, "PATCH", path, json!({ "grants": now })).await?;
            assert_eq!(status, 200, "{body}");
        }
        append(&mut two.client().await?, "a", 3, 4, 1).await?;

        // By now `one` has only what it had, and nothing tells it of the rest.
        let shown = read(&loser, "a", 0, None).await?;
        assert_eq!(
            (shown.events, shown.end.as_str()),
            (sent(1, 2), "forbidden")
        );
        let tail = tail.finish().await?;
        assert_eq!((tail.events, tail.end.as_str()), (sent(1, 2), "forbidden"));
        let allowed = read(&gainer, "a", 0, None).await?;
        assert_eq!((allowed.events, allowed.end.as_str()), (sent(1, 4), "end"));
        assert_eq!(read(&gainer, "b", 0, None).await?.end, "forbidden");

        // A key that is disabled ends a tail that has nothing else to say.
        let mut tail = Reading::open(&keeper, "a", 4, None, true)?;
        tail.step().await?;
        let (status, body) = api(&two, "PATCH", &kept, json!({ "disabled": true })).await?;
        assert_eq!(status, 200, "{body}");
        assert_eq!(tail.finish().await?.end, "unauthenticated");
        assert_eq!(read(&keeper, "a", 0, None).await?.end, "unauthenticated");

        // So does one that expires, though nothing is published then.
        for lasts in [2, 8, 32] {
            let expires = OffsetDateTime::now_utc() + Duration::from_secs(lasts);
            let change = json!({ "expires": expires.format(&Rfc3339)? });
            let (status, body) = api(&two, "PATCH", &gained, change).await?;
            assert_eq!(status, 200, "{body}");
            // `one` catches up to answer this.
            assert_eq!(read(&keeper, "a", 0, None).await?.end, "unauthenticated");
            let mut tail = Reading::open(&gainer, "a", 4, None, true)?;
            tail.step().await?;
            let early = tail.got.end == "open";
            assert_eq!(tail.finish().await?.end, "unauthenticated");
            assert!(OffsetDateTime::now_utc() >= expires);
            // A slow machine may have been too late to see it end.
            if early {
                return Ok(());
            }
        }
        bail!("every key expired before it was read with")
    })
}

/// Replies are of a bounded size, are made only when wanted, and take a bounded part
/// of what all of them share. One event may be larger, and waits for as much room.
#[test]
fn readers_hold_little() -> Result<()> {
    with_servers(async |[mut one, _, _]| {
        // Nothing gets a BulkOrder, so every reply has its events.
        one.settings.archive.target_bytes = 1 << 30;
        one.start().await?;
        let mut client = one.client().await?;
        let large = |n: u64, length: usize| {
            envbuf::nest(&envbuf::wrap(&vec![n as u8; length]).unwrap()).unwrap()
        };
        let events: Vec<_> = (1..=8)
            .map(|n| large(n, 400_000))
            .chain([large(9, 3 << 20)])
            .collect();
        // Events that take less than what comes with them.
        let small = vec![large(1, 1); 60_000];
        let requests = events.iter().map(|some| ("a", vec![some.clone()]));
        for (n, (flow, events)) in requests.chain([("b", small.clone())]).enumerate() {
            let n = if flow == "a" { n as u64 } else { 0 };
            let append = Append {
                at: at(n, n),
                update: id(n + 1),
                events,
                leases: None,
                strength: STRENGTH.into(),
            };
            let request = encode(&BTreeMap::from([(flow.into(), append)]))?;
            assert_eq!(client.ask(request).await?.code(), "ok");
        }
        let reads = one.process().running.app.rsocket.endpoint.reads.clone();
        let held = || HELD_REPLIES - reads.held.available_permits();
        let got = read(&client, "a", 0, None).await?;
        assert!(got.events == events && got.by == [0, 5, 0], "{:?}", got.by);
        assert!(read(&client, "b", 0, None).await?.events == small);
        until("all given back", || held() == 0).await?;

        // With room for one ordinary reply, there is none for the largest event.
        // Room goes to whoever asked first, so the ordinary one asks before.
        let taken = HELD_REPLIES - SIZE - REST;
        let others = reads.held.clone().acquire_many_owned(taken as u32).await?;
        assert!(read(&client, "a", 0, Some(1)).await?.events == events[..1]);
        let mut largest = Reading::open(&client, "a", 8, Some(9), false)?;
        let early = timeout(Duration::from_millis(100), largest.step()).await;
        assert!(early.is_err(), "a reply without room");
        drop(others);
        while largest.step().await? {}
        assert!(largest.got.events == events[8..]);
        until("all given back", || held() == 0).await?;

        // Many reads that each want a payload, and no more.
        let request = Request {
            flow: "a".into(),
            after: 0u8.into(),
            through: None,
            tail: true,
        };
        let mut open = vec![];
        for _ in 0..32 {
            open.push(client.stream(request.encode()?, 1)?);
        }
        for receiver in &mut open {
            assert!(timeout(PATIENCE, receiver.recv()).await?.is_some());
        }
        until("nothing held", || held() == 0).await?;
        // Nor does a slow or quiet one keep what others have left behind.
        let mut quiet = Reading::open(&client, "b", small.len() as u64, None, true)?;
        assert!(quiet.step().await?);
        let old = Arc::downgrade(&reads.hub.current.borrow().clone());
        append(&mut client, "a", 10, 10, 1).await?;
        until("nothing kept", || old.strong_count() == 0).await?;
        drop(quiet);
        until("its place", || {
            reads.places.available_permits() >= READS - 32
        })
        .await?;
        assert_eq!(reads.places.available_permits(), READS - 32);
        drop(open);
        until("every place", || reads.places.available_permits() == READS).await?;
        until("no bells", || reads.hub.bells.lock().unwrap().is_empty()).await?;
        Ok(())
    })
}

/// A client that grants no credit loses its place, but only while there is something for it.
#[test]
fn a_read_without_credit_ends() -> Result<()> {
    with_servers(async |[mut one, _, _]| {
        // Nothing gets a BulkOrder, so that the replies are of a bounded size.
        one.settings.archive.target_bytes = 1 << 30;
        one.start().await?;
        let mut client = one.client().await?;
        append(&mut client, "a", 1, 1, 1).await?;
        let reads = one.process().running.app.rsocket.endpoint.reads.clone();
        let patience = Duration::from_millis(500);
        *reads.patience.lock().unwrap() = patience;
        let open = || READS - reads.places.available_permits();
        let read = |after: u64| {
            let request = Request {
                flow: "a".into(),
                after: after.into(),
                through: None,
                tail: true,
            };
            client.stream(request.encode()?, 1)
        };
        let mut quiet = read(0)?;
        assert!(timeout(PATIENCE, quiet.recv()).await?.is_some());
        tokio::time::sleep(patience * 3).await;
        assert_eq!(open(), 1, "a read with nothing to give ended");
        let began = Instant::now();
        append(&mut client, "a", 2, 2, 1).await?;
        until("a free place", || open() == 0).await?;
        assert!(began.elapsed() >= patience);
        let ended = timeout(PATIENCE, quiet.recv()).await?.context("complete")?;
        assert!(ended.is_err(), "{ended:?}");
        Ok(())
    })
}
