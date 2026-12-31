//! Compactions end to end: whole servers that share an in-process S3, any of which may be
//! lost at any write.
use super::*;
use crate::{
    fake_s3::{Fake, Held, Kind},
    server_auth::tests::{administered, create, grants},
    server_reads::tests::read,
    server_role::tests::{Server, until, with_servers_held_at},
    server_rsocket::tests::{
        Action, Events, PATIENCE, bulk_orders, event, id, orders, request, settings,
    },
};
use basinsync::{analogue, envbuf, sequence::TOMBSTONE};
use num_bigint::BigUint;
use serde_json::{Value, json};

pub(crate) const HELD: [&str; 2] = ["kernelspace/", "userspace/flows/"];
/// The Flow's events, by delta, and how many of them its second marker covers.
const DELTAS: [&[u64]; 3] = [&[1], &[2, 3, 4], &[5, 6]];
pub(crate) const COVERED: u64 = 3;
/// How many writes the leader makes at most from the request on, some for the marker.
const WRITES: usize = 24;
/// Fewer than it makes.
const LEAST: usize = 8;

/// Settings under which every delta soon has a BulkOrder of its own.
fn hurried(recheck: Duration) -> Settings {
    let settings = settings();
    Settings {
        cleanup: server_pipeline::CleanupConfig {
            interval: Duration::from_millis(20),
            recheck,
            ..settings.cleanup
        },
        archive: analogue::Config {
            target_bytes: 1,
            ..settings.archive
        },
        ..settings
    }
}
pub(crate) fn sent(events: std::ops::RangeInclusive<u64>) -> Events {
    events.map(event).collect()
}
fn writes(held: &Held) -> bool {
    !matches!(held.kind, Kind::Head | Kind::Get)
}

pub(crate) type Answered = Result<(u16, Value)>;
pub(crate) async fn compact(server: &Server, flow: &str, viewpoint: &str) -> Answered {
    let body = json!({ "flow": flow, "viewpoint": viewpoint }).to_string();
    let path = "/api/v0/compactions";
    let asked = server.ask("POST", path, "application/json", body.into());
    asked.await?
}
pub(crate) async fn progress(server: &Server, flow: &str) -> Answered {
    let path = format!("/api/v0/compactions?flow={flow}");
    server.ask("GET", &path, "", vec![]).await?
}
/// Wait until a round for `viewpoint` is finished.
pub(crate) async fn finished(server: &Server, flow: &str, viewpoint: &str) -> Result<()> {
    // Another leader may have to take over first.
    let deadline = Instant::now() + PATIENCE * 2;
    loop {
        let (status, body) = progress(server, flow).await?;
        if status == 200 && body["compaction"]["finished"] == viewpoint {
            assert_eq!(body["compaction"]["viewpoint"], viewpoint);
            return Ok(());
        }
        anyhow::ensure!(Instant::now() < deadline, "{status} {body}");
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
}

/// The keys and bytes of a Flow's markers in its Epilogue, latest first, and what they say
/// they cover.
fn markers(fake: &Fake, flow: &str) -> Vec<(String, Vec<u8>, Option<usize>)> {
    let prefix = format!("userspace/flows/{flow}/");
    let store = fake.store();
    let found = store
        .objects
        .iter()
        .filter(|(key, _)| key.starts_with(&prefix) && key.contains("/epilogue/"));
    // PromotionSigns are neither.
    let found = found.filter_map(|(key, object)| {
        let mut meta = object.meta.iter();
        let covers = meta.find(|(name, _)| name == "x-amz-meta-covers");
        let covers = covers.map(|(_, covers)| covers.parse().unwrap());
        let marker = covers.is_some() || object.bytes == TOMBSTONE;
        marker.then(|| (key.clone(), object.bytes.clone(), covers))
    });
    found.collect()
}
/// The events that a reader with only the bucket finds, of those after the latest marker's.
/// It takes whichever BulkOrder has the next one.
fn readable(fake: &Fake, flow: &str) -> Result<(usize, Events)> {
    let markers = markers(fake, flow);
    let latest = markers.iter().find(|(_, bytes, _)| bytes != TOMBSTONE);
    let covers = latest.map_or(0, |(_, _, covers)| covers.unwrap());
    let prefix = format!("userspace/flows/{flow}/");
    let store = fake.store();
    let mut found = vec![];
    loop {
        let next = BigUint::from(covers + found.len() + 1);
        let mut some = None;
        for (key, object) in &store.objects {
            let Some(at) = key.find("/analogue/").filter(|_| key.starts_with(&prefix)) else {
                continue;
            };
            let order = analogue::Order::from_key(&key[..at + "/analogue/".len()], key)?;
            if order.lowest <= next && order.highest > next {
                let (index, _) = analogue::footer(&object.bytes)?;
                let skip = usize::try_from(&next - &order.lowest)?;
                let ends = skip..index.ends.len();
                let event = |n: usize| object.bytes[index.boundary(n)..index.ends[n]].to_vec();
                some = Some(ends.map(event).collect::<Vec<_>>());
            }
        }
        match some {
            Some(some) => found.extend(some),
            None => return Ok((covers, found)),
        }
    }
}

/// Have a Flow of the leader's, `one`, that has BulkOrders for all its events, which were
/// appended through its follower `two`, and a second marker.
pub(crate) async fn prepare(one: &mut Server, two: &mut Server, recheck: Duration) -> Result<()> {
    for server in [&mut *one, &mut *two] {
        server.settings = hurried(recheck);
    }
    one.start().await?;
    one.commits("first").await?;
    two.start().await?;
    until("a follower", || two.follows()).await?;
    let mut client = two.client().await?;
    let mut last = 0;
    for (n, delta) in DELTAS.into_iter().enumerate() {
        let sent = request(&[("a", last, last, delta)]);
        assert_eq!(client.ask(sent).await?.code(), "ok");
        last += delta.len() as u64;
        until("a BulkOrder", || orders(&two.fake).len() == n + 1).await?;
    }
    let (status, body) = two.commit_covering("a", 2, "second", COVERED).await??;
    anyhow::ensure!(status == 201, "{status} {body}");
    Ok(())
}
/// Check what is left in the bucket once the Flow begins at its second marker.
fn check_left(fake: &Fake) -> Result<()> {
    let markers = markers(fake, "a");
    let blobs: Vec<_> = markers
        .iter()
        .map(|(_, bytes, _)| bytes.as_slice())
        .collect();
    assert_eq!(blobs, [&envbuf::wrap(b"second")?, TOMBSTONE]);
    let (prefix, _) = markers[0].0.rsplit_once('/').unwrap();
    let first = Viewpoint::first();
    let signed = [first.clone(), first.next()].map(|viewpoint| {
        let sign = format!("{prefix}/{}", viewpoint.lexidecimal());
        fake.store().objects.contains_key(&sign)
    });
    assert_eq!(signed, [false, true]);
    let (events, _) = bulk_orders(fake, "a", sent(1..=COVERED))?;
    assert_eq!(events, sent(1..=6));
    assert_eq!(orders(fake).len(), 2);
    Ok(())
}

/// Whichever write the leader is lost at, before or after it lands, another finishes the round.
/// At each of them, whoever has only the bucket can read all that comes after a marker.
#[test]
fn a_round_outlives_its_leaders() -> Result<()> {
    // Whether the leader made that many writes.
    let lose = |write: usize, lands: bool| {
        let mut reached = false;
        with_servers_held_at(&HELD, async |[mut one, mut two, _]| {
            prepare(&mut one, &mut two, PATIENCE * 100).await?;
            let broken = Arc::new(Mutex::new(vec![]));
            let mut count = 0;
            for (server, victim) in [(&one, true), (&two, false)] {
                let (fake, broken) = (server.fake.clone(), broken.clone());
                server.when(move |held| {
                    match readable(&fake, "a") {
                        Ok((covers, found)) if found == sent(covers as u64 + 1..=6) => {}
                        other => broken
                            .lock()
                            .unwrap()
                            .push(format!("{}: {other:?}", held.key)),
                    }
                    count += usize::from(victim && writes(held));
                    match victim && writes(held) && count == write {
                        true => Action::Hold,
                        false => Action::Serve,
                    }
                });
            }
            let (victim, other) = (&mut one, &two);
            let asked = {
                let body = json!({ "flow": "a", "viewpoint": "0x2" }).to_string();
                other.ask(
                    "POST",
                    "/api/v0/compactions",
                    "application/json",
                    body.into(),
                )
            };
            let done = finished(other, "a", "0x2");
            let held = tokio::select! {
                held = victim.next_held() => Some(held),
                done = done => { done?; None }
            };
            if let Some(held) = held {
                reached = true;
                if lands {
                    drop(held.land().await);
                }
                victim.crash();
            }
            // One that was lost with its leader may be asked again.
            let answer = asked.await?;
            if !matches!(&answer, Ok((202, _))) {
                let deadline = Instant::now() + PATIENCE;
                while compact(other, "a", "0x2").await?.0 != 202 {
                    anyhow::ensure!(Instant::now() < deadline, "not accepted");
                    tokio::time::sleep(Duration::from_millis(20)).await;
                }
            }
            finished(other, "a", "0x2").await?;
            assert_eq!(*broken.lock().unwrap(), Vec::<String>::new());
            let fake = other.fake.clone();
            until("signs", || markers(&fake, "a").len() == 2).await?;
            check_left(&fake)
        })
        .with_context(|| format!("write {write}, lands: {lands}"))?;
        Ok::<_, anyhow::Error>(reached)
    };
    // Losing one is noticed only after a while, so all wait at once.
    let lose = &lose;
    std::thread::scope(|scope| {
        let cases = (1..=WRITES + 1).map(|write| {
            let case = scope.spawn(move || Ok((lose(write, false)?, lose(write, true)?)));
            (write, case)
        });
        for (write, case) in cases.collect::<Vec<_>>() {
            let reached: Result<_> = case.join().expect("case panicked");
            match reached? {
                (false, false) => anyhow::ensure!(write > LEAST, "only {write}"),
                _ => anyhow::ensure!(write <= WRITES, "more than {WRITES}"),
            }
        }
        Ok(())
    })
}

/// Only administrators of a Flow may compact it. Its readers may then no longer start before
/// that point, whichever server they ask, and what comes back is deleted.
#[test]
fn a_compacted_flow_goes_on_from_its_marker() -> Result<()> {
    with_servers_held_at(&HELD, async |[mut one, mut two, _]| {
        administered(&mut [&mut one, &mut two]);
        prepare(&mut one, &mut two, PATIENCE * 100).await?;
        let before: Vec<_> = {
            let keys = orders(&one.fake).into_keys();
            let store = one.fake.store();
            keys.map(|key| (key.clone(), store.objects[&key].bytes.clone()))
                .collect()
        };
        let own = std::mem::take(&mut two.key);
        for (relation, expected) in [("writer", 403), ("admin", 202)] {
            let (_, key) =
                create(&one, grants(&[(relation, "flow:a"), ("reader", "flow:a")])).await?;
            two.key = Some(key);
            for (flow, viewpoint, expected) in [("b", "0x1", 403), ("a", "0x2", expected)] {
                let (status, body) = compact(&two, flow, viewpoint).await?;
                assert_eq!(status, expected, "{body}");
            }
            assert_eq!(progress(&two, "b").await?.0, 403);
        }
        assert_eq!(progress(&two, "a").await?.0, 200);
        two.key = own;
        for (flow, viewpoint, status, code) in [
            ("a", "0x3", 422, "viewpoint_too_high"),
            ("a", "0x0", 400, "invalid_request"),
            ("none", "0x1", 404, "flow_not_found"),
        ] {
            let (found, body) = compact(&two, flow, viewpoint).await?;
            assert_eq!((found, &body["error"]), (status, &code.into()), "{body}");
        }
        for server in [&one, &two] {
            finished(server, "a", "0x2").await?;
        }
        until("signs", || check_left(&one.fake).is_ok()).await?;
        for server in [&one, &two] {
            let client = server.client().await?;
            for after in 0..=6 {
                let got = read(&client, "a", after, None).await?;
                let (end, events) = match after < COVERED {
                    true => ("compacted", vec![]),
                    false => ("end", sent(after + 1..=6)),
                };
                assert_eq!(
                    (got.end.as_str(), got.events),
                    (end, events),
                    "after {after}"
                );
                assert_eq!(got.latest, (after >= COVERED).then(|| (6, id(6))));
            }
        }
        // Uploads that a lost server had begun.
        let kept = orders(&one.fake);
        for (key, bytes) in before {
            if !kept.contains_key(&key) {
                one.fake.store().place(key, bytes);
            }
        }
        assert_eq!(orders(&one.fake).len(), kept.len() + 2);
        let (status, body) = two.commit_covering("a", 3, "third", COVERED).await??;
        assert_eq!(status, 201, "{body}");
        until("no late BulkOrders", || orders(&one.fake) == kept).await?;
        Ok(())
    })
}

/// A Flow that has gone quiet is looked at once more, some time after its round.
#[test]
fn a_quiet_flow_is_looked_at_again() -> Result<()> {
    with_servers_held_at(&HELD, async |[mut one, mut two, _]| {
        prepare(&mut one, &mut two, Duration::from_secs(2)).await?;
        let (key, bytes) = {
            let (key, _) = orders(&one.fake).pop_last().context("no BulkOrder")?;
            let bytes = one.fake.store().objects[&key].bytes.clone();
            (key, bytes)
        };
        let (status, body) = compact(&two, "a", "0x2").await?;
        assert_eq!(status, 202, "{body}");
        finished(&two, "a", "0x2").await?;
        assert!(!orders(&one.fake).contains_key(&key));
        one.fake.store().place(key.clone(), bytes);
        // Not at once, or it would miss what arrives later.
        tokio::time::sleep(Duration::from_millis(700)).await;
        assert!(orders(&one.fake).contains_key(&key), "it looked too early");
        until("no late BulkOrder", || {
            !orders(&one.fake).contains_key(&key)
        })
        .await?;
        check_left(&one.fake)
    })
}
