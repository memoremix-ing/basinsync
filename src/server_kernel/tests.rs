//! Compacting the Basin end to end: whole servers that share an in-process S3.
use super::*;
use crate::{
    fake_s3::{Fake, Held, Kind},
    server_auth::tests::{administered, create, grants},
    server_compaction::tests::{self as flows, Answered, sent},
    server_reads::tests::read,
    server_role::tests::{Server, until, with_servers_held_at},
    server_rsocket::tests::{Action, PATIENCE, backing_up, request, settings},
};
use basinsync::{analogue, envbuf, sequence::TOMBSTONE};
use serde_json::{Value, json};
use std::{
    collections::{BTreeMap, BTreeSet},
    sync::Mutex,
    time::Instant,
};

const HELD: [&str; 1] = ["kernelspace/"];
/// The size of a BulkOrder of the Basin's own, which takes some events.
const GATHERED: usize = 500_000;
/// How many writes the leader makes at most from the request on.
const WRITES: usize = 120;
/// Fewer than it makes.
const LEAST: usize = 20;

fn archiving(recheck: Duration) -> Settings {
    let settings = settings();
    Settings {
        archive: analogue::Config {
            target_bytes: GATHERED,
            max_age: Duration::from_millis(100),
        },
        cleanup: server_pipeline::CleanupConfig {
            interval: Duration::from_millis(20),
            recheck,
            ..settings.cleanup
        },
        ..settings
    }
}
async fn compact(server: &Server, milestone: Value) -> Answered {
    let body = json!({ "milestone": milestone }).to_string();
    let path = "/api/v0/compactions/kernel";
    (server.ask("POST", path, "application/json", body.into())).await?
}
async fn progress(server: &Server) -> Answered {
    let path = "/api/v0/compactions/kernel";
    server.ask("GET", path, "", vec![]).await?
}
fn number(value: &Value) -> Result<u64> {
    let wire = value.as_str().and_then(|wire| wire.strip_prefix("0x"));
    Ok(u64::from_str_radix(wire.context("no bigint")?, 16)?)
}
/// Wait until all that was asked for is done, and return through which event.
async fn finished(server: &Server) -> Result<u64> {
    // Another leader may have to take over first.
    let deadline = Instant::now() + PATIENCE * 2;
    loop {
        let (status, body) = progress(server).await?;
        if status == 200 {
            let now = &body["compaction"];
            let through = number(&now["finished"])?;
            if through > 0 && through >= number(&now["requested"])? {
                assert_eq!(now["through"], now["finished"]);
                return Ok(through);
            }
        }
        anyhow::ensure!(Instant::now() < deadline, "{status} {body}");
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
}
/// Have the Flow `a` go on by some events, each in one of the Basin's, and commit as many
/// other Flows.
async fn write(server: &Server, events: std::ops::RangeInclusive<u64>) -> Result<()> {
    let mut client = server.client().await?;
    for n in events {
        let answer = client.ask(request(&[("a", n - 1, n - 1, &[n])])).await?;
        assert_eq!(answer.code(), "ok", "event {n}");
        server.commits(&format!("f{n}")).await?;
    }
    Ok(())
}

/// What the bucket has of the Basin itself.
struct Found {
    /// Which events are there, by Milestone, and whether each still says anything.
    events: BTreeMap<u64, bool>,
    /// The last of them that clients asked for. None after it calls for a BulkOrder.
    asked: u64,
    /// What each backup covers, unless its root is a tombstone, latest first.
    backups: Vec<Option<u64>>,
    /// The nodes that these name, and all that there are.
    named: Vec<BTreeSet<String>>,
    nodes: BTreeSet<String>,
    signs: usize,
    /// The first event of each BulkOrder, and the one after its last.
    orders: Vec<(u64, u64)>,
}
fn find(fake: &Fake) -> Result<Found> {
    let store = fake.store();
    let under = |prefix: &'static str| {
        let objects = store.objects.iter();
        objects.filter(move |(key, _)| key.starts_with(prefix))
    };
    let mut found = Found {
        events: BTreeMap::new(),
        asked: 0,
        backups: vec![],
        named: vec![],
        nodes: BTreeSet::new(),
        signs: 0,
        orders: vec![],
    };
    for (key, object) in under("kernelspace/basin/timeline/") {
        let milestone: u64 = timeline::from_key(key)?.try_into()?;
        let says = object.bytes != TOMBSTONE;
        if says && !event::decode_entry(&object.bytes)?.commands.is_empty() {
            found.asked = found.asked.max(milestone);
        }
        found.events.insert(milestone, says);
    }
    for (_, object) in under("kernelspace/basin/epilogue/") {
        if object.bytes == TOMBSTONE {
            found.backups.push(None);
        } else if object.bytes.len() == 16 {
            found.signs += 1;
        } else {
            let root = envbuf::message(&object.bytes)?;
            let graph = basinsync::kernel::Graph::decode(root)?;
            found.backups.push(Some(graph.milestone.parse()?));
            let nodes = graph.nodes().map(|node| node.id.clone());
            found.named.push(nodes.collect());
        }
    }
    for (key, _) in under("kernelspace/basin/heap/") {
        let node = key.rsplit_once('/').context("no revision")?.0;
        let node = node.split_once("n-").context("no node")?.1;
        found.nodes.insert(format!("n-{node}"));
    }
    for (key, _) in under("kernelspace/basin/analogue/") {
        let order = analogue::Order::from_key(analogue::PREFIX, key)?;
        let ends = (order.lowest.try_into()?, order.highest.try_into()?);
        found.orders.push(ends);
    }
    Ok(found)
}
impl Found {
    fn tail(&self) -> u64 {
        self.events.keys().last().copied().unwrap_or(0)
    }
    /// Check that whoever has only the bucket can recover all that is published.
    fn recoverable(&self) -> Result<()> {
        let covered = self.backups.iter().flatten().next().copied().unwrap_or(0);
        if let Some(nodes) = self.named.first() {
            anyhow::ensure!(nodes.is_subset(&self.nodes), "a node is gone");
        }
        for milestone in covered + 1..=self.tail() {
            let says = self.events.get(&milestone) == Some(&true);
            anyhow::ensure!(says, "event {milestone} is gone, after {covered}");
        }
        Ok(())
    }
    /// Check that nothing is left that only an older start would need, and nothing else gone.
    fn compacted(&self, through: u64) {
        let events: BTreeMap<_, _> = (1..=self.tail()).map(|m| (m, m > through)).collect();
        assert_eq!(self.events, events);
        let mut kept = self.backups.iter().take_while(|backup| backup.is_some());
        assert_eq!(kept.clone().last(), Some(&Some(through)));
        let kept = kept.by_ref().count();
        assert!(self.backups[kept..].iter().all(Option::is_none));
        assert_eq!(self.signs, kept);
        let named = self.named.iter().flatten().cloned().collect();
        assert_eq!(self.nodes, named);
        assert!(self.orders.iter().all(|(lowest, _)| *lowest > through));
    }
}
fn site(server: &Server) -> Site {
    Site::new(&server.fake.bucket(&server.name))
}

/// The Basin goes on from a backup that covers what was asked for, with no periodic ones; so does whoever starts then, and whoever has fallen behind. Its Flows are as before.
#[test]
fn a_compacted_basin_goes_on_from_a_backup() -> Result<()> {
    with_servers_held_at(&HELD, async |[mut one, mut two, mut three]| {
        administered(&mut [&mut one, &mut two, &mut three]);
        for server in [&mut one, &mut two, &mut three] {
            server.settings = archiving(PATIENCE * 100);
        }
        one.start().await?;
        one.commits("first").await?;
        two.start().await?;
        until("a follower", || two.follows()).await?;
        write(&two, 1..=6).await?;

        let own = two.key.clone();
        let (_, key) = create(&one, grants(&[("admin", "flow:a"), ("writer", DATASHED)])).await?;
        two.key = Some(key);
        assert_eq!(compact(&two, json!("0x1")).await?.0, 403);
        assert_eq!(progress(&two).await?.0, 403);
        two.key = own;
        let (code, body) = progress(&two).await?;
        let none = json!({ "requested": "0x0", "through": "0x0", "finished": "0x0" });
        assert_eq!((code, &body["compaction"]), (200, &none));
        let tail = find(&two.fake)?.tail();
        let (code, body) = compact(&two, json!("0xffff")).await?;
        assert_eq!((code, &body["error"]), (422, &json!("milestone_too_high")));
        assert!(number(&body["latest"])? >= tail);
        assert_eq!(compact(&two, json!(4)).await?.0, 400);
        let mut state = timeline::recover(&site(&three)).await?;

        let mut last = 6;
        // In the middle, at the last backup's end and one past it, and all there is, even if
        // that is only what compacting it added. After each, that much more is written.
        for (ask, more) in [
            (Some(4), 3),
            (None, 0),
            (None, 3),
            (Some(0), 3),
            (Some(1), 3),
            (None, 3),
        ] {
            let done = find(&two.fake)?;
            let end = done.backups.first().copied().flatten().unwrap_or(4);
            let milestone = match ask {
                None => Value::Null,
                Some(4) => json!("0x4"),
                Some(more) => json!(format!("{:#x}", end + more)),
            };
            let asked = if ask.is_none() { done.tail() } else { 0 };
            let (code, body) = compact(&two, milestone.clone()).await?;
            assert_eq!(code, 202, "{body}");
            let requested = number(&body["compaction"]["requested"])?;
            assert!(requested >= asked, "{body}");
            let through = finished(&two).await?;
            until("no backup under way", || {
                let found = find(&two.fake).unwrap();
                found.signs == found.backups.iter().flatten().count()
            })
            .await?;
            let found = find(&two.fake)?;
            found.recoverable()?;
            found.compacted(through);
            // Asking for less again changes nothing.
            let (code, again) = compact(&one, json!("0x1")).await?;
            assert_eq!(
                (code, number(&again["compaction"]["through"])?),
                (202, through)
            );
            assert_eq!(number(&again["compaction"]["requested"])?, requested);
            write(&one, last + 1..=last + more).await?;
            last += more;
        }

        let site = site(&three);
        // Backups may still be under way.
        let deadline = Instant::now() + PATIENCE;
        loop {
            timeline::refresh_if_advanced(&site, &mut state).await?;
            let recovered = timeline::recover(&site).await?;
            if state.prefix() == recovered.prefix() {
                break;
            }
            anyhow::ensure!(Instant::now() < deadline, "different states");
        }
        two.crash();
        three.start().await?;
        until("a follower", || three.follows()).await?;
        one.stop().await?;
        until("a leader", || three.leads()).await?;
        write(&three, last + 1..=last + 2).await?;
        let client = three.client().await?;
        assert_eq!(
            read(&client, "a", 0, None).await?.events,
            sent(1..=last + 2)
        );
        for flow in ["first", "f1", "f7"] {
            let (code, body) = three.status(flow).await??;
            assert_eq!((code, &body["latest"]["viewpoint"]), (200, &json!("0x1")));
        }
        // Its archive goes on after what is compacted.
        let through = finished(&three).await?;
        until("a whole archive", || {
            let found = find(&three.fake).unwrap();
            let mut next = through + 1;
            for (lowest, highest) in found.orders.iter().rev() {
                if *lowest == next {
                    next = *highest;
                }
            }
            next > found.asked
        })
        .await?;
        let found = find(&three.fake)?;
        assert!(found.orders.iter().all(|(lowest, _)| *lowest > through));
        Ok(())
    })
}

/// Serve what is held, and all that comes.
async fn release(server: &mut Server) {
    server.serve();
    let late = Duration::from_millis(100);
    while let Ok(held) = tokio::time::timeout(late, server.next_held()).await {
        held.serve();
    }
}
fn writes(held: &Held) -> bool {
    !matches!(held.kind, Kind::Head | Kind::Get)
}

/// Whichever write a leader is lost at, before or after it lands, another finishes the round,
/// and whoever has only the bucket can recover everything at any time.
#[test]
fn a_kernel_round_outlives_its_leaders() -> Result<()> {
    // Whether the leader made that many writes.
    let lose = |write_at: usize, lands: bool| {
        let mut reached = false;
        with_servers_held_at(&HELD, async |[mut one, mut two, _]| {
            for server in [&mut one, &mut two] {
                server.settings = archiving(PATIENCE * 100);
            }
            one.start().await?;
            write(&one, 1..=1).await?;
            two.start().await?;
            until("a follower", || two.follows()).await?;
            write(&two, 2..=2).await?;
            // One round before, so that there is an older backup.
            assert_eq!(compact(&two, json!("0x1")).await?.0, 202);
            finished(&two).await?;
            write(&two, 3..=4).await?;
            let broken = Arc::new(Mutex::new(vec![]));
            let mut count = 0;
            for (server, victim) in [(&one, true), (&two, false)] {
                let (fake, broken) = (server.fake.clone(), broken.clone());
                server.when(move |held| {
                    if writes(held) {
                        let found = find(&fake).and_then(|found| found.recoverable());
                        broken
                            .lock()
                            .unwrap()
                            .extend(found.err().map(|e| e.to_string()));
                    }
                    count += usize::from(victim && writes(held));
                    match victim && writes(held) && count == write_at {
                        true => Action::Hold,
                        false => Action::Serve,
                    }
                });
            }
            let done = async {
                let deadline = Instant::now() + PATIENCE;
                // One that was lost with its leader may be asked again.
                loop {
                    match compact(&two, Value::Null).await {
                        Ok((202, _)) => return finished(&two).await,
                        answer => anyhow::ensure!(Instant::now() < deadline, "{answer:?}"),
                    }
                    tokio::time::sleep(Duration::from_millis(20)).await;
                }
            };
            tokio::pin!(done);
            let held = tokio::select! {
                held = one.next_held() => Some(held),
                through = &mut done => { through?; None }
            };
            if let Some(held) = held {
                reached = true;
                if lands {
                    drop(held.land().await);
                }
                one.crash();
                done.await?;
            } else {
                // It goes on writing, so may come to that one now.
                release(&mut one).await;
            }
            // What the lost one had under way is another backup's.
            assert_eq!(compact(&two, Value::Null).await?.0, 202);
            let through = finished(&two).await?;
            assert_eq!(*broken.lock().unwrap(), Vec::<String>::new());
            until("signs", || {
                let found = find(&two.fake).unwrap();
                found.signs == found.backups.iter().flatten().count()
            })
            .await?;
            find(&two.fake)?.compacted(through);
            Ok(())
        })
        .with_context(|| format!("write {write_at}, lands: {lands}"))?;
        Ok::<_, anyhow::Error>(reached)
    };
    let lose = &lose;
    // It is lost at some of the writes, and at each in one way.
    let cases = Mutex::new((1..=WRITES).step_by(3));
    let least = Mutex::new(WRITES);
    let next = || {
        let case = cases.lock().unwrap().next();
        case.filter(|at| at <= &*least.lock().unwrap())
    };
    // Losing one is noticed only after a while, so many wait at once.
    std::thread::scope(|scope| {
        let workers = [(); 32].map(|()| {
            scope.spawn(|| {
                while let Some(at) = next() {
                    if !lose(at, at % 2 == 0)? {
                        let mut least = least.lock().unwrap();
                        *least = at.min(*least);
                    }
                }
                anyhow::Ok(())
            })
        });
        for worker in workers {
            worker.join().expect("case panicked")?;
        }
        anyhow::Ok(())
    })?;
    let least = least.into_inner().unwrap();
    assert!((LEAST..WRITES).contains(&least), "{least}");
    Ok(())
}

/// A leader that stalled before a backup was made can't tell what came of its last event once
/// that is evicted. So it says that, and does not have it done again.
#[test]
fn what_a_stalled_leader_had_under_way_is_not_done_twice() -> Result<()> {
    for delta in [false, true] {
        with_servers_held_at(&HELD, async |[mut one, mut two, _]| {
            // Nothing but what clients ask for is under way at the first.
            two.settings = archiving(PATIENCE * 100);
            // A port that nothing answers.
            one.advertise = vec!["127.0.0.1:9".into()];
            one.start().await?;
            one.commits("first").await?;
            let mut client = one.client().await?;
            assert_eq!(
                client.ask(request(&[("a", 0, 0, &[1])])).await?.code(),
                "ok"
            );
            one.when(move |held| match held.key.starts_with(timeline::PREFIX) {
                true => Action::Hold,
                false => Action::Serve,
            });
            let commit = (!delta).then(|| one.commit("late"));
            if delta {
                client.send(request(&[("a", 1, 1, &[2])])).await?;
            }
            // It looks whether it still leads, and then writes.
            let mut held = one.held().await;
            while held.kind != Kind::PutNew {
                held.serve();
                held = one.held().await;
            }
            // It is stored, but the leader hears of a failure, and tries again.
            held.fail(true);
            let again = one.held().await;
            two.start().await?;
            until("another leader", || two.leads()).await?;
            write(&two, if delta { 3..=4 } else { 2..=3 }).await?;
            assert_eq!(compact(&two, Value::Null).await?.0, 202);
            finished(&two).await?;
            again.serve();
            release(&mut one).await;
            match commit {
                Some(commit) => {
                    let (code, body) = commit.await??;
                    assert_eq!((code, &body["error"]), (503, &json!("stopped")));
                }
                None => {
                    let answer = client.answer().await?.context("no answer")?;
                    assert_eq!(answer.code(), "stopped");
                }
            }
            Ok(())
        })
        .with_context(|| format!("a delta: {delta}"))?;
    }
    Ok(())
}

/// A server that is recovering while what it reads is evicted begins again at the backup.
#[test]
fn an_eviction_during_recovery_is_survived() -> Result<()> {
    for backed_up in [true, false] {
        with_servers_held_at(&HELD, async |[mut one, _, mut three]| {
            one.settings = archiving(PATIENCE * 100);
            one.start().await?;
            write(&one, 1..=3).await?;
            if backed_up {
                // Begin with a backup that is evicted, rather than the first event.
                assert_eq!(compact(&one, json!("0x2")).await?.0, 202);
                finished(&one).await?;
                write(&one, 4..=5).await?;
            }
            // Events are read from either, whichever comes first.
            let prefixes = if backed_up {
                vec!["kernelspace/basin/heap/"]
            } else {
                vec![timeline::PREFIX, analogue::PREFIX]
            };
            three.when(move |held| {
                let read = prefixes.iter().any(|prefix| held.key.starts_with(prefix));
                match held.kind == Kind::Get && read {
                    true => Action::Hold,
                    false => Action::Serve,
                }
            });
            let site = site(&three);
            let recovery = tokio::spawn(async move { timeline::recover(&site).await });
            let held = three.held().await;
            assert_eq!(compact(&one, Value::Null).await?.0, 202);
            finished(&one).await?;
            held.serve();
            release(&mut three).await;
            let state = recovery.await??;
            assert!(u64::try_from(&state.milestone)? <= find(&one.fake)?.tail());
            Ok(())
        })
        .with_context(|| format!("from a backup: {backed_up}"))?;
    }
    Ok(())
}

/// Nothing is evicted for a backup that can't be read. What a lost server still uploads is
/// found by the last look.
#[test]
fn a_damaged_backup_is_passed_over() -> Result<()> {
    with_servers_held_at(&HELD, async |[mut one, _, _]| {
        one.settings = Settings {
            backup_interval: Duration::from_millis(10),
            ..archiving(Duration::from_secs(1))
        };
        one.start().await?;
        write(&one, 1..=4).await?;
        let whole = |found: &Found| {
            found.signs > 0 && found.signs == found.backups.len() && !found.orders.is_empty()
        };
        until("backups", || whole(&find(&one.fake).unwrap())).await?;
        one.stop().await?;
        let found = find(&one.fake)?;
        let last = found.backups[0].context("no backup")?;
        let archive: Vec<_> = {
            let mut store = one.fake.store();
            let damaged = found.named[0].first().context("no node")?;
            for (key, object) in &mut store.objects {
                if key.contains(damaged.as_str()) {
                    object.bytes[100] ^= 1;
                }
            }
            // An upload or a copy of any of these may still be under way.
            let late = |key: &str| key.starts_with(analogue::PREFIX) || key.contains(damaged);
            let kept = store.objects.iter().filter(|(key, _)| late(key));
            kept.map(|(key, object)| (key.clone(), object.bytes.clone()))
                .collect()
        };
        let images = archive.iter().map(|(key, _)| key.clone());
        let images: BTreeSet<_> =
            (images.filter(|key| !key.starts_with(analogue::PREFIX))).collect();
        assert!(!images.is_empty());
        // Those come once the round has deleted all of these, and before the last look.
        let mut left = images.clone();
        one.when(move |held| {
            if held.kind == Kind::Other {
                left.remove(&held.key);
            }
            match left.is_empty() && held.kind == Kind::PutNew {
                true => Action::Hold,
                false => Action::Serve,
            }
        });
        one.settings.backup_interval = Duration::ZERO;
        one.start().await?;
        let asked = json!(format!("{last:#x}"));
        assert_eq!(compact(&one, asked).await?.0, 202);
        // That takes a whole round, as `finished` does.
        let held = tokio::time::timeout(PATIENCE * 2, one.next_held()).await?;
        for (key, bytes) in archive {
            one.fake.store().place(key, bytes);
        }
        one.serve();
        held.serve();
        let through = finished(&one).await?;
        assert!(through > last);
        until("nothing late", || {
            let found = find(&one.fake).unwrap();
            let store = one.fake.store();
            found.orders.iter().all(|(lowest, _)| *lowest > through)
                && !images.iter().any(|key| store.objects.contains_key(key))
        })
        .await?;
        let found = find(&one.fake)?;
        found.recoverable()?;
        found.compacted(through);
        Ok(())
    })
}

/// A server whose rows are no longer those of the Timeline stops before it backs them up. One
/// that starts again has them right.
#[test]
fn a_server_with_damaged_rows_backs_nothing_up() -> Result<()> {
    // A wrong name can still be read.
    stops_once_damaged(true)
}
/// The same when it can't even read which backups there are.
#[test]
fn a_server_with_unreadable_rows_backs_nothing_up() -> Result<()> {
    stops_once_damaged(false)
}
fn stops_once_damaged(readable: bool) -> Result<()> {
    if basinsync::engine::Kind::chosen()?
        .format()
        .starts_with("redb")
    {
        // It has all of so small a file in memory, and wouldn't see the damage.
        return Ok(());
    }
    // Servers of other tests have files in the same folder.
    let flow = format!("damaged-{}", uuid::Uuid::new_v4());
    with_servers_held_at(&HELD, async |[mut one, _, _]| {
        one.start_with(backing_up()).await?;
        one.commits(&flow).await?;
        // The second backup has the root of the first.
        let covered = |found: Found| found.backups.first() >= Some(&Some(found.asked));
        let mut named = flow.clone();
        for n in 1..=2 {
            write(&one, n..=n).await?;
            until("backups", || covered(find(&one.fake).unwrap())).await?;
            if !readable && n == 1 {
                named = latest_root(&one.fake)?;
            }
        }
        // One that starts has all that its backup has in its file.
        one.crash();
        if readable {
            one.settings.backup_interval = Duration::ZERO;
        }
        one.start().await?;
        assert!(damage(&named)? > 0, "no file has the row");
        // It has the file's pages in memory too, until it has put more events there.
        let mut written = Ok(());
        for n in 0..32 {
            written = written.and(one.commits(&format!("g{n}")).await);
        }
        let before = find(&one.fake)?.backups;
        // It backs up once something asks for that, or may have stopped by now.
        let asked = compact(&one, Value::Null).await;
        assert!(!readable || written.is_ok() && asked?.0 == 202);
        let mut failure = one.process().running.failure.clone();
        let failed = failure.wait_for(|failed| *failed);
        tokio::time::timeout(PATIENCE, failed).await??;
        assert!(!readable || find(&one.fake)?.backups == before);
        let error = one.stop().await.unwrap_err();
        assert!(error.is::<timeline::Damaged>(), "{error:#}");
        one.start().await?;
        assert_eq!(compact(&one, Value::Null).await?.0, 202);
        finished(&one).await?;
        find(&one.fake)?.recoverable()
    })
}
/// The checksum of the latest backup's root.
fn latest_root(fake: &Fake) -> Result<String> {
    let store = fake.store();
    let mut roots = store.objects.iter().filter(|(key, object)| {
        key.starts_with("kernelspace/basin/epilogue/")
            && object.bytes != TOMBSTONE
            && object.bytes.len() != 16
    });
    let (_, root) = roots.next().context("no backup")?;
    Ok(basinsync::event::digest(envbuf::message(&root.bytes)?))
}
/// Change this text wherever a database of these servers has it on disk.
fn damage(text: &str) -> Result<usize> {
    use std::os::unix::fs::FileExt;
    let folder = std::env::var("BASINSYNC_SCRATCH_DIR").unwrap_or(".local/scratch".into());
    let mut count = 0;
    for directory in std::fs::read_dir(folder)? {
        // Other tests delete theirs meanwhile.
        let Ok(files) = std::fs::read_dir(directory?.path()) else {
            continue;
        };
        for file in files.flatten() {
            let mut options = std::fs::OpenOptions::new();
            let Ok(file) = options.read(true).write(true).open(file.path()) else {
                continue;
            };
            // Each part also has the start of the next, for what lies across their border.
            let mut part = vec![0; (1 << 16) + text.len() - 1];
            for start in (0..file.metadata()?.len()).step_by(1 << 16) {
                let mut read = 0;
                while read < part.len() {
                    match file.read_at(&mut part[read..], start + read as u64)? {
                        0 => break,
                        more => read += more,
                    }
                }
                let windows = part[..read].windows(text.len()).enumerate();
                for (at, _) in windows.filter(|(_, window)| *window == text.as_bytes()) {
                    file.write_all_at(b"D", start + at as u64)?;
                    count += 1;
                }
            }
        }
    }
    Ok(count)
}

/// Once a Flow and then the Basin are compacted, no object has anything of what the
/// Flow no longer has.
#[test]
fn what_every_compaction_has_passed_is_nowhere() -> Result<()> {
    with_servers_held_at(&HELD, async |[mut one, mut two, _]| {
        flows::prepare(&mut one, &mut two, PATIENCE * 100).await?;
        let (code, body) = two.commit_covering("a", 3, "third", 5).await??;
        assert_eq!(code, 201, "{body}");
        let secrets = [b"second".to_vec(), crate::server_rsocket::tests::event(4)];
        let found = |fake: &Fake| {
            let store = fake.store();
            let has = |secret: &Vec<u8>| {
                let mut objects = store.objects.values();
                objects.any(|object| object.bytes.windows(secret.len()).any(|w| w == secret))
            };
            secrets.each_ref().map(has)
        };
        assert_eq!(found(&one.fake), [true; 2]);
        assert_eq!(flows::compact(&two, "a", "0x3").await?.0, 202);
        flows::finished(&two, "a", "0x3").await?;
        assert_eq!(found(&one.fake), [true; 2]);
        assert_eq!(compact(&two, Value::Null).await?.0, 202);
        finished(&two).await?;
        assert_eq!(found(&one.fake), [false; 2]);
        Ok(())
    })
}
