//! Branches end to end: whole servers that share an in-process S3.
use super::*;
use crate::{
    server_auth::tests::{administered, create, grants},
    server_compaction::tests::{Answered, HELD, compact, finished, prepare, progress, sent},
    server_reads::tests::{read, read_at},
    server_role::tests::{Server, until, with_servers_held_at},
    server_rsocket::tests::{PATIENCE, STRENGTH, event, orders, request, request_at},
};
use basinsync::analogue;
use serde_json::{Value, json};
use std::time::Instant;

async fn api(server: &Server, method: &str, path: &str, body: Value) -> Answered {
    let body = if body.is_null() {
        vec![]
    } else {
        body.to_string().into()
    };
    let path = format!("/api/v0{path}");
    server.ask(method, &path, "application/json", body).await?
}
async fn get(server: &Server, path: &str) -> Answered {
    api(server, "GET", path, Value::Null).await
}
async fn branch(server: &Server, destination: &str, source: &str, milestone: Value) -> Answered {
    let body = json!({ "destination": destination, "source": source, "milestone": milestone });
    api(server, "POST", "/branches", body).await
}
fn origin(source: &str, milestone: &str, base: Option<&str>) -> Value {
    json!({ "source": source, "milestone": milestone, "base": base })
}
async fn status(server: &Server, flow: &str) -> Result<Value> {
    let (status, body) = server.status(flow).await??;
    anyhow::ensure!(status == 200, "{status} {body}");
    Ok(body)
}
async fn commits(server: &Server, flow: &str, viewpoint: u64, covers: u64) -> Result<()> {
    let (status, body) = server
        .commit_covering(flow, viewpoint, "marker", covers)
        .await??;
    anyhow::ensure!(status == 201, "{status} {body}");
    Ok(())
}
/// Wait until a compaction is finished but for some ranges that branches need.
async fn keeps(server: &Server, flow: &str, viewpoint: &str, kept: u64) -> Result<()> {
    let expected = json!({ "requested": viewpoint, "viewpoint": viewpoint, "finished": viewpoint, "kept": kept });
    let deadline = Instant::now() + PATIENCE;
    loop {
        finished(server, flow, viewpoint).await?;
        let (_, body) = progress(server, flow).await?;
        if body["compaction"] == expected {
            return Ok(());
        }
        anyhow::ensure!(Instant::now() < deadline, "{body}");
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
}
/// The first and last event of each BulkOrder of a Flow's.
fn archived(server: &Server, flow: &str) -> Vec<(u64, u64)> {
    let ends = |key: String| {
        let at = key.find("/analogue/").unwrap() + "/analogue/".len();
        let order = analogue::Order::from_key(&key[..at], &key).unwrap();
        let end = |milestone: BigUint| u64::try_from(milestone).unwrap();
        (end(order.lowest), end(order.highest) - 1)
    };
    let keys = orders(&server.fake).into_keys();
    let keys = keys.filter(|key| key.contains(&format!("/{flow}/")));
    let mut found: Vec<_> = keys.map(ends).collect();
    found.sort_unstable();
    found
}

/// A branch goes on at once from inside its source's history. What it needs of that stays,
/// and nothing else does, however far the source is compacted, until the branch has a
/// marker, whoever leads.
#[test]
fn a_branch_keeps_what_it_needs_until_its_first_marker() -> Result<()> {
    with_servers_held_at(&HELD, async |[mut one, mut two, _]| {
        prepare(&mut one, &mut two, PATIENCE * 100).await?;
        let (code, body) = branch(&two, "D", "a", json!("0x5")).await?;
        let from = origin("a", "0x5", Some("0x2"));
        assert_eq!((code, &body["origin"]), (201, &from), "{body}");
        let mut client = two.client().await?;
        let more = client.ask(request(&[("a", 6, 6, &[7, 8])])).await?;
        assert_eq!(more.code(), "ok");
        commits(&two, "a", 3, 6).await?;
        commits(&two, "a", 4, 7).await?;
        for server in [&one, &two] {
            let body = status(server, "d").await?;
            assert_eq!((&body["latest"], &body["origin"]), (&Value::Null, &from));
            let (code, body) = get(server, "/epilogue/marker?flow=a&viewpoint=0x2").await?;
            assert_eq!(code, 200, "{body}");
            let marker = &body["marker"];
            assert_eq!(
                (&marker["viewpoint"], &marker["covers"]),
                (&json!("0x2"), &json!("0x3"))
            );
            assert!(marker["url"].is_string());
            for place in [
                "flow=a&viewpoint=0x5",
                "flow=d&viewpoint=0x1",
                "flow=a&viewpoint=0x0",
            ] {
                let (code, body) = get(server, &format!("/epilogue/marker?{place}")).await?;
                assert_eq!((code, &body["error"]), (404, &json!("marker_not_found")));
            }
        }
        assert_eq!(status(&one, "a").await?["origin"], Value::Null);

        let (late, bytes) = {
            let (key, _) = orders(&two.fake).pop_last().context("no BulkOrder")?;
            let bytes = two.fake.store().objects[&key].bytes.clone();
            (key, bytes)
        };
        assert_eq!(compact(&two, "a", "0x4").await?.0, 202);
        keeps(&two, "a", "0x4", 1).await?;
        for (viewpoint, expected) in [("0x1", 404), ("0x2", 200), ("0x3", 404), ("0x4", 200)] {
            let path = format!("/epilogue/marker?flow=a&viewpoint={viewpoint}");
            let (code, body) = get(&two, &path).await?;
            assert_eq!(code, expected, "{viewpoint}: {body}");
            if expected == 404 {
                assert_eq!(body["error"], "compacted");
            }
        }
        // Up to the next marker's, though the branch needs only through event 5.
        let left = [(4, 4), (5, 6), (8, 8)];
        assert_eq!(archived(&two, "a"), left);
        // Whatever comes back goes, and still nothing else does.
        two.fake.store().place(late, bytes);
        assert_ne!(archived(&two, "a"), left);
        commits(&two, "a", 5, 8).await?;
        until("no late BulkOrder", || {
            archived(&two, "a").len() <= left.len()
        })
        .await?;
        assert_eq!(archived(&two, "a"), left);
        for (after, through, end, events) in [
            (2, 5, "compacted", vec![]),
            (3, 5, "end", sent(4..=5)),
            (3, 6, "end", sent(4..=6)),
            (6, 8, "compacted", vec![]),
            (7, 8, "end", sent(8..=8)),
        ] {
            let got = read(&client, "a", after, Some(through)).await?;
            assert_eq!((got.end.as_str(), got.events), (end, events), "{after}");
        }

        // The branch's own events begin at one, and rely on none of its source's leases.
        let first: [(&str, u64, u64, &[u64]); 1] = [("d", 0, 0, &[7, 8])];
        assert_eq!(client.ask(request(&first)).await?.code(), "conflict");
        let above = [STRENGTH, b"\0"].concat();
        assert_eq!(client.ask(request_at(&above, &first)).await?.code(), "ok");
        assert_eq!(
            read_at(&above, &client, "d", 0, None).await?.events,
            [event(7), event(8)]
        );
        // It can be branched without any marker.
        let (code, body) = branch(&two, "e", "d", json!("0x1")).await?;
        assert_eq!(
            (code, &body["origin"]),
            (201, &origin("d", "0x1", Some("0x0"))),
            "{body}"
        );
        // Its first marker is of what it began with.
        for covers in [1, 9] {
            let (code, body) = two.commit_covering("d", 1, "", covers).await??;
            assert_eq!((code, &body["error"]), (422, &json!("covers_too_high")));
            assert_eq!(body["latest"], "0x0");
        }
        one.crash();
        until("a leader", || two.leads()).await?;
        commits(&two, "d", 1, 0).await?;
        // It needs none of its source any more.
        assert_eq!(status(&two, "d").await?["origin"], origin("a", "0x5", None));
        keeps(&two, "a", "0x4", 0).await?;
        until("nothing kept", || archived(&two, "a") == [(8, 8)]).await?;
        let (code, body) = get(&two, "/epilogue/marker?flow=a&viewpoint=0x2").await?;
        assert_eq!((code, &body["error"]), (404, &json!("compacted")));

        // The other goes on needing only its own source.
        commits(&two, "d", 2, 2).await?;
        assert_eq!(compact(&two, "d", "0x2").await?.0, 202);
        keeps(&two, "d", "0x2", 1).await?;
        assert_eq!(archived(&two, "d"), [(1, 2)]);
        commits(&two, "e", 1, 0).await?;
        keeps(&two, "d", "0x2", 0).await?;
        until("nothing kept", || archived(&two, "d").is_empty()).await?;
        let (code, body) = branch(&two, "f", "e", Value::Null).await?;
        assert_eq!(
            (code, &body["origin"]),
            (201, &origin("e", "0x0", Some("0x1"))),
            "{body}"
        );
        Ok(())
    })
}

/// A branch needs all of its grants, and a point in its source that is known and still there.
#[test]
fn a_branch_begins_only_where_its_source_can_be_read() -> Result<()> {
    with_servers_held_at(&HELD, async |[mut one, mut two, _]| {
        administered(&mut [&mut one, &mut two]);
        prepare(&mut one, &mut two, PATIENCE * 100).await?;
        let own = two.key.clone();
        let all = [
            ("reader", "flow:a"),
            ("brancher", "flow:a"),
            ("writer", "flow:c"),
        ];
        for missing in 0..=all.len() {
            let mut some = all.to_vec();
            if missing < all.len() {
                some.remove(missing);
            }
            let (_, key) = create(&one, grants(&some)).await?;
            two.key = Some(key);
            let (code, body) = branch(&two, "c", "a", json!("0x3")).await?;
            assert_eq!(
                code,
                if missing < all.len() { 403 } else { 201 },
                "{missing} {body}"
            );
        }
        assert_eq!(get(&two, "/locks?flow=a").await?.0, 403);
        two.key = own;
        for (destination, source, milestone, code, error) in [
            ("c", "a", json!("0x3"), 409, "flow_exists"),
            ("a", "a", json!("0x3"), 409, "flow_exists"),
            ("d", "none", json!("0x0"), 404, "flow_not_found"),
            ("d", "none", Value::Null, 404, "flow_not_found"),
            ("d", "a", json!("0x7"), 422, "milestone_too_high"),
            ("d", "a", json!(3), 400, "invalid_request"),
        ] {
            let (found, body) = branch(&two, destination, source, milestone).await?;
            assert_eq!((found, &body["error"]), (code, &json!(error)), "{body}");
            if code == 422 {
                assert_eq!(body["latest"], "0x6");
            }
        }
        // The latest there is.
        let (code, body) = branch(&two, "d", "a", Value::Null).await?;
        assert_eq!(
            (code, &body["origin"]),
            (201, &origin("a", "0x6", Some("0x2"))),
            "{body}"
        );
        for flow in ["c", "d"] {
            commits(&two, flow, 1, 0).await?;
        }
        commits(&two, "a", 3, 6).await?;
        assert_eq!(compact(&two, "a", "0x3").await?.0, 202);
        finished(&two, "a", "0x3").await?;
        assert!(!orders(&two.fake).keys().any(|key| key.contains("/a/")));
        for milestone in ["0x0", "0x3", "0x5"] {
            let (code, body) = branch(&two, "e", "a", json!(milestone)).await?;
            assert_eq!((code, &body["error"]), (422, &json!("compacted")), "{body}");
        }
        for (flow, milestone) in [("e", Value::Null), ("f", json!("0x6"))] {
            let (code, body) = branch(&two, flow, "a", milestone).await?;
            assert_eq!(
                (code, &body["origin"]),
                (201, &origin("a", "0x6", Some("0x3"))),
                "{body}"
            );
        }
        Ok(())
    })
}

/// Whoever administers a Flow sees what holds its history. Pages have three each here.
#[test]
fn locks_and_peers_are_listed_in_pages() -> Result<()> {
    with_servers_held_at(&HELD, async |[mut one, mut two, _]| {
        administered(&mut [&mut one, &mut two]);
        prepare(&mut one, &mut two, PATIENCE * 100).await?;
        for flow in ["p1", "p2", "p3", "p4", "00p"] {
            // Text that begins with a zero has another before it.
            let (code, body) = branch(&two, flow, "a", json!("0x3")).await?;
            assert_eq!(code, 201, "{body}");
        }
        for (flow, source) in [("q", "p1"), ("r", "q"), ("s", "q")] {
            let (code, body) = branch(&two, flow, source, Value::Null).await?;
            assert_eq!(
                (code, &body["origin"]),
                (201, &origin(source, "0x0", Some("0x0")))
            );
        }
        let mut pages = vec![];
        let mut path = "/locks?flow=a".to_owned();
        loop {
            let (code, body) = get(&one, &path).await?;
            assert_eq!(code, 200, "{body}");
            let locks = body["locks"].as_array().context("no locks")?.clone();
            assert!(locks.iter().all(|lock| {
                let created = lock["created"].as_str().unwrap();
                lock["base"] == "0x2" && lock["milestone"] == "0x3" && created.contains('T')
            }));
            pages.push(
                locks
                    .iter()
                    .map(|lock| lock["holder"].clone())
                    .collect::<Vec<_>>(),
            );
            let Some(next) = body["next"].as_str() else {
                break;
            };
            path = format!("/locks?flow=a&after={}", next.strip_prefix('0').unwrap());
        }
        let expected = [&["00p", "p1", "p2"][..], &["p3", "p4"]];
        let expected =
            expected.map(|page| page.iter().map(|flow| json!([0, "flow", { "flow": flow }])));
        let expected = expected.map(Iterator::collect::<Vec<_>>);
        assert_eq!(json!(pages), json!(expected));

        for flow in ["p1", "p2", "p4", "00p"] {
            commits(&two, flow, 1, 0).await?;
        }
        for (after, peers, next) in [
            ("", json!(["00p", "p1", "p2"]), json!("p2")),
            ("&after=p2", json!(["p4"]), Value::Null),
        ] {
            let path = format!("/branches/peers?flow=p3{after}");
            let (code, body) = get(&two, &path).await?;
            assert_eq!((code, &body["peers"], &body["next"]), (200, &peers, &next));
        }
        // Nobody hears of those that they may not read.
        let seen = [
            ("reader", "flow:p3"),
            ("reader", "flow:p1"),
            ("reader", "flow:p2"),
        ];
        let (_, key) = create(&one, grants(&seen)).await?;
        two.key = Some(key);
        let (code, body) = get(&two, "/branches/peers?flow=p3").await?;
        assert_eq!(
            (code, &body["peers"], &body["next"]),
            (200, &json!(["p1", "p2"]), &Value::Null)
        );
        assert_eq!(get(&two, "/branches/peers?flow=p4").await?.0, 403);
        Ok(())
    })
}
