//! What a server's own upkeep of its Basin does, over an in-process S3.
use super::*;
use crate::{
    server_role::tests::{Server, until, with_servers},
    server_rsocket::tests::{orders, request},
};
use serde_json::{Value, json};

/// Reserve one node with one retainer. The path of its object, or why there is none.
async fn reserve(server: &Server, retainer: Value) -> Result<Result<String, String>> {
    let node = json!({ "roots": [0], "auth": [0, 0, "0*"], "length": 0, "edges": [] });
    let body = json!({ "retainers": [retainer], "nodes": [node] }).to_string();
    let path = "/api/v0/userspace/heap/reserve";
    let asked = server.ask("POST", path, "application/json", body.into());
    let (status, body) = asked.await??;
    anyhow::ensure!(status == 200, "{status} {body}");
    let url = body["results"]["0"]["actions"]["read"]["url"].as_str();
    Ok(match url {
        Some(url) => Ok(url.split('?').next().unwrap().to_owned()),
        None => {
            let refused = body["retainers"]["0"]["code"].as_str();
            let refused = refused.or(body["errors"]["0"]["code"].as_str());
            Err(refused.context("no answer for the node")?.to_owned())
        }
    })
}

/// A commit covers only events that its Flow has, archived or not, and no fewer than the
/// marker before it. It ends no lease.
#[test]
fn a_marker_covers_what_its_flow_has_and_no_less_than_the_one_before() -> Result<()> {
    with_servers(async |[mut one, mut two, _]| {
        one.settings.cleanup.interval = Duration::from_millis(5);
        one.start().await?;
        one.commits("first").await?;
        two.start().await?;
        until("a follower", || two.follows()).await?;
        let lease = json!([0, "lease", { "flow": "a", "strength": "0*" }]);
        let leased = reserve(&one, lease.clone()).await?;
        assert!(leased.is_ok(), "{leased:?}");
        let refused = async |covers: u64, error: &str, latest: &str| -> Result<()> {
            let (status, body) = two.commit_covering("a", 2, "", covers).await??;
            assert_eq!((status, &body["error"]), (422, &json!(error)));
            assert_eq!(body["latest"], latest);
            Ok(())
        };
        refused(1, "covers_too_high", "0x0").await?;
        let mut client = one.client().await?;
        let sent = client.ask(request(&[("a", 0, 0, &[1, 2])])).await?;
        assert_eq!(sent.code(), "ok");
        assert!(orders(&one.fake).is_empty());
        refused(3, "covers_too_high", "0x2").await?;
        let (status, body) = two.commit_covering("a", 2, "", 2).await??;
        assert_eq!(status, 201, "{body}");
        let latest = async |server: &Server| -> Result<Value> {
            let (status, body) = server.status("a").await??;
            anyhow::ensure!(status == 200, "{status} {body}");
            let latest = &body["latest"];
            Ok(json!([latest["viewpoint"], latest["covers"]]))
        };
        assert_eq!(latest(&one).await?, json!(["0x2", "0x2"]));
        two.crash();
        one.crash();
        one.start().await?;
        let (status, body) = one.commit_covering("a", 3, "", 1).await??;
        assert_eq!((status, &body["error"]), (422, &json!("covers_too_low")));
        assert_eq!(body["covers"], "0x2");
        assert_eq!(latest(&one).await?, json!(["0x2", "0x2"]));
        let (status, body) = one.commit_covering("a", 3, "", 2).await??;
        assert_eq!(status, 201, "{body}");
        assert_eq!(latest(&one).await?, json!(["0x3", "0x2"]));
        let committed = one.milestone();
        until("a sweep", || one.milestone() > committed).await?;
        assert_eq!(reserve(&one, lease).await?, leased);
        Ok(())
    })
}

/// Commits and deltaflows that arrive together are decided in that order, and may share an
/// event: a marker covers what came just before it, and not what comes after.
#[test]
fn commits_and_deltas_share_one_order() -> Result<()> {
    with_servers(async |[mut one, _, _]| {
        one.settings.batch_max = 64;
        one.settings.batch_wait = Duration::from_millis(20);
        one.start().await?;
        let before = one.milestone();
        let mut client = one.client().await?;
        // Each is taken before the next is sent.
        let taken = || progress::read(&one.name).taken;
        let mut commits = vec![];
        for n in 1..=4u64 {
            let earlier = taken();
            client.send(request(&[("a", n - 1, n - 1, &[n])])).await?;
            until("the delta", || taken() > earlier).await?;
            for covers in [n + 1, n] {
                let earlier = taken();
                commits.push((n, covers, one.commit_covering("a", n + 1, "", covers)));
                until("the commit", || taken() > earlier).await?;
            }
        }
        for n in 1..=4u64 {
            let answer = client.answer().await?.context("channel ended")?;
            assert_eq!(answer.code(), "ok", "delta {n}");
        }
        for (n, covers, asked) in commits {
            let (status, body) = asked.await??;
            let expected = if covers == n { 201 } else { 422 };
            assert_eq!(status, expected, "{n} covering {covers}: {body}");
        }
        assert!(one.milestone() < before + 8u8, "nothing shared an event");
        Ok(())
    })
}
