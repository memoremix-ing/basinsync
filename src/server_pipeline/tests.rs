//! What a server's own upkeep of its Basin does, over an in-process S3.
use super::*;
use crate::{
    server_jet::tests::{Action, PATIENCE, request},
    server_role::tests::{Server, until, with_servers},
};
use serde_json::{Value, json};
use tokio::time::timeout;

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

/// A commit waits neither for the event that it covers nor for that one's BulkOrder. Once
/// the bucket has the BulkOrder, the leases that it passes end, whichever server looks.
#[test]
fn leases_end_once_a_bulk_order_has_what_a_marker_covers() -> Result<()> {
    with_servers(async |[mut one, _two, _three]| {
        one.settings.cleanup.interval = Duration::from_millis(5);
        one.settings.flow_order_max_age = PATIENCE * 100;
        one.start().await?;
        let weak = json!([0, "lease", { "flow": "a", "strength": "0*" }]);
        let leased = reserve(&one, weak.clone()).await?;
        assert!(leased.is_ok(), "{leased:?}");
        let events = Reservoir::Jet.timeline();
        one.when(move |held| match held.key.starts_with(&events) {
            true => Action::Hold,
            false => Action::Serve,
        });
        let mut client = one.client().await?;
        client.send(request(&[("a", 0, 0, &[1])])).await?;
        let event = one.held().await;
        let (status, body) = one.commit_covering("a", 2, "", Some(1)).await??;
        assert_eq!(status, 201, "{body}");
        let committed = one.milestone();
        assert!(event.serve());
        one.serve();
        assert_eq!(client.answer().await?.context("no answer")?.code(), "ok");
        until("a sweep that waits", || one.milestone() > committed).await?;
        assert_eq!(reserve(&one, weak.clone()).await?, leased);

        one.crash();
        one.settings.flow_order_max_age = Duration::from_millis(10);
        one.start().await?;
        let ended = async {
            while reserve(&one, weak.clone()).await? == leased {
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
            assert_eq!(reserve(&one, weak).await?, Err("lease_too_weak".into()));
            // Its node goes too, so another reservation gets another object.
            let stage = json!([0, "stage", { "flow": "a", "viewpoint": "0x3" }]);
            loop {
                match reserve(&one, stage.clone()).await? {
                    Err(code) if code == "node_freed" => {}
                    other => break Ok::<_, anyhow::Error>(other),
                }
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
        };
        let next = timeout(PATIENCE, ended)
            .await
            .context("the lease did not end")??;
        assert!(next.is_ok() && next != leased, "{next:?}");
        Ok(())
    })
}
