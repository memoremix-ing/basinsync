//! Keys and grants across servers that share an in-process S3: what is answered is in
//! effect at every one, and what is journaled takes effect whoever is lost.
use super::*;
use crate::{
    fake_s3::{Held, Kind},
    server_jet::tests::{Action, PATIENCE, backing_up, request},
    server_role::{
        alpn,
        tests::{Server, stranger, until, with_servers},
    },
};
use axum::body::Body;
use basinsync::follower::{EndpointRecord, Request as Forward};
use std::sync::{
    Mutex,
    atomic::{AtomicUsize, Ordering},
};
use tower::ServiceExt;

const ADMIN: &str = "the first administrator of these";
type Answered = Result<(u16, Value)>;

pub(crate) async fn api(server: &Server, method: &str, path: &str, body: Value) -> Answered {
    let target = format!("/api/v0/keys{path}");
    let kind = "application/json";
    server
        .ask(method, &target, kind, body.to_string().into())
        .await?
}
/// Make a key as the administrator, and return its path and itself.
pub(crate) async fn create(server: &Server, grants: Value) -> Result<(String, String)> {
    let fields = json!({ "name": "a key", "grants": grants });
    let (status, body) = api(server, "POST", "", fields).await?;
    anyhow::ensure!(status == 201, "{status} {body}");
    let id = body["key"]["id"].as_str().context("no id")?;
    let id = json0::decode_scalar(id)?;
    let json0::Scalar::Text(id) = id else {
        bail!("{id:?} is no text");
    };
    let secret = body["secret"].as_str().context("no secret")?;
    Ok((format!("/{id}"), secret.into()))
}
pub(crate) fn grants(grants: &[(&str, &str)]) -> Value {
    let grants = grants.iter();
    let grants = grants.map(|(relation, object)| json!({ "relation": relation, "object": object }));
    grants.collect()
}
/// A request that needs the right to append, but is built on what no Flow has.
fn probe(flow: &str) -> Vec<u8> {
    request(&[(flow, 99, 99, &[100])])
}
pub(crate) fn administered(servers: &mut [&mut Server]) {
    for server in servers {
        server.admin = Some(ADMIN);
        server.key = Some(ADMIN.into());
    }
}
/// The status of a status request, that of a commit, and that of a deltaflow on a
/// connection of its own, all by `key` on `flow`, or "refused" if it gets none. Whoever
/// may commit may stage nodes.
async fn asks(server: &mut Server, key: Option<&str>, flow: &str) -> Result<(u16, u16, String)> {
    let before = std::mem::replace(&mut server.key, key.map(Into::into));
    let result = async {
        let status = server.status(flow).await??.0;
        let commit = server.commit(flow).await??.0;
        let stage = json!([0, "stage", { "flow": flow, "viewpoint": "0x1" }]);
        let staged = reserve(server, json!([stage])).await?;
        let expected = if commit == 409 { 200 } else { commit };
        anyhow::ensure!(staged == expected, "commit {commit}, stage {staged}");
        // A client learns that its SETUP was refused only once it goes on.
        let append = async { server.client().await?.ask(probe(flow)).await };
        let append = append.await.map_or("refused".into(), |a| a.code().into());
        Ok((status, commit, append))
    }
    .await;
    server.key = before;
    result
}
async fn reserve(server: &Server, retainers: Value) -> Result<u16> {
    let body = json!({ "retainers": retainers, "nodes": [] }).to_string();
    let path = "/api/v0/userspace/heap/reserve";
    let asked = server.ask("POST", path, "application/json", body.into());
    Ok(asked.await??.0)
}
/// The status of a reservation that leases nodes, and of one that stages them too.
async fn leases(server: &mut Server, key: Option<&str>, flow: &str) -> Result<(u16, u16)> {
    let before = std::mem::replace(&mut server.key, key.map(Into::into));
    let lease = json!([0, "lease", { "flow": flow, "strength": "0*" }]);
    let stage = json!([0, "stage", { "flow": flow, "viewpoint": "0x1" }]);
    let leased = reserve(server, json!([lease])).await;
    let both = reserve(server, json!([lease, stage])).await;
    server.key = before;
    Ok((leased?, both?))
}
fn all(status: u16, commit: u16, append: &str) -> (u16, u16, String) {
    (status, commit, append.into())
}

/// The leader of the Basin and that of the Jet are different servers here, so every
/// change and every request crosses between them.
#[test]
fn an_answered_change_holds_at_every_server() -> Result<()> {
    with_servers(async |[mut one, mut two, _]| {
        administered(&mut [&mut one, &mut two]);
        one.start().await?;
        one.commits("first").await?;
        two.start().await?;
        until("a follower", || two.follows()).await?;
        let mut client = two.client().await?;
        let first = client.ask(request(&[("a", 0, 0, &[1])])).await?;
        assert_eq!(first.code(), "ok");
        let granted = [("writer", "flow:a"), ("appender", "flow:b")];
        let (path, key) = create(&two, grants(&granted)).await?;
        let key = Some(key.as_str());
        for server in [&mut one, &mut two] {
            // Flow `a` has its marker already, and the Jet's event is not the first.
            assert_eq!(asks(server, key, "a").await?, all(200, 409, "conflict"));
            assert_eq!(asks(server, key, "b").await?, all(403, 403, "conflict"));
            assert_eq!(asks(server, key, "c").await?, all(403, 403, "forbidden"));
            // Whoever may append may lease nodes, but one refusal refuses the request.
            for (flow, expected) in [("a", (200, 200)), ("b", (200, 403)), ("c", (403, 403))] {
                assert_eq!(leases(server, key, flow).await?, expected, "{flow}");
            }
            for other in [None, Some("bsk_0"), Some("")] {
                let refused = all(401, 401, "refused");
                assert_eq!(asks(server, other, "a").await?, refused);
            }
            // Only an administrator may ask of keys.
            server.key = key.map(Into::into);
            assert_eq!(api(server, "GET", &path, Value::Null).await?.0, 403);
        }
        let mut open = [one.client().await?, two.client().await?];
        administered(&mut [&mut one, &mut two]);
        let future = "2999-01-01T00:00:00+01:00";
        let steps = [
            (
                json!({ "grants": [] }),
                all(403, 403, "forbidden"),
                "forbidden",
            ),
            (
                json!({ "disabled": true, "grants": grants(&[("writer", "datashed:default")]) }),
                all(401, 401, "refused"),
                "unauthenticated",
            ),
            (
                json!({ "disabled": false, "expires": "2020-01-01T00:00:00Z" }),
                all(401, 401, "refused"),
                "unauthenticated",
            ),
            (
                json!({ "expires": future }),
                all(200, 409, "conflict"),
                "conflict",
            ),
        ];
        for (n, (fields, expected, on_open)) in steps.into_iter().enumerate() {
            let servers = [&mut one, &mut two];
            let (status, body) = api(servers[n % 2], "PATCH", &path, fields).await?;
            assert_eq!(status, 200, "{body}");
            for (server, open) in servers.into_iter().zip(&mut open) {
                assert_eq!(asks(server, key, "a").await?, expected);
                assert_eq!(open.ask(probe("a")).await?.code(), on_open);
            }
        }
        assert_eq!(api(&one, "DELETE", &path, Value::Null).await?.0, 200);
        for (server, open) in [&mut one, &mut two].into_iter().zip(&mut open) {
            assert_eq!(asks(server, key, "a").await?, all(401, 401, "refused"));
            assert_eq!(open.ask(probe("a")).await?.code(), "unauthenticated");
            assert_eq!(api(server, "GET", &path, Value::Null).await?.0, 404);
        }
        Ok(())
    })
}

/// A server that lost the lead unawares may still allow a status by grants since revoked,
/// but shows nothing written after that; and it refuses none by what it has not learned.
#[test]
fn a_status_shows_nothing_newer_than_its_grants() -> Result<()> {
    with_servers(async |[mut one, mut two, _]| {
        administered(&mut [&mut one, &mut two]);
        // A port that nothing answers: neither hears of the other but through the bucket.
        one.advertise = vec!["127.0.0.1:9".into()];
        two.advertise = one.advertise.clone();
        one.start().await?;
        let (lost, loser) = create(&one, grants(&[("reader", "flow:new")])).await?;
        let (gained, gainer) = create(&one, json!([])).await?;
        two.start().await?;
        for (path, now) in [
            (lost, json!([])),
            (gained, grants(&[("reader", "flow:new")])),
        ] {
            let (status, body) = api(&two, "PATCH", &path, json!({ "grants": now })).await?;
            assert_eq!(status, 200, "{body}");
        }
        two.commits("new").await?;

        one.key = Some(loser.clone());
        let (status, body) = one.status("new").await??;
        assert_eq!((status, &body["latest"]), (200, &Value::Null), "{body}");
        one.key = Some(gainer);
        let (status, body) = one.status("new").await??;
        assert!(
            status == 200 && !body["latest"].is_null(),
            "{status} {body}"
        );
        // It has learned of both by now.
        one.key = Some(loser);
        assert_eq!(one.status("new").await??.0, 403);
        Ok(())
    })
}

/// Until the Jet has a change the Basin decides without it, and then never forgets it,
/// though the server is lost at either step.
#[test]
fn journaled_changes_outlive_their_server() -> Result<()> {
    with_servers(async |[mut one, _, _]| {
        administered(&mut [&mut one]);
        one.start().await?;
        let (path, key) = create(&one, json!([])).await?;
        let key = Some(key.as_str());
        let mut client = one.client().await?;
        let first = client.ask(request(&[("a", 0, 0, &[1])])).await?;
        assert_eq!(first.code(), "ok");
        let change = |one: &Server, grants: Value| {
            let body = json!({ "grants": grants }).to_string().into();
            one.ask("PATCH", &format!("/api/v0/keys{path}"), "", body)
        };
        one.hold_events();
        let asked = change(&one, grants(&[("writer", "flow:a")]));
        one.held().await.serve();
        let _jet = one.held().await;
        // The administrator can see it already.
        let pending = api(&one, "GET", &path, Value::Null).await?;
        assert_eq!(pending.1["key"]["grants"], grants(&[("writer", "flow:a")]));
        one.key = key.map(Into::into);
        assert_eq!(one.status("a").await??.0, 403);
        // The administrator is told that it is not yet so.
        assert_eq!(asked.await??.0, 202);
        one.crash();
        one.serve();
        one.start().await?;
        let expected = all(200, 409, "conflict");
        let give_up = Instant::now() + PATIENCE;
        while asks(&mut one, key, "a").await? != expected {
            assert!(Instant::now() < give_up, "the change was lost");
        }

        one.key = Some(ADMIN.into());
        one.hold_events();
        let _asked = change(&one, json!([]));
        one.held().await.serve();
        one.held().await.serve();
        let _confirmation = one.held().await;
        one.key = key.map(Into::into);
        // The Jet may be ahead of the Basin, but never behind.
        let mut client = one.client().await?;
        assert_eq!(client.ask(probe("a")).await?.code(), "forbidden");
        one.crash();
        one.serve();
        one.start().await?;
        let expected = all(403, 403, "forbidden");
        let give_up = Instant::now() + PATIENCE;
        while asks(&mut one, key, "a").await? != expected {
            assert!(Instant::now() < give_up, "the change was lost");
        }
        Ok(())
    })
}

/// Everyone needs a key once there is a change, even at a Jet that can't have that yet.
/// Such a Jet learns every change in the end, though its server is lost meanwhile.
#[test]
fn a_jet_learns_what_it_missed() -> Result<()> {
    with_servers(async |[mut one, mut two, _]| {
        // Nobody needs a key yet, nor can make one.
        two.start().await?;
        assert!(two.commits("open").await.is_ok());
        assert_eq!(
            two.client().await?.ask(probe("a")).await?.code(),
            "conflict"
        );
        let refused = api(&two, "GET", "", Value::Null).await?;
        assert_eq!(
            (refused.0, &refused.1["error"]),
            (403, &json!("auth_disabled"))
        );
        two.crash();

        administered(&mut [&mut one]);
        let unwritten = |held: &Held| {
            let event = held.key.starts_with(&Reservoir::Jet.timeline());
            match event && held.kind == Kind::PutNew {
                true => Action::Hold,
                false => Action::Serve,
            }
        };
        one.when(unwritten);
        one.start().await?;
        let before = one.milestone();
        let fields = json!({ "name": "the first", "grants": [] }).to_string();
        one.ask("POST", "/api/v0/keys", "application/json", fields.into());
        until("a change", || one.milestone() > before).await?;
        one.crash();
        // It matters no more whether there is an administrator.
        one.admin = None;
        one.start().await?;
        assert_eq!(asks(&mut one, None, "a").await?, all(401, 401, "refused"));
        one.crash();
        one.serve();
        one.admin = Some(ADMIN);
        one.start().await?;
        let (_, other) = create(&one, json!([])).await?;
        let (path, key) = create(&one, json!([])).await?;

        // More than are pushed at once.
        one.when(unwritten);
        let names = (0..PUSHED).map(|n| json!({ "name": format!("name {n}") }));
        let granted = json!({ "grants": grants(&[("appender", "datashed:default")]) });
        let path = format!("/api/v0/keys{path}");
        for fields in names.chain([granted]) {
            let before = one.milestone();
            let fields = fields.to_string().into();
            let asked = one.ask("PATCH", &path, "application/json", fields);
            until("a change", || one.milestone() > before).await?;
            asked.abort();
        }
        one.crash();
        one.serve();
        one.key = Some(key.clone());
        one.start().await?;
        let give_up = Instant::now() + PATIENCE;
        while asks(&mut one, Some(&key), "a").await?.2 != "conflict" {
            assert!(Instant::now() < give_up, "the Jet never learned");
        }
        let mut client = one.client().await?;
        let appended = client.ask(request(&[("a", 0, 0, &[1])])).await?;
        assert_eq!(appended.code(), "ok");
        assert_eq!(
            asks(&mut one, Some(&other), "a").await?,
            all(403, 403, "forbidden")
        );
        Ok(())
    })
}

/// Clients without a key that works can make the server neither read what they send nor
/// ask S3 more than one thing at a time.
#[test]
fn unknown_keys_cost_little() -> Result<()> {
    with_servers(async |[mut one, _, _]| {
        administered(&mut [&mut one]);
        one.start().await?;
        one.commits("first").await?;
        let probes = Arc::new(AtomicUsize::new(0));
        let count = probes.clone();
        one.when(move |held| match held.kind {
            Kind::Head => {
                count.fetch_add(1, Ordering::SeqCst);
                Action::Hold
            }
            _ => Action::Serve,
        });
        let read = Arc::new(Mutex::new(false));
        let mut asked = tokio::task::JoinSet::new();
        for n in 0..32 {
            let read = read.clone();
            let body = Body::from_stream(futures_util::stream::poll_fn(move |_| {
                *read.lock().unwrap() = true;
                std::task::Poll::<Option<Result<Bytes, std::io::Error>>>::Pending
            }));
            let request = axum::http::Request::builder()
                .method("PUT")
                .uri("/api/v0/epilogue")
                .header("content-type", "multipart/form-data; boundary=X")
                .header("authorization", format!("Bearer unknown {n}"))
                .body(body)?;
            asked.spawn(one.process().running.router.clone().oneshot(request));
        }
        let first = one.held().await;
        tokio::time::sleep(Duration::from_millis(100)).await;
        assert_eq!(probes.load(Ordering::SeqCst), 1);
        // What has not arrived by now shares the next.
        first.serve();
        one.held().await.serve();
        while let Some(answered) = timeout(PATIENCE, asked.join_next()).await? {
            let response = answered??;
            assert_eq!(response.status(), 401);
            assert_eq!(response.headers()["www-authenticate"], "Bearer");
        }
        assert_eq!(probes.load(Ordering::SeqCst), 2);
        assert!(!*read.lock().unwrap());
        Ok(())
    })
}

/// Whoever can read the bucket can't present its keys, even to a leader as a follower.
#[test]
fn stored_keys_are_no_credentials() -> Result<()> {
    with_servers(async |[mut one, _, _]| {
        administered(&mut [&mut one]);
        one.start().await?;
        let (_, key) = create(&one, grants(&[("reader", "datashed:default")])).await?;
        let key = Presented::new(&key);
        let stored = |text: &str| {
            let store = one.fake.store();
            let mut objects = store.objects.values();
            objects.any(|object| {
                object
                    .bytes
                    .windows(text.len())
                    .any(|w| w == text.as_bytes())
            })
        };
        assert!(stored(key.verifier()) && !stored(key.digest()));

        let (follower, address) = stranger(&one).await?;
        let record = EndpointRecord {
            addresses: vec!["127.0.0.1:9".into()],
        };
        let bucket = one.fake.bucket(&one.name);
        record.write(&bucket, &follower.id().to_string()).await?;
        for (digest, expected) in [(key.digest(), 200), (key.verifier(), 401)] {
            let connection = follower
                .connect(address.clone(), &alpn(Reservoir::Basin))
                .await?;
            let (mut send, mut recv) = connection.open_bi().await?;
            let forward = Tuple::Forward(Forward {
                method: "GET".into(),
                target: "/api/v0/epilogue/status?flow=a".into(),
                content_type: None,
                body: vec![],
                key: Some(Presented::from_digest(digest)?),
            });
            send.write_all(&forward.encode()?).await?;
            let answer = timeout(PATIENCE, Tuple::read(&mut recv)).await??;
            let Some(Tuple::Forwarded(Some(answer))) = answer else {
                bail!("{answer:?}");
            };
            assert_eq!(answer.status, expected);
        }
        Ok(())
    })
}

/// A server that starts from backups has the keys whose Timeline events are gone.
#[test]
fn backups_have_keys() -> Result<()> {
    with_servers(async |[mut one, _, _]| {
        administered(&mut [&mut one]);
        one.settings = backing_up();
        one.start().await?;
        let (_, key) = create(&one, grants(&[("writer", "datashed:default")])).await?;
        // The Basin had two events before the change, and the Jet none.
        let changed = [(Reservoir::Basin, 3u8), (Reservoir::Jet, 1)];
        let bucket = one.fake.bucket(&one.name);
        let mut client = one.client().await?;
        let give_up = Instant::now() + PATIENCE;
        for n in 1u64.. {
            let mut backed_up = true;
            for (half, milestone) in changed {
                let site = Site::new(&bucket, half);
                let latest = basinsync::epilogue::latest_checkpoint(&site).await?;
                backed_up &= latest.is_some_and(|latest| latest.milestone > milestone.into());
            }
            if backed_up {
                break;
            }
            assert!(Instant::now() < give_up, "no backups");
            one.commits(&format!("f{n}")).await?;
            let flow = format!("f{n}");
            let appended = client.ask(request(&[(&flow, 0, 0, &[1])])).await?;
            assert_eq!(appended.code(), "ok");
        }
        one.crash();
        for (half, through) in changed {
            for milestone in 1..=through {
                let key = timeline::key(half, &milestone.into())?;
                assert!(one.fake.store().objects.remove(&key).is_some());
            }
        }
        one.start().await?;
        assert_eq!(
            asks(&mut one, Some(&key), "b").await?,
            all(200, 409, "conflict")
        );
        assert_eq!(asks(&mut one, None, "b").await?, all(401, 401, "refused"));
        Ok(())
    })
}
