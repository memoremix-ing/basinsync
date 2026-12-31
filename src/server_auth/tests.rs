//! Keys and grants across servers that share an in-process S3: what is answered is in
//! effect at every one, and what is published takes effect whoever is lost.
use super::*;
use crate::{
    fake_s3::Kind,
    server_role::{
        alpn,
        tests::{Server, stranger, until, with_servers},
    },
    server_rsocket::tests::{Action, PATIENCE, backing_up, request},
};
use axum::body::Body;
use basinsync::follower::{EndpointRecord, Message as Tuple, Request as Forward};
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
        // A client learns that its SETUP was refused only once it goes on. A follower that
        // has yet to hear that a key stopped may take that, but no request.
        let append = async { server.client().await?.ask(probe(flow)).await };
        let append = match append.await {
            Ok(answer) if answer.code() != "unauthenticated" => answer.code().into(),
            _ => "refused".into(),
        };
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

/// Only one of these servers decides, so what is asked of the other crosses between them.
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
            // Flow `a` has its marker already, and other events than those are built on.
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

/// A server that lost the lead unawares, while its last event was under way, neither obeys an
/// administrator nor refuses anyone by grants that have changed since.
#[test]
fn a_pending_event_hides_no_change() -> Result<()> {
    #[derive(Clone, Copy)]
    enum Ask {
        Key,
        Commit,
        Reserve,
    }
    let run = |ask: Ask| {
        with_servers(async |[mut one, mut two, _]| {
            administered(&mut [&mut one, &mut two]);
            // A port that nothing answers: neither hears of the other but through the bucket.
            one.advertise = vec!["127.0.0.1:9".into()];
            two.advertise = one.advertise.clone();
            one.start().await?;
            one.commits("first").await?;
            let admin = grants(&[("admin", "datashed:default")]);
            let (lost, loser) = create(&one, admin).await?;
            let (gained, gainer) = create(&one, json!([])).await?;
            one.hold_events();
            let pending = one.commit("pending");
            let landed = one.held().await.land().await;
            two.start().await?;
            let writer = grants(&[("writer", "flow:new")]);
            for (path, now) in [(&lost, json!([])), (&gained, writer)] {
                let (status, body) = api(&two, "PATCH", path, json!({ "grants": now })).await?;
                assert_eq!(status, 200, "{body}");
            }
            let json = "application/json";
            let (asked, expected) = match ask {
                Ask::Key => {
                    one.key = Some(loser);
                    let path = format!("/api/v0/keys{lost}");
                    (one.ask("GET", &path, json, vec![]), 403)
                }
                Ask::Commit => {
                    one.key = Some(gainer);
                    (one.commit("new"), 201)
                }
                Ask::Reserve => {
                    one.key = Some(gainer);
                    let stage = json!([0, "stage", { "flow": "new", "viewpoint": "0x1" }]);
                    let body = json!({ "retainers": [stage], "nodes": [] }).to_string();
                    let path = "/api/v0/userspace/heap/reserve";
                    (one.ask("POST", path, json, body.into()), 200)
                }
            };
            // It waits for the event under way.
            tokio::time::sleep(Duration::from_millis(200)).await;
            one.serve();
            landed.send(()).ok().context("nobody waits")?;
            assert_eq!(pending.await??.0, 201);
            assert_eq!(asked.await??.0, expected);
            Ok(())
        })
    };
    std::thread::scope(|scope| {
        let runs = [Ask::Key, Ask::Commit, Ask::Reserve].map(|ask| scope.spawn(move || run(ask)));
        runs.into_iter()
            .try_for_each(|run| run.join().expect("a case panicked"))
    })
}

/// Whoever may read some Flow gets URLs for pointers, with no event and nothing said of the nodes. The
/// URLs are those of a reservation, and of no other allocation.
#[test]
fn readers_get_urls_for_pointers_and_no_event() -> Result<()> {
    with_servers(async |[mut one, mut two, _]| {
        administered(&mut [&mut one, &mut two]);
        one.start().await?;
        one.commits("first").await?;
        two.start().await?;
        until("a follower", || two.follows()).await?;
        let post = |server: &Server, path: &str, body: &Value| {
            let path = format!("/api/v0/userspace/heap/{path}");
            server.ask("POST", &path, "application/json", body.to_string().into())
        };
        let node = json!({ "roots": [0], "auth": [0, 0, "0*"], "length": 1, "edges": [] });
        let stage = json!([0, "stage", { "flow": "a", "viewpoint": "0x2" }]);
        let body = json!({ "retainers": [stage], "nodes": [node] });
        let (status, answer) = post(&one, "reserve", &body).await??;
        assert_eq!(status, 200, "{answer}");
        let reserved = &answer["results"]["0"];
        // JSON0 has another `0` before a text that starts with one.
        let wire = (reserved["revision"].as_str()).with_context(|| format!("none: {answer}"))?;
        let revision = wire.strip_prefix('0').unwrap_or(wire);
        let other = "0a5e1b4c-6d2f-4a37-9c81-5b7e3f20d946";
        let pointer = |wire: &str| json!({ "auth": [0, 0, "0*"], "length": 1, "revision": wire });
        let asking = json!({ "nodes": [pointer(wire), pointer(&format!("0{other}"))] });

        let (_, reader) = create(
            &one,
            grants(&[("appender", "flow:a"), ("reader", "flow:b")]),
        )
        .await?;
        let (_, appender) = create(&one, grants(&[("appender", "flow:a")])).await?;
        let place = |answer: &Value, action: &str| {
            let url = answer["actions"][action]["url"].as_str().unwrap();
            url.split('?').next().unwrap().to_owned()
        };
        let mut last = None;
        for server in [&mut one, &mut two] {
            server.key = Some(reader.clone());
            let (status, found) = post(server, "resolve", &asking).await??;
            assert_eq!(status, 200, "{found}");
            for action in ["preview", "read"] {
                let known = place(&found["results"][0], action);
                assert_eq!(known, place(reserved, action));
                // Whether that one exists is for the bucket to say.
                assert_eq!(
                    place(&found["results"][1], action),
                    known.replace(revision, other)
                );
            }
            let now = found["timelines"].clone();
            assert_eq!(
                last.get_or_insert(now.clone()),
                &now,
                "it published an event"
            );
            for malformed in [
                json!({}),
                json!({ "flow": "a", "nodes": [] }),
                json!({ "nodes": [pointer("1")] }),
                json!({ "nodes": [pointer(other)] }),
                json!({ "nodes": [{ "auth": [0, 0, "0*"], "length": 1 }] }),
            ] {
                assert_eq!(post(server, "resolve", &malformed).await??.0, 400);
            }
            for (key, status) in [(Some(appender.clone()), 403), (None, 401)] {
                server.key = key;
                assert_eq!(post(server, "resolve", &asking).await??.0, status);
            }
        }
        Ok(())
    })
}

/// A change is answered only once it is published, and is then never forgotten, though the
/// server is lost before it can answer.
#[test]
fn published_changes_outlive_their_server() -> Result<()> {
    with_servers(async |[mut one, two, _]| {
        administered(&mut [&mut one]);
        one.start().await?;
        let (path, key) = create(&one, json!([])).await?;
        let key = Some(key.as_str());
        let refused = all(403, 403, "forbidden");
        let granted = all(200, 409, "conflict");
        for (lands, now, after) in [
            (false, grants(&[("writer", "flow:a")]), &refused),
            (true, grants(&[("writer", "flow:a")]), &granted),
            (true, json!([]), &refused),
        ] {
            one.key = Some(ADMIN.into());
            one.hold_events();
            let body = json!({ "grants": now }).to_string().into();
            let asked = one.ask("PATCH", &format!("/api/v0/keys{path}"), "", body);
            let held = one.held().await;
            if lands {
                drop(held.land().await);
            }
            assert!(!asked.is_finished(), "answered too early");
            one.crash();
            one.serve();
            one.start().await?;
            assert_eq!(asks(&mut one, key, "a").await?, *after);
        }
        // Another server's event takes the place of its own.
        one.crash();
        one.alone = true;
        one.start().await?;
        one.key = Some(ADMIN.into());
        one.hold_events();
        let body = json!({ "grants": grants(&[("writer", "flow:a")]) });
        let body = body.to_string().into();
        let asked = one.ask("PATCH", &format!("/api/v0/keys{path}"), "", body);
        let held = one.held().await;
        server_rsocket::tests::commit(&two.bucket(), "new").await?;
        held.serve();
        let answered = asked.await?;
        assert!(
            answered.as_ref().is_ok_and(|(status, _)| *status == 503),
            "{answered:?}"
        );
        one.crash();
        one.serve();
        one.start().await?;
        assert_eq!(asks(&mut one, key, "a").await?, refused);
        Ok(())
    })
}

/// Everyone needs a key once there is a change, at every server, and whether or not it has
/// an administrator.
#[test]
fn the_first_change_ends_open_access() -> Result<()> {
    with_servers(async |[mut one, mut two, _]| {
        // Nobody needs a key yet, nor can make one.
        two.start().await?;
        two.commits("open").await?;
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
        one.start().await?;
        one.commits("first").await?;
        two.start().await?;
        until("a follower", || two.follows()).await?;
        let (_, other) = create(&one, json!([])).await?;
        let (path, key) = create(&one, json!([])).await?;
        let granted = json!({ "grants": grants(&[("appender", "datashed:default")]) });
        let (status, body) = api(&one, "PATCH", &path, granted).await?;
        assert_eq!(status, 200, "{body}");
        let check = async |server: &mut Server| -> Result<()> {
            assert_eq!(asks(server, None, "a").await?, all(401, 401, "refused"));
            let key = Some(key.as_str());
            assert_eq!(asks(server, key, "a").await?, all(403, 403, "conflict"));
            let other = Some(other.as_str());
            assert_eq!(asks(server, other, "a").await?, all(403, 403, "forbidden"));
            Ok(())
        };
        check(&mut one).await?;
        check(&mut two).await?;
        one.crash();
        two.crash();
        two.start().await?;
        check(&mut two).await
    })
}

/// Clients without a key that works can make the server neither read what they send, nor
/// keep a connection, nor ask S3 more than one thing at a time.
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
        one.serve();
        one.key = Some("unknown".into());
        if let Ok(client) = one.client().await {
            timeout(PATIENCE, client.socket.closed()).await?.ok();
        }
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
            let connection = follower.connect(address.clone(), &alpn()).await?;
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
        // The two servers' first Flows, and then the change.
        let changed = 3u8;
        let site = Site::new(&one.fake.bucket(&one.name));
        let mut client = one.client().await?;
        let give_up = Instant::now() + PATIENCE;
        for n in 1u64.. {
            let latest = basinsync::epilogue::latest_checkpoint(&site).await?;
            if latest.is_some_and(|latest| latest.milestone > changed.into()) {
                break;
            }
            assert!(Instant::now() < give_up, "no backups");
            one.commits(&format!("f{n}")).await?;
            let flow = format!("f{n}");
            let appended = client.ask(request(&[(&flow, 0, 0, &[1])])).await?;
            assert_eq!(appended.code(), "ok");
        }
        one.crash();
        for milestone in 1..=changed {
            let key = timeline::key(&milestone.into())?;
            assert!(one.fake.store().objects.remove(&key).is_some());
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
