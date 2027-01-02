//! The server binary, which serves HTTP and WebSockets at one address.
use anyhow::{Context, Result, ensure};
use basinsync::{
    deltaflow::{Append, Position, encode},
    envbuf, epilogue, event,
    follower::Site,
    recovery::{Config, Mode},
    timeline,
};
use basinsync_rsocket::{
    Payload, Setup,
    connection::Limits,
    socket::{NoResponder, Receiver, Sender},
    websocket,
};
use fake_s3::Fake;
use std::{
    collections::BTreeMap,
    process::{Child, Command, ExitStatus, Stdio},
    time::Duration,
};
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    time::{sleep, timeout},
};

#[path = "../src/fake_s3.rs"]
mod fake_s3;

const PATIENCE: Duration = Duration::from_secs(20);

struct Server {
    process: Child,
    address: String,
}
impl Drop for Server {
    fn drop(&mut self) {
        let _ = self.process.kill();
        let _ = self.process.wait();
    }
}

fn free_address() -> Result<String> {
    let listener = std::net::TcpListener::bind("127.0.0.1:0")?;
    Ok(listener.local_addr()?.to_string())
}

impl Server {
    async fn start(fake: &Fake, bucket: &str, environment: &[(&str, &str)]) -> Result<Self> {
        let address = free_address()?;
        let process = Command::new(env!("CARGO_BIN_EXE_basinsync"))
            .envs([
                ("S3_ENDPOINT", fake.endpoint()),
                ("S3_BUCKET", bucket),
                ("AWS_ACCESS_KEY_ID", "test"),
                ("AWS_SECRET_ACCESS_KEY", "test"),
                ("BASINSYNC_LISTEN", &address),
                ("BASINSYNC_BACKUP_INTERVAL_MS", "0"),
            ])
            .envs(environment.iter().copied())
            .stdout(Stdio::null())
            .spawn()?;
        let server = Self { process, address };
        timeout(PATIENCE, async {
            while tokio::net::TcpStream::connect(&server.address)
                .await
                .is_err()
            {
                sleep(Duration::from_millis(20)).await;
            }
        })
        .await
        .context("server not ready")?;
        Ok(server)
    }
    /// Append one event to `flow` after `at`, on a channel that stays open.
    async fn append(&self, at: Position, update: &str) -> Result<(Sender, Receiver)> {
        let append = Append {
            at,
            update: update.into(),
            events: vec![envbuf::nest(&envbuf::wrap(update.as_bytes())?)?],
            ..Default::default()
        };
        let request = encode(&BTreeMap::from([("flow".into(), append)]))?;
        let url = format!("ws://{}/api/v0/rsocket", self.address);
        let limits = Limits::default();
        let socket = websocket::connect(&url, &Setup::default(), limits, NoResponder).await?;
        let (sender, mut receiver) = socket.request_channel(Payload::new(request), 8)?;
        let reply = timeout(PATIENCE, receiver.recv())
            .await
            .context("no answer")?;
        #[derive(serde::Deserialize)]
        struct Reply {
            error: Option<serde_json::Value>,
        }
        let reply: Reply = flexbuffers::from_slice(&reply.context("no reply")??.data)?;
        ensure!(reply.error.is_none(), "{:?}", reply.error);
        Ok((sender, receiver))
    }
    /// The status and text of a page.
    async fn get(&self, path: &str) -> Result<(u16, String)> {
        let mut stream = tokio::net::TcpStream::connect(&self.address).await?;
        let request = format!("GET {path} HTTP/1.1\r\nhost: x\r\nconnection: close\r\n\r\n");
        stream.write_all(request.as_bytes()).await?;
        let mut response = String::new();
        timeout(PATIENCE, stream.read_to_string(&mut response)).await??;
        let status = response.split(' ').nth(1).context("no status")?.parse()?;
        Ok((status, response))
    }
    /// Ask it to stop, as a supervisor would.
    async fn terminate(mut self) -> Result<ExitStatus> {
        let pid = self.process.id().to_string();
        ensure!(
            Command::new("kill")
                .args(["-TERM", &pid])
                .status()?
                .success()
        );
        timeout(PATIENCE, async {
            loop {
                if let Some(status) = self.process.try_wait()? {
                    return Ok(status);
                }
                sleep(Duration::from_millis(20)).await;
            }
        })
        .await
        .context("still running")?
    }
}

/// Create `flow`, as another server would.
async fn seed(site: &Site) -> Result<()> {
    let state = timeline::State::default();
    let prefix = state.prefix();
    let marker = event::Marker {
        leases: None,
        covers: "0".into(),
        context: Default::default(),
        edges: Default::default(),
        verified: Default::default(),
        viewpoint: "1".into(),
        sha384: event::digest(&[]),
        blob: vec![],
    };
    let prepared = state.into_stager().prepare(vec![event::FlowCommand {
        markers: BTreeMap::from([("flow".into(), marker)]),
    }])?;
    prepared.publish(site, &prefix).await?;
    Ok(())
}

/// A connected client neither holds up a graceful stop nor loses what was accepted.
#[test]
fn the_binary_stops_with_clients_connected() -> Result<()> {
    let runtime = tokio::runtime::Runtime::new()?;
    let (fake, gates) = Fake::start(&runtime, &[], &["stops"]);
    let name = &gates["stops"].0;
    runtime.block_on(async {
        let site = Site::new(&fake.bucket(name));
        seed(&site).await?;

        let backing_up = [("BASINSYNC_BACKUP_ON_SHUTDOWN", "true")];
        let server = Server::start(&fake, name, &backing_up).await?;
        let (_sender, mut receiver) = server.append(Position::default(), "first").await?;
        assert!(server.terminate().await?.success());
        assert!(timeout(PATIENCE, receiver.recv()).await?.is_none());

        let server = Server::start(&fake, name, &[]).await?;
        let first = Position {
            milestone: 1u8.into(),
            update: b"first".to_vec(),
        };
        server.append(first, "second").await?;
        // Killed, as it would otherwise go on publishing BulkOrders under the reads below.
        drop(server);

        // The first server backed its event up when it stopped; the second left a tail.
        let backup = epilogue::latest_checkpoint(&site).await?;
        let covered = backup.context("no backup")?.milestone;
        let expected = timeline::recover(&site).await?;
        assert!(covered >= 2u8.into() && covered < expected.milestone);
        let latest = expected.flow("flow")?.context("no Flow")?;
        assert_eq!(latest.at.milestone, 2u8.into());
        for mode in [
            Mode::BulkParallel,
            Mode::RangeParallel,
            Mode::RangePrefetch,
            Mode::Bidirectional,
        ] {
            let config = Config {
                mode,
                ..Config::default()
            };
            let recovered = timeline::recover_with(&site, config).await?;
            assert_eq!(recovered.prefix(), expected.prefix(), "{mode:?}");
        }
        Ok::<_, anyhow::Error>(())
    })?;
    runtime.shutdown_background();
    Ok(())
}

/// Two binaries given endpoints serve as one, and leave no trace of their
/// endpoints once they stop.
#[test]
fn binaries_follow_and_succeed_each_other() -> Result<()> {
    let runtime = tokio::runtime::Runtime::new()?;
    let (fake, gates) = Fake::start(&runtime, &[], &["pair"]);
    let name = &gates["pair"].0;
    runtime.block_on(async {
        seed(&Site::new(&fake.bucket(name))).await?;
        let listed = || -> Vec<String> {
            let store = fake.store();
            let keys = store.objects.keys();
            let keys = keys.filter(|key| key.starts_with("kernelspace/endpoints/"));
            keys.map(ToString::to_string).collect()
        };
        let endpoints = || listed().len();
        // Succession must not need the timeout.
        let environment = [
            ("BASINSYNC_IROH_LISTEN", "127.0.0.1:0"),
            ("BASINSYNC_LEADER_TIMEOUT_MS", "600000"),
        ];
        let one = Server::start(&fake, name, &environment).await?;
        one.append(Position::default(), "first").await?;
        let two = Server::start(&fake, name, &environment).await?;
        let at = |milestone: u8, update: &str| Position {
            milestone: milestone.into(),
            update: update.into(),
        };
        two.append(at(1, "first"), "second").await?;
        let leading = |metrics: &str| {
            let line = "\nbasinsync_leading ";
            let value = metrics
                .split(line)
                .nth(1)
                .and_then(|rest| rest.chars().next());
            value.context("no role")
        };
        for (server, leads) in [(&one, '1'), (&two, '0')] {
            assert_eq!(leading(&server.get("/metrics").await?.1)?, leads);
            assert_eq!(server.get("/health").await?.0, 200);
        }
        assert_eq!(endpoints(), 2);
        assert!(one.terminate().await?.success());
        assert_eq!(endpoints(), 1);
        two.append(at(2, "second"), "third").await?;
        let status = two.get("/api/v0/epilogue/status?flow=flow").await?;
        assert_eq!(status.0, 200);
        assert!(two.terminate().await?.success());
        assert_eq!(endpoints(), 0);

        // One that is killed can't delete its own, so the next beside it does.
        // It may be ready before its own is there.
        let killed = Server::start(&fake, name, &environment).await?;
        let another = async |than: Vec<String>| -> Result<Vec<String>> {
            let found = async {
                loop {
                    let found = listed();
                    if found.len() == 1 && found != than {
                        return found;
                    }
                    sleep(Duration::from_millis(20)).await;
                }
            };
            Ok(timeout(PATIENCE, found).await?)
        };
        let left = another(vec![]).await?;
        drop(killed);
        let next = Server::start(&fake, name, &environment).await?;
        another(left).await?;
        assert!(next.terminate().await?.success());
        assert_eq!(endpoints(), 0);
        Ok::<_, anyhow::Error>(())
    })?;
    runtime.shutdown_background();
    Ok(())
}
