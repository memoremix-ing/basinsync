[api-key]: <../docs/glossary/api-key.md>
[basin]: <../docs/glossary/basin.md>
[development]: <../docs/development.md>
[flow]: <../docs/glossary/flow.md>
[follower]: <../docs/glossary/follower.md>
[iroh]: <../docs/glossary/iroh.md>
[openfga]: <../docs/glossary/openfga.md>
[rsocket]: <../docs/glossary/rsocket.md>
[turso]: <../docs/glossary/turso.md>

# Repository development

Follow the general *development guide*[~][development]; this page covers this
repository's own build and test layout.

*Turso*[~][turso] is vendored as a git submodule at `vendor/turso`, pinned to a
tested commit after its `v0.9.0-pre.1` tag. Fetch it before building:

```sh
git submodule update --init
```

`scripts/check.sh` runs every check, including the documentation and test-suite
linters (`scripts/lint_tests.py` checks the mechanical rules in `AGENTS.md`)
and `scripts/mutants.py`, which applies each mutant in `tests/mutants.json`
and requires its tests to fail. Codec wire vectors, Flow ID rules, and
object-key prefixes live in `tests/vectors/`; the Rust and TypeScript tests
both read them. Dependencies build optimized in the dev profile. Set
`PROPTEST_CASES` to deepen the slowest property tests.

`specs/` holds the protocols' Quint specs; change a protocol there before the
server. The checks need the Quint CLI (`quint`, 0.33) on `PATH`: `specs/check.py`
checks types, invariants, witnesses, and mutants (about thirteen minutes). Four
drivers replay the specs' traces against this server, comparing state after
every step:

- `src/turso/mbt.rs` runs `specs/heap_server.qnt` against the Heap's Turso
  transactions;
- `src/sequence/mbt.rs` runs `specs/epilogue.qnt` against the sequence writer;
- `src/server_pipeline/mbt.rs` runs `specs/timeline_server.qnt` against the
  commit pipeline and Basin backups, two `Worker`s with promotion off, holding
  the preparer at a test-only gate until each `prepare` and starting each
  backup pass at `backup` (`basinsync::backup::hold`). The spec folds a
  backup's reservation into its `commitkernel` event, so the driver leaves
  reservations out of the Timeline it compares and numbers Milestones as the
  spec does;
- `rsocket/src/connection/mbt.rs` runs `specs/rsocket.qnt` against two of the
  `rsocket/` crate's connections, from each of the spec's starting states.

The Epilogue and Timeline drivers share an in-process S3 (`src/fake_s3.rs`) that holds requests
until the trace's step releases them. A `*_server.qnt` module pins the choices
the server makes deterministically. `BASINSYNC_MBT_TRACES` (default 40)
deepens these runs and `QUINT_SEED` reproduces one; the pipeline's take about
a second a trace.

Commits and deltaflows share the *Basin's*[~][basin] batches: `src/batch.rs` decides each
against those before it, for the leader and for replay. `src/archive.rs` plans and uploads
the BulkOrders of both `src/flow_orders.rs` and `src/kernel/orders.rs`, from the events that
`src/spool.rs` keeps in files beside the databases of `src/turso.rs`, which `src/feeds.rs`
indexes by *Flow*[~][flow] in `recent.turso`.
`src/server_rsocket.rs` serves clients' channels, and `src/server_rsocket/tests.rs` runs
servers and their clients end to end over the same in-process S3. No driver replays
`specs/deltaflow.qnt` yet.

`examples/deltaflow-benchmark.rs` measures deltaflow against that S3 with added latency:

```sh
cargo build --release --bin basinsync --example deltaflow-benchmark
BASINSYNC_SERVER=target/release/basinsync \
  target/release/examples/deltaflow-benchmark latency_ms=30,clients=1,depth=64
```

`drain=1` times a backup of everything once the clients stop, and `restart=1` times recovery;
every run shows the server's peak memory.
`follower=1` measures through a second server that follows the first, and
`takeover=1` or `2` times that server's succession after a kill or a clean stop.
Servers keep their files in `.local/scratch` under the directory it is started in.

*Followers*[~][follower] are in four places: `src/follower.rs` has their messages
and endpoint objects; `src/server_role.rs` runs a server through its terms of
leading and following, over *iroh*[~][iroh]; `src/server_relay.rs` forwards the HTTP
API; and `src/server_rsocket.rs` forwards channels. `src/server_role/tests.rs` runs up to
three whole servers in one process over loopback. No driver replays
`specs/follower.qnt` yet.

Authorization is in two places. `src/auth.rs` has *API keys*[~][api-key], the changes
to them, and decisions, which the pinned `atomicfga-check` crate makes by the
*OpenFGA*[~][openfga] model. Its `Directory` reads one version of `auth.turso` on
disk. `src/server_auth.rs` checks keys at the door and serves both APIs; its tests run whole
servers as `src/server_role/tests.rs` does. `tests/clients/auth-integration.ts` runs
OpenFGA's own client against it. No driver replays `specs/auth.qnt` yet. The
benchmark's `keys=1` turns authorization on, and `changes=20` times changes to it.

## The `rsocket/` crate

*RSocket*[~][rsocket] is a workspace crate of its own, so that its tests, traces,
and proofs build without Turso. `frame` is the codec, `connection` the protocol
without I/O, `socket` its Tokio driver, and `websocket` the transport. Change
`specs/rsocket.qnt` before `connection`.

`rsocket/interop/run.py` runs every client against every server among this
crate, rsocket-java 1.1.5, and rsocket-go, about ten seconds once built. It needs
Java 17 or later, fetches the jars locked in `interop/java/jars.txt` into
`.local/`, and builds Go's peer from `interop/go`, pinned to a commit after its
last release. It names rsocket-go's known defects and fails on anything else.

Kani 0.68 proves the codec in about 90 seconds on five threads;
`scripts/check.sh` leaves it out:

```sh
cargo kani -p basinsync-rsocket -j --output-format terse
```
