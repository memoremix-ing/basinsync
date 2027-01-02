[api-key]: <../docs/glossary/api-key.md>
[basin]: <../docs/glossary/basin.md>
[basin-backup]: <../docs/basin-backup.md>
[development]: <../docs/development.md>
[flow]: <../docs/glossary/flow.md>
[flow-reads]: <../docs/flow-reads.md>
[follower]: <../docs/glossary/follower.md>
[grant]: <../docs/glossary/grant.md>
[iroh]: <../docs/glossary/iroh.md>
[milestone]: <../docs/glossary/milestone.md>
[openfga]: <../docs/glossary/openfga.md>
[rsocket]: <../docs/glossary/rsocket.md>
[storage-plan]: <storage-plan.md>
[turso]: <../docs/glossary/turso.md>
[turso-state]: <../docs/turso-state.md>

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
and `scripts/mutants.py`, which requires the tests of each mutant in `tests/mutants.json`
to pass without it and fail with it. It builds the mutants of the Rust code once, in a copy under `.local/mutants`,
and skips those caught before that a change can't have affected; `--all` skips none. Codec wire vectors, Flow ID rules, and
object-key prefixes live in `tests/vectors/`; the Rust and TypeScript tests
both read them. Dependencies build optimized in the dev profile. Set
`PROPTEST_CASES` to deepen the slowest property tests.

`specs/` holds the protocols' Quint specs; change a protocol there before the
server. The checks need the Quint CLI (`quint`, 0.33) on `PATH`: `specs/check.py`
checks types, invariants, witnesses, mutants, and the proof of a spec that has one, and records what passed in
`specs/evidence.json`. That takes about 45 minutes from nothing, and nothing for a spec that hasn't changed since. These
drivers replay the specs' traces against this server, comparing state after
every step:

- `src/testing/mbt.rs` runs `specs/heap_server.qnt` against the events that reserve, commit,
  free, and promote;
- `src/sequence/mbt.rs` runs `specs/epilogue.qnt` against the sequence writer;
- `src/server_pipeline/mbt.rs` runs `specs/timeline_server.qnt` against the
  commit pipeline and Basin backups, two `Worker`s with promotion off, holding
  the preparer at a test-only gate until each `prepare` and starting each
  backup pass at `backup` (`basinsync::backup::hold`). The spec folds a
  backup's reservation into its `commitkernel` event, so the driver leaves
  reservations out of the Timeline it compares and numbers Milestones as the
  spec does;
- `src/testing/compaction/mbt/` runs `specs/leases_server.qnt`, `compaction_server.qnt`, and
  `branching_server.qnt` against the events that append, commit, branch, and compact, each
  prepared by one state and replayed by another, and `compaction_server.qnt` also against
  BulkOrders and markers in S3;
- `src/kernel/compaction/mbt.rs` runs `specs/kernel_server.qnt` against two servers that
  publish, back up, compact the Basin, and recover, stopping them between two of their
  requests to S3 where the spec has one wait or crash. It drives the library, not a
  `Worker`, and has them recover from the Timeline alone;
- `rsocket/src/connection/mbt.rs` runs `specs/rsocket.qnt` against two of the
  `rsocket/` crate's connections, from each of the spec's starting states;
- `rsocket/typescript/traces.test.ts` does the same with the TypeScript client's
  `Connection`, which plays both roles there.

The Epilogue, Timeline, and compaction drivers share an in-process S3 (`src/fake_s3.rs`), which can hold requests
until the trace's step releases them. A mutant with `"replay"` in `tests/mutants.json` breaks a rule of a spec, and
both its own test and that replay must catch it. A `*_server.qnt` module pins the choices
the server makes deterministically. `BASINSYNC_MBT_TRACES` (default 10 or 20)
deepens these runs and `QUINT_SEED` reproduces one; the pipeline's take about
a second a trace, and the kernel's two.

At their end the client suites follow each Timeline from its `ingestrows` alone with `tests/clients/rows.ts`, a reader that
shares nothing with the server's, and compare every state that events claim. The library's own tests also count all rows after each event, and
compare that with the state that it claims. A debug build of the server does so once, when it has recovered.

No rule knows how rows are stored, as the *storage plan*[~][storage-plan] has it. Each reads them through `src/store.rs`, and returns what it changes. `src/cleanup.rs` decides what is freed, `src/erasure.rs` what a compaction may release and erase,
`src/promotion.rs` and `src/kernel/promotion.rs` what is marked and promoted, `src/reservation.rs` what may be reserved, `src/commits.rs` what a commit changes, `src/flow_orders/index.rs` which BulkOrders a Flow has, `src/auth.rs` what *keys*[~][api-key] and *grants*[~][grant] there are, `src/rounds.rs` and `src/branching.rs` which rounds and branches there may be, and `src/kernel.rs` and its modules all that the Basin keeps of itself.

Below them, `src/collections.rs` has every collection, and turns rows into *entries*[~][turso-state] and back. `src/database.rs` has the changes that wait in memory until they are
published, over an engine: `src/engine.rs` says what one has to do, and `src/engine/turso.rs`, `redb.rs`, and `sqlite.rs` do it. Each is a Cargo feature, all of them on by default,
and `BASINSYNC_ENGINE` picks `turso`, `redb`, or `sqlite` for a server, a test, or a suite, or else the first that was built in. `src/testing.rs` has what tests need to try rules without events, and the tests of several rules together.
`src/later.rs` has the files that say *what changed since a backup*[~][basin-backup], and `src/backup.rs` decides which ones a backup has.
`recovery-fixture --rows ROOT IMAGE [CHANGES…]` prints every row of a backup, given its root message and its files.

Commits and deltaflows share the *Basin's*[~][basin] batches: `src/batch.rs` decides each
against those before it, for the leader and for replay. `src/archive.rs` plans and uploads
the BulkOrders of both `src/flow_orders.rs` and `src/kernel/orders.rs`, from the events that
`src/spool.rs` keeps in files, which `src/feeds.rs`
indexes by *Flow*[~][flow] in a store of its own.
`src/server_rsocket.rs` serves clients' channels, and `src/server_rsocket/tests.rs` runs
servers and their clients end to end over the same in-process S3. No driver replays
`specs/deltaflow.qnt` yet.

`examples/deltaflow-benchmark.rs` measures deltaflow against that S3 with added latency:

```sh
cargo build --release --bin basinsync --example deltaflow-benchmark
BASINSYNC_SERVER=target/release/basinsync \
  target/release/examples/deltaflow-benchmark latency_ms=30,clients=1,depth=64
```

`tests/clients/engine-benchmark.ts` measures a server against VersityGW, by what it takes to commit, replay, read, back up, and recover.
`BASINSYNC_SERVER` and `BASINSYNC_ENGINE` pick the server and its engine, and `BENCH_SEEDED` how many *Flows*[~][flow] it starts with. The
*storage plan*[~][storage-plan] has what it found.

Of the first benchmark, `drain=1` times a backup of everything once the clients stop, and `restart=1` times recovery;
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
*OpenFGA*[~][openfga] model. Its `Directory` reads one version of their rows. `src/server_auth.rs` checks keys at the door and serves both APIs; its tests run whole
servers as `src/server_role/tests.rs` does. `tests/clients/auth-integration.ts` runs
OpenFGA's own client against it. No driver replays `specs/auth.qnt` yet. The
benchmark's `keys=1` turns authorization on, and `changes=20` times changes to it.

*Reads of Flows*[~][flow-reads] are in two places. `src/flow_reads.rs` has the messages
and turns *Milestones*[~][milestone] into links and feeds, and
`src/server_reads.rs` serves them from the `Edition` that every reader of a published
prefix shares. `tests/clients/reads-integration.ts` reads from a real S3 server with the
TypeScript client. No driver replays `specs/reads.qnt` yet. The benchmark's `tails=N`
follows its clients' *Flows*[~][flow] while they append, and `scans=N` then reads the first *Flow*[~][flow]
that many times over.

## The `rsocket/` crate

*RSocket*[~][rsocket] is a workspace crate of its own, so that its tests, traces,
and proofs build without Turso. `frame` is the codec, `connection` the protocol
without I/O, `socket` its Tokio driver, and `websocket` the transport. Change
`specs/rsocket.qnt` before `connection`.

`rsocket/typescript/` is a client for browsers and Bun, written from the same spec:
`frame` and `connection` are as above, and `socket` runs one over a standard
`WebSocket`. It has no dependencies, and accepts no connections.

`rsocket/interop/run.py` runs every client against every server among this
crate, the TypeScript client, rsocket-java 1.1.5, and rsocket-go, about ten seconds once
built. It needs Bun, Java 17 or later, fetches the jars locked in `interop/java/jars.txt` into
`.local/`, and builds Go's peer from `interop/go`, pinned to a commit after its
last release. It names rsocket-go's known defects and fails on anything else.

Kani 0.68 proves the codec in about 90 seconds on five threads;
`scripts/check.sh` leaves it out:

```sh
cargo kani -p basinsync-rsocket -j --output-format terse
```
