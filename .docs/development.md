[development]: <../docs/development.md>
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
checks types, invariants, witnesses, and mutants (about ten minutes). Three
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
  spec does.

The last two share an in-process S3 (`src/fake_s3.rs`) that holds requests
until the trace's step releases them. A `*_server.qnt` module pins the choices
the server makes deterministically. `BASINSYNC_MBT_TRACES` (default 40)
deepens these runs and `QUINT_SEED` reproduces one; the pipeline's take about
a second a trace.
