# Clean-room rebuild of basinsync in @LANG@

This repository holds only the basinsync documentation in `docs/`. Rebuild
basinsync from that documentation alone, so we can learn whether it is complete
and correct. Start with `docs/README.md`.

The documentation describes a Rust server. Build yours in **@LANG@** instead:
an implementation in a second language shows which requirements live in the
documentation and which only in Rust habits. Treat Rust-specific wording
(crates, `tracing`, type names) as describing behaviour to reproduce in
@LANG@. Record a gap wherever the documentation's behaviour cannot be
reproduced, or cannot be told apart, without Rust.

You work unattended: nobody will answer questions. When the documentation is
ambiguous, silent, or contradictory, make the most reasonable choice, record it
as a gap, and keep going.

## Rules

- `docs/` is the only source of requirements. Do not look for, fetch, or read
  any other basinsync code, repository, issue, or discussion; that would
  invalidate the experiment. Package registries and documentation for your
  tools (@LANG@, Rust, Quint, S3) are fine.
- Do not edit `docs/`. Everything you write lives outside it.
- Write everything in @LANG@ except the Turso bridge below: the HTTP API, the
  protocols, the codecs, S3 access, the oracle CLI, and the tests. No codec
  kit is provided; write the codecs from the documentation.
- `vendor/turso` is the upstream Turso source at the revision the
  documentation pins, provided because GitHub is unreachable. It is a
  third-party dependency, not basinsync code: read it freely and do not edit
  it. Materialize state in Turso as the documentation requires; do not
  substitute another store. The documentation pins Turso's Rust crate
  (`turso_core`) and connection APIs that Turso's own @LANG@ bindings may not
  expose. If they do not, write a thin native bridge in Rust that depends on
  `vendor/turso/core` by path and that @LANG@ loads (@BRIDGE@). Keep the
  bridge to engine work: opening databases, running one transaction, and
  finding the rows that a transaction changed, and pinning and reading
  images. Everything basinsync decides stays in @LANG@. Record in
  `GAPS.md` what forced the bridge and its interface.
- Your build will later be checked against independent tests you cannot see.
  Follow the documentation exactly; do not invent behavior to make things
  "work" without logging the gap that forced it.
- Stored message formats are specified in CDDL (`docs/message-schemas.md` and
  the `cddl` blocks beside each message); check what your server writes against
  them, with a CDDL validator for @LANG@ or the `cddl` crate's command-line
  tool.
- Commit to git often with clear messages. There is no remote; do not add one.

## Deliverables

1. **`GAPS.md`, the primary deliverable.** One entry per gap: an id, the
   documentation file and line(s), the kind (omission, ambiguity,
   contradiction, or error), what is missing or unclear, the assumption you
   made, and what it affects. Also note documentation you found sufficient
   for tricky parts. Keep it current as you work.
2. **Quint specifications** are provided read-only in `vendor/basinsync-specs`
   (`epilogue.qnt`, `timeline.qnt`, `heap.qnt`), following `SPEC-INTERFACE.md`;
   do not write your own. They model the Epilogue, the Basin Timeline, and the
   Heap from the same documentation. Where your reading of the documentation
   disagrees with them, follow the documentation and log the disagreement in
   `GAPS.md`: either may be wrong.
3. **A @LANG@ implementation** of every tutorial (@RUNTIME@), with the
   documented HTTP API, S3 object layout, configuration, shutdown behavior, and
   metrics, runnable against an S3-compatible endpoint such as VersityGW as
   `docs/development.md` describes. That includes Epilogue commits, the Basin
   Timeline, the materialized state in Turso and the rows that events change
   in it, the Heap (shallow and deep, with cleanup, marking, and
   promotion), Basin backups and recovery, KernelSpace backup nodes and their
   promotion, the Analogue BulkOrders and accelerated recovery, and
   observability. Earlier rebuilds skipped backups and Analogue and replaced
   Turso; do not. If time runs short, finish in that order and record what
   remains in `STATUS.md`. Where the documentation compares variants
   (benchmarks, bake-offs, or alternative modes behind a setting), implement
   only the one it keeps, usually the default; the others are optional. Note in
   `STATUS.md` which you left out.
4. **Model-based tests** that replay traces of the provided specs (`quint run --mbt
   --out-itf=...`, in the ITF format) against the @LANG@ core, comparing
   state at every step. The `quint-connect` crate is Rust-only; write the
   small driver it would have provided.
5. **`README.md`** explaining how to build, run, and test everything, and what
   is incomplete.
6. **Server configuration** for running your server against any S3 endpoint:
   document in `README.md` the environment variables for the endpoint, bucket,
   region, credentials, and listen address, and the build command that
   produces one executable (a binary, or a launcher script) external test
   suites can start.

## Status and blockers

Keep `STATUS.md` current and commit it with your work: the phase you are in,
what is done, what is next, and anything blocking you. Start each blocking
problem's line with `BLOCKED:` and say what you tried; the people running the
rebuild watch for those lines. If you cannot make further progress, write the
blockers, commit, and stop rather than looping.

## Resources

Usage is metered by the context each call re-reads, and a rebuild runs on a
usage allowance. Keep your own context lean: have subagents read and summarize
large parts of `docs/` and `vendor/` instead of reading them yourself, and run
at most two subagents at a time.

Everything you start shares one memory cap, `$CLEANROOM_MEMORY_MAX`; exceeding
it kills the largest process. Model checkers can consume all of it:

- run one Apalache job at a time, never several in parallel or in
  background helpers;
- wrap each in `timeout` (for example `timeout 900 quint verify ...`),
  start with small bounds (`--max-steps`), and grow them only while runs stay
  well under the cap;
- treat an out-of-memory kill or timeout as a reason to shrink the bound or
  split the harness, and record the bound you settled on.

## Environment

@LANG@ (@TOOLCHAIN@), Rust stable with Cargo, the Quint CLI (`quint`, with
Apalache cached), Java, Node.js, Bun, Go, a C toolchain (`cc`), and VersityGW
v1.11.0 (`versitygw`) are on `PATH`. You run inside a sandbox: you can read and
write this repository and your tool caches, nothing else on the machine.
Network access is limited to the model API, package registries (crates.io,
npm, the Go module proxy), and tool documentation. If something you need is
blocked, record it in `GAPS.md` and work around it.
