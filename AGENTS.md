[.docs/diy/0zg9/261121-durable-test-suites]: <.docs/diy/0zg9/261121-durable-test-suites/README.md>
[AGENTS]: <docs/AGENTS.md>
[README]: <.docs/README.md>
[SKILL]: <.docs/skills/basinsync-test-assessment/SKILL.md>
[development]: <.docs/development.md>
[docs/turso-state]: <docs/turso-state.md>

# Agent guidance

Write `docs/` by its own *guidance*[~][AGENTS]; repository-specific material
belongs in `.docs/`, as its *README*[~][README] explains. Build and check with
the *development notes*[~][development].

## Databases

Keep every database on disk: on leaders and followers, in recovery, and in tests. Never
open one in memory, nor read a whole one, or a whole backup, into memory. Give each engine
a small cache of a set size. To change or replay one, write only what changes. Turso's
files go through the VFS (`src/engine/turso/cow.rs`). Only edits may wait in memory: those
of events that aren't published yet, and of the latest that are, up to the set numbers
in `src/database.rs`. *Files*[~][docs/turso-state] says what this gives. Tests may read a
whole image into memory to compare it or to copy it to another file, but still open it on
disk.

## Test suites

Keep the test suites tight, focused, and durable; the reasons are in
*Durable test suites*[~][.docs/diy/0zg9/261121-durable-test-suites].

- Assert what `docs/` requires, as contracts, not incidental structure such as
  frame counts, initial counter bytes, or log shapes.
- Prefer a few property-based invariants (round-trips, replay at every prefix,
  recovery equal to genesis replay, atomic rejection) over many examples, but
  keep tests written for specific regressions. Don't weaken properties for
  speed.
- With each new test, add a mutant to `tests/mutants.json`;
  `scripts/mutants.py` shows the test fails when the behavior it guards breaks.
- Weigh what a check shows against its cost with the *test assessment
  skill*[~][SKILL] before adding one, before long or repeated runs, and
  before reporting what one shows.
- `scripts/lint_tests.py` checks the rest: both the Rust and TypeScript tests
  read every shared table in `tests/vectors/`, only `tests/clients/listing.ts`
  LISTs (VersityGW lists incomplete PUTs), proptest case counts honor
  `PROPTEST_CASES`, and every client script is a registered suite, a module,
  a benchmark, or a named tool, keeping experiments out of the default suite.
  It also refuses recorded evidence of a spec that has changed since.
