[.docs/diy/0zg9/261121-durable-test-suites]: <.docs/diy/0zg9/261121-durable-test-suites/README.md>
[AGENTS]: <docs/AGENTS.md>
[README]: <.docs/README.md>
[development]: <.docs/development.md>

# Agent guidance

Write `docs/` by its own *guidance*[~][AGENTS]; repository-specific material
belongs in `.docs/`, as its *README*[~][README] explains. Build and check with
the *development notes*[~][development].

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
- `scripts/lint_tests.py` checks the rest: both the Rust and TypeScript tests
  read every shared table in `tests/vectors/`, only `tests/clients/listing.ts`
  LISTs (VersityGW lists incomplete PUTs), proptest case counts honor
  `PROPTEST_CASES`, and every client script is a registered suite, a module,
  a benchmark, or a named tool, keeping experiments out of the default suite.
