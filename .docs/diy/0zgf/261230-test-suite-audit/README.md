---
prerequisites:
  - 0zg9/261121-durable-test-suites
---

[SKILL]: <../../../skills/basinsync-test-assessment/SKILL.md>
[benchmark]: <benchmark/benchmark.md>
[development]: <../../../development.md>
[diy/0zgd/261226-flow-compaction]: <../../../../docs/diy/0zgd/261226-flow-compaction/README.md>
[neutral-events]: <../../../neutral-events.md>
[quint]: <https://quint-lang.org/>

# Test-suite audit

Find out what the tests, planted bugs, and *Quint*[~][quint] specs show, how deep Apalache looks, and
what they cost. Then make the suites worth ten times more for the time. Show the numbers and
the plan before rebuilding any suite, and remove no test before its owner has seen the list. Draft a
*skill*[~][SKILL] that keeps the suites so.

## What was found

The *measurements*[~][benchmark] have the numbers.

- **Bounded checks stopped before what matters.** Fewer than half of the witnesses, and of the bugs
  planted in the specs, can be reached in as many steps as Apalache had verified. "No violation in 5
  steps" of `leases` said close to nothing: its mutants need up to 50.
- **Induction has no such limit.** If every start satisfies an invariant, and one step from any state
  that satisfies it keeps it, then it holds however long the run. Apalache can check that one
  step from an arbitrary state. `leases` is proven so, and each of its mutants breaks the proof.
- **Half of the time to judge a mutant was its build.** Nearly all can share one.
- **A test that fails without its mutant hid that.** The old runner counted such mutants as caught.
  One server test fails whenever something else keeps the cores busy.
- **The dearest tests spend their time on storage.** The property of
  *compaction*[~][diy/0zgd/261226-flow-compaction] opens, journals, and replays several databases for each
  step, to check a rule about a few numbers. A fixed case of two rounds, which takes a second or two, catches
  five of the 13 bugs that it was the test for.
- **The specs are far from the server.** They show that the protocols are right. Only the replay of a spec's
  traces shows that the server follows one, and four of the 14 have that.

## What this changes

- `scripts/mutants.py` builds the Rust mutants once and chooses one as the program runs, runs each
  test without a mutant first, and skips mutants that a change can't affect.
- `specs/check.py` looks for every witness in one simulation, proves the specs that have an inductive
  invariant, and records in `specs/evidence.json` what passed, so that it isn't repeated until the
  spec changes. `--depths` and `--report` show how far a bound is from what it should reach.
- `scripts/lint_tests.py` refuses evidence of an earlier spec, and a mutant that no longer fits the
  code or names a test that is gone.

## What comes next

In order of what each gives for its cost. Goals are for 16 cores.

| Step | Goal |
| --- | --- |
| Prove `compaction`, `branching`, `branch_leases`, and `kernel` by induction, then `deltaflow` and `follower` | Safety at any depth for the protocols that delete data, in under 5 minutes each; no more deep bounded runs |
| Split decisions from storage, one module at a time | Decision properties run 1,000 cases a second, not one; the database tests keep a few cases that show the rows agree. Decisions take and return plain data, with explicit loops and no I/O, so that they can be proven |
| Replay the traces of `compaction`, `leases`, `branching`, and `kernel` against the server | Every protocol that deletes data is tied to the code |
| Trim the tests that then repeat others | Rust tests under 30 s in all, from 195 s; every test over 1 s is the only one to catch some mutant |
| Bound every server test by events, not by seconds | No test fails beside others |

With these, checking a change should take about a minute, and everything 10 minutes.

A proof covers its spec's model: three nodes, five events, three markers. That is enough for each
planted bug, but no proof of every size.

*Events that any engine can replay*[~][neutral-events] would also make most tests cheaper.
Check with the *development notes*[~][development].
