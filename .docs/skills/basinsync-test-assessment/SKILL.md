---
name: basinsync-test-assessment
description: Weigh what a test, mutant, spec, or bounded check shows against what it costs. Use before adding or changing one, before a long or repeated run, when one is slow or flaky, and before reporting what a check shows.
---

[benchmark]: <../../diy/0zgf/261230-test-suite-audit/benchmark/benchmark.md>
[diy/0zgf/261230-test-suite-audit]: <../../diy/0zgf/261230-test-suite-audit/README.md>

# Test assessment

The *audit*[~][diy/0zgf/261230-test-suite-audit] that it comes from has the reasons, and its
*measurements*[~][benchmark] the times below, on 16 cores.

## Before adding a check

Answer in order, and stop at the first that says no.

1. **Value.** Which sentence of `docs/` does it hold the server to, and what would a user lose
   if that broke? If neither has an answer, don't add it.
2. **Need.** Plant the bug first, as a mutant, and run the tests that are already there. If one
   fails, the mutant may name that test, and no new one is needed.
3. **Level.** Use the cheapest level in the table that can see the bug. A decision belongs in a
   function that a unit test calls, a rule about any order of steps in a spec, and only what
   lies between processes in a client suite.
4. **Reach.** Show that it gets to where the bug is: a witness, a count, or the mutant failing in
   20 of 20 runs with new seeds. A property that rarely gets there needs a better generator or a
   chosen start, not more cases.
5. **Cost.** Say how long it takes, alone and beside the rest. If that is over 5 seconds for a
   Rust test, find what it repeats, such as opening databases for each case, before reducing cases.

| Level | Sees | Costs |
| --- | --- | --- |
| Pure function, with a property | one decision, for every input drawn | milliseconds |
| Library test on a database | SQL, journaling, replay | 0.1–1 s |
| Server test over the S3 in the process | races, recovery, compaction | 1–10 s |
| Client suite | processes, sockets, a real S3 | 10–60 s |
| Spec, simulated | orders of steps, as far as chance gets | minutes |
| Spec, verified to N steps | every order of up to N steps | minutes to hours, some 10 times more for each step |
| Spec, proven by induction | every order of any length, in the model's bounds | minutes, and the time to find the invariant |

## Before a long or repeated run

- What would each outcome change? If nothing, don't run it.
- Has it passed on the same input? `scripts/mutants.py` and `specs/check.py` record what did and
  skip it. Repeat all with `--all` once, at the end of a stack, not on every branch of it.
- Run what the change can break first, and what takes minutes last.
- Is anything else running? Server tests time out beside heavy work, and a search given 30
  seconds finds less. Look for processes that an earlier run left.

## Before saying what it shows

- **Passed without the bug?** A mutant is caught only if its test passes without it.
  `scripts/mutants.py` runs that first.
- **How far?** "No violation in N steps" says nothing about what takes more. Compare N with
  `specs/check.py --report`, and state both. Prefer induction where a rule is worth hours.
- **Of what?** A spec shows that the protocol is right, not that the server follows it. Only a
  replay of its traces does.
- **How often?** A property that catches a bug in 6 of 10 runs will miss it. Clear
  `proptest-regressions` before counting, or the saved case makes every run catch it.
- **On which version?** Evidence of an earlier spec is none. `scripts/lint_tests.py` refuses it.
- "Not found" and "timed out" are not "impossible".

## Slow, flaky, or doubtful

- Slow: measure where the time goes before changing anything. Building, opening, and replaying have
  each cost more here than what was being checked.
- Flaky: find the race. A longer wait or a retry hides it; a gate that the test holds removes it.
- Doubtful: a check that no mutant needs, and whose bugs a cheaper one catches, is a candidate for
  removal. Propose it with both facts. Don't remove a test written for a regression, or any test
  before whoever owns the suite has seen the list.
