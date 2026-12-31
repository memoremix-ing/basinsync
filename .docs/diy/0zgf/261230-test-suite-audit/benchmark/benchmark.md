# Test-suite measurements — 2026-12-30

One 16-core Linux host with 61 GB and ZFS storage. "CPU" adds up all cores. The first figures are of
`basin-compaction`, the branch that this one starts from. Those marked "busy" ran beside other work.

## Where the time went

From the commands of about 34 hours of shell time, over the days in which the last seven branches were made. An estimate,
since some ran side by side:

| Work | Hours |
| --- | --- |
| Judging mutants of the code | 15 |
| Client and server suites | 7.6 |
| Specs: simulation and mutants | 5.2 |
| Specs: Apalache and TLC | 4.9 |
| Other builds and tests | 4.7 |

## Mutants

| | Before | After |
| --- | --- | --- |
| Every mutant | about 90 min | 17 min, 90 CPU-min |
| One mutant after an edit of its test | 15–60 s | 24 s, with the build of the rest |
| Nine new ones | | 40 s |
| Tests run without a mutant first | no | yes |

There were 319, and are 330. Of these 300 share one build, 22 need none, and 8 have one each. All are caught. The last
4 minutes go to those of the test that passes only alone, as below.

## Specs

| | Before | After |
| --- | --- | --- |
| `leases`, all checks | 62 min, 631 CPU-min | 7 min, 34 CPU-min |
| All specs, from nothing | not measured; `leases` alone took 62 min | 45 min, 438 CPU-min |
| All specs, unchanged | the same again | under 1 s |
| What is verified of `leases` | 5 steps | any number |

Fewest steps in which 30 seconds of simulation reach each witness, or break `safety` in each mutant, against the steps that
Apalache had verified, for the ten specs that it was tried on:

| | From `init` | From any start |
| --- | --- | --- |
| Witnesses within the steps verified | 16 of 103 | 42 of 103 |
| Mutants within the steps verified | 27 of 149 | 63 of 149 |

`specs/SPECS.md` has these by spec, and `specs/check.py --report` every depth.

The proof of `leases` first had `apalache::generate(12)` choose the leases. Showing `safety` took 28 minutes so, and one step had
not ended after 50. With `powerset().oneOf()` they took 78 s and, in three parts side by side, 266 s.

## Rust tests

Eight at a time, before:

| | Tests | Wall | CPU or serial | The ten slowest |
| --- | --- | --- | --- | --- |
| Library | 131 | 69 s | 258 s serial | 86% of it |
| Server | 61 | 126 s | 878 s CPU | 71% of it |

`opt-level=1` for this crate made the server's 97 s and the library's 62 s, but builds of the library 9 s, from 6.

Samples of a small compaction test: 65% of its time was in applying each event, once as the server that
makes it and once as the replica that replays it, and 28% in opening the databases for that. The compaction rules
themselves hardly show.

## What the slow tests catch

- The mutants of the slowest library tests, against every library test that took under a second: 10 of 43 are caught. Six of
  those are caught only by the fixed case of two rounds that this audit added, in 1.4 s.
- `heap_traces`, `randomized_histories_reconstruct_at_every_prefix`, and `pinned_backup_prefixes…`, with 10 traces and
  8 cases, against 120 library mutants: 4 are caught, all by `heap_traces`, and each by its own test too.
- The three trace tests of the pipeline, with 5 traces each, against 121 server mutants: none.

Those 241 mutants had few in what these tests are for, so 14 were planted there:

| Planted in | By the tests that are for it | By any other test |
| --- | --- | --- |
| The pipeline, 7 | 3 | 3, one of them the same |
| Reading the pages of an event, 7 | 0 | 0 |

- Two in the pipeline are caught only by its traces: a status that looks at nothing first, and an answer with the
  Milestone before its event.
- One was missed though it breaks what `docs/` says: a backup copied a marker whose event was not published.
  `backups_leave_out_what_is_not_published` now catches it.
- One is harmless. Two things keep a third batch from being prepared, and it takes away one.
- Of the seven in reading pages, five break what `docs/turso-state.md` says of checksums, commits, and segments.
  `pages_are_the_last_committed_ones` now catches them, in 0.7 s. The other two change nothing that arises: files don't shrink, and the
  first image comes in the same event as its checksum.

`randomized_histories…` takes 41 s, and found none of them because it checks another format: the
pages of `PhysicalFrames`, which servers can still read as `Legacy` but never write. So did the test that
refuses damaged pages.

## Flaky

- `a_kernel_round_outlives_its_leaders` runs 32 clusters at once, each with waits of 20 to 40 s. It passes alone in 35 s
  and fails beside any other heavy work.
- `compaction_leaves_what_branches_need_and_no_more` missed one of its mutants once in ten runs.
- One bounded run of a spec that was stopped left its evaluator running. Fifty of them had
  slowed everything else before anyone looked. `check.py` ends them now.

## Agreed for removal, not done

| What | Saves | Why |
| --- | --- | --- |
| The `Legacy` event format, with `randomized_histories…`, `page_splits…`, `deletes_rollback…`, and what else tests only it | 45 s of 258 s serial, and the format | No server writes it, and there are no migrations before 0.1.0. `tests/wal.rs` has the same properties for the format in use |

It goes when the pages of events do.

The pipeline's three tests of traces now take 20 each, not 40, which saves about 110 s of 799 s serial.
`answers_state_a_milestone_that_has_what_they_say` catches both of the mutants that only they did, in 0.6 s. How often
one run of one of those tests catches each, in five runs each of the three:

| Traces | A status that looks at nothing first | An answer with the Milestone before its event |
| --- | --- | --- |
| 5 | 6 of 15 | 12 of 15 |
| 10 | 5 of 15 | 15 of 15 |
| 20 | 13 of 15 | 15 of 15 |
