# Protocol specs

Quint specs of basinsync's protocols, following
`../scripts/cleanroom/spec-interface.md`. They began as the clean rooms' spec kit
and converged on 2026-12-10; change a protocol here before changing the server.

- `epilogue.qnt`: one sequence of conditionally created objects, with races,
  recovery, and compaction;
- `timeline.qnt`: the Basin Timeline's pipeline, races, catch-up, anchors, and
  recovery;
- `heap.qnt`: reservations, sweeping, reclamation, marking, promotion, signs, and what a
  compaction releases;
- `heap_server.qnt`, `timeline_server.qnt`, `leases_server.qnt`, `compaction_server.qnt`,
  `branching_server.qnt`, and `kernel_server.qnt`: the specs of the same names narrowed to
  the choices this server makes deterministically, for the `quint-connect`
  drivers that replay them against it (`../.docs/development.md` lists them);
- `rsocket.qnt`: one RSocket connection, following `../docs/rsocket.md`; no clean
  room has checked it;
- `deltaflow.qnt`: atomic appends to several Flows beside commits, following
  `../docs/deltaflow-protocol.md`: update ids, pipelined and null requests, and the
  BulkOrders of whole deltas, and of the Basin's own events, that a backup waits for. It
  leaves recovery to `timeline.qnt`, and has no driver or clean room yet;
- `follower.qnt`: servers that follow whoever beats them, redirect each other to the
  leader, forward requests, apply broadcast updates, and take over, following
  `../docs/follower-protocol.md`. It has no driver or clean room yet;
- `auth.qnt`: changes of who may do what, in the order of everything else that is
  journaled, following `../docs/auth-protocol.md`, with servers that are behind or stop.
  It leaves what a key may do to the server's own tests, and has no driver or clean room
  yet;
- `reads.qnt`: reading a Flow from any server, following `../docs/flow-reads.md`:
  links and what a server's own disk has, with backups, grants that change, servers
  that are behind, and recovery. It has no driver or clean room yet;
- `leases.qnt`: Heap nodes that a Flow's events rely on before any CommitMarker, and the
  compaction that releases them, but for those that a kept range needs, following
  `../docs/lease-protocol.md`. It takes the pipeline from `deltaflow.qnt` and reclamation
  from `heap.qnt`, and has no clean room yet;
- `compaction.qnt`: compacting a Flow, following `../docs/compaction-protocol.md`: rounds,
  the ranges that locks keep, erasure tasks that shorten BulkOrders on either side, DELETEs
  and uploads that land late, tombstones, and servers that stop between any two steps. It
  leaves leases to `leases.qnt` and freed nodes to `heap.qnt`, and has no clean room yet;
- `branching.qnt`: branches of a Flow, and branches of those, following
  `../docs/branching-protocol.md`: branch points with no marker after them yet, what each
  branch can still read, its first marker, and compactions that keep what is locked until
  it no longer is. It takes erasing a range as one step, and has no clean room yet;
- `branch_leases.qnt`: what the states and events of branches, and of a branch of a branch,
  refer to, following `../docs/branching-protocol.md` and `../docs/lease-protocol.md`: markers
  that leave nodes to leases, nodes that events drop, first markers, and compactions of any of
  the Flows. It has what clients must do and what the server refuses, takes a round as two
  steps, and has no driver or clean room yet;
- `kernel.qnt`: compacting the Basin's own Timeline, Analogue, and backups, following
  `../docs/kernel-compaction-protocol.md`: servers that race, start, and stall meanwhile,
  writes whose outcome was never heard, damaged backups, and uploads that land late. It has
  no clean room yet;
- `orders.qnt`: that enough happens, where the others check that nothing wrong does. Once
  servers stop failing, every client event reaches a BulkOrder, and the servers then stop
  journaling too. It follows `../docs/basin-backup.md`;
- `mutants.json`: the safety and trace mutants `check.py` and `compare-specs.py`
  apply.

`check.py` type checks the specs, runs the scripted tests, simulates the
invariants (from `init` and from each `start_…` state), reaches every witness,
and requires the invariants to catch every safety mutant in `mutants.json`.
Mutants marked `trace` break behaviour that no invariant sees;
`../scripts/cleanroom/compare-specs.py --mutants` requires another spec to
reject their traces. Mutants marked `internal` show only in private state, and
`compare-specs.py` skips them.

TLC checks each `temporal live_…` property, in every behaviour of its spec's model:
up to 2 client events, two servers, and 2 failures in `orders`. `check.py` always runs it.

`compaction` shows why a round first copies the marker that stays into the Epilogue: deleting
BulkOrders before that leaves whoever has only the bucket nowhere to start.

`branching` shows why a lock names a Milestone, not a marker: one committed after the branch
was made may cover less than the branch starts from, and the range to keep is then its.

`leases` shows why leases go only with the last of a Flow's erasure tasks: another task's
events and markers can still be read, and may rely on any lease that no range keeps. It also shows why
`covers` must not fall from one marker to the next: compacting to the earlier one would
release what a reader of the later one still needs.

`branch_leases` shows why a marker has to state the leases that it leaves nodes to: no kept event
need rely on them, so a band of the events alone loses them. It also shows why a branch relies
only on leases of its own. Its source's stronger ones go while the lock is held, and those that are
kept go once it ends. The strength that a branch starts with only has the server refuse the
source's deltas there; without it, nodes are still safe if clients do as they must.

`evidence.json` has what `check.py` found of each spec as it is now, which it doesn't repeat until the
spec changes; `check.py --report` shows it.

`leases` is proven for its model, of three nodes, five events, and three markers, in behaviours
of any length. Its `inductive` invariant holds in every start, one step from any state where it holds
keeps it, and `safety` follows from it; Apalache checks each. Every mutant breaks that step
(`check.py --prove`). For a new one, start from what `safety` needs, and add what each
counterexample shows to be missing. Have `anywhere` choose a subset where it can, with
`powerset().oneOf()`: `apalache::generate` made the same proof many times slower.

The others are only bounded. `quint verify` (Apalache) finds no violation of `safety` in any behaviour of up to so
many steps, which leaves out much of what the witnesses reach and the mutants break. These are
the fewest steps in which a simulation got there from any start, so some may need fewer:

| Spec | Steps verified | Witnesses within | Mutants within |
| --- | --- | --- | --- |
| `epilogue` | 5 | 4 of 6 | 4 of 6 |
| `timeline` | 5 | 7 of 14 | 0 of 18 |
| `heap` | 6 | 2 of 14 | 9 of 28 |
| `deltaflow` | 3 | 0 of 18 | 2 of 22 |
| `follower` | 3 | 11 of 11 | 6 of 12 |
| `branching` | 5 | 8 of 10 | 10 of 10 |
| `compaction` | 6 | 1 of 9 | 8 of 15 |
| `branch_leases` | 3 | 1 of 5 | 5 of 13 |
| `kernel` | 8, 7, and 6 from its starts | 3 of 7 | 7 of 8 |

"Within" counts those that some start reaches in as many steps as were verified from it.
`epilogue`, `timeline`, and `heap` were verified for kit v2, and not since. `rsocket` is only simulated: 3
steps did not finish in 15 minutes. `auth`, `reads`, and `orders` were not tried. Deeper behaviour is only
simulated, and simulation can miss what is rare.

## History

Kit v1 starts from clean room `261124-claude-r6` (docs round 9) and adds what r3–r5
modelled and r6 did not: the predecessor chain, failed probes, losing only later
races, in-flight and late DELETEs, and staging release. Agents outside a clean
room merged and extended it, so unlike the codec kit it is not a room's work;
protocol-only rooms are what test it. Full rebuilds now receive these specs
read-only instead of writing their own.

The kit found that a recovering server could materialize a publication in
progress that another writer then replaced. Docs round 13 makes recovery
republish it first: `republish`, `recoveredNeverReplaced`, and the scripted tests.

Kit v2 (docs round 21) models two later protocol changes. In `epilogue`,
`BASINSYNC_MARGIN_RETRY_LIMIT` is 1: a writer that spends it fails and stops; a
recovering server that spends it republishing serves below the entry, and its own
next publication there may replace it (`takeoverTest`). In `timeline`, a backup is
no longer one atomic step. It queues its own event, which follows the Milestone
it covers; its anchor is published once that event is durable
(`anchorsFollowTheirEvents`, `backupsAdvance`), and recovery from it replays that
event (`witness_replaysBackup`).

Protocol room 3 (docs round 22) agreed with v2 after three kit fixes. A server
whose republication is refused stays recovering (phase `reread`) and may crash
there. A server runs one backup at a time, and only once activity, the last
non-backup event it has applied, passes the latest anchor it knows: from recovery,
from every catch-up, or by publishing one itself. The first `internal` mutant
materializes an entry it gave up on.
Room 3's Heap required a separate `verify` before a child could be referenced,
following the interface's rule that each object operation is a step. The docs
check children inside the reservation or commit, so the interface now says
those steps include their own child HEADs.

Protocol room 4 (docs round 23) showed that a restart must repair anchor
publication: every published backup event without an anchor gets one, as a late
anchor if need be (`witness_repairsAnchor`). `compare-specs.py` now accepts a step
that changes nothing observable and that the other spec cannot take, such as a
rejected reservation modelled as a no-op, and records action names itself when
Quint reports none.

Protocol room 6 (docs round 25) wrote `prepare` with its body under `val`s, so
`compare-specs.py` now records action names by wrapping each interface action
rather than editing its body. Its two pipeline-place mutants then passed because
their violating step, a third prepare, changes nothing observable and was
dropped; that step is now never dropped from a mutant's violating trace.

Protocol room 7 (docs round 26) found that the Basin's Epilogue could gain a hole:
a server whose backup event was stored but whose PUT outcome was unknown stops
without publishing the root, and another server backs up and anchors a later
Milestone before any restart repairs it. Servers already publish every missing
root before each backup, so `backup` now does that first (`witness_repairsBeforeBackup`),
and `anchorsGapless` checks that no anchor lies past a backup still lacking one.

Protocol room 9 (docs round 28) waited for a server's own backup to leave its
pipeline before that server's next repair, as "one backup at a time" with repair
"before each" says; the kit had let repair run while its own backup was still
unacknowledged. `backup` now waits, and the trace mutant "repairs while its
backup is open" keeps the earlier behaviour for comparison.

Protocol room 10 (docs round 29) published a stopping server's backup roots as
part of answering its published batches; rooms 6 to 9 and the kit leave them to
repair, which round 30 now states. It also disabled `publishFail(s, true)` on a
taken position, which the interface now says stores nothing instead.

Protocol rooms 11 and 12 (docs round 30) ran side by side. Room 12 matched the
kit both ways on every spec and rejected every mutant. Room 11's `backup` could
skip queuing a backup that its guard allowed, so replays sometimes found its
`publish` disabled; with that choice made deterministic, as the interface now
requires ("it must ... queue"), it matched both ways and rejected every mutant.
Both found only wording conflicts, which round 31 resolves.

TypeScript and Go full rebuilds (docs round 31) ran side by side. Both rooms'
specs matched the kit both ways on every spec and rejected all 62 mutants, and
neither found a protocol contradiction. With room 12, that met the convergence
bar, and the specs were declared converged on 2026-12-10. Their integration
failures exposed two gaps outside what the specs model, which round 32 closes:
which writes are sequence writes (markers, backup roots, and PromotionSigns
retry their margins too) and how logs tie a request to its batch.

Docs round 33 removes sequence sentinels. Sequence entries are plain
conditional creates (`If-None-Match: *`): no reference object, no
empty-object ETag that a write must avoid, and no margin retries, so servers
append no margins and an entry is published once its bytes are there. A
PromotionSign is one empty margin and a tombstone is the two bytes `de ad`; a
zero-byte object at a sequence key is an invalid entry that halts any server
reading it. `epilogue` loses `collide`, the retry limit, republication, and
`start_orphaned`, and `timeline` loses `placeSentinel`. Operators lose the
sentinel as a way to fence writers.

Protocol room 13 (docs round 33) matched the kit both ways on every spec and
rejected every mutant once "counts tombstones as unpublished" was marked
`internal`: it changes no step, since the latest entry is always a data marker,
and only the kit's own `gapless` sees it. The room found no contradiction; its
gaps are ambiguities earlier rooms also raised.
