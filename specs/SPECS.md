# Protocol specs

Quint specs of basinsync's protocols, following
`../scripts/cleanroom/spec-interface.md`. They began as the clean rooms' spec kit
and converged on 2026-12-10; change a protocol here before changing the server.

- `epilogue.qnt`: one sequence of conditionally created objects, with races,
  recovery, and compaction;
- `timeline.qnt`: the Basin Timeline's pipeline, races, catch-up, anchors, and
  recovery;
- `heap.qnt`: reservations, sweeping, reclamation, marking, promotion, and signs;
- `heap_server.qnt` and `timeline_server.qnt`: the Heap and Timeline narrowed to
  the choices this server makes deterministically, for the `quint-connect`
  drivers that replay them against it (`../.docs/development.md` lists them);
- `rsocket.qnt`: one RSocket connection, following `../docs/rsocket.md`; no clean
  room has checked it;
- `jet.qnt`: atomic appends to several Flows, following `../docs/jet-timeline.md`:
  update ids, pipelined and null requests, and the BulkOrders of whole deltas that a
  backup waits for. It leaves what a Jet shares with the Basin to `timeline.qnt`, and has no
  driver or clean room yet;
- `follower.qnt`: servers that follow whoever beats them, redirect each other to the
  leader, forward requests, apply broadcast updates, and take over, following
  `../docs/follower-protocol.md`. It has no driver or clean room yet;
- `auth.qnt`: changes of who may do what, journaled by the Basin, pushed to the Jet,
  and confirmed by the Basin, following `../docs/auth-protocol.md`, with servers that
  stop and pushes that are lost, late, or repeated. It leaves what a key may do to
  the server's own tests, and has no driver or clean room yet;
- `reads.qnt`: reading a Flow from any server, following `../docs/flow-reads.md`:
  links and what a server's own disk has, with backups, grants that change, servers
  that are behind, and recovery. It has no driver or clean room yet;
- `leases.qnt`: Heap nodes that a Flow's events rely on before any CommitMarker, and the
  sweep that releases them by what the Flow's BulkOrders say, following
  `../docs/lease-protocol.md`. It takes the Jet's pipeline from `jet.qnt` and reclamation
  from `heap.qnt`, and has no driver or clean room yet;
- `orders.qnt` and `sweeps.qnt`: that enough happens, where the others check that nothing
  wrong does. Once servers stop failing, every event a Jet has published reaches a
  BulkOrder, and every sweep of one ends, with the weaker leases gone. The first follows
  `../docs/jet-timeline.md`, and the second `../docs/lease-protocol.md`;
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
one Flow of up to 5 events and two servers in `orders`, and 3 events and two markers in
`sweeps`. `check.py` always runs it, in about a minute and a half with their mutants.

`sweeps` found that a marker which covers less than the one before may end the earlier
one's sweep before its BulkOrder is there, and so leave its leases for a later marker.
The sweep can't tell that from a Milestone that never comes, so clients must not do it,
and `live_released` assumes as much.

`quint verify` (Apalache) finds no violation of `safety` in any behaviour of up
to 5 steps of `epilogue` and `timeline` and 6 of `heap` (for kit v2, `epilogue`
takes about 9 minutes and `timeline` about 14); `timeline` at 6 steps exceeds 15
minutes. `rsocket` is only simulated: 3 steps did not finish in 15 minutes. `jet` has no
violation in 3 steps, which take half a minute; 5 did not finish in 10 minutes.
`follower` has none in 3 steps, also in half a minute; more were not tried.
`leases` has none in 6 steps, in about a minute; more were not tried.
Deeper behaviour is only simulated.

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
