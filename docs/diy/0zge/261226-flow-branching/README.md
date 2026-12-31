---
prerequisites:
  - 0zgd/261226-flow-compaction
---

[auth-protocol]: <../../../auth-protocol.md>
[basin]: <../../../glossary/basin.md>
[branching-protocol]: <../../../branching-protocol.md>
[bulk-order]: <../../../glossary/bulk-order.md>
[commit-marker]: <../../../glossary/commit-marker.md>
[compaction-protocol]: <../../../compaction-protocol.md>
[development]: <../../../development.md>
[epilogue-protocol]: <../../../epilogue-protocol.md>
[erasure-task]: <../../../glossary/erasure-task.md>
[flow]: <../../../glossary/flow.md>
[flow-branching]: <../../../glossary/flow-branching.md>
[flow-compaction]: <../../../glossary/flow-compaction.md>
[flow-lock]: <../../../glossary/flow-lock.md>
[kept-range]: <../../../glossary/kept-range.md>
[leader]: <../../../glossary/leader.md>
[lease-protocol]: <../../../lease-protocol.md>
[milestone]: <../../../glossary/milestone.md>
[node]: <../../../glossary/node.md>
[viewpoint]: <../../../glossary/viewpoint.md>

# Flow branching

Let a client *go on from any point*[~][flow-branching] that a *Flow*[~][flow] still has, in a
*Flow*[~][flow] of its own, at once and however long the history is. Follow the
*branching protocol*[~][branching-protocol].

1. Specify the protocol in Quint, with branches of branches, *markers*[~][commit-marker] that come
   after a branch and cover less or more than its *Milestone*[~][milestone], and a
   *leader*[~][leader] whose
   knowledge of a *lock*[~][flow-lock] may be out of date when it acts on it. A branch without
   a *marker*[~][commit-marker] has its *lock*[~][flow-lock], and can always be read, and says what its source did at that point;
   its first *marker*[~][commit-marker] says the same; every *node*[~][node] that this refers to is
   retained; and whatever no *lock*[~][flow-lock] is on is erased in the end.
2. Add `brancher` to the *authorization model*[~][auth-protocol]. Being a writer doesn't
   imply it, as a branch keeps history that would be *erased*[~][flow-compaction].
3. Serve the *marker*[~][epilogue-protocol] at any *Viewpoint*[~][viewpoint] that is left, and
   show a branch's origin in its status.
4. Make branches, and end each *lock*[~][flow-lock] with its branch's first
   *marker*[~][commit-marker]. Start each branch stronger than the *leases*[~][lease-protocol] that
   its source's readers know of.
5. Have *rounds*[~][compaction-protocol] go past *locks*[~][flow-lock], and leave
   *kept ranges*[~][kept-range] with the leases of their *markers*[~][commit-marker] and events. Queue an
   *erasure task*[~][erasure-task] once the last *lock*[~][flow-lock] on one goes.
6. List *locks*[~][flow-lock] and peers. Let nothing but a *marker*[~][commit-marker] end a
   *lock*[~][flow-lock].

Test a *Milestone*[~][milestone] at, between, before, and after *markers*[~][commit-marker], inside a
*BulkOrder*[~][bulk-order], and not yet in one; a source without *markers*[~][commit-marker],
one compacted before, during, and after, and one that is a branch with and without a
*marker*[~][commit-marker]; a branch of a branch whose *markers*[~][commit-marker] come in either
order; several *kept ranges*[~][kept-range], side by side and apart, that all share one
*BulkOrder*[~][bulk-order]; a branch made from one, and the end of its first *lock*[~][flow-lock]
and its last; leases inside, below, and above a *band*[~][lease-protocol]; a *marker*[~][commit-marker] that
leaves a *node*[~][node] to a lease that its *Flow*[~][flow] has passed since, while a branch still
starts there; the source's deltas sent to a branch; a first *marker*[~][commit-marker] with edges,
with leases of the branch's own, and with both; a
*lock*[~][flow-lock] made or ended while a round is about to begin; more
*locks*[~][flow-lock] than fit one page;
every grant that is needed, missing; and restart, replay, and a change of
*leader*[~][leader] at every step.
Run the *development checks*[~][development].

Branching more than one *Flow*[~][flow] at once, at one *Milestone*[~][milestone] of the
*Basin's*[~][basin], is left for later.
