---
prerequisites:
  - 0zgc/261225-heap-leases
---

[analogue]: <../../../glossary/analogue.md>
[auth-protocol]: <../../../auth-protocol.md>
[basin]: <../../../glossary/basin.md>
[bulk-order]: <../../../glossary/bulk-order.md>
[commit-marker]: <../../../glossary/commit-marker.md>
[compaction-protocol]: <../../../compaction-protocol.md>
[compaction-task]: <../../../glossary/compaction-task.md>
[development]: <../../../development.md>
[erasure-task]: <../../../glossary/erasure-task.md>
[flow]: <../../../glossary/flow.md>
[flow-compaction]: <../../../glossary/flow-compaction.md>
[flow-reads]: <../../../flow-reads.md>
[leader]: <../../../glossary/leader.md>
[leasing-window]: <../../../glossary/leasing-window.md>
[milestone]: <../../../glossary/milestone.md>
[node]: <../../../glossary/node.md>
[old-generation]: <../../../glossary/old-generation.md>
[timeline]: <../../../glossary/timeline.md>
[viewpoint]: <../../../glossary/viewpoint.md>
[young-generation]: <../../../glossary/young-generation.md>

# Flow compaction

Let a *Flow's*[~][flow] administrator *discard its history*[~][flow-compaction] before a
*Viewpoint*[~][viewpoint], and with it the *leases*[~][leasing-window] that nothing needs any
more. Follow the *compaction protocol*[~][compaction-protocol].

1. Specify the protocol in Quint, with servers that stop between any two steps, and uploads
   and DELETEs that land late or twice. A URL that a *read*[~][flow-reads] gives works while its
   *BulkOrder's*[~][bulk-order] row is there; whoever has only the bucket can read every later event from any
   *marker*[~][commit-marker] that is to stay; no *node*[~][node] that either needs is
   reclaimed; and once a round is over, only a late upload brings anything back.
2. Add `admin` to the relations of a *Flow*[~][flow] in the
   *authorization model*[~][auth-protocol].
3. Reclaim *old-generation*[~][old-generation] objects along with *young*[~][young-generation] ones.
4. Accept requests as *compaction tasks*[~][compaction-task]. Have each round begin by queuing one
   *erasure task*[~][erasure-task].
5. Work through those, one range of a *Flow's*[~][flow] events and *markers*[~][commit-marker] at a
   time, and *refuse reads*[~][flow-reads] that start in one.
6. Look for late uploads after sweeps, and once more after each round.

Test a *Milestone*[~][milestone] at the start, inside, and at the end of a
*BulkOrder*[~][bulk-order], and one of the last event there is, after which more are appended;
*markers*[~][commit-marker] that cover nothing, or no more than the one before; a second
round, and requests that replace each other; a *leader*[~][leader] killed between any
two steps; replay at every step; an upload that lands after its *BulkOrder*[~][bulk-order]
was deleted; a *node*[~][node] that a later *marker*[~][commit-marker] still has; and readers of
a server and of the bucket, before, during, and after. Run the
*development checks*[~][development].

Leave the *Basin's*[~][basin] own *Timeline*[~][timeline] and *Analogue*[~][analogue], and
*Flows*[~][flow] that others branch from, for later tutorials.
