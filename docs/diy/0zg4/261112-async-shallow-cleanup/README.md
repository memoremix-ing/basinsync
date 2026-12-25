---
prerequisites:
  - 0zg3/261111-shallow-heap-management
---

[commit-marker]: <../../../glossary/commit-marker.md>
[development]: <../../../development.md>
[dusting]: <../../../glossary/dusting.md>
[flow]: <../../../glossary/flow.md>
[heap-reservation]: <../../../glossary/heap-reservation.md>
[node]: <../../../glossary/node.md>
[object-keys]: <../../../object-keys.md>
[retainer]: <../../../glossary/retainer.md>
[revision]: <../../../glossary/revision.md>
[sweeping-task]: <../../../glossary/sweeping-task.md>
[timeline]: <../../../glossary/timeline.md>
[turso]: <../../../glossary/turso.md>
[viewpoint]: <../../../glossary/viewpoint.md>
[virtual-file-system]: <../../../glossary/virtual-file-system.md>
[young-generation]: <../../../glossary/young-generation.md>

# Async shallow cleanup

Queue reclamation when committing a *Flow*[~][flow] *Viewpoint*[~][viewpoint],
leaving object deletion outside the request path. No *CommitMarker*[~][commit-marker]
edges exist yet, so every staged *node*[~][node] eventually becomes unretained.

Include each `userspace_nodes` row's *revision*[~][revision] in both generations'
*object-key patterns*[~][object-keys]. Reusing a reclaimed id creates a fresh
revision: delayed DELETEs and acknowledgments must target the old *revision*[~][revision] only.
These keys disclose neither *Flow*[~][flow], *Viewpoint*[~][viewpoint], nor *Timeline*[~][timeline] position.

```sql
ALTER TABLE userspace_nodes ADD COLUMN freed DATETIME NOT NULL DEFAULT '';
CREATE INDEX userspace_nodes_freed ON userspace_nodes(freed, id);
CREATE TABLE sweeping_tasks (
  flow TEXT NOT NULL,
  viewpoint TEXT NOT NULL,
  prioritized DATETIME NOT NULL,
  PRIMARY KEY (flow, viewpoint)
);
CREATE INDEX sweeping_tasks_prioritized
  ON sweeping_tasks(prioritized, flow, viewpoint);
```

Flow task `viewpoint` values are decimal, like `flows.viewpoint`. `prioritized` is when a
task is next due, at first the current time. Write it as other times are: SQL's
`CURRENT_TIMESTAMP` has another format, which doesn't sort among them.
Every commit transaction inserts a *sweeping task*[~][sweeping-task] alongside
its *Viewpoint*[~][viewpoint] advancement, including intermediate commits in a batch.

A separate worker reads consistent *VFS snapshots*[~][virtual-file-system] while requests continue.
For a bounded batch of the tasks that are due, transactionally remove the tasks and their `_a_` staging
*retainer*[~][retainer] edges. Mark a *node*[~][node] `freed` with the current time only
when no *retainers*[~][retainer] remain. Bound edges processed too; retain unfinished tasks.
Reject *reservations*[~][heap-reservation] of freed *nodes*[~][node] until reclamation completes.

Journal these *Turso*[~][turso] mutations as captured frames in `ingestturso`
through the ordered *Timeline*[~][timeline].
Only after freeing is published,
DELETE a bounded batch of exact young-generation keys; a promoted node's old object
stays for later reclamation. Remove their database rows
through the *Timeline*[~][timeline] again, only on confirmed deletion (including of an object
that was never uploaded) and matching *revision*[~][revision];
failures remain queued, and a repeated or stale acknowledgment changes nothing. Neither slow nor failed DELETEs should block client requests.

Tune `BASINSYNC_CLEANUP_INTERVAL_MS` (1000; zero disables),
`BASINSYNC_SWEEP_BATCH_SIZE` (16), `BASINSYNC_SWEEP_EDGE_BATCH_SIZE` (256),
`BASINSYNC_ERASE_BATCH_SIZE` (32), and `BASINSYNC_ERASE_CONCURRENCY` (4).

Test shared retainers, bounded sweeps, queuing, replay and snapshot recovery,
failed/lost replies, competing workers, foreground progress during DELETE,
and id reuse with a delayed old-revision DELETE. Run the *development checks*[~][development].

A later tutorial will implement a periodic *dusting*[~][dusting] job which will LIST
*young-generation*[~][young-generation] objects and check for a viable `userspace_nodes`
row with matching id **and revision**. Old write URLs may recreate orphan objects;
eventual reclamation is acceptable. Defer recursive edge cleanup and old-generation deletion too.
