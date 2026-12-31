---
prerequisites:
  - 0zgd/261226-flow-compaction
---

[basin]: <../../../glossary/basin.md>
[bulk-order]: <../../../glossary/bulk-order.md>
[commit-marker]: <../../../glossary/commit-marker.md>
[datashed]: <../../../glossary/datashed.md>
[delta-event]: <../../../glossary/delta-event.md>
[development]: <../../../development.md>
[flow]: <../../../glossary/flow.md>
[flow-compaction]: <../../../glossary/flow-compaction.md>
[follower]: <../../../glossary/follower.md>
[kernel-compaction]: <../../../glossary/kernel-compaction.md>
[kernel-compaction-protocol]: <../../../kernel-compaction-protocol.md>
[leader]: <../../../glossary/leader.md>
[milestone]: <../../../glossary/milestone.md>
[publication]: <../../../glossary/publication.md>
[recovery-anchor]: <../../../glossary/recovery-anchor.md>
[tombstone]: <../../../glossary/tombstone.md>

# Kernel compaction

Let an administrator of the *Datashed*[~][datashed] *discard the history*[~][kernel-compaction] that
the *Basin*[~][basin] keeps for itself, so that it doesn't grow
forever, and what *Flows*[~][flow-compaction] have discarded is gone. Follow the
*kernel compaction protocol*[~][kernel-compaction-protocol].

1. Specify the protocol in Quint, with a *leader*[~][leader] that doesn't know whether its event
   was *published*[~][publication], damaged backups, servers that load one while it is
   retired, and uploads that land late. No *Milestone*[~][milestone] is ever
   *published*[~][publication] twice, no request takes effect twice, and the latest sound backup
   always leads to the last event.
2. Have servers that find a *tombstone*[~][tombstone] while they catch up look for a later
   *backup*[~][recovery-anchor], and *leaders*[~][leader] that are refused by one answer that they
   can't tell.
3. Accept requests, and make a backup when none covers what
   is asked for.
4. Work through the rounds, and look for late uploads once after each.
5. Start the *Basin's*[~][basin] own *BulkOrders*[~][bulk-order] after what is compacted,
   also after a restart.

Test a *Milestone*[~][milestone] at a backup, between two, and after the last; a quiet
*Basin*[~][basin], and one whose periodic backups are off; a backup whose images are
damaged; a *leader*[~][leader] killed between any two steps, and one that was stalled since before
the backup; servers that start, *follow*[~][follower], or are far behind, before, during, and
after; and that nothing of a *Flow's*[~][flow] changes. Then compact a *Flow*[~][flow] and the
*Basin*[~][basin], and look for the bytes of an old *event*[~][delta-event] and
*marker*[~][commit-marker] in every object of the bucket. Run the
*development checks*[~][development].

Compacting on a schedule, or by age, is left for later.
