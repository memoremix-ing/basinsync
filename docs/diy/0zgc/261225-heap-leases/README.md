---
prerequisites:
  - 0zgb/261223-flow-reads
---

[basin]: <../../../glossary/basin.md>
[bulk-order]: <../../../glossary/bulk-order.md>
[commit-marker]: <../../../glossary/commit-marker.md>
[development]: <../../../development.md>
[flow]: <../../../glossary/flow.md>
[jet]: <../../../glossary/jet.md>
[lease-protocol]: <../../../lease-protocol.md>
[leasing-window]: <../../../glossary/leasing-window.md>
[milestone]: <../../../glossary/milestone.md>
[node]: <../../../glossary/node.md>
[strength]: <../../../glossary/strength.md>
[sweeping-task]: <../../../glossary/sweeping-task.md>

# Heap leases

Let a *Flow's*[~][flow] events refer to *Heap nodes*[~][node] before a
*CommitMarker*[~][commit-marker] does, by *leasing windows*[~][leasing-window]. Follow
the *lease protocol*[~][lease-protocol].

1. Specify the protocol in Quint. A *node*[~][node] that an accepted event relies on, by a
   lease at or above its `weakness`, stays until a *marker*[~][commit-marker] covers that
   event; the *Basin's*[~][basin] *strength*[~][strength] for a *Flow*[~][flow] never
   passes the *Jet's*[~][jet] published one; and every sweep of a published event ends,
   with the weaker leases gone, since every such event reaches a
   *BulkOrder*[~][bulk-order].
2. Check `weakness` and `strength` in the *Jet*[~][jet], in the order requests are
   prepared, and answer with the *strength*[~][strength] in `latest`.
3. Record *strengths*[~][strength] with every *BulkOrder*[~][bulk-order] planned.
4. Accept `lease` retainers. They create no *Flow*[~][flow].
5. Take `covers` in commits, and keep it with the *sweeping task*[~][sweeping-task]:

   ```sql
   ALTER TABLE sweeping_tasks ADD COLUMN covers TEXT NOT NULL DEFAULT '';
   ```

   It is a decimal *Milestone*[~][milestone], or empty.
6. Extend sweeping to leases, reading the *Flow's*[~][flow] *BulkOrders*[~][bulk-order]
   outside the writer. Check again in each transaction that the task is still there. Pass
   over tasks that aren't due.

Test leases against a commit, a sweep, and each other's *strengths*[~][strength]; a commit
that covers part of a delta; events not yet in a *BulkOrder*[~][bulk-order], with and
without a *Jet*[~][jet] that leads; `covers` that never comes; bounded sweeps; and restart
and replay at every step. Check that no commit waits for the *Jet*[~][jet] or reads the
*Flow's*[~][flow] *BulkOrders*[~][bulk-order]. Run the *development checks*[~][development].

An appender can raise a *Flow's*[~][flow] *strength*[~][strength] to the highest there is,
after which no lease in it is ever released. Leave limits on that, listing leases that no
event has used for long, and *Jets*[~][jet] that run without a *Basin*[~][basin] beside
them for later.
