---
prerequisites:
  - 0zgb/261223-flow-reads
---

[commit-marker]: <../../../glossary/commit-marker.md>
[development]: <../../../development.md>
[flow]: <../../../glossary/flow.md>
[flow-compaction]: <../../../glossary/flow-compaction.md>
[lease-protocol]: <../../../lease-protocol.md>
[leasing-window]: <../../../glossary/leasing-window.md>
[node]: <../../../glossary/node.md>
[node-pointer]: <../../../glossary/node-pointer.md>
[object-keys]: <../../../object-keys.md>
[strength]: <../../../glossary/strength.md>

# Heap leases

Let a *Flow's*[~][flow] events refer to *Heap nodes*[~][node] before a
*CommitMarker*[~][commit-marker] does, by *leasing windows*[~][leasing-window]. Follow
the *lease protocol*[~][lease-protocol].

1. Specify the protocol in Quint. A *node*[~][node] that an accepted event relies on, by a
   lease within its `leases`, stays until the *Flow*[~][flow] is
   *compacted*[~][flow-compaction] to a *marker*[~][commit-marker] that covers that
   event, and longer if the event is kept. So does one that a *marker*[~][commit-marker] leaves to a
   lease within its own `leases`. The *Flow's*[~][flow] *floor*[~][lease-protocol] never
   passes its *strength*[~][strength].
2. Accept `lease` retainers. They create no *Flow*[~][flow], and need only the right to append.
   Accept *nodes*[~][node] that are there already by their *pointers*[~][node-pointer] alone.
3. Have each commit state its `leases`, and refuse it if the *Flow*[~][flow] has passed one.
4. End every *node id*[~][object-keys] with the length of the *node's*[~][node] object, which a
   reservation gives with each of its `edges` too.

Test leases against a commit, its sweep, and *nodes*[~][node] that name several retainers, some
refused; and restart and replay at every step. Run the
*development checks*[~][development].

Until a later tutorial *compacts*[~][flow-compaction] *Flows*[~][flow], no lease is ever
released, and the *floor*[~][lease-protocol] of each stays empty.
An appender can raise a *Flow's*[~][flow] *strength*[~][strength] to the highest there is,
after which its events can rely only on leases that are never released. Leave limits on
that, and listing leases that no event has used for long, for later too.
