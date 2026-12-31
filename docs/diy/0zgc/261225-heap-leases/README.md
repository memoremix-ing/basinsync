---
prerequisites:
  - 0zgb/261223-flow-reads
---

[commit-marker]: <../../../glossary/commit-marker.md>
[development]: <../../../development.md>
[flow]: <../../../glossary/flow.md>
[lease-protocol]: <../../../lease-protocol.md>
[leasing-window]: <../../../glossary/leasing-window.md>
[node]: <../../../glossary/node.md>
[object-keys]: <../../../object-keys.md>
[strength]: <../../../glossary/strength.md>

# Heap leases

Let a *Flow's*[~][flow] events refer to *Heap nodes*[~][node] before a
*CommitMarker*[~][commit-marker] does, by *leasing windows*[~][leasing-window]. Follow
the *lease protocol*[~][lease-protocol].

1. Accept `lease` retainers. They create no *Flow*[~][flow], and need only the right to append.
   Accept *nodes*[~][node] that are there already by their ids alone.
2. Have each commit state its `leases`, and refuse it if the *Flow*[~][flow] has passed one.
3. End every *node id*[~][object-keys] with the length of the *node's*[~][node] object, which a
   reservation gives with each of its `edges` too.

Test leases against a commit, its sweep, and *nodes*[~][node] that name several retainers, some
refused; and restart and replay at every step. Run the
*development checks*[~][development].

No lease is ever released until a later tutorial discards the history of *Flows*[~][flow].
An appender can raise a *Flow's*[~][flow] *strength*[~][strength] to the highest there is,
after which its events can rely only on leases that are never released. Leave limits on
that, and listing leases that no event has used for long, for later too.
