[branching-protocol]: <branching-protocol.md>
[bulk-manifest]: <glossary/bulk-manifest.md>
[bulk-order]: <glossary/bulk-order.md>
[commit-marker]: <glossary/commit-marker.md>
[compaction-protocol]: <compaction-protocol.md>
[deltaflow-protocol]: <deltaflow-protocol.md>
[epilogue-protocol]: <epilogue-protocol.md>
[flow]: <glossary/flow.md>
[flow-compaction]: <glossary/flow-compaction.md>
[flow-lock]: <glossary/flow-lock.md>
[flow-reads]: <flow-reads.md>
[heap-protocol]: <heap-protocol.md>
[kept-range]: <glossary/kept-range.md>
[leasing-window]: <glossary/leasing-window.md>
[milestone]: <glossary/milestone.md>
[node]: <glossary/node.md>
[node-pointer]: <glossary/node-pointer.md>
[strength]: <glossary/strength.md>
[sweeping-task]: <glossary/sweeping-task.md>

# Lease protocol

An event that a client *appends*[~][deltaflow-protocol] to a *Flow*[~][flow] may refer to
*Heap nodes*[~][node] before any
*CommitMarker*[~][commit-marker] does. A *leasing window*[~][leasing-window] retains
them until a *marker*[~][commit-marker] covers that event and those before it are
*compacted*[~][flow-compaction] away. No lease expires by the clock: the
*Flow's*[~][flow] *strength*[~][strength] passes it.

## Clients

1. *Reserve*[~][heap-protocol] the *nodes*[~][node] with a `lease` retainer of some
   *strength*[~][strength], and upload them. Nothing checks later that an event's
   *nodes*[~][node] are there.
2. Send the events that refer to them in a *deltaflow*[~][deltaflow-protocol]. Its `leases`
   are the weakest and the strongest *strength*[~][strength] of the leases it relies on, or null
   if it relies on none. Its `strength` becomes the *Flow's*[~][flow].
3. *Commit*[~][epilogue-protocol] a *marker*[~][commit-marker] with the last event that its state
   includes in `covers`, or zero if it includes none. For each *node*[~][node] that the state
   needs, give an edge, or leave it to a lease and include that in the *marker's*[~][commit-marker]
   own `leases`. Cover only a
   *Milestone*[~][milestone] that a reply confirmed to you or that you have read:
   if another client's event took it instead, covering that may release leases which it still
   needs. The server can't tell. It checks only that the *Flow*[~][flow] has the event, and that
   no *marker*[~][commit-marker] before covers more.

An event needs a lease for each *node*[~][node] that it refers to, unless the state that it follows
already refers to that: some *marker*[~][commit-marker] or earlier event retains it for as long as
the state can be read. An event that takes a *node*[~][node] out of the state ends this, so one
that refers to it again needs a lease again. A delta names the event that it follows, so its sender
knows that state.

A *marker*[~][commit-marker] may leave a *node*[~][node] to a lease until the *Flow's*[~][flow]
*strength*[~][strength] passes that. By then a later one must have an edge to it, or a stronger
lease, if the state still needs it. A client that has only a *node's*[~][node] *pointer*[~][node-pointer]
can *lease it by that*[~][heap-protocol].

Every later delta needs a `min` no lower than the *Flow's*[~][flow]
*strength*[~][strength], so raising that ends the use of weaker leases, other clients'
too. Raise it no faster than the slowest upload: a time some grace period ago serves, or
the current *strength*[~][strength] again. A client whose lease was passed reserves the
same *nodes*[~][node] with a stronger one, and uploads again those that are gone.

A lease serves only events and *markers*[~][commit-marker] of its own *Flow*[~][flow], which
`leases` names. A *branch*[~][branching-protocol] makes its own.

The `min` lets the server refuse a lease that the *Flow*[~][flow] has passed: for a delta, by the
*Flow's*[~][flow] *strength*[~][strength] now, and for a *marker*[~][commit-marker], by that
after the event it covers. Both ends matter once a *branch*[~][branching-protocol] keeps the event
or the *marker*[~][commit-marker] for longer than what follows it. They bound what is kept with
it: a `max` that is too low may lose *nodes*[~][node] that the branch needs, and a range that is too
wide keeps more than it does. Leases that no event relied on are kept
too if they fall between those that some did, so reserve with *strengths*[~][strength] that rise
with time.

The server doesn't look into events or states. It can't tell when an event refers to a
*node*[~][node] without a lease that it needed, or a *marker*[~][commit-marker] leaves out an edge or
a lease. It accepts them, and the *node*[~][node] may go while they can still be read.

A lease that no event relied on otherwise goes with the rest. One as strong as its
*Flow*[~][flow] stays until the *Flow*[~][flow] is stronger.

## Release

Only *compacting*[~][compaction-protocol] a *Flow*[~][flow] releases its leases, never a
commit or its *sweeping task*[~][sweeping-task]. The *Flow's*[~][flow] *floor* is its
*strength*[~][strength] after the event that the *marker*[~][commit-marker] it was last compacted
to covers, or as it was before if that covers no event, or none that the round before didn't. No
weaker lease can be reserved.

Release the leases below the floor, except in the *band* of each
*range that is kept*[~][kept-range] for a branch: from the lowest `min` to the highest `max` in the
`leases` of its *marker*[~][commit-marker] and its events, both inclusive. Do so only once a
*read*[~][flow-reads] is refused every event that is to go, and no *marker*[~][commit-marker] that
is to go is left. If a round keeps every range, that is when the next one, or the end of a
*lock*[~][flow-lock], has something to erase.

This is safe because the *marker*[~][commit-marker] compacted to, and every event and
*marker*[~][commit-marker] after it, was accepted with a `min` no lower than the
*strength*[~][strength] at the covered event; the band has every lease that a kept event or its
*marker*[~][commit-marker] relies on; and *markers*[~][commit-marker] retain the rest of what
their states need. So a
reader can start from any *marker*[~][commit-marker] that is left, and every *node*[~][node]
that this or a later event it can read refers to is still retained. As `covers` never
falls, neither does the floor.

Floors and bands follow from published *markers*[~][commit-marker] and events that they cover, which
never change. So whoever compacts may learn them at any time after, and from any copy: here from
`marker_ranges` and the *BulkManifests*[~][bulk-manifest] of the *Flow's*[~][flow]
*BulkOrders*[~][bulk-order].
