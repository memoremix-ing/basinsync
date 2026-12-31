[bulk-manifest]: <glossary/bulk-manifest.md>
[commit-marker]: <glossary/commit-marker.md>
[deltaflow-protocol]: <deltaflow-protocol.md>
[epilogue-protocol]: <epilogue-protocol.md>
[flow]: <glossary/flow.md>
[heap-protocol]: <heap-protocol.md>
[leasing-window]: <glossary/leasing-window.md>
[milestone]: <glossary/milestone.md>
[node]: <glossary/node.md>
[strength]: <glossary/strength.md>
[sweeping-task]: <glossary/sweeping-task.md>

# Lease protocol

An event that a client *appends*[~][deltaflow-protocol] to a *Flow*[~][flow] may refer to
*Heap nodes*[~][node] before any
*CommitMarker*[~][commit-marker] does. A *leasing window*[~][leasing-window] retains
them, however long a *marker*[~][commit-marker] that covers that event takes. No lease expires by the
clock: the *Flow's*[~][flow] *strength*[~][strength] passes it.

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
lease, if the state still needs it. A client that knows only a *node's*[~][node] token and length
can *lease it by those*[~][heap-protocol].

Every later delta needs a `min` no lower than the *Flow's*[~][flow]
*strength*[~][strength], so raising that ends the use of weaker leases, other clients'
too. Raise it no faster than the slowest upload: a time some grace period ago serves, or
the current *strength*[~][strength] again. A client whose lease was passed reserves the
same *nodes*[~][node] with a stronger one, and uploads again those that are gone.

A lease serves only events and *markers*[~][commit-marker] of its own *Flow*[~][flow], which
`leases` names.

The `min` lets the server refuse a lease that the *Flow*[~][flow] has passed: for a delta, by the
*Flow's*[~][flow] *strength*[~][strength] now, and for a *marker*[~][commit-marker], by that
after the event it covers. The `max` is for whatever keeps an event or a
*marker*[~][commit-marker] for longer than what follows it: with the `min`, it bounds the leases
to keep with that.

The server doesn't look into events or states. It can't tell when an event refers to a
*node*[~][node] without a lease that it needed, or a *marker*[~][commit-marker] leaves out an edge or
a lease. It accepts them, and once leases are released, the *node*[~][node] may go while they can
still be read.

## Release

Neither a commit nor its *sweeping task*[~][sweeping-task] releases a lease. So that whoever
discards history can tell which it may, *BulkManifests*[~][bulk-manifest] record what each event left its *Flow*[~][flow] at
and the `leases` that it relies on, and `marker_ranges` those of each
*marker*[~][commit-marker]. Every event after one that a *marker*[~][commit-marker] covers, and that
*marker*[~][commit-marker] itself, was accepted with a `min` no lower than the
*strength*[~][strength] there, so once no one starts from before that *marker*[~][commit-marker], weaker
leases can go. As `covers` never falls, neither does that *strength*[~][strength].
