[analogue]: <glossary/analogue.md>
[basin]: <glossary/basin.md>
[bulk-manifest]: <glossary/bulk-manifest.md>
[bulk-order]: <glossary/bulk-order.md>
[commit-marker]: <glossary/commit-marker.md>
[epilogue-protocol]: <epilogue-protocol.md>
[flow]: <glossary/flow.md>
[follower-protocol]: <follower-protocol.md>
[heap-protocol]: <heap-protocol.md>
[jet]: <glossary/jet.md>
[jet-timeline]: <jet-timeline.md>
[leasing-window]: <glossary/leasing-window.md>
[milestone]: <glossary/milestone.md>
[node]: <glossary/node.md>
[strength]: <glossary/strength.md>
[sweeping-task]: <glossary/sweeping-task.md>
[timeline]: <glossary/timeline.md>
[viewpoint]: <glossary/viewpoint.md>

# Lease protocol

An event that a *Jet*[~][jet] appends may refer to *Heap nodes*[~][node] before any
*CommitMarker*[~][commit-marker] does. A *leasing window*[~][leasing-window] retains
them until a *marker*[~][commit-marker] covers that event. No lease expires by the clock:
the *Flow's*[~][flow] *strength*[~][strength] passes it.

## Clients

1. *Reserve*[~][heap-protocol] the *nodes*[~][node] with a `lease` retainer of some
   *strength*[~][strength], and upload them. Nothing checks later that an event's
   *nodes*[~][node] are there.
2. Send the events that refer to them in a *deltaflow*[~][jet-timeline]. Its `weakness`
   is at most the *strength*[~][strength] of any lease it relies on. Its `strength`
   becomes the *Flow's*[~][flow].
3. *Commit*[~][epilogue-protocol] a *marker*[~][commit-marker] with edges to the
   *nodes*[~][node] its state still needs, and with the last event that its state
   includes in `covers`. Cover only a *Milestone*[~][milestone] that the *Jet*[~][jet]
   confirmed to you or that you have read, as the *Basin*[~][basin] does not check it. If
   another client's event took that *Milestone*[~][milestone] instead, covering it would
   release leases which that event still needs. Cover no less than the *marker*[~][commit-marker]
   before did, or nothing: leases that only the earlier one would release may otherwise wait
   for another that covers as much.

Every later delta needs a `weakness` no lower than the *Flow's*[~][flow]
*strength*[~][strength], so raising that ends the use of weaker leases, other clients'
too. Raise it no faster than the slowest upload: a time some grace period ago serves, or
the current *strength*[~][strength] again. A client whose lease was passed reserves the
same *nodes*[~][node] with a stronger one, and uploads again those that are gone.

A lease that no event relied on goes with the rest. One as strong as its
*Flow*[~][flow] stays until the *Flow*[~][flow] is stronger.

## Release

The *Basin*[~][basin] learns of events only from the *Flow's*[~][flow]
*BulkOrders*[~][bulk-order], never from the *Jet's*[~][jet] *Timeline*[~][timeline], and
a commit waits for neither. Its *sweeping task*[~][sweeping-task] keeps `covers`:

1. Release the `_a_` edges at once.
2. Without `covers`, stop there. Otherwise find the *BulkOrder*[~][bulk-order] that holds
   that *Milestone*[~][milestone]: LIST one key of the *Flow's*[~][flow]
   *Analogue*[~][analogue], from the *Milestone's*[~][milestone] own position on, and
   compare its `highest`. Fetch only its *BulkManifest*[~][bulk-manifest].
3. If there is none yet, move the task's `prioritized` into the future, further each time
   up to an hour, since each move is an event.
4. Otherwise raise the *Basin's*[~][basin] *strength*[~][strength] for the
   *Flow*[~][flow] to the one at that *Milestone*[~][milestone], if that is higher, in the
   same transaction as the first release, or alone if there is none. No weaker lease can
   be reserved from then on.
5. Release the `_w_` edges below it, in bounded transactions. Delete the task in the one
   that leaves none, along with the *Flow's*[~][flow] tasks of earlier
   *Viewpoints*[~][viewpoint] that have only a *BulkOrder*[~][bulk-order] to wait for. Such
   a task may name a *Milestone*[~][milestone] that never comes.

This is safe because every event after the covered one was accepted with a `weakness`
no lower than the *strength*[~][strength] there, and the *marker*[~][commit-marker] itself
retains what its state needs of the events before. The *Basin's*[~][basin]
*strength*[~][strength] is never above the *Jet's*[~][jet], so what the *Basin*[~][basin]
releases the *Jet*[~][jet] already refuses to rely on.

The *Basin*[~][basin] uploads no *BulkOrder*[~][bulk-order] itself. The
*Jet*[~][jet] *plans each event into one*[~][jet-timeline] in time, however quiet its
*Flow*[~][flow] is; if none leads, the *Jet*[~][jet] in the *Basin's*[~][basin] own
server *takes over*[~][follower-protocol] and does.
