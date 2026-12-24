---
prerequisites:
  - 0zga/261223-api-keys
---

[benchmark]: <benchmark/benchmark.md>
[bulk-order]: <../../../glossary/bulk-order.md>
[development]: <../../../development.md>
[flow]: <../../../glossary/flow.md>
[flow-reads]: <../../../flow-reads.md>
[follower]: <../../../glossary/follower.md>
[grant]: <../../../glossary/grant.md>
[jet]: <../../../glossary/jet.md>
[leader]: <../../../glossary/leader.md>
[milestone]: <../../../glossary/milestone.md>
[turso-state]: <../../../turso-state.md>

# Flow reads

Let clients read a range of a *Flow*[~][flow], or its tail, over the
connections they append on, from any server and without a read of S3 by it. Follow
*Reading Flows*[~][flow-reads].

1. Specify the protocol in Quint, with servers that fall behind and restart from a backup,
   and *grants*[~][grant] that change. A reader gets each event once, in order, and only what
   its *grant*[~][grant] covered; nothing is linked to that isn't uploaded; what a
   server can't link to, it has; and a refusal or an end is never told from an old prefix.
2. Record where each event ends, and its update id, with every
   *BulkOrder*[~][bulk-order] planned.
3. Keep recent events *on disk*[~][turso-state] on every server, and an index of them,
   through failed transactions, replay, backups, and recovery. *Measure*[~][benchmark] the
   index in a database of its own against journaling it in `default.turso`.
4. Make both kinds of *BulkOrder*[~][bulk-order] from those files instead of from
   memory or S3.
5. Serve ranges, then tails, on *leaders*[~][leader] and *followers*[~][follower]. Wake
   only the tails of *Flows*[~][flow] that an event appends to.
6. Bound what readers can make the server hold.

Test every range of a *Flow*[~][flow] before, during, and after a backup, with S3
refusing the server's reads; ranges that begin and end inside a *BulkOrder*[~][bulk-order];
events of the largest size; tails across a change of *leader*[~][leader]; a
*follower*[~][follower] asked for an event it hasn't heard of; keys revoked in the middle of a
tail; readers that take nothing; and stops. *Measure*[~][benchmark] what readers cost those who
append, how soon a tail has an event, and how many tails a server feeds. Run the
*development checks*[~][development].

Leave several *Flows*[~][flow] in one stream, waiting for a given *Jet*[~][jet]
*Milestone*[~][milestone], merging small *BulkOrders*[~][bulk-order], and moving old
manifests out of `default.turso`, which grows with every event, for later.
