# Protocol specification interface

Protocol specs written by different people can only be compared, replayed
against each other, or driven against one server if they agree on what a step
is and what can be seen. This page fixes those names and shapes. It says nothing
about when a step is allowed or what it does: that comes from the
documentation.

Write `epilogue.qnt`, `timeline.qnt`, and `heap.qnt`, each holding one module of
the same name.

- **Actions.** Each action below is a Quint `action` with exactly these
  parameters, in this order. `step` is an `any` that offers each of them, with
  its own `nondet` per parameter, named as the parameter, directly before it.
  (One `nondet` shared by several actions makes simulation about 100 times
  slower.) Offer no other actions. If the documentation forbids a listed
  action, or never lets it happen, leave it disabled and say so.
- **Observable state.** Declare the listed `var`s with exactly these types. Add
  any private variables you like.
- **Invariants.** `val safety` is the conjunction of your invariants. Name each
  reachability check `witness_…`, written so that reaching it violates it.
- Use the constants given, so traces carry over. Do not use the Quint builtins
  `next`, `tail`, or `to` as names.

Type names and private helpers are yours; only the structure matters. Maps hold
every listed key from `init` on, unless described as partial. A down server
reports zero for its numbers.

## `epilogue`: one sequence of conditionally written objects

Servers `"s1"`, `"s2"`; Viewpoints `0.to(2)`; bodies `"x"`, `"y"`. Both servers
start running on an empty bucket. A PUT that stores an object may `collide`
with the empty-reference ETag only if the margin counter it stores is below 2; a
PUT that stores nothing has `collide` false. `BASINSYNC_MARGIN_RETRY_LIMIT` is 1.
Each server writes one commit at a time.

| Action | Step |
| --- | --- |
| `submit(s, vp, body, valid)` | a client commit arrives; `valid` is false when its content fails validation. Rejections reply in this step |
| `putNew(s, collide)` | `PutObject` with `If-None-Match: *` |
| `inspect(s)` | read the key after 412 |
| `putOver(s, collide)` | `If-Match` on the sentinel's ETag, or on an entry in progress the server gave up republishing |
| `rewrite(s, collide)` | the ETag postcondition failed: bump the margin and PUT with `If-Match` |
| `crash(s)` | the process dies, serving or recovering |
| `restart(s)` | it starts and recovers, or reads what it must republish first; it is up once it has recovered, or has given up republishing. Repeated after losing a republication |
| `republish(s, collide)` | recovery republishes a publication in progress |
| `placeSentinel(vp)` | an operator places a trailing sentinel |
| `compact(vp)` | Epilogue compaction replaces a retired marker |

```quint
var bucket: int -> { kind: str, body: str, pending: bool }
  // kind "absent" | "sentinel" | "data" | "tombstone"; body "" unless data;
  // pending: nonempty, with the empty-reference ETag
var up: str -> bool
var expected: str -> int          // the server's next Viewpoint
var reply: { server: str, status: int, viewpoint: int }
  // the last reply sent by anyone, initially { "", 0, 0 }. viewpoint: the
  // committed one for 201, the expected one for 409, otherwise 0
```

## `timeline`: the Basin Timeline

Servers `"s1"`, `"s2"`; Milestones `1.to(4)`; at most 2 requests per batch;
Flows `"f1"`, `"f2"`. Requests may be admitted in any order: `"r1"` commits `f1` at
Viewpoint 0, `"r2"` `f1` at 1, `"r3"` `f2` at 0, and `"r4"` `f1` at 0 again.
Requests pass content checks before they are queued. A client may resubmit a
request after 503 or after no reply. Creating an event is one step: `epilogue`
covers how. A backup's own reservation and commit events are one `"backup"`
event, which commits nothing. Both servers start running on an empty Timeline.

| Action | Step |
| --- | --- |
| `submit(s, r)` | admit a request to the queue, which holds at most 4 |
| `prepare(s, batch)` | close a batch holding this set of queued requests, probing first where required |
| `publish(s)` | complete the next conditional PUT, won or lost |
| `publishFail(s, written)` | the next PUT fails with its outcome unknown; `written`: it was stored if it could be |
| `probeFail(s)` | a write's probe, for queued requests, fails |
| `ack(s)` | answer the oldest batch; for a backup, publish its anchor |
| `catchUp(s)` | ingest the next event |
| `crash(s)`, `restart(s)` | the process dies; it starts and recovers |
| `backup(s)` | pin the server's applied Milestone and queue the backup's event, probing first where required |
| `placeSentinel(m)` | an operator places a trailing sentinel |

```quint
var timeline: int -> { kind: str, writer: str,
  commits: Set[{ req: str, flow: str, viewpoint: int }],
  parent: Set[{ req: str, flow: str, viewpoint: int }] }
  // partial: only Milestones holding an object. kind "event" | "backup" | "sentinel".
  // parent: the commits of the event whose digest this one names as its
  // predecessor, empty for none
var up: str -> bool
var applied: str -> int           // the Milestone the server has materialized
var replies: str -> { status: int, milestone: int }
  // by request. status 0: open or never submitted; -1: no reply (crash).
  // milestone: the one reported with 201, otherwise 0
var anchors: int -> (str -> int)  // partial, by anchored Milestone: each Flow's
                                  // next Viewpoint in the backup
```

## `heap`: one Flow's Heap

Nodes `"a"`, `"b"` (height 0), `"c"` (height 1, children a, b), `"d"` (height 2,
children b, c). Viewpoints `0.to(1)`. Revisions are `1.to(7)`, taken in order
by new allocations. A retainer is a parent's node id, `"_a_0"`/`"_a_1"` for
staging at a Viewpoint, or `"_m_0"`/`"_m_1"` for its CommitMarker. Each
database transaction is one step and so is each object operation.

| Action | Step |
| --- | --- |
| `reserve(n)` | reserve a node at the Flow's next Viewpoint |
| `upload(n, rev)` | a client PUTs through a write URL it was ever given |
| `verify(n)` | observe the upload and cache its ETag, when not yet cached |
| `commit(roots)` | commit at the next Viewpoint with these edges |
| `sweepEdge(vp, n)` | remove one staging edge |
| `finishSweep(vp)` | remove the sweeping task |
| `releaseChild(p, c)` | a freed parent releases one child |
| `issueErase(n)` | issue the DELETE of a freed allocation |
| `landErase(n, rev)` | S3 applies an issued DELETE, possibly late or again |
| `ackErase(n, rev)` | a DELETE that landed is acknowledged, perhaps again |
| `markNode(vp, n)` | mark one node of a committed graph |
| `copyToOld(n)` | COPY to the old generation |
| `deleteYoung(n)` | promotion's young DELETE succeeds, perhaps again |
| `recordPromoted(n)` | record `promoted` |
| `publishSign(vp)` | create the PromotionSign |
| `completeTask(vp)` | remove the marking task |

```quint
var rows: str -> { rev: int, verified: bool, freed: bool, marked: bool, promoted: bool }  // partial
var edges: Set[(str, str)]        // (node, retainer)
var young: Set[(str, int)]        // objects stored, by (node, revision)
var old: Set[(str, int)]
var viewpoint: int                // the Flow's next Viewpoint
var sweeping: Set[int]            // Viewpoints with a sweeping task
var marking: Set[int]
var signs: Set[int]
```
