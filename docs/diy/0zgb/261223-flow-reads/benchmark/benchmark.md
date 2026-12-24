[basin-backup]: <../../../../basin-backup.md>
[bulk-order]: <../../../../glossary/bulk-order.md>
[flow]: <../../../../glossary/flow.md>
[flow-reads]: <../../../../flow-reads.md>
[follower]: <../../../../glossary/follower.md>
[jet]: <../../../../glossary/jet.md>
[measurements]: <measurements.json>
[timeline]: <../../../../glossary/timeline.md>
[turso-state]: <../../../../turso-state.md>
[virtual-file-system]: <../../../../glossary/virtual-file-system.md>

# Flow read measurements

AMD Ryzen 7 4800U, Linux, release build, 2026-12-24. An in-process S3 adds the stated
latency to every request, 30 ms by default. Each client appends to a *Flow*[~][flow] of its
own, and each request has one event, unless noted.

## Where the index of recent events is

Events that no *backup*[~][basin-backup] covers have to be found without S3. Four servers
took turns:

- *first*: the events themselves in a local `recent.turso`, with *backups*[~][basin-backup] that read
  the *Timeline*[~][timeline] and hold *BulkOrders*[~][bulk-order] in memory;
- *journaled*: the events in local files, and an index of them in `default.turso`;
- *plain*: the same files, and the index in a local `recent.turso` that never syncs;
- *VFS*: the same, through the *VFS*[~][virtual-file-system] that keeps every
  *other database*[~][turso-state], which never syncs either.

Requests per second, and the mean size of a *Jet*[~][jet] event, as medians of 2 to 4 runs of 3
to 6 seconds:

| Clients × unanswered, event bytes | First | Journaled | Plain | VFS |
| --- | ---: | ---: | ---: | ---: |
| 16 × 16, 256 | 3,413, 206 KiB | 3,352, 258 KiB | 3,438, 207 KiB | 3,393, 206 KiB |
| 16 × 16, 256, no latency | 10,301, 206 KiB | 7,968, 299 KiB | 9,282, 207 KiB | 9,706, 215 KiB |
| 16 × 16, 4 KiB | 3,047, 667 KiB | 2,900, 735 KiB | 2,960, 657 KiB | 2,992, 664 KiB |
| 16 × 16, 64 KiB | 1,012, 5.8 MiB | 1,085, 5.9 MiB | 1,025, 5.7 MiB | 1,053, 5.9 MiB |
| 16 × 4, 1 MiB | 74, 6.4 MiB | 78, 6.3 MiB | 77, 6.4 MiB | 80, 6.5 MiB |
| 16 × 16, 64, to 64 *Flows*[~][flow] each | 1,010, 1.6 MiB | 718, 2.4 MiB | 962, 1.6 MiB | 910, 1.7 MiB |
| 16 × 2, 256, to 8 *Flows*[~][flow] each, 5 ms, 64 tails | 573, 245 KiB | 482, 475 KiB | 584, 245 KiB | 570, 245 KiB |

Journaling the index costs up to a quarter of the small requests, and up to twice the bytes.
The two local forms differ by less than their runs do, so the index goes through the
*VFS*[~][virtual-file-system] like everything else.

With a *backup*[~][basin-backup] of everything once the clients stop, medians of 3 runs:

| | First | Journaled | Plain | VFS |
| --- | ---: | ---: | ---: | ---: |
| 16 × 2, 64 KiB: GETs of the *Timeline*[~][timeline] | 70 | 0 | 0 | 0 |
| the server's peak memory | 272 MiB | 106 MiB | 114 MiB | 108 MiB |
| time until all is backed up | 3.8 s | 2.8 s | 2.7 s | 2.7 s |
| 16 × 4, 256, to 16 *Flows*[~][flow] each: GETs | 69 | 0 | 0 | 0 |
| the server's peak memory | 165 MiB | 125 MiB | 99 MiB | 101 MiB |
| time until all is backed up | 3.8 s | 4.3 s | 4.3 s | 4.3 s |

Recovery from about 3,500 requests to 64 *Flows*[~][flow] each took 4.5 seconds in the first
form, 3.8 journaled, 4.3 plain, and 4.5 through the *VFS*[~][virtual-file-system].

## What it costs those who append

The server from before *Flow reads*[~][flow-reads], and the last form of this one, in turns,
with no readers, as medians of three 3-second runs:

| Clients × unanswered, event bytes | Before | After | Peak memory before | After |
| --- | ---: | ---: | ---: | ---: |
| 16 × 16, 256 | 3,252/s | 3,346/s | 71 MiB | 55 MiB |
| 16 × 16, 256, no latency | 9,702/s | 9,292/s | 117 MiB | 60 MiB |
| 16 × 16, 64 KiB | 827/s | 808/s | 498 MiB | 266 MiB |
| 16 × 16, 64, to 64 *Flows*[~][flow] each | 965/s | 829/s | 138 MiB | 130 MiB |

Runs of one form differ by up to 17%. The index costs most when each request goes to many
*Flows*[~][flow], as it has a row for each.

## Tails

Each client leaves 8 requests of one 256-byte event unanswered. Tails are spread
evenly over the clients' *Flows*[~][flow], 64 to a connection. A tail's delay runs from
when its client made the event until the tail has it, so it includes the append, and
any wait behind the client's other requests:

| Clients | Tails | Appended | Answer, p50 | Tail, p50 | Tail, p99 | Delivered |
| ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 1 | 0 | 104/s | 76 ms | | | |
| 1 | 16 | 104/s | 78 ms | 84 ms | 164 ms | 1,664/s |
| 1 | 1,024 | 107/s | 74 ms | 91 ms | 174 ms | 111,800/s |
| 16 | 0 | 1,781/s | 72 ms | | | |
| 16 | 1,024 | 1,808/s | 71 ms | 83 ms | 160 ms | 115,392/s |
| 1, by a *follower*[~][follower] | 16 | 104/s | 78 ms | 92 ms | 173 ms | 1,664/s |

1,024 tails do not slow those who append.

## Ranges

One client appends 1 KiB events for 10 seconds, 16 per request, then readers ask for the whole
*Flow*[~][flow] at once. They do not follow the links, so this is the server's work alone:

| Readers | Events each | Links each | Other replies each | Events per second, all |
| ---: | ---: | ---: | ---: | ---: |
| 1 | 98,656 | 12 | 44 | 495,958 |
| 8 | 98,208 | 20 | 7 | 1,647,123 |

Links cover the *BulkOrders*[~][bulk-order] made so far, and feeds the rest, as
*Reading Flows*[~][flow-reads] requires.

See the *raw measurements*[~][measurements].
