[basin]: <../../../../glossary/basin.md>
[basin-backup]: <../../../../basin-backup.md>
[bulk-order]: <../../../../glossary/bulk-order.md>
[flow]: <../../../../glossary/flow.md>
[measurements]: <measurements.json>
[milestone]: <../../../../glossary/milestone.md>
[timeline]: <../../../../glossary/timeline.md>
[turso-state]: <../../../../turso-state.md>
[virtual-file-system]: <../../../../glossary/virtual-file-system.md>

# Deltaflow measurements

AMD Ryzen 7 4800U, Linux, release build, 2026-12-30. An in-process S3 adds 30 ms to
every request, unless noted. Each client pipelines on one channel to a *Flow*[~][flow] of
its own, one 256-byte event per request. Runs last 3 seconds after a 1-second warm-up,
once each: read differences of a few percent as noise.

The servers' own files were on an encrypted SSD. Since servers *sync none of
them*[~][turso-state], memory serves no better: 64 clients with 16 unanswered requests got
about 5,700 requests/s with either, and 12,300 with no added S3 latency.

## Batches

64 clients leave 16 requests unanswered each. Requests per second:

| Most requests per batch | 1 pipelined batch | 2 | 4 |
| ---: | ---: | ---: | ---: |
| 32 | 386 | 840 | 856 |
| 64 | 664 | 1,645 | 1,658 |
| 128 | 1,337 | 3,178 | 3,103 |
| 256 | 2,569 | 5,824 | 5,020 |

PUTs to one *Timeline*[~][timeline] go one at a time, about 27 a second here, so throughput follows
the batch size. A second batch prepared during the first one's PUT doubles it; more
gain nothing. The *Basin*[~][basin] defaults to 256 requests and two batches.

The wait hardly matters. With batches of 128 and 64 clients that await each reply, 0,
2, and 10 ms gave 720, 763, and 699 requests/s; a lone client pays the wait in
full. The default stays 2 ms.

## Pipelining

| Clients | Unanswered requests each | Requests/s | p50 ms | p99 ms |
| ---: | ---: | ---: | ---: | ---: |
| 1 | 1 | 13 | 76 | 79 |
| 1 | 16 | 208 | 77 | 88 |
| 1 | 64 | 882 | 70 | 108 |
| 1 | 256 | 2,823 | 81 | 146 |
| 1 | 1,024 | 4,520 | 112 | 190 |
| 16 | 16 | 2,983 | 76 | 151 |
| 64 | 1 | 822 | 72 | 122 |
| 64 | 16 | 5,775 | 164 | 273 |
| 64 | 64 | 5,892 | 503 | 1,299 |

A lone request takes two round trips, a probe and its PUT, and about 16 ms more.
Clients that await each reply get one request per *Milestone*[~][milestone];
pipelining lets one client use most of the server.

## Shapes and S3 latency

64 clients with 16 unanswered requests, except where noted:

| Change | Requests/s | Events/s | p50 ms |
| --- | ---: | ---: | ---: |
| None | 5,775 | 5,775 | 164 |
| 4 *Flows*[~][flow] per request | 4,462 | 17,848 | 222 |
| 8 events per request | 4,714 | 37,712 | 215 |
| 4 KiB events | 4,202 | 4,202 | 223 |
| 64 KiB events, 16 clients | 601 | 601 | 365 |
| 1 MiB events, 4 clients with 4 requests | 45 | 45 | 311 |
| No added S3 latency | 13,320 | 13,320 | 78 |
| 5 ms | 11,883 | 11,883 | 83 |
| 100 ms | 2,154 | 2,154 | 445 |

Large requests are limited by the 8 MiB a batch may hold. The in-process S3 has no
bandwidth limit, so expect less of them elsewhere.

## Commits beside deltaflows

Other clients meanwhile commit to *Flows*[~][flow] of their own over HTTP, each one marker at a time.
Means of two runs each:

| Clients × unanswered | Committing clients | Requests/s | Their p50 ms | Commits/s | Their p50 ms |
| --- | ---: | ---: | ---: | ---: | ---: |
| 64 × 16 | 0 | 5,774 | 164 | | |
| 64 × 16 | 1 | 5,334 | 167 | 5 | 167 |
| 64 × 16 | 16 | 5,154 | 181 | 83 | 177 |
| 64 × 16 | 64 | 4,380 | 232 | 289 | 210 |
| 1 × 1 | 16 | 10 | 106 | 158 | 106 |

Both wait in one queue and share batches, so a commit takes as long as a deltaflow that
came with it. In a busy server that is two or three batches rather than one.

## Backups

These last 6 seconds and back up every second, as `BASINSYNC_BACKUP_MIN_BYTES=0` and
`BASINSYNC_BACKUP_MIN_GETS=0` have it, with 16 unanswered requests per client except
for the lone one. Means of two runs each:

| Clients | *Flows*[~][flow] per request | Requests/s, no backups | Backups | *BulkOrders*[~][bulk-order] of *Flows*[~][flow] | *Timeline*[~][timeline] events | Backed up by the end |
| ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 16 | 1 | 3,057 | 2,870 | 32 | 163 | 82 |
| 64 | 1 | 5,731 | 5,770 | 128 | 176 | 110 |
| 16 | 8 | 2,301 | 2,270 | 256 | 145 | 56 |
| 1, one at a time | 1 | 13 | 13 | 3 | 118 | 89 |

*BulkOrders*[~][bulk-order] are planned and recorded in events of their own, which cost at most 6% of the
throughput while backing up this often. That isn't enough to be worth sharing clients'
events instead.

## Where the index of recent events is

Measured on 2026-12-24, when a *Flow's*[~][flow] events were in a *Timeline*[~][timeline] of their own.
Events that no *backup*[~][basin-backup] covers have to be found without S3. Four servers
took turns:

- *first*: the events themselves in a local `recent.turso`, with *backups*[~][basin-backup] that read
  the *Timeline*[~][timeline] and hold *BulkOrders*[~][bulk-order] in memory;
- *journaled*: the events in local files, and an index of them in `default.turso`;
- *plain*: the same files, and the index in a local `recent.turso` that never syncs;
- *VFS*: the same, through the *VFS*[~][virtual-file-system] that keeps every
  *other database*[~][turso-state], which never syncs either.

Requests per second, and the mean size of a *Timeline*[~][timeline] event, as medians of 2 to 4 runs of 3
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

See the *raw measurements*[~][measurements].
