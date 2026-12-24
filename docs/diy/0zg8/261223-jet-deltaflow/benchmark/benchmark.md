[basin]: <../../../../glossary/basin.md>
[bulk-order]: <../../../../glossary/bulk-order.md>
[flow]: <../../../../glossary/flow.md>
[jet]: <../../../../glossary/jet.md>
[measurements]: <measurements.json>
[milestone]: <../../../../glossary/milestone.md>
[timeline]: <../../../../glossary/timeline.md>
[turso-state]: <../../../../turso-state.md>

# Deltaflow measurements

AMD Ryzen 7 4800U, Linux, release build, 2026-12-23. An in-process S3 adds 30 ms to
every request, unless noted. Each client pipelines on one channel to a *Flow*[~][flow] of
its own, one 256-byte event per request. Runs last 3 seconds after a 1-second warm-up,
once each: read differences of a few percent as noise.

The servers' own files were in memory. Since servers *sync none of them*[~][turso-state], an
encrypted SSD serves as well: 64 clients with 16 unanswered requests got about 6,500 requests/s
there, and 17,500 with no added S3 latency. With syncs those were 6,000 and 6,400.

## Batches

64 clients leave 16 requests unanswered each. Requests per second:

| Most requests per batch | 1 pipelined batch | 2 | 4 |
| ---: | ---: | ---: | ---: |
| 32 | 447 | 938 | 938 |
| 64 | 725 | 1,856 | 1,838 |
| 128 | 1,471 | 3,477 | 3,520 |
| 256 | 2,837 | 6,677 | 5,056 |

PUTs to one *Timeline*[~][timeline] go one at a time, about 28 a second here, so throughput follows
the batch size. A second batch prepared during the first one's PUT doubles it; more
gain nothing. Clients that have few requests get the same latency at any batch
size, so a *Jet*[~][jet] defaults to 256 requests, against the *Basin's*[~][basin] 32.

The wait hardly matters. With batches of 128 and 64 clients that await each reply, 0,
2, and 10 ms gave 818, 938, and 661 requests/s; a lone client pays the wait in
full. The default stays 2 ms.

## Pipelining

| Clients | Unanswered requests each | Requests/s | p50 ms | p99 ms |
| ---: | ---: | ---: | ---: | ---: |
| 1 | 1 | 14 | 75 | 77 |
| 1 | 16 | 213 | 76 | 78 |
| 1 | 64 | 917 | 69 | 76 |
| 1 | 256 | 3,030 | 75 | 108 |
| 1 | 1,024 | 5,290 | 105 | 117 |
| 64 | 1 | 949 | 69 | 77 |
| 64 | 16 | 6,592 | 157 | 162 |
| 64 | 64 | 6,677 | 349 | 1,029 |

A lone request takes two round trips, a probe and its PUT, and about 15 ms more.
Clients that await each reply get one request per *Milestone*[~][milestone];
pipelining lets one client use most of the server.

## Shapes and S3 latency

64 clients with 16 unanswered requests, except where noted:

| Change | Requests/s | Events/s | p50 ms |
| --- | ---: | ---: | ---: |
| None | 6,592 | 6,592 | 157 |
| 4 *Flows*[~][flow] per request | 4,629 | 18,516 | 226 |
| 8 events per request | 5,824 | 46,592 | 176 |
| 4 KiB events | 5,397 | 5,397 | 194 |
| 64 KiB events, 16 clients | 1,254 | 1,254 | 203 |
| 1 MiB events, 4 clients with 4 requests | 69 | 69 | 232 |
| No added S3 latency | 17,344 | 17,344 | 59 |
| 5 ms | 13,930 | 13,930 | 74 |
| 100 ms | 2,410 | 2,410 | 437 |

Large requests are limited by the 8 MiB a batch may hold. The in-process S3 has no
bandwidth limit, so expect less of them elsewhere.

## Backups

No run above is long enough for a backup to become due. These last 6 seconds and
back up every second, as `BASINSYNC_BACKUP_MIN_BYTES=0` and
`BASINSYNC_BACKUP_MIN_GETS=0` have it, with 16 unanswered requests per client except
for the lone one. They compare *BulkOrders*[~][bulk-order] with a build that instead
copied each event to an object of its own; means of two runs each:

| Clients | *Flows*[~][flow] per request | Requests/s, copies | *BulkOrders*[~][bulk-order] | *Flow*[~][flow] objects, copies | *BulkOrders*[~][bulk-order] | Backed up by the end, copies | *BulkOrders*[~][bulk-order] |
| ---: | ---: | ---: | ---: | ---: | ---: | --- | --- |
| 16 | 1 | 3,322 | 2,953 | 2,598 | 32 | nothing | half |
| 64 | 1 | 5,877 | 5,258 | 2,646 | 64 | nothing | a tenth |
| 16 | 8 | 2,002 | 2,057 | 2,761 | 202 | nothing | a tenth |
| 1, one at a time | 1 | 10 | 10 | 39 | 2 | half | half |

Copies cost a PUT per event, a few hundred a second, so under load they fell ever
further behind and no backup finished. *BulkOrders*[~][bulk-order] keep up, at up to
11% of the throughput while backing up this often. The default
thresholds make backups much rarer; what they cost then is not measured.

See the *raw measurements*[~][measurements].
