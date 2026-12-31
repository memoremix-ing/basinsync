[bulk-order]: <../../../../glossary/bulk-order.md>
[flow]: <../../../../glossary/flow.md>
[flow-reads]: <../../../../flow-reads.md>
[follower]: <../../../../glossary/follower.md>
[measurements]: <measurements.json>

# Flow read measurements

AMD Ryzen 7 4800U, Linux, release build, 2026-12-30. An in-process S3 adds 30 ms to every
request. Each client appends to a *Flow*[~][flow] of its own.

## Tails

Each client leaves 8 requests of one 256-byte event unanswered. Tails are spread
evenly over the clients' *Flows*[~][flow], 64 to a connection. A tail's delay runs from
when its client made the event until the tail has it, so it includes the append, and
any wait behind the client's other requests:

| Clients | Tails | Appended | Answer, p50 | Tail, p50 | Tail, p99 | Delivered |
| ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 1 | 0 | 104/s | 77 ms | | | |
| 1 | 16 | 104/s | 77 ms | 84 ms | 165 ms | 1,664/s |
| 1 | 1,024 | 109/s | 73 ms | 94 ms | 176 ms | 112,130/s |
| 16 | 0 | 1,576/s | 78 ms | | | |
| 16 | 1,024 | 1,606/s | 72 ms | 91 ms | 208 ms | 104,512/s |
| 1, by a *follower*[~][follower] | 16 | 104/s | 79 ms | 93 ms | 173 ms | 1,664/s |

1,024 tails do not slow those who append.

## Ranges

One client appends 1 KiB events for 10 seconds, 16 per request, then readers ask for the whole
*Flow*[~][flow] at once. They do not follow the links, so this is the server's work alone:

| Readers | Events each | Links each | Other replies each | Events per second, all |
| ---: | ---: | ---: | ---: | ---: |
| 1 | 115,312 | 25 | 45 | 1,035,721 |
| 8 | 115,824 | 24 | 44 | 2,069,027 |

Links cover the *BulkOrders*[~][bulk-order] made so far, and feeds the rest, as
*Reading Flows*[~][flow-reads] requires.

See the *raw measurements*[~][measurements].
