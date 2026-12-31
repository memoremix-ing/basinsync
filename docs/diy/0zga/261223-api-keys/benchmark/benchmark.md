[api-key]: <../../../../glossary/api-key.md>
[flow]: <../../../../glossary/flow.md>
[grant]: <../../../../glossary/grant.md>
[measurements]: <measurements.json>

# Authorization measurements

AMD Ryzen 7 4800U, Linux, release build, 2026-12-30. An in-process S3 adds the stated
latency to every request, and the server's own files are on an encrypted SSD.

## Checks

64 clients leave 16 deltaflow requests unanswered each, one 256-byte event per request, to a
server that makes no backups. Requests per second, as means of four 3-second runs that take turns:

| Authorization | 30 ms | No added latency | |
| --- | ---: | ---: | ---: |
| Off | 5,782 | 12,029 | |
| One *API key*[~][api-key], one *grant*[~][grant] on everything | 5,664 | 11,196 | -7% |
| The same, among 200 such keys | 5,822 | 10,810 | -10% |

At 30 ms no cost shows. A *grant*[~][grant] on each of the 64 *Flows*[~][flow] costs no more than one on
everything: with backups, as means of three runs, those got 5,766 and 5,712 requests/s at
30 ms, and 12,053 and 12,019 with no added latency.

## Changes

One administrator makes 20 keys, each once the last is in effect:

| S3 latency | p50 ms | Longest ms |
| ---: | ---: | ---: |
| None | 19 | 38 |
| 30 ms | 79 | 100 |
| 100 ms | 219 | 241 |

A change takes one event, so a probe and a PUT. Other requests go on meanwhile.

## The database

With its pages in the system's cache, as measured on 2026-12-23:

| Keys | *Grants*[~][grant] | `auth.turso` | First check, p50 | The same again |
| ---: | ---: | ---: | ---: | ---: |
| 200 | 2,000 | 0.7 MiB | 23 µs | 1.4 µs |
| 2,000 | 20,000 | 5.3 MiB | 23 µs | 1.5 µs |
| 20,000 | 200,000 | 51.8 MiB | 24 µs | 24 µs |

The answers for 20,000 keys at once are more than a server remembers.

See the *raw measurements*[~][measurements].
