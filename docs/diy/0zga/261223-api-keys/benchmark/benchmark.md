[api-key]: <../../../../glossary/api-key.md>
[basin]: <../../../../glossary/basin.md>
[flow]: <../../../../glossary/flow.md>
[grant]: <../../../../glossary/grant.md>
[jet]: <../../../../glossary/jet.md>
[measurements]: <measurements.json>

# Authorization measurements

AMD Ryzen 7 4800U, Linux, release build, 2026-12-23. An in-process S3 adds the stated
latency to every request, and the server's own files are in memory unless noted.

## Checks

64 clients leave 16 deltaflow requests unanswered each, one 256-byte event per request.
Requests per second, as means of three 3-second runs:

| Authorization | 30 ms | No added latency |
| --- | ---: | ---: |
| Off | 6,503 | 15,870 |
| One *API key*[~][api-key], one *grant*[~][grant] on everything | 6,506 | 15,909 |
| The same, among 200 such keys | 6,563 | 14,414 |
| One *API key*[~][api-key], a *grant*[~][grant] on each of the 64 *Flows*[~][flow] | 6,535 | 16,966 |

At 30 ms no cost shows, nor in a lone request's median, 75 ms with or without a key.
Runs without added latency differ from each other by up to 28%, too much to compare
three. Runs of 2 seconds that take turns do show a cost, as means of eight:

| Authorization | No added latency | |
| --- | ---: | ---: |
| Off | 16,166 | |
| One *API key*[~][api-key], one *grant*[~][grant] on everything | 14,768 | -9% |
| The same, among 200 such keys | 14,063 | -13% |

Half of these kept all keys in memory rather than reading them from `auth.turso` when
needed, and differed from the others by no more than 3%.

## Changes

One administrator makes 20 keys, each once the last is in effect everywhere:

| S3 latency | Files | p50 ms | Longest ms |
| ---: | --- | ---: | ---: |
| None | memory | 45 | 84 |
| 30 ms | memory | 231 | 256 |
| 100 ms | memory | 652 | 733 |
| None | encrypted SSD | 50 | 91 |
| 30 ms | encrypted SSD | 235 | 291 |

A change takes three events, one after another: the *Basin's*[~][basin], the *Jet's*[~][jet],
and the *Basin's*[~][basin] confirmation. Each takes a probe and a PUT, so S3's share is six round trips.
Other requests go on meanwhile.

## The database

With `auth.turso` on the encrypted SSD, and its pages in the system's cache:

| Keys | *Grants*[~][grant] | `auth.turso` | First check, p50 | The same again | Making a preview | Each change to it | Going back |
| ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 200 | 2,000 | 0.7 MiB | 23 µs | 1.4 µs | 4 ms | 2 ms | 2 ms |
| 2,000 | 20,000 | 5.3 MiB | 23 µs | 1.5 µs | 4 ms | 2 ms | 2 ms |
| 20,000 | 200,000 | 51.8 MiB | 24 µs | 24 µs | 4 ms | 2 ms | 2 ms |

The *Basin*[~][basin] prepares nothing else while it makes a preview, with one pending change
here, or goes back to one. A preview shares the pages of `auth.turso`, so neither grows with it.
The answers for 20,000 keys at once are more than a server remembers.

See the *raw measurements*[~][measurements].
