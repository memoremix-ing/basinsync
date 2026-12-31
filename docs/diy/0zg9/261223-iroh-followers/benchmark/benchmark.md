[flow]: <../../../../glossary/flow.md>
[follower]: <../../../../glossary/follower.md>
[follower-protocol]: <../../../../follower-protocol.md>
[iroh]: <../../../../glossary/iroh.md>
[leader]: <../../../../glossary/leader.md>
[measurements]: <measurements.json>

# Follower measurements

AMD Ryzen 7 4800U, Linux, release build, 2026-12-30. Both servers and their clients
share the machine, connected over loopback, and an in-process S3 adds 30 ms to every
request. Clients append one 256-byte event per request, each to a *Flow*[~][flow] of its own.

## Forwarding

A lone request took a median of 76.4–76.7 ms from its *leader*[~][leader], and
77.4–77.6 ms through a *follower*[~][follower], in three runs of each: *iroh*[~][iroh]
adds about 1 ms here.

With 16 clients that each leave requests unanswered, a *follower*[~][follower] got
as much, or up to a sixth less, in one run of each:

| Batch wait, ms | Unanswered each | Leader requests/s | Follower requests/s |
| ---: | ---: | ---: | ---: |
| 2 | 4 | 794 | 794 |
| 2 | 16 | 2,961 | 2,455 |
| 5 | 4 | 794 | 773 |
| 5 | 16 | 2,906 | 2,966 |
| 10 | 4 | 752 | 730 |
| 10 | 16 | 2,906 | 2,618 |

Where they differ, requests wait about one S3 round trip longer. It fits clients' next
requests just missing the batch being prepared, which a millisecond decides, rather
than a cost of forwarding.

## Takeover

From the *leader's*[~][leader] end to a *follower's*[~][follower] first success:

| The leader | `BASINSYNC_LEADER_TIMEOUT_MS` | Seconds |
| --- | ---: | ---: |
| stops cleanly | 10,000 | 0.6, 1.1, 1.1, 1.5 |
| is killed | 10,000 | 21.4, 23.7, 23.7, 26.1 |
| is killed | 2,000 | 12.0 in all four runs |

After a kill, the connection first takes 5 seconds to be given up. Then the
*timeout*[~][follower-protocol] and its random part begin, checked after each attempt
to reach the old *leader*[~][leader]. An attempt takes about 2.3 seconds, so takeovers
fall on multiples of that, and a random part below it changes little. Two
*followers*[~][follower] that act together cost only a lost race.

See the *raw measurements*[~][measurements].
