[follower]: <../../../../glossary/follower.md>
[follower-protocol]: <../../../../follower-protocol.md>
[iroh]: <../../../../glossary/iroh.md>
[jet]: <../../../../glossary/jet.md>
[leader]: <../../../../glossary/leader.md>
[measurements]: <measurements.json>

# Follower measurements

AMD Ryzen 7 4800U, Linux, release build, 2026-12-23. Both servers and their clients
share the machine, connected over loopback, and an in-process S3 adds 30 ms to every
request. *Jet*[~][jet] clients append one 256-byte event per request, each to a Flow
of its own.

## Forwarding

A lone request took a median of 98.9–99.9 ms from its *leader*[~][leader], and
99.6–99.9 ms through a *follower*[~][follower], in three runs of each: *iroh*[~][iroh]
adds at most about 1 ms here.
Both are slower than the *Jet's*[~][jet] own page reports, as was a build from before
followers, measured again: compare only within a table.

With 16 clients that each leave requests unanswered, a *follower*[~][follower] was
faster in some runs and slower in others:

| Batch wait, ms | Unanswered each | Leader requests/s | Follower requests/s |
| ---: | ---: | ---: | ---: |
| 2 | 4 | 624 | 832 |
| 2 | 16 | 3,371 | 2,718 |
| 5 | 4 | 581 | 859 |
| 5 | 16 | 2,309 | 3,190 |
| 10 | 4 | 581 | 560 |
| 10 | 16 | 2,309 | 2,993 |

The difference is about one S3 round trip per request, in either direction. It fits
clients' next requests just making or just missing the batch being prepared, which a
millisecond decides, rather than a cost of forwarding.

## Takeover

From the *leader's*[~][leader] end to a *follower's*[~][follower] first success:

| The leader | `BASINSYNC_LEADER_TIMEOUT_MS` | Seconds |
| --- | ---: | ---: |
| stops cleanly | 10,000 | 0.65, 0.66, 0.67, 1.01 |
| is killed | 10,000 | 16.7, 19.0, 19.0, 26.1 |
| is killed | 2,000 | 9.6 in all eight runs |

After a kill, the connection first takes 5 seconds to be given up. Then the
*timeout*[~][follower-protocol] and its random part begin, checked after each attempt
to reach the old *leader*[~][leader]. An attempt takes about 2.3 seconds, so takeovers
fall on multiples of that, and a random part below it changes little. Two
*followers*[~][follower] that act together cost only a lost race.

See the *raw measurements*[~][measurements].
