[branching-protocol]: <../branching-protocol.md>
[deltaflow-protocol]: <../deltaflow-protocol.md>
[flow]: <flow.md>
[flow-compaction]: <flow-compaction.md>
[lease-protocol]: <../lease-protocol.md>
[leasing-window]: <leasing-window.md>

# Strength

Up to 64 bytes that order a *Flow's*[~][flow]
*leases*[~][leasing-window]. Compare them lexicographically; a prefix comes first.

A *Flow's*[~][flow] strength is the greatest `strength` of the
*deltas*[~][deltaflow-protocol] it has accepted, so it only rises. Before the first it is empty, or
*what a branch starts with*[~][branching-protocol]. It refuses a delta with a lower
one, or whose events rely on a weaker lease. Its *floor*[~][lease-protocol] follows as it is
*compacted*[~][flow-compaction], and it refuses leases weaker than that.
