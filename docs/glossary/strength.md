[deltaflow-protocol]: <../deltaflow-protocol.md>
[flow]: <flow.md>

# Strength

Up to 64 bytes, empty at first, that order what a *Flow's*[~][flow]
events rely on. Compare them lexicographically; a prefix comes first.

A *Flow's*[~][flow] strength is the greatest `strength` of the
*deltas*[~][deltaflow-protocol] it has accepted, so it only rises. It refuses a delta with a lower
one, or whose events rely on something weaker, by the `min` of their `leases`.
