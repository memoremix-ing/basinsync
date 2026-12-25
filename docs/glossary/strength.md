[basin]: <basin.md>
[commit-marker]: <commit-marker.md>
[flow]: <flow.md>
[jet]: <jet.md>
[lease-protocol]: <../lease-protocol.md>
[leasing-window]: <leasing-window.md>

# Strength

Up to 64 bytes, empty at first, that order a *Flow's*[~][flow]
*leases*[~][leasing-window]. Compare them lexicographically; a prefix comes first.

A *Flow's*[~][flow] strength only rises. The *Jet's*[~][jet] is the greatest `strength`
of the deltas it has accepted, and it refuses a delta whose `strength` or `weakness`
is lower. The *Basin's*[~][basin] follows once a *marker*[~][commit-marker]
*covers*[~][lease-protocol] those deltas, and it refuses weaker leases.

A delta's `weakness` is the lowest strength of any lease its events rely on.
