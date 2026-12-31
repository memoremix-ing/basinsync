[basin]: <basin.md>
[bulk-order]: <bulk-order.md>
[compaction-protocol]: <../compaction-protocol.md>
[deltaflow-protocol]: <../deltaflow-protocol.md>
[flow]: <flow.md>
[reservoir]: <reservoir.md>
[timeline]: <timeline.md>

# Analogue

A *Reservoir's*[~][reservoir] collection of *BulkOrders*[~][bulk-order],
coalescing contiguous *Timeline*[~][timeline] history for fewer fetches.

A *Basin's*[~][basin] is redundant: its *Timeline*[~][timeline] has the same events. A
*Flow's*[~][flow] is what its clients
recover from. Its orders are one gapless sequence but for what is
*erased*[~][compaction-protocol], which the *Basin*[~][basin]
*indexes and completes*[~][deltaflow-protocol] before a backup covers their events.
