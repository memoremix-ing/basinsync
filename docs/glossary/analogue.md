[basin]: <basin.md>
[bulk-order]: <bulk-order.md>
[flow]: <flow.md>
[jet]: <jet.md>
[jet-timeline]: <../jet-timeline.md>
[reservoir]: <reservoir.md>
[timeline]: <timeline.md>

# Analogue

A *Reservoir's*[~][reservoir] collection of *BulkOrders*[~][bulk-order],
coalescing contiguous *Timeline*[~][timeline] history for fewer fetches.

A *Basin's*[~][basin] or *Jet's*[~][jet] is redundant: its orders may overlap or leave
gaps, which its *Timeline*[~][timeline] fills. A *Flow's*[~][flow] is what its clients
recover from. Its orders are one gapless sequence, which its *Jet*[~][jet]
*indexes and completes*[~][jet-timeline] before a backup covers their events.
