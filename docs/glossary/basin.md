[analogue]: <analogue.md>
[commit-marker]: <commit-marker.md>
[datashed]: <datashed.md>
[delta-event]: <delta-event.md>
[epilogue]: <epilogue.md>
[flow]: <flow.md>
[kernelspace]: <kernelspace.md>
[reservoir]: <reservoir.md>
[timeline]: <timeline.md>

# Basin

A server-driven *Reservoir*[~][reservoir] in a *Datashed's*[~][datashed]
*KernelSpace*[~][kernelspace] that ingests
*CommitMarkers*[~][commit-marker] to arrange in *Flow*[~][flow]
*Epilogues*[~][epilogue], and *DeltaEvents*[~][delta-event] to arrange in their
*Analogues*[~][analogue]. Its *Timeline*[~][timeline] records their state changes;
API responses identify that log as `timelines.basin`.
