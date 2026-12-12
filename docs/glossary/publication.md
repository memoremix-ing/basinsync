[basin]: <basin.md>
[commit-marker]: <commit-marker.md>
[conditional-write]: <conditional-write.md>
[differential-event]: <differential-event.md>
[epilogue]: <epilogue.md>
[milestone]: <milestone.md>
[timeline]: <timeline.md>
[viewpoint]: <viewpoint.md>

# Publication

Storing an entry at its position with a *conditional write*[~][conditional-write],
so the first writer wins: a *DifferentialEvent*[~][differential-event] at its
*Milestone*[~][milestone] in a *Timeline*[~][timeline], or a
*CommitMarker*[~][commit-marker] at its *Viewpoint*[~][viewpoint] in an
*Epilogue*[~][epilogue]. An entry is published once the position holds its
bytes: its conditional write succeeded, or a read finds them there. While the
position is absent, it is unpublished.

A *Basin*[~][basin] state change is published once the event that journals it is:
every server that catches up or recovers then sees it. A batch is published with its
event, and one with none accepted once every earlier batch is. Servers answer a
batch only when it and every earlier batch are published. A publication whose reply
was lost may still have succeeded; restarting finds it.
