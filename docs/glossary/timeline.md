[analogue]: <analogue.md>
[basin]: <basin.md>
[delta-event]: <delta-event.md>
[flow]: <flow.md>
[jet]: <jet.md>
[milestone]: <milestone.md>
[reservoir]: <reservoir.md>

# Timeline (Chronologue)

A *Reservoir's*[~][reservoir] write-ahead log of
*DeltaEvents*[~][delta-event]. Its gapless sequence of
*Milestones*[~][milestone] begins at one.

A *Basin's*[~][basin] and a *Jet's*[~][jet] have one object per event. A
*Flow's*[~][flow] has none of its own: its events are in its *Jet's*[~][jet], and
then in its *Analogue*[~][analogue].
