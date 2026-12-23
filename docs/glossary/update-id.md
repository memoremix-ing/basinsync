[delta-event]: <delta-event.md>
[flow]: <flow.md>
[jet]: <jet.md>
[jet-timeline]: <../jet-timeline.md>
[milestone]: <milestone.md>

# Update id

Random bytes, 1 to 64 and preferably 16, that a client generates for each
*DeltaEvent*[~][delta-event] it sends a *Jet*[~][jet]. With its
*Milestone*[~][milestone], the id identifies that event in its
*Flow*[~][flow], so a
*deltaflow request*[~][jet-timeline] can name the event it follows.
*Milestone*[~][milestone] zero has no event; its id is empty.
