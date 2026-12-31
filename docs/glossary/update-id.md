[deltaflow-protocol]: <../deltaflow-protocol.md>
[flow]: <flow.md>
[milestone]: <milestone.md>

# Update id

Random bytes, 1 to 64 and preferably 16, that a client generates for each delta with
events that it sends, one for each *Flow*[~][flow]. With the
*Milestone*[~][milestone] of the delta's last event, it identifies that event in its
*Flow*[~][flow], so a *deltaflow request*[~][deltaflow-protocol] can name the event it follows.
*Milestone*[~][milestone] zero has no event; its id is empty.
