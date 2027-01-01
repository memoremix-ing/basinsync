[basin]: <basin.md>
[commit-marker]: <commit-marker.md>
[flow]: <flow.md>
[lexidecimal]: <lexidecimal.md>
[milestone]: <milestone.md>
[node]: <node.md>
[node-promotion]: <node-promotion.md>
[promotion-sign]: <promotion-sign.md>
[reservoir]: <reservoir.md>
[upstream]: <upstream.md>
[viewpoint]: <viewpoint.md>

# Marking task

A queued depth-first, postorder traversal of a *Reservoir*[~][reservoir] *Viewpoint's*[~][viewpoint]
*CommitMarker*[~][commit-marker] graph. Stored in `marking_tasks`, keyed by
`(flow, viewpoint)` and indexed by `prioritized`. The owner is a *Flow*[~][flow]
or the internal `basin` owner for *Basin*[~][basin] backups. Its `upstream` column records the
committing *upstream*[~][upstream] *Milestone*[~][milestone], in *Lexidecimal*[~][lexidecimal]
as its `viewpoint` is. Mark each *node*[~][node]
only after its children, skipping any that another graph's traversal already marked.
Queue every committed graph, including an empty one;
remove the task only after the entire graph has completed *promotion*[~][node-promotion]
and its *PromotionSign*[~][promotion-sign], with matching *upstream*[~][upstream] metadata,
is confirmed in S3.
