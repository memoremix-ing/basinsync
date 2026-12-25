---
prerequisites:
  - 0zg2/261023-turso-reservoir-vfs
---

[access-token]: <../../../glossary/access-token.md>
[basin]: <../../../glossary/basin.md>
[commit-marker]: <../../../glossary/commit-marker.md>
[context]: <../../../glossary/context.md>
[dag]: <../../../glossary/dag.md>
[development]: <../../../development.md>
[flow]: <../../../glossary/flow.md>
[heap-protocol]: <../../../heap-protocol.md>
[heap-reservation]: <../../../glossary/heap-reservation.md>
[jet]: <../../../glossary/jet.md>
[kernelspace]: <../../../glossary/kernelspace.md>
[node]: <../../../glossary/node.md>
[node-height]: <../../../glossary/node-height.md>
[old-generation]: <../../../glossary/old-generation.md>
[retainer]: <../../../glossary/retainer.md>
[revision]: <../../../glossary/revision.md>
[timeline]: <../../../glossary/timeline.md>
[turso]: <../../../glossary/turso.md>
[userspace]: <../../../glossary/userspace.md>
[viewpoint]: <../../../glossary/viewpoint.md>
[young-generation]: <../../../glossary/young-generation.md>

# Shallow Heap management

Prepare for *Viewpoints*[~][viewpoint] rooted at a *CommitMarker*[~][commit-marker]
with a *DAG*[~][dag] of opaque *nodes*[~][node]. Introduce *Heap reservations*[~][heap-reservation]
so clients can upload before publication, while the *Basin*[~][basin]
counts incoming edges for eventual collection in *UserSpace*[~][userspace].

Implement the *staging endpoint*[~][heap-protocol] with `stage` retainers alone; a later
tutorial adds the other kind. Each must name its *Flow's*[~][flow]
expected next *Viewpoint*[~][viewpoint]: one, for a Flow with no commit yet. If the
*Flow*[~][flow] of one that an accepted *node*[~][node] names has no row in `flows`,
insert it in the same transaction, with
`viewpoint` zero: it has no *CommitMarker*[~][commit-marker] yet. Status still
answers `latest: null`. The first commit updates that row and keeps its
*revision*[~][revision].

Accept only *height*[~][node-height]
zero, version zero, and empty edge lists. Configure `BASINSYNC_HEAP_MAX_HEIGHT`
(128) and `BASINSYNC_HEAP_MAX_TOKEN_BYTES` (64); empty tokens are valid.

Each submitted *node*[~][node] may include `context: Record<string, string>`
(default `{}`). Validate its *context*[~][context] and bind `x-amz-meta-ctx-` headers
into its write action; clients must send the returned headers unchanged. Persist
lowercase-key context as JSON text with the reservation. Repeated reservations
require identical context, even before upload; mismatches return an indexed error.

Expand `default.turso`:

```sql
CREATE TABLE userspace_nodes (
  id TEXT PRIMARY KEY NOT NULL,
  content_length INTEGER NOT NULL CHECK(content_length >= 0),
  context TEXT NOT NULL DEFAULT '{}',
  reserved DATETIME NOT NULL,
  etag TEXT NOT NULL,
  promoted DATETIME NOT NULL,
  revision TEXT NOT NULL DEFAULT (uuid4_str()) CHECK (revision <> '')
);
CREATE TABLE userspace_edges (
  node TEXT NOT NULL,
  retainer TEXT NOT NULL,
  PRIMARY KEY (node, retainer),
  CHECK (retainer < node)
);
CREATE INDEX userspace_edges_retainer ON userspace_edges(retainer, node);
CREATE TABLE staging_areas (
  flow TEXT PRIMARY KEY NOT NULL,
  viewpoint TEXT NOT NULL,
  opened DATETIME NOT NULL,
  heartbeat DATETIME NOT NULL
);
CREATE INDEX staging_areas_heartbeat ON staging_areas(heartbeat, flow);
```

A *Flow*[~][flow] has at most one staging area: what is reserved for its next
*Viewpoint*[~][viewpoint]. The first *reservation*[~][heap-reservation] that accepts a
*node*[~][node] in it inserts its row, and each one that is published sets `heartbeat` to the
current time. A commit deletes the row in its own transaction if the `viewpoint` is the
one committed. When a batch commits several *Viewpoints*[~][viewpoint] of a
*Flow*[~][flow], check each, since the area belongs to the first. `staging_areas_heartbeat`
then finds the areas that have been inactive longest, across all *Flows*[~][flow].

For each valid *node*[~][node], insert its id, length, current reservation time,
and empty etag/promotion values (server-written times are UTC RFC 3339 text;
`''` means unset), then a staging *retainer*[~][retainer] edge for each of its `roots`.
Each row draws a random UUIDv4 *revision*[~][revision] from Turso's `uuid` extension;
nothing reads it until a later tutorial puts it in object keys. Create it with the
table: `ADD COLUMN` accepts only a constant default, and adding a `CHECK` later
means rebuilding the table.
On collision, require matching length, *context*[~][context], and edges, and add the
staging edges idempotently; never report success for edges that differ from the
reserved *node's*[~][node]. In this tutorial every edge list is empty: a request
with edges fails validation, and a reserved *node*[~][node] that retains any `n-` *node*[~][node]
fails with `edges_collision`. A later tutorial admits edges between *nodes*[~][node];
then a *node*[~][node] may be reserved again with the same edges while other *nodes*[~][node] retain
it, as the *Heap reference*[~][heap-protocol] allows. Report errors by input index
while retaining valid entries in the same transaction.

Derive ids before queuing work. Never persist *access tokens*[~][access-token],
including in logs or the *Timeline*[~][timeline]. Persist reservation changes
through the existing *Turso*[~][turso] frame-ingestion command; a repeated
reservation that changes nothing publishes no event unless its staging area's `heartbeat`
is over an hour old. Return actions
only after ordered publication; recover through captured frames.

Test staging and uploading before a *Flow's*[~][flow] first commit, and that this commit
keeps the *Flow's*[~][flow] *revision*[~][revision]. A retainer at another
*Viewpoint*[~][viewpoint], or that no accepted *node*[~][node] names, must create no
*Flow*[~][flow]. Test *nodes*[~][node] staged in several *Flows*[~][flow] at once, with no
roots, and with one invalid root among valid ones.

Test that commits leave no staging area behind, also when one batch commits its
*Viewpoint*[~][viewpoint] and the next, and that repeats publish at most hourly.

Test indexed errors, collisions, duplicate retainers, signed lengths and headers,
*context*[~][context] validation, collisions, recovery, and tampering,
first-writer uploads, zero lengths, races, pipeline failures, snapshot recovery,
and token non-persistence. Run the *development checks*[~][development].

Defer expiring inactive staging areas, erasing *young-generation*[~][young-generation] *nodes*[~][node] not transitively
retained by the *CommitMarker*[~][commit-marker],
*CommitMarker*[~][commit-marker] edges with uploaded-target checks, promotion to
the *old generation*[~][old-generation], references to promoted *nodes*[~][node],
and higher *nodes*[~][node] with targets in either generation.

*KernelSpace's*[~][kernelspace] `kernelspace_nodes` and `kernelspace_edges` for
server-driven *Basin*[~][basin] and *Jet*[~][jet] graphs come later.
