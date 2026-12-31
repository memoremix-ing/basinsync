[basin]: <glossary/basin.md>
[commit-marker]: <glossary/commit-marker.md>
[diy/0zg0/261022-shallow-epilogue-commits]: <diy/0zg0/261022-shallow-epilogue-commits/README.md>
[diy/0zg0/261222-rsocket-over-websockets]: <diy/0zg0/261222-rsocket-over-websockets/README.md>
[diy/0zg1/261023-basin-timeline-race]: <diy/0zg1/261023-basin-timeline-race/README.md>
[diy/0zg2/261023-turso-reservoir-vfs]: <diy/0zg2/261023-turso-reservoir-vfs/README.md>
[diy/0zg3/261024-basin-backup-recovery]: <diy/0zg3/261024-basin-backup-recovery/README.md>
[diy/0zg3/261111-shallow-heap-management]: <diy/0zg3/261111-shallow-heap-management/README.md>
[diy/0zg4/261112-async-shallow-cleanup]: <diy/0zg4/261112-async-shallow-cleanup/README.md>
[diy/0zg4/261117-timeline-recovery-acceleration]: <diy/0zg4/261117-timeline-recovery-acceleration/README.md>
[diy/0zg5/261112-deep-heap-support]: <diy/0zg5/261112-deep-heap-support/README.md>
[diy/0zg6/261112-commit-marker-edges-with-node-promotion]: <diy/0zg6/261112-commit-marker-edges-with-node-promotion/README.md>
[diy/0zg7/261118-shallow-basin-backup-nodes]: <diy/0zg7/261118-shallow-basin-backup-nodes/README.md>
[diy/0zg8/261119-observability]: <diy/0zg8/261119-observability/README.md>
[diy/0zg8/261223-deltaflow]: <diy/0zg8/261223-deltaflow/README.md>
[diy/0zg9/261223-iroh-followers]: <diy/0zg9/261223-iroh-followers/README.md>
[diy/0zga/261223-api-keys]: <diy/0zga/261223-api-keys/README.md>
[diy/0zgb/261223-flow-reads]: <diy/0zgb/261223-flow-reads/README.md>
[diy/0zgc/261225-heap-leases]: <diy/0zgc/261225-heap-leases/README.md>
[diy/0zgd/261226-flow-compaction]: <diy/0zgd/261226-flow-compaction/README.md>
[diy/0zge/261226-flow-branching]: <diy/0zge/261226-flow-branching/README.md>
[diy/0zge/261226-kernel-compaction]: <diy/0zge/261226-kernel-compaction/README.md>
[diy/0zgf/261231-rows-in-events]: <diy/0zgf/261231-rows-in-events/README.md>
[flow]: <glossary/flow.md>
[follower]: <glossary/follower.md>
[lexidecimal]: <glossary/lexidecimal.md>
[message-schemas]: <message-schemas.md>
[object-keys]: <object-keys.md>

# basinsync

A Rust server for assembling, retiring, and garbage collecting immutable,
first-writer-wins directed acyclic graphs of data nodes backed by S3-compatible
object storage.

Build it incrementally, recording milestones as concise tutorials with linked
reference and glossary entries. Height folders encode dependency height in
*Lexidecimal*[~][lexidecimal]; frontmatter lists prerequisite folders relative to `diy/`.
Tutorial folders may nest by repeating height/name pairs; tutorial slugs carry their introduction date as `YYMMDD-`; their topics must be
unique throughout `diy/`. Tutorials at the same height are parallel branches, not a reading sequence. Begin with
*Shallow epilogue commits*[~][diy/0zg0/261022-shallow-epilogue-commits].

Coordinate writes and locate payloads with
*Basin Timeline race*[~][diy/0zg1/261023-basin-timeline-race].

Then materialize *Turso Reservoir VFS*[~][diy/0zg2/261023-turso-reservoir-vfs].

Recover from snapshots with *Basin backup and recovery*[~][diy/0zg3/261024-basin-backup-recovery].

Independently of backup support, stage uploads with *Shallow Heap management*[~][diy/0zg3/261111-shallow-heap-management].

Reclaim staged objects with *Async shallow cleanup*[~][diy/0zg4/261112-async-shallow-cleanup].

Build deeper graphs with *Deep Heap support*[~][diy/0zg5/261112-deep-heap-support].

Retain and promote committed graphs with
*CommitMarker edges with node promotion*[~][diy/0zg6/261112-commit-marker-edges-with-node-promotion].

Coalesce and retrieve history with *Timeline recovery acceleration*[~][diy/0zg4/261117-timeline-recovery-acceleration].

Back up paired database graphs with
*Shallow Basin backup nodes*[~][diy/0zg7/261118-shallow-basin-backup-nodes].

Inspect request publication and background progress with
*Observability*[~][diy/0zg8/261119-observability].

Independently of the storage protocols, connect clients with
*RSocket over WebSockets*[~][diy/0zg0/261222-rsocket-over-websockets].

Append events to *Flows*[~][flow] over those connections with
*Deltaflow*[~][diy/0zg8/261223-deltaflow].

Keep servers that lose a race serving as *followers*[~][follower] with
*iroh followers*[~][diy/0zg9/261223-iroh-followers].

Say who may do what with *API keys*[~][diy/0zga/261223-api-keys].
Serve ranges and tails of *Flows*[~][flow] with
*Flow reads*[~][diy/0zgb/261223-flow-reads].

Let events refer to uploads that no *marker*[~][commit-marker] has yet with
*Heap leases*[~][diy/0zgc/261225-heap-leases].

Discard history that no one starts from any more with
*Flow compaction*[~][diy/0zgd/261226-flow-compaction].

Go on from any point of a *Flow*[~][flow] in another, without a copy, with
*Flow branching*[~][diy/0zge/261226-flow-branching].

Discard what the *Basin*[~][basin] keeps for itself with
*Kernel compaction*[~][diy/0zge/261226-kernel-compaction].

Say what each event changes in a form that any engine can take with
*Rows in events*[~][diy/0zgf/261231-rows-in-events].

Audit storage layouts in the *object-key reference*[~][object-keys], and stored
messages against the *message schemas*[~][message-schemas].
