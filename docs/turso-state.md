[auth-protocol]: <auth-protocol.md>
[basin-backup]: <basin-backup.md>
[delta-event]: <glossary/delta-event.md>
[flow-reads]: <flow-reads.md>
[follower]: <glossary/follower.md>
[leader]: <glossary/leader.md>
[logical-frame]: <glossary/logical-frame.md>
[message-schemas]: <message-schemas.md>
[milestone]: <glossary/milestone.md>
[physical-frame]: <glossary/physical-frame.md>
[reservoir]: <glossary/reservoir.md>
[sha384]: <glossary/sha384.md>
[timeline]: <glossary/timeline.md>
[turso]: <glossary/turso.md>
[turso-source]: <https://github.com/tursodatabase/turso/tree/032f5bb2c7e74107f7ef9b66d576312379000a88>
[virtual-file-system]: <glossary/virtual-file-system.md>
[wal]: <glossary/wal.md>

# Materialized state edits

Materialize state in *Turso*[~][turso] at upstream *revision 032f5bb*[~][turso-source]
(crate `turso_core`, release 0.9.0-pre.1), with default features off and `fs`,
`conn_raw_api`, and `uuid` enabled. Open each database with `PRAGMA page_size = 16384`
and `PRAGMA journal_mode = mvcc`, and enable portable logical changes on its
connection (`connection.set_portable_logical_changes_enabled(true)`). Disable automatic checkpoints; checkpoint explicitly after each
transaction, capturing its *physical WAL*[~][wal] writes before the checkpoint
truncates them.

An `sts/0/databasin/ingestturso` command carries `{ turso: { [id]: edit } }`,
keyed by database id. Every event carries an edit for both `default.turso` and
`kernel.turso`, since every event's transaction records its *Milestone*[~][milestone]
in each database's `basin` row. An event that changes who may do what has one for
`auth.turso` too, which skips other events by the
*authorization protocol*[~][auth-protocol]. Every edit must:

- name its build in `version`, `0.9.0-pre.1+032f5bb2c7e74107f7ef9b66d576312379000a88`,
  and readers reject versions they cannot apply;
- apply an edit to the previous state to reproduce the new rows exactly;
- bind each edit to its base and resulting *Milestones*[~][milestone] and to
  the hexadecimal *SHA-384*[~][sha384] of the preceding encoded
  *DeltaEvent*[~][delta-event] (`null` at the beginning), and
  bind the first edit to a verified initial image;
- apply all of a group's edits, or none, as described below.

Edits carry these bindings in `physical`:

```ts
type TursoEdit = {
  version: string;
  logical: {
    base: Uint8Array | null;
    header: Uint8Array;    // 56 bytes
    frames: [Uint8Array];  // exactly one frame
  };
  physical: {
    format: "sqlite-wal/1"; base: Decimal; milestone: Decimal;
    parent: Hex384 | null; base_sha384: Hex384 | null;
    segments: [Uint8Array, ...Uint8Array[]];
  };
};
```

```cddl
turso-edit = {
  version: tstr,
  logical: { base: bstr / null, header: bstr .size 56, frames: [bstr] },
  physical: {
    format: "sqlite-wal/1", base: decimal, milestone: decimal,
    parent: hex384 / null, base_sha384: hex384 / null, segments: [+ bstr],
  },
}
```

Shared definitions such as `command` and `decimal`, and TypeScript ones such as
`Command` and `Decimal`, are in the *message schemas*[~][message-schemas].

`logical.header` is the 56-byte native log header;
`logical.frames` holds one entry: the transaction's complete *logical frame*[~][logical-frame],
including portable changes, as the log stores it after that header. An edit
covers one database's single transaction for one *Timeline event*[~][delta-event]:
batched requests share that transaction, and each database's edit joins the
same command, so the group applies together. All byte payloads are binary blobs.

Readers check the logical header and frame, including their magic numbers, lengths,
and chained checksums, then install the physical pages on the
previous image; both describe the same transaction, so either reproduces its rows.
Each `physical.segments` entry is a complete *physical WAL*[~][wal] segment,
including its header, *page frames*[~][physical-frame], and commit boundary. Validate native checksums,
salts, page size, and committed boundaries before installing pages.

`physical.base` and `physical.milestone` are consecutive decimal
*Milestones*[~][milestone], except that an edit of `auth.turso` has its last edit's
as `base`, or zero. `parent` is the hexadecimal *SHA-384*[~][sha384] of the
preceding encoded *DeltaEvent*[~][delta-event], or `null` at the
beginning. Each database's first edit also carries the initialized database in
`logical.base` and its checksum in `base_sha384`; both are `null` thereafter. That
image holds every table, index, and seed row the tutorials define, checkpointed
before its first transaction; readers adopt whichever image the event carries. This binds replay
to a verified initial image and ordered history without hashing whole database
files per transaction.

## Files

Keep every database in a file, whether a server leads, follows, or recovers. Never hold
one in memory, nor a whole image of one, however small it is.

Replay an event by installing its pages in the files of the state before it, through a
copy-on-write *VFS*[~][virtual-file-system]: its work grows with what the event changed,
not with the database. Check the new version while the prior one can still be read, and
go on from the prior one if the event is refused. A database that no event carries, such as
the index of *recent events*[~][flow-reads], goes forward and back with those that do. A *follower*[~][follower] that starts to
*lead*[~][leader] writes to the files it has. Branch a database, when needed, by sharing
its unchanged pages. Stream a *backup's*[~][basin-backup] images to and from files, and
compute their checksums on the way.

Sync none of these files, whatever the engine asks. A server that starts reads only its
*Reservoir's*[~][reservoir] backup and *Timeline*[~][timeline], never what an earlier one left in a file, so a
crash can lose nothing that counts. Servers may share a folder for these files, each
locking what it uses, so that one that starts can delete what a killed one left.

## Groups

All participants in one group share the same base (`auth.turso` aside), resulting
*Milestone*[~][milestone], and predecessor digest. Validate every candidate before advancing the visible
prefix. Local rollback restores the whole group, including writers' engine state
and sidecars; the published *Timeline event*[~][delta-event] remains the boundary.
