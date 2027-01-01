[auth-protocol]: <auth-protocol.md>
[basin]: <glossary/basin.md>
[basin-backup]: <basin-backup.md>
[commit-marker]: <glossary/commit-marker.md>
[delta-event]: <glossary/delta-event.md>
[flexbuffers]: <glossary/flexbuffers.md>
[iceberg]: <https://iceberg.apache.org/spec/#schema-evolution>
[message-schemas]: <message-schemas.md>
[milestone]: <glossary/milestone.md>
[sha384]: <glossary/sha384.md>
[timeline]: <glossary/timeline.md>
[tuple-layer]: <https://github.com/apple/foundationdb/blob/main/design/tuple.md>
[turso-state]: <turso-state.md>
[viewpoint]: <glossary/viewpoint.md>

# Basin rows

Each *DeltaEvent*[~][delta-event] says which rows of the *Basin*[~][basin] it changes, by name, and what they were and are. Whoever has the
*Timeline*[~][timeline] can keep those rows in any engine, take an event back, or add several up to one change. An event says it once,
in an `sts/0/databasin/ingestrows` command:

```ts
type Value = null | number | string | Uint8Array;
type Collection = {
  id: number; name: string; group: string; dropped: boolean;
  key: number[];
  fields: { id: number; name: string; type: "int" | "text" | "bytes"; default: Value; dropped: boolean }[];
  indexes: { id: number; fields: number[]; unique: boolean }[];
};
type Row = Record<string, Value>;
type IngestrowsCommand = Command<"sync.memoremix.com", "sts/0/databasin/ingestrows", {
  rules: Decimal; milestone: Decimal; parent: Hex384 | null;
  state: Record<string, Hex384>;
  schema: [before: Collection | null, after: Collection][];
  edits: Record<string, { key: string[]; rows: [before: Row | null, after: Row | null][] }>;
}>;
```

```cddl
ingestrows-command = command<"sync.memoremix.com", "sts/0/databasin/ingestrows", {
  rules: decimal,          ; by which its commands were decided, now 1
  milestone: decimal,      ; of this event
  parent: hex384 / null,   ; the digest of the event before, null for the first
  state: { * tstr => hex384 },  ; by group: all that is there after this event
  schema: [* [collection / null, collection]],  ; before and after
  edits: { * tstr => { key: [+ tstr], rows: [+ [row / null, row / null]] } },  ; by collection
}>
collection = {
  id: uint, name: tstr, group: tstr, dropped: bool,
  key: [+ uint],           ; the fields that are the key, in order
  fields: [+ { id: uint, name: tstr, type: "int" / "text" / "bytes", default: row-value, dropped: bool }],
  indexes: [* { id: uint, fields: [+ uint], unique: bool }],
}
row = { * tstr => row-value }  ; by the field's name
row-value = null / int / tstr / bstr
```

Shared definitions such as `command` are in the *message schemas*[~][message-schemas]. An event that raises a Flow's *Viewpoint*[~][viewpoint]
has, as JSON would show it:

```json
{ "flows": { "key": ["id"], "rows": [
  [{ "viewpoint": "1" }, { "id": "workspace.document", "viewpoint": "2", "revision": "2e1db49f-…" }]] } }
```

## Rows

`edits` is a net change: a row is in it once, and only if it is another after the event than before. What is inserted has null before,
and what is deleted null after. What is updated has the whole row after, and before only the fields that change, with
the values that they had. A key never changes: that is a delete and an insert.

- **Leave out a field that has its default**, but for the old value of one that changes. So a row has one form, whether it was
  written before a field was added or after.
- **Names are those after the event.** Each has to be in the schemas, dropped or not.
- **Sort the rows** of a collection by their keys, as the *tuples*[~][tuple-layer] below sort.
- **Values are what was decided**, such as revisions and times. Whoever replays an event works out none anew.
- **Not in it** are index entries, which follow from rows, and each database's own record of its *Milestone*[~][milestone].

A writer should store each name, each list of a row's names, and each text once in the
*FlexBuffers*[~][flexbuffers] document, and refer to it from wherever it is again. That about halves it.

## Schemas

An event may change schemas, first of all, and then rows under them. The rules are those of
*Iceberg*[~][iceberg], with which rows that were written under an old schema can stay as they are:

1. A field is known by its id, and no field ever leaves its schema. A new one has a higher id than all before it. Names can change.
2. A row that lacks a field has its default. Neither that nor its type ever changes.
3. A field or a collection that is dropped is only marked, and can be brought back.
4. No two fields of a collection have one name, nor two collections, dropped ones included. No name has a zero byte.
5. A collection's key and group stay.
6. A writer leaves the values of fields that it doesn't know as they are.

So adding, renaming, or dropping needs no edit of rows. To change a type or split a field, add new ones, fill them, in one event
or over many, and drop the old. To change a key, do so with a collection.

The *Basin's*[~][basin] collections are the tables of its *databases*[~][turso-state], with `kernel_` before the name of one in
`kernel.turso` whose name `default.turso` also has. The first event that edits a database has its schemas and all rows that it starts with.

## State

`state` has, for each group that the event changes, the sum modulo 2^384 of the *SHA-384*[~][sha384] digests of every schema and every row in it after the event, in
hexadecimal. As layouts of *FlexBuffers*[~][flexbuffers] differ, each is hashed as values, in
*FoundationDB's tuple encoding*[~][tuple-layer], with booleans as 0 and 1:

| | Tuple |
| --- | --- |
| Schema | 0, `id`, `name`, `dropped`, `group`, a tuple of `key`, then for each field `id`, `name`, `type`, `default`, `dropped`, then for each index a tuple of `id`, `unique`, and its fields |
| Row | 1, the collection's id, then the id and value of each field, the key's included, by ascending id, without those that have their default |

Keep it by taking off what a row was and adding what it is. Count every row when a *backup*[~][basin-backup] is loaded, and again before one
is made: only that shows that a row which no event has changed since is still what it was. If the count differs, or a row can't be read, make
no backup, publish nothing more, and stop. A server that starts again recovers the right rows.

Groups keep apart what may be known to whom. `auth` has the collections of
*`auth.turso`*[~][auth-protocol], and `basin` all others. Clients can read the events with their
*CommitMarkers*[~][commit-marker], so none of those has edits, or the state, of `auth`.

Refuse an event if its *Milestone*[~][milestone] or parent isn't the next, if an old value isn't what is there, if it breaks a rule
above, or if `state` is another. A server that can't decide by an event's `rules` refuses it too.
