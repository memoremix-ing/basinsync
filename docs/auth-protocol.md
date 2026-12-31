[api-key]: <glossary/api-key.md>
[authentication]: <https://github.com/rsocket/rsocket/blob/master/Extensions/Security/Authentication.md>
[basin]: <glossary/basin.md>
[basin-backup]: <basin-backup.md>
[basin-rows]: <basin-rows.md>
[basin-timeline]: <basin-timeline.md>
[bearer]: <https://www.rfc-editor.org/rfc/rfc6750>
[branching-protocol]: <branching-protocol.md>
[commit-marker]: <glossary/commit-marker.md>
[compaction-protocol]: <compaction-protocol.md>
[datashed]: <glossary/datashed.md>
[deltaflow-protocol]: <deltaflow-protocol.md>
[epilogue-protocol]: <epilogue-protocol.md>
[flow]: <glossary/flow.md>
[flow-reads]: <flow-reads.md>
[follower]: <glossary/follower.md>
[grant]: <glossary/grant.md>
[heap-protocol]: <heap-protocol.md>
[json0]: <glossary/json0.md>
[kernel-compaction-protocol]: <kernel-compaction-protocol.md>
[leader]: <glossary/leader.md>
[message-schemas]: <message-schemas.md>
[milestone]: <glossary/milestone.md>
[node-pointer]: <glossary/node-pointer.md>
[object-keys]: <object-keys.md>
[openfga]: <glossary/openfga.md>
[openfga-api]: <https://openfga.dev/api/service>
[publication]: <glossary/publication.md>
[rsocket]: <glossary/rsocket.md>
[sha384]: <glossary/sha384.md>
[timeline]: <glossary/timeline.md>
[turso-state]: <turso-state.md>
[zanzibar]: <https://www.usenix.org/conference/atc19/presentation/pang>

# Authorization protocol

Clients present *API keys*[~][api-key], and *grants*[~][grant] say what each may do. Changes to
both are events of the *Basin's*[~][basin] *Timeline*[~][timeline] like any other, and
`auth.turso` has what they led to.

## API keys

A key reads `bsk_${id}_${secret}`, with 16 random hexadecimal digits of `id` and 64 of
`secret`, all lowercase. The server makes both and shows the key once. Two hashes stand
for it afterwards, each a *SHA-384*[~][sha384] in lowercase hexadecimal:

- its *digest*, of the whole key, which servers pass to each other as what a client
  presented. Never store or log one: a *leader*[~][leader] takes it for the key itself;
- its *verifier*, of the ASCII text `sts/0/databasin/api-key:` followed by the digest,
  which is all that is stored. Whoever reads the bucket or a backup can't get a digest
  from it, so can't present the key, even as a *follower*[~][follower].

A key also has:

- a `name`, of 1 to 128 characters;
- `attributes`, up to 32 strings by name, of up to 256 characters each, which are
  the clients' own and decide nothing;
- `expires`, an RFC 3339 time or `null`, by the clock of the server that decides;
- `disabled`, which refuses it without forgetting its *grants*[~][grant].

`BASINSYNC_ADMIN_KEY`, 32 characters or more, is the first administrator: a key that
may do everything and that no *Timeline*[~][timeline] mentions. Set the same one on every
server, since the *leader*[~][leader] decides *followers'*[~][follower] requests. Replace it by
restarting them with another.

Authorization is on while that is set, and from the first change on even
without it. Until then every request is allowed, as is right only for a server that nobody else can
reach, and the endpoints below answer 403 `auth_disabled`. Say so in a warning at startup.

HTTP clients send the key as a *bearer token*[~][bearer]. *RSocket*[~][rsocket] clients
send it in SETUP's metadata, of MIME type `message/x.rsocket.authentication.v0`, as that
*extension's*[~][authentication] bearer type: the byte `0x81`, then the key. Ignore
metadata of other types.

## Grants

A *grant*[~][grant] is an *OpenFGA*[~][openfga] relationship tuple. The model is fixed:

```text
model
  schema 1.1
type key
type datashed
  relations
    define admin: [key]
    define brancher: [key] or admin
    define writer: [key] or admin
    define appender: [key] or writer
    define reader: [key] or writer
type flow
  relations
    define datashed: [datashed]
    define admin: [key] or admin from datashed
    define brancher: [key] or admin or brancher from datashed
    define writer: [key] or admin or writer from datashed
    define appender: [key] or writer or appender from datashed
    define reader: [key] or writer or reader from datashed
```

A user is `key:${id}`, and must exist. The objects are `datashed:default`, the
*Datashed*[~][datashed] that the bucket holds, and `flow:${flow}` for any lowercase
*Flow id*[~][object-keys], whether or not that *Flow*[~][flow] exists yet. Every
*Flow*[~][flow] is in `datashed:default`: answer as if its `datashed` tuple were stored,
and refuse to write one.

| Request | Needs |
| --- | --- |
| *Commit*[~][epilogue-protocol] | `writer` on its *Flow*[~][flow] |
| *Reservation*[~][heap-protocol] | `writer` on the *Flow*[~][flow] of every `stage` retainer, and `appender` on that of every `lease` |
| *Status*[~][epilogue-protocol], *marker*[~][epilogue-protocol], *read*[~][flow-reads], *peers*[~][branching-protocol] | `reader` on its *Flow*[~][flow] |
| *Resolving pointers*[~][heap-protocol] | `reader` on anything, as a *pointer*[~][node-pointer] names no *Flow*[~][flow] |
| *Deltaflow*[~][deltaflow-protocol] | `appender` on every *Flow*[~][flow] it names, even in a `null` feed |
| *Branch*[~][branching-protocol] | `reader` and `brancher` on its source, `writer` on its destination |
| *Compaction*[~][compaction-protocol], *locks*[~][branching-protocol] | `admin` on the *Flow*[~][flow] compacted or locked |
| *Kernel compaction*[~][kernel-compaction-protocol] | `admin` on `datashed:default` |
| Everything on this page | `admin` on `datashed:default` |

Children of *CommitMarkers*[~][commit-marker] and nodes stay guarded by their access tokens alone. `/health` and
`/metrics` need no key.

## Deciding

Decide a request when it is prepared, by the changes in everything
prepared before it, and before any other check then. So one order of events, and of
changes among them, explains every answer. A refusal is
proven as a conflict is: answer it only once the prefix it was decided against is
*published*[~][publication], and no other server had gone past it when the
request arrived.

Only two requests, once allowed, may be answered from a prefix that another server has
gone past: a *status*[~][epilogue-protocol] or *marker*[~][epilogue-protocol], for as long as a *probe*[~][basin-timeline] may
be reused, and a *read*[~][flow-reads], for as long as its server is behind. Take the
*grants*[~][grant] and what is shown from the same prefix. A server that hasn't learned of a change then shows nothing that was written after it, so whoever
lost a *grant*[~][grant] never sees what came later. This avoids what Zanzibar calls
the *"new enemy" problem*[~][zanzibar].

Without a key, or with one that is unknown, malformed, expired, or disabled,
answer 401 `unauthenticated` with `WWW-Authenticate: Bearer`; without a needed
*grant*[~][grant], 403 `forbidden`. A deltaflow's reply has the same codes. A check that
can't be completed refuses.

Before reading a request's body, or accepting a SETUP, look its key up in the
*published*[~][publication] state, and refuse one that isn't there after catching
up. SETUP is refused with `REJECTED_SETUP`. Share that catching up between requests, so
that unknown keys can't cause more than one probe at a time.

A connection stays open when its key stops working; its later requests fail, and its
*reads*[~][flow-reads] end.

## Making a change

One tuple is one change:

```ts
type CommitauthCommand = Command<"sync.memoremix.com", "sts/0/databasin/commitauth", {
  keys: { [id: string]: AuthKey | null };         // new or changed; null deletes
  deletes: Grant[];
  writes: Grant[];
}>;
type AuthKey = {
  name: string; verifier: Hex384; attributes: { [name: string]: string };
  expires: string | null; disabled: boolean;
};
type Grant = [object: string, relation: string, user: string];
```

```cddl
commitauth-command = command<"sync.memoremix.com", "sts/0/databasin/commitauth", {
  keys: { * tstr => auth-key / null }, ; new or changed; null deletes
  deletes: [* grant],
  writes: [* grant],
}>
auth-key = {
  name: tstr, verifier: hex384, attributes: { * tstr => tstr },
  expires: tstr / null, disabled: bool,
}
grant = [object: tstr, relation: tstr, user: tstr]
```

Shared definitions such as `command` are in the *message schemas*[~][message-schemas].

Apply `deletes`, then `keys`, then `writes`. A deleted key's *grants*[~][grant] are all
in `deletes`. Refuse a change that deletes what is not there or writes what is.

Journal each in an event of its own, whose `ingestturso` makes it in `auth.turso`. It is in
effect for every request prepared after it, and is answered once *published*[~][publication],
as a commit is. So a client that hears of a change finds it in effect on every server, except that a
*status*[~][epilogue-protocol] or a *read*[~][flow-reads] may still be allowed from before
it.

Such an event holds no
*CommitMarker*[~][commit-marker] or deltaflow: a presigned URL that names an event for
its marker may show the rest of it. For the same reason, no other event says anything of these rows, not even in a *digest*[~][basin-rows].

## State

```sql
CREATE TABLE api_keys (               -- in auth.turso
  id TEXT PRIMARY KEY NOT NULL,
  verifier TEXT NOT NULL UNIQUE,
  name TEXT NOT NULL,
  attributes TEXT NOT NULL,           -- a JSON object
  expires TEXT,
  disabled INTEGER NOT NULL
);
CREATE TABLE grants (
  object TEXT NOT NULL,
  relation TEXT NOT NULL,
  user TEXT NOT NULL,
  PRIMARY KEY (object, relation, user)
);
CREATE INDEX grants_by_user ON grants (user, object, relation);
```

`auth.turso` also has the *Basin's*[~][basin] table of its applied
*Milestone*[~][milestone]. Unlike the other databases it takes part only in events
that change it, so its *Milestone*[~][milestone] is that of its last
*edit*[~][turso-state], and it doesn't exist before the first. *Backups*[~][basin-backup]
include it once it does. A reader checks that each change can be made to
the state before it, and that the rows it names are then as the edit leaves them.

Keys and *grants*[~][grant] may outgrow memory, so read them from `auth.turso` as requests
need them, in the version that each is decided by, and remember a bounded number of answers.

## Key API

These use *JSON0*[~][json0], and the *common responses*[~][epilogue-protocol] with `timelines`:

| Request | Success |
| --- | --- |
| `POST /api/v0/keys` | 201 `{ key: Key, secret: string }`; `secret` is the whole key |
| `GET /api/v0/keys` | 200 `{ keys: Key[] }`, by `id` |
| `GET /api/v0/keys/${id}` | 200 `{ key: Key }` |
| `PATCH /api/v0/keys/${id}` | 200 `{ key: Key }` |
| `DELETE /api/v0/keys/${id}` | 200 `{}` |

```ts
type Key = KeyFields & { id: string };
type KeyFields = {
  name: string;
  attributes: Record<string, string>;
  expires: string | null;
  disabled: boolean;
  grants: { relation: string; object: string }[];
};
```

`POST` takes `KeyFields`, of which only `name` is required, and `PATCH` any of them, each
replacing the whole of what it names. Both change *grants*[~][grant] in the same
event, up to 100 at once. Structure that is wrong gets 400, values that break a rule
above 422 `invalid_key`, and an unknown `id` 404 `key_not_found`.

After a 503 `stopped`, the change may have been made: `GET` tells.

## OpenFGA API

Serve this subset of the *OpenFGA HTTP API*[~][openfga-api] under
`/api/v0/openfga`, for its clients and tools, with its own JSON and errors. Its store id and
authorization model id are both `00000000000000000000000001`:

- `GET /stores/${store}`, `GET /stores/${store}/authorization-models`, and
  `GET /stores/${store}/authorization-models/${model}`;
- `POST /stores/${store}/write`, up to 100 tuples, with `on_duplicate` and
  `on_missing`;
- `POST /stores/${store}/read`, by any of `object`, a type such as `flow:`, `relation`,
  and `user`, with `page_size` (50, at most 100) and `continuation_token`;
- `POST /stores/${store}/check`, with contextual tuples.

A missing `authorization_model_id` means that one. Refuse conditions and other stores. A write that a stopped server can't
answer for gets 503 and code `unavailable`, though it may have been made. A read lists
stored tuples only, so none of a *Flow's*[~][flow] `datashed`, and gives
`1970-01-01T00:00:00Z` as every `timestamp`, since no time is kept.
