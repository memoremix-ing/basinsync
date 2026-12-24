[api-key]: <glossary/api-key.md>
[authentication]: <https://github.com/rsocket/rsocket/blob/master/Extensions/Security/Authentication.md>
[authintent]: <glossary/authintent.md>
[basin]: <glossary/basin.md>
[basin-backup]: <basin-backup.md>
[basin-timeline]: <basin-timeline.md>
[bearer]: <https://www.rfc-editor.org/rfc/rfc6750>
[commit-marker]: <glossary/commit-marker.md>
[datashed]: <glossary/datashed.md>
[epilogue-protocol]: <epilogue-protocol.md>
[flow]: <glossary/flow.md>
[flow-reads]: <flow-reads.md>
[follower]: <glossary/follower.md>
[follower-protocol]: <follower-protocol.md>
[grant]: <glossary/grant.md>
[heap-protocol]: <heap-protocol.md>
[jet]: <glossary/jet.md>
[jet-timeline]: <jet-timeline.md>
[json0]: <glossary/json0.md>
[leader]: <glossary/leader.md>
[message-schemas]: <message-schemas.md>
[milestone]: <glossary/milestone.md>
[object-keys]: <object-keys.md>
[openfga]: <glossary/openfga.md>
[openfga-api]: <https://openfga.dev/api/service>
[publication]: <glossary/publication.md>
[reservoir]: <glossary/reservoir.md>
[rsocket]: <glossary/rsocket.md>
[sha384]: <glossary/sha384.md>
[timeline]: <glossary/timeline.md>
[turso-state]: <turso-state.md>
[zanzibar]: <https://www.usenix.org/conference/atc19/presentation/pang>

# Authorization protocol

Clients of the *Basin*[~][basin] and the *Jet*[~][jet] present
*API keys*[~][api-key], and *grants*[~][grant] say what each may do. The
*Basin*[~][basin] accepts every change to them, but the *Jet's*[~][jet]
*Timeline*[~][timeline] decides when one is made. Each keeps its own `auth.turso`,
and decides its own clients' requests by it.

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
    define writer: [key] or admin
    define appender: [key] or writer
    define reader: [key] or writer
type flow
  relations
    define datashed: [datashed]
    define writer: [key] or writer from datashed
    define appender: [key] or writer or appender from datashed
    define reader: [key] or writer or reader from datashed
```

A user is `key:${id}`, and must exist. The objects are `datashed:default`, the
*Datashed*[~][datashed] that the bucket holds, and `flow:${flow}` for any lowercase
*Flow id*[~][object-keys], before or after that *Flow's*[~][flow] first commit. Every
*Flow*[~][flow] is in `datashed:default`: answer as if its `datashed` tuple were stored,
and refuse to write one.

| Request | Needs |
| --- | --- |
| *Commit*[~][epilogue-protocol], *reservation*[~][heap-protocol] | `writer` on its *Flow*[~][flow] |
| *Status*[~][epilogue-protocol], *read*[~][flow-reads] | `reader` on its *Flow*[~][flow] |
| *Deltaflow*[~][jet-timeline] | `appender` on every *Flow*[~][flow] it names, even in a `null` feed |
| Everything on this page | `admin` on `datashed:default` |

Children of *CommitMarkers*[~][commit-marker] and nodes stay guarded by their access tokens alone. `/health` and
`/metrics` need no key.

## Deciding

Decide a request when it is prepared, by the changes in effect in everything
prepared before it, and before any other check then. So one order of events, and of
changes among them, explains every answer. A refusal is
proven as a conflict is: answer it only once the prefix it was decided against is
*published*[~][publication], and no other server had gone past it when the
request arrived.

Only two requests, once allowed, may be answered from a prefix that another server has
gone past: a *status*[~][epilogue-protocol], for as long as a *probe*[~][basin-timeline] may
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

One *authintent*[~][authintent] is one change, with its place among all of them:

```ts
type AuthintentCommand = Command<"sync.memoremix.com", "sts/0/databasin/authintent", {
  number: number;                                 // from 1, without gaps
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
authintent-command = command<"sync.memoremix.com", "sts/0/databasin/authintent", {
  number: uint,                        ; from 1, without gaps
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
in `deletes`. Refuse to apply an intent that deletes what is not there or writes what is.

1. The *Basin's*[~][basin] *leader*[~][leader] checks the change against every earlier
   intent, in effect or not, and journals it with a row in its `authintents` table.
   It decides nothing yet.
2. Once that is *published*[~][publication], it pushes the intent to the
   *Jet's*[~][jet] *leader*[~][leader]: to the *Jet*[~][jet] in its own server, or
   through that one's *connection*[~][follower-protocol].
3. The *Jet's*[~][jet] *leader*[~][leader] journals the intents that follow its last
   one, in order, with an edit of its `auth.turso`, and ignores others. The change is
   now in effect in the *Jet*[~][jet].
4. The *Basin's*[~][basin] *leader*[~][leader] sees that event in its own server's
   *Jet*[~][jet] state, which is *published*[~][publication] whether that leads or follows. It
   *publishes*[~][publication] an event whose `ingestturso` records the
   *Jet's*[~][jet] *Milestone*[~][milestone] in the `authintents` row and makes the
   change in its own `auth.turso`. The change is now in effect in the *Basin*[~][basin].
5. It answers the administrator.

A change only ever goes forward. Whoever leads the *Basin*[~][basin] pushes
whatever its server's *Jet*[~][jet] lacks, again each second until it has it, and
confirms whatever that has: after a restart, a takeover, or a push that was lost.
Neither *Reservoir*[~][reservoir] waits for the other to serve other requests, and the *Jet*[~][jet]
never reads the *Basin's*[~][basin] *Timeline*[~][timeline] for this. `authintents` keeps
every intent, so a *Jet*[~][jet] that starts later is brought up to date the same way.
Until then it refuses keys it doesn't know, authorization being on wherever the
*Basin*[~][basin] beside it has an intent.

So a client that hears of a change finds it in effect everywhere, except that a
*status*[~][epilogue-protocol] or a *read*[~][flow-reads] may still be allowed from before
it. Until the client hears, the *Jet*[~][jet] may be ahead of the *Basin*[~][basin], never behind.

A server without a *Jet*[~][jet] confirms an intent in the event that journals it, with an
empty *Milestone*[~][milestone], if the bucket has no *Jet*[~][jet] *Timeline*[~][timeline], and
otherwise answers 503 `jet_unavailable` without journaling it. So run a *Jet*[~][jet] on every server, or on
none.

An event with an intent, or that confirms one, holds no
*CommitMarker*[~][commit-marker] or deltaflow: a presigned URL that names an event for
its marker may show the rest of it.

## State

```sql
CREATE TABLE authintents (            -- in the Basin's default.turso
  number INTEGER PRIMARY KEY,
  command BLOB NOT NULL,              -- the tuple's bytes
  confirmed TEXT                      -- the Jet's decimal Milestone; null until then
);

CREATE TABLE auth_state (             -- these in both auth.turso
  id INTEGER PRIMARY KEY CHECK (id = 1),
  number INTEGER NOT NULL             -- the last intent in effect
);
CREATE TABLE api_keys (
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
INSERT INTO auth_state VALUES (1, 0);
```

`auth.turso` also has the *Reservoir's*[~][reservoir] table of its applied
*Milestone*[~][milestone]. Unlike the other databases it takes part only in events
that change it, so its *Milestone*[~][milestone] is that of its last
*edit*[~][turso-state], and it doesn't exist before the first. *Backups*[~][basin-backup]
include it once it does. A reader checks that each intent put in effect can be applied to
the state before it, and that the rows it names are then as the edit leaves them.

Keys and *grants*[~][grant] may outgrow memory, so read them from `auth.turso` as requests
need them, in the version that each is decided by, and remember a bounded number of answers.

The *Basin's*[~][basin] *leader*[~][leader] checks new changes against `auth.turso` with
the intents not yet in effect applied. Keep that in `auth-preview.turso`, a
*branch*[~][turso-state] of `auth.turso` made when first needed, or of an empty one before
the first change. Add each new intent to it, and go back with the other databases when an
event fails to be prepared: the next intent may have the same number and say something
else. Discard it once no intent is pending, as `auth.turso` then says the same. No event
or *backup*[~][basin-backup] has it, and it can always be made again. The *Jet*[~][jet] needs none.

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
intent, up to 100 at once. Structure that is wrong gets 400, values that break a rule
above 422 `invalid_key`, and an unknown `id` 404 `key_not_found`.

If a change isn't in effect everywhere within 10 seconds, answer 202 with the same body
instead. It is journaled and will be made, though the *Jet*[~][jet] can't be reached yet. `GET`
shows every journaled change, and also answers 202 while one it shows isn't in effect. So
after a 202 or a 503 `stopped`, repeat it to find out.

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

A missing `authorization_model_id` means that one. Refuse conditions and other stores. Reads and checks see
changes in effect in the *Basin*[~][basin]. A write answers once in effect everywhere, or
after 10 seconds with 503 and code `unavailable`, though it will be made. A read lists
stored tuples only, so none of a *Flow's*[~][flow] `datashed`, and gives
`1970-01-01T00:00:00Z` as every `timestamp`, since no time is kept.
