[basinsync-cleanrooms]: <https://github.com/memoremix-ing/basinsync-cleanrooms>
[development]: <development.md>
[epilogue-compaction]: <../docs/glossary/epilogue-compaction.md>
[promotion-sign]: <../docs/glossary/promotion-sign.md>
[retainer]: <../docs/glossary/retainer.md>
[rsocket]: <../docs/glossary/rsocket.md>
[tombstone]: <../docs/glossary/tombstone.md>
[verus]: <https://github.com/verus-lang/verus>
[young-generation]: <../docs/glossary/young-generation.md>

# Verification notes

Tests and Quint models check behavior; neither proves the Rust implementation.
Keep these options in mind as the riskiest pieces arrive.

## Verus for destructive Heap and Epilogue operations

Two operations delete data, and their safety rests on interleavings that
tests sample poorly: sweeping the *young generation*[~][young-generation]
once CommitMarkers publish, and *Epilogue compaction*[~][epilogue-compaction].
When hardening either, consider *Verus*[~][verus] to prove the implementation
refines a small state machine, in the IronFleet style, rather than only
testing it. Candidate invariants:

- a young-generation object is never deleted while any *retainer*[~][retainer]
  edge or retained CommitMarker graph still reaches it, and never before its
  own outgoing edges are durably removed;
- compaction never replaces a CommitMarker at or after the retained Viewpoint;
- a *PromotionSign*[~][promotion-sign] whose marker became a
  *tombstone*[~][tombstone] is always removed, whether compaction or publication
  wins the race;
- LISTers never select a snapshot whose marker was compacted.

Verus requires writing the verified core in its Rust dialect with proof
annotations, so scope it to the sweeper or compaction planner behind a narrow
interface to the rest of the server. `specs/heap.qnt` and `specs/epilogue.qnt`
already model both operations; their invariants would become the Verus
specification.

## Kani: converged

Five clean rooms wrote codec proofs independently, from different docs rounds
(r1 22 harnesses, r2 18, r3 26, r4 13, and the codec-only room 23). They settled
on the same properties for the same reasons:

| Property | r1 | r2 | r3 | r4 | codec room | kit |
| --- | --- | --- | --- | --- | --- | --- |
| Lexidecimal: no panic, round trip, accepted text is canonical | ✓ | ✓ | ✓ | ✓ | ✓ | ✓ |
| Lexidecimal: order of encodings is numeric order | ✓ | | | ✓ | ✓ | ✓ |
| Lexidecimal: size prefixes | | ✓ | ✓ | | ✓ | ✓ |
| Diffuse16: no panic, round trip, canonical | ✓ | ✓ | ✓ | ✓ | ✓ | ✓ |
| EnvBuf: no panic, round trip, canonical | ✓ | ✓ | ✓ | ✓ | ✓ | ✓ |
| EnvBuf: margins | | | ✓ | | ✓ | ✓ |
| FlexBuffers extensions: no panic, round trip, minimal magnitudes | ✓ | ✓ | ✓ | ✓ | ✓ | ✓ |
| FlexBuffers extensions: the minimal layout is unique | | ✓ | ✓ | | | ✓ |
| CRC32C: appending is incremental | ✓ | ✓ | ✓ | ✓ | ✓ | ✓ |
| CRC32C: the table equals the bitwise definition | | | ✓ | | ✓ | ✓ |
| CRC32C and SHA-384 hex text | ✓ | | ✓ | | | ✓ |
| JSON0: literals, reserved prefixes | ✓ | | ✓ | | | ✓ |
| JSON0: base64 | | | | ✓ | ✓ | ✓ |
| Flow ids | | | ✓ | | ✓ | ✓ |

The rooms' margin proofs covered retry counter margins, which docs round 33
removed; the kit now proves instead that a trailing margin of any content trims
back to the margin-free prefix.

A room's row may cover only part of a property, or a smaller bound. The kit
(`scripts/cleanroom/kit/codec`, 28 harnesses) proves every row; `KANI.md` there
records bounds, times, memory, and what Kani found. The whole-document
FlexBuffers reader is the one thing no room could prove: r1's 5-byte harness ran
out of memory, and r3's 3-byte and r4's 4-byte ones never finished.

What Kani found: r3, an EnvBuf backward-parse bug; r2, that FlexBuffers
values can overlap the slot referring to them, which became a docs rule. The
codec room found no violations, only code shapes that CBMC cannot
handle (recursion, division by a symbolic width, allocation). Rebuilds
therefore receive the kit instead of proving codecs again.

These proofs cover the kit's codecs, not `src/`. The server's codecs agree with
the kit's on every vector in `tests/vectors/`, but nothing proves them. The next
step is for the server to use the kit's codecs.

## Quint: converged, and replayed against the server

r3–r6 each specified the Epilogue, Timeline, and Heap from later docs, with
nearly the same steps. The kit (now `specs/`) merges their
invariants:

| Protocol | In every room (r3–r6) | In some, now in the kit |
| --- | --- | --- |
| Epilogue | acknowledged commits durable; one winner per position; gapless; rejections do not advance; nothing expected past the tail | latest marker never compacted (r3) |
| Timeline | 201s durable at their Milestone; Milestones and Flow Viewpoints gapless; state is the replay of its prefix; two-batch pipeline | predecessor chain (r3–r5); loses only races that begin after its probe (r5); anchors equal replay (r6); no request twice (r6) |
| Heap | nothing retained is reclaimed; freed iff unretained; edges well formed; children before parents in marking and promotion; signs only for promoted graphs; tasks until signed | late and repeated DELETEs after id reuse (r3–r5); staging released only by its sweep (r3, r4) |

The kit leaves out status requests never reporting less than before (r3, r4),
since it does not model them, and rejected or failed commits never being
published (r3–r5), which its structure makes trivial. Replaying each later
room's specs through the kit's and back settled the details (`cleanroom.md`
gives the procedure and the bar): the specs converged on 2026-12-10 and became
`specs/`.

Specs check a protocol, not `src/`. Three `quint-connect` drivers replay their
traces against this server and compare state after every step; the
*development notes*[~][development] list them. They sample traces rather than
prove refinement, and each `*_server.qnt` module narrows a spec to the choices
the server makes. The pipeline driver also runs with promotion off, and starts
a backup only when every pipeline is drained, so it never races a reservation
against another server's prepared batch.

A finding from the kit: r4, r5, and r6 each reported that the docs could not both
protect a publication in progress (a nonempty object with the empty-reference
ETag) and replace sentinels with `If-Match` on that same ETag. Recovery then
republished such an entry first. Docs round 33 removed sentinels, and with them
the empty-reference ETag, so an entry is published once its bytes are there.

The rooms' own proofs and specs are on their branches of the private
*basinsync-cleanrooms*[~][basinsync-cleanrooms] repository.

## Bounded checks and proofs

Apalache verified most specs to a few steps, which is less than most of their
witnesses and mutants need, so those results say little. `leases` is proven by
induction instead, for any number of steps in its model. `specs/SPECS.md` has how
far each goes, and how to prove another. A proof of a spec is still none of the server.

## RSocket

The *RSocket*[~][rsocket] crate and its TypeScript client are new, so their evidence is
separate:

| Evidence | Covers | Leaves out |
| --- | --- | --- |
| `specs/rsocket.qnt`, simulated | credit, order, single completion, cancellation, agreement of both ends, closing | sizes, encodings, time; no bounded proof: Apalache did not finish 3 steps in 15 minutes |
| `quint-connect` traces | the Rust connection's state equals the spec's after every step | the Tokio driver |
| `rsocket/typescript/traces.test.ts` | the TypeScript connection's state equals the spec's after every step | sizes and limits, which its other tests cover; browsers |
| Kani, `rsocket/src/kani_proofs.rs` | decoding never panics (40 bytes) and is stable (14 bytes, all but SETUP); SETUP and PAYLOAD round-trip; fragments fit and rejoin (6 bytes each of metadata and data) | longer frames, which proptests sample |
| Interop matrix | every interaction, from Rust and TypeScript, against rsocket-java and rsocket-go | refusals, keepalive, and limits |

The matrix agrees with rsocket-java throughout. As a client, rsocket-go sends one
channel payload before any is granted, which fails its channels with this server;
rsocket-java hides that by granting before it reads on. It also panics when a
channel's responder cancels, and reports a response without a payload as an empty
one. Its server showed no defect.
