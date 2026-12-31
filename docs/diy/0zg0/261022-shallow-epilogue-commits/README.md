---
prerequisites: []
---

[commit-marker]: <../../../glossary/commit-marker.md>
[conditional-read]: <../../../glossary/conditional-read.md>
[conditional-write]: <../../../glossary/conditional-write.md>
[context]: <../../../glossary/context.md>
[development]: <../../../development.md>
[envbuf]: <../../../glossary/envbuf.md>
[epilogue]: <../../../glossary/epilogue.md>
[epilogue-protocol]: <../../../epilogue-protocol.md>
[json0]: <../../../glossary/json0.md>
[object-keys]: <../../../object-keys.md>
[range-get]: <../../../glossary/range-get.md>
[sha384]: <../../../glossary/sha384.md>
[tombstone]: <../../../glossary/tombstone.md>
[viewpoint]: <../../../glossary/viewpoint.md>

# Shallow epilogue commits

Start with an *Epilogue*[~][epilogue] of opaque blobs, each stored as a raw
*EnvBuf message*[~][envbuf]; even an empty blob has framing. A zero-byte object
at an *Epilogue*[~][epilogue] key is an *invalid entry*[~][object-keys], and a
*tombstone*[~][tombstone] is the two bytes `0xdead`.

1. Build a Rust server that recovers its next *viewpoint*[~][viewpoint] from the
   bucket's lowest *Epilogue*[~][epilogue] key, starting at one when empty.
2. Accept `PUT /api/v0/epilogue`: a raw `blob` part and *JSON0*[~][json0]
   `details` containing a bigint *viewpoint*[~][viewpoint] and `covers`, and byte-array
   *SHA-384*[~][sha384], plus optional `context: Record<string, string>`.
   Attach *context*[~][context] and `covers` as metadata on the stored
   *marker*[~][commit-marker]. Reject a wrong *viewpoint*[~][viewpoint] or
   *digest*[~][sha384]; otherwise *conditionally create*[~][conditional-write]
   its *marker*[~][commit-marker]. Write one *marker*[~][commit-marker] at a time;
   reject content failures (422) at any time, and check the *viewpoint*[~][viewpoint] only
   once the previous write finished, so the prefix the *wire protocol*[~][epilogue-protocol]
   checks against holds no prepared batch. Advance after success. Losing a race, like
   any failed write, answers 503 `stopped` and terminates: this server does not
   catch up while running.
3. Offer `GET /api/v0/epilogue/status`. Return `latest` with the committed
   *marker's*[~][commit-marker] *viewpoint*[~][viewpoint], length, and presigned
   GET URL with signed *Range*[~][range-get] and *conditional read headers*[~][conditional-read]
   selecting only the message bytes. For length zero,
   omit the URL and headers;
   when empty, return `latest: null`.
   On *viewpoint*[~][viewpoint] mismatch, return the expected next
   *viewpoint*[~][viewpoint].
4. Stress concurrent writers with TypeScript clients against local S3.
   Check decreasing, gapless keys and winning blob contents, then restart to
   verify recovery.

Use the *wire protocol*[~][epilogue-protocol] and
*development checks*[~][development]; leave richer *markers*[~][commit-marker]
and graceful race recovery for later milestones.
