[envbuf]: <envbuf.md>
[http-preconditions]: <https://www.rfc-editor.org/rfc/rfc9110.html#section-13.2.1>
[object-keys]: <../object-keys.md>
[tigris-pricing]: <https://www.tigrisdata.com/pricing/>
[tombstone]: <tombstone.md>

# Conditional read

A GET or HEAD guarded by HTTP preconditions. Use `If-Match: *` for S3 reads;
404 or 412 means absent. A sequence probe that finds an object checks its
length: zero is an *invalid entry*[~][object-keys], a shorter length than the
sixteen-byte *EnvBuf*[~][envbuf] floor must be a *tombstone*[~][tombstone], and
data entries require framing. *Tombstones*[~][tombstone] occupy older positions
without becoming replayable data. Other responses are errors.

*Tigris pricing*[~][tigris-pricing] exempts 304 and 412 responses. Missing objects
can still return 404: *HTTP preconditions*[~][http-preconditions] do not guarantee
that `If-Match` takes precedence over absence. To check again and again that an object
is still there, add `If-Modified-Since` with the `Last-Modified` last seen: 304 then
means present.

Presigned GETs bind `If-Match` into their signature; clients must send it.
