[protocol]: <https://github.com/rsocket/rsocket/blob/master/Protocol.md>
[rsocket]: <glossary/rsocket.md>
[rsocket-java]: <https://github.com/rsocket/rsocket-java/tree/1.1.5>
[websocket]: <https://www.rfc-editor.org/rfc/rfc6455>

# RSocket reference

Endpoints speak *RSocket*[~][rsocket] 1.0 over *WebSockets*[~][websocket]: one
frame per binary message, without a length prefix. Text messages are an error.
Follow the *protocol's*[~][protocol] explicit requirements; where it is silent,
ambiguous, or only advisory, do what *rsocket-java 1.1.5*[~][rsocket-java] does.
This page records those decisions and the exceptions.

LEASE and resumption are not supported yet: never send their frames.

## Setup

A client may send requests right after SETUP, without waiting for acceptance,
which nothing announces. A server refuses a connection with an ERROR on stream
0, then closes:

| First frame | Error |
| --- | --- |
| SETUP with a version other than 1.0 | `INVALID_SETUP` |
| SETUP with the lease flag | `INVALID_SETUP` |
| SETUP with a zero keepalive interval or lifetime | `INVALID_SETUP` |
| SETUP with the resume flag | `REJECTED_SETUP` |
| SETUP the application refuses | `REJECTED_SETUP` |
| RESUME | `REJECTED_RESUME` |
| Anything else | `INVALID_SETUP` |

A browser lets any page open a *WebSocket*[~][websocket] to any server, and names
the page's origin in the handshake's `Origin` header. Answer an origin that the
application does not list with HTTP 403. Other clients normally send none; accept
that.

Ignore a later SETUP; answer a later RESUME with `CONNECTION_ERROR`.

## Credit

- Every payload after a request's own costs its receiver's credit once, however
  many fragments carry it. Never send without credit.
- A channel's request carries a payload that counts against its responder's
  first grant: to accept `n` payloads, first send REQUEST_N with `n - 1`, and
  nothing when `n` is 1.
- An `n` of 2^31 - 1 grants without limit; send no REQUEST_N after it.
- A request with an `n` of zero fails with `INVALID`. Ignore a REQUEST_N of zero.
- A peer that exceeds its credit, or the receiver's limit on a payload, whole or
  in fragments, loses the stream: a requester sends CANCEL, a responder ERROR with
  `CANCELED`.
- Requests need no credit, so limit how many streams a peer has open, and how many
  bytes of its fragmented payloads are unfinished. Answer requests past either
  limit with `REJECTED`; a later payload past the second loses its stream.
- Credit counts payloads, not bytes. A server that its clients could fill stops
  reading from them instead, and takes no silence of theirs as an end meanwhile.
  It makes a payload only once there is credit for it, and closes a connection
  whose client takes none of what waits for it for some time.

## Ending streams

- Complete a stream or channel with a PAYLOAD that has only the COMPLETE flag,
  and a response with NEXT and COMPLETE on its last fragment. Accept either form
  from a peer. A response without a payload is COMPLETE alone.
- COMPLETE without NEXT completes even amid fragments and discards them. COMPLETE
  overrides FOLLOWS. A response's payload completes it whatever its flags.
- A requester's CANCEL ends the whole stream. A responder's CANCEL on a channel
  ends only the requester's payloads. ERROR ends both directions.
- Ignore frames on streams that do not exist.
- Never reuse a stream id: once they run out, open a new connection.

## Fragments

Send frames of at most the configured size, 64 bytes or more: rsocket-java
refuses shorter ones. Metadata precedes data, and every fragment but the last
fills its frame.

## Closing

- The client sends KEEPALIVE at its interval. Either side closes with
  `CONNECTION_ERROR` after hearing nothing for the lifetime; any frame counts.
- A malformed frame, or one of an unknown type, closes the connection with
  `CONNECTION_ERROR`, unless its ignore flag is set.
- After sending or receiving `CONNECTION_CLOSE`, make no new requests, reject the
  peer's with `REJECTED`, and close when the last stream ends. rsocket-java
  closes at once instead, so finish your own streams before sending it.

## Where rsocket-java departs

These explicit requirements prevail over rsocket-java, which

- fails the connection on a second SETUP, and on frames for streams that were
  never opened, instead of ignoring them;
- refuses resumption it does not support with `UNSUPPORTED_SETUP`.
