---
prerequisites: []
---

[docs/rsocket]: <../../../rsocket.md>
[glossary/rsocket]: <../../../glossary/rsocket.md>
[rsocket-go]: <https://github.com/rsocket/rsocket-go>
[rsocket-java]: <https://github.com/rsocket/rsocket-java>

# RSocket over WebSockets

Implement *RSocket*[~][glossary/rsocket] in Rust, and its client in TypeScript, as
libraries that know nothing of basinsync. In a later milestone the basinsync
server itself accepts these connections, on a port of their own beside the HTTP
API.

1. Specify one connection's protocol in Quint, following the
   *RSocket reference*[~][docs/rsocket], and prove the frame codec and
   fragmentation with Kani.
2. Implement both roles in Rust, keeping the protocol's state free of I/O and
   replaying the specification's traces against it. Support all four
   interactions, metadata pushes, and requests from server to client.
3. Run them over WebSockets. Keep reading while writes are blocked, so that two
   busy peers cannot block each other, but close on a peer that provokes replies
   without reading them. Dropping a receiver cancels its stream, and a handler
   stops when its stream ends early. A server can make requests before it answers
   a SETUP, which accepts it.
4. Run every pairing of this client and server with those of
   *rsocket-java*[~][rsocket-java] and *rsocket-go*[~][rsocket-go]. rsocket-java
   prevails when they disagree.
5. Implement the client in TypeScript for browsers, from the same specification and with
   its traces replayed, and pair it with every server. Give it whichever interface is
   most ergonomic and efficient there, such as promises and async iterators that grant
   credit as they are read. It also answers the server's requests, but accepts no
   connections.

Leave LEASE, resumption, and limits on a peer's concurrent streams for later.
