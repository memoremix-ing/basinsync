[protocol]: <https://github.com/rsocket/rsocket/blob/master/Protocol.md>
[rsocket]: <../rsocket.md>

# RSocket

A *binary protocol*[~][protocol] that multiplexes requests in both directions
over one connection, with per-stream credit. A request is fire-and-forget,
request-response, request-stream, or request-channel (a stream each way). The
*RSocket reference*[~][rsocket] selects the subset used here and settles what
the protocol leaves open.
