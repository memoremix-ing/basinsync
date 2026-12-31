---
prerequisites:
  - 0zg8/261223-deltaflow
---

[benchmark]: <benchmark/benchmark.md>
[delta-event]: <../../../glossary/delta-event.md>
[development]: <../../../development.md>
[follower]: <../../../glossary/follower.md>
[follower-protocol]: <../../../follower-protocol.md>
[iroh]: <../../../glossary/iroh.md>
[leader]: <../../../glossary/leader.md>
[observability]: <../../../observability.md>
[publication]: <../../../glossary/publication.md>
[timeline]: <../../../glossary/timeline.md>
[turso-state]: <../../../turso-state.md>

# iroh followers

Keep a server that loses a race serving: it follows the
*leader*[~][leader] over *iroh*[~][iroh], and leads again if the
*leader*[~][leader] disappears. Follow the
*follower protocol*[~][follower-protocol].

1. Specify the protocol in Quint, with servers that lose races, lose contact, crash,
   and take over. A request is applied at most once; success is answered only
   after *publication*[~][publication]; a request handed back is never applied;
   and a *follower's*[~][follower] rebuilt state is always a prefix of the
   *Timeline*[~][timeline].
2. Bind the endpoint, publish its addresses, and name it in every
   *DeltaEvent*[~][delta-event]. Withdraw them for a server that was killed when the next
   one starts beside it.
3. Turn a lost race from an exit into a change of role.
   Reuse startup's recovery to rebuild. Follow only the *leader*[~][leader], and send
   *followers*[~][follower] on to whoever wins.
4. Broadcast updates, and apply them to *followers'*[~][follower] databases *on
   disk*[~][turso-state], which they lead with once they take over.
5. Forward requests: the HTTP API's first, then deltaflow channels.
6. Look for a *leader*[~][leader] at startup, and take over from one that can't be
   reached.
7. Repeat uncertain writes instead of stopping, and report health.
8. Add the server's role, its connected *followers*[~][follower], and how far behind
   its *leader*[~][leader] it is to the *metrics*[~][observability].

Test clients of both servers during a lost race, pipelined deltaflows
in one, a *leader*[~][leader] killed with requests forwarded, writes that land but
are never answered, a bucket that comes back after either server wrote, servers that reach
the bucket but not each other, slow *followers*[~][follower], events missing from
the broadcast, a chain of three *leaders*[~][leader], and a stranger's endpoint.
*Measure*[~][benchmark] what forwarding adds to a request, and how long a takeover takes. Run the
*development checks*[~][development].

Leave answering status from a *follower's*[~][follower] own state, and serving its
updates to clients, for later.
