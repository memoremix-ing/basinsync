---
prerequisites:
  - 0zg9/261223-iroh-followers
---

[api-key]: <../../../glossary/api-key.md>
[auth-protocol]: <../../../auth-protocol.md>
[basin-rows]: <../../../basin-rows.md>
[benchmark]: <benchmark/benchmark.md>
[development]: <../../../development.md>
[flow]: <../../../glossary/flow.md>
[follower]: <../../../glossary/follower.md>
[grant]: <../../../glossary/grant.md>
[leader]: <../../../glossary/leader.md>
[openfga]: <../../../glossary/openfga.md>

# API keys

Let only clients with an *API key*[~][api-key] use a server, and only as its
*grants*[~][grant] allow. Follow the
*authorization protocol*[~][auth-protocol].

1. Specify the protocol in Quint, with servers that crash and follow.
   Requests sent once a change is reported all see it. Only a status may be allowed from
   before the change, and then it shows nothing written since.
2. Keep keys and grants in a *group*[~][basin-rows] of their own, which only some events change,
   through backup, recovery, and *followers'*[~][follower] updates. Read them from disk.
3. Decide requests by the fixed *OpenFGA*[~][openfga] model, with an evaluator tested
   against it, and `BASINSYNC_ADMIN_KEY` as the first administrator.
4. Journal each change in an event of its own.
5. Serve the key API, then the *OpenFGA*[~][openfga] subset.
6. Carry *followers'*[~][follower] clients' keys to the *leader*[~][leader].

Test keys and *grants*[~][grant] across several servers: each request's
need, new, revoked, expired, and disabled keys, a *leader*[~][leader] killed
before and after it publishes a change, requests already prepared behind one, a
revoked key on an open connection, and requests without one that send long bodies. An
*OpenFGA*[~][openfga] client must work unchanged. *Measure*[~][benchmark] what checks
add to a request, and how long a change takes. Run the
*development checks*[~][development].

Leave users who sign in, tokens from other issuers, models of the clients' own,
listing what a key may reach, paging and auditing keys, and reading
*Flows*[~][flow] for later.
