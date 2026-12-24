---
prerequisites:
  - 0zg9/261223-iroh-followers
---

[api-key]: <../../../glossary/api-key.md>
[auth-protocol]: <../../../auth-protocol.md>
[authintent]: <../../../glossary/authintent.md>
[basin]: <../../../glossary/basin.md>
[benchmark]: <benchmark/benchmark.md>
[development]: <../../../development.md>
[flow]: <../../../glossary/flow.md>
[follower]: <../../../glossary/follower.md>
[grant]: <../../../glossary/grant.md>
[jet]: <../../../glossary/jet.md>
[leader]: <../../../glossary/leader.md>
[openfga]: <../../../glossary/openfga.md>

# API keys

Let only clients with an *API key*[~][api-key] use the *Basin*[~][basin] and the
*Jet*[~][jet], and only as its *grants*[~][grant] allow. Follow the
*authorization protocol*[~][auth-protocol].

1. Specify the protocol in Quint, with servers that crash and pushes that are lost,
   late, or repeated. The *Jet*[~][jet] makes the changes the *Basin*[~][basin]
   journaled, in that order; none takes effect in the *Basin*[~][basin] first; and
   requests sent once a change is reported all see it. Only a status may be allowed from
   before the change, and then it shows nothing written since.
2. Add `auth.turso` to both, as a database that takes part in some events only,
   through backup, recovery, and *followers'*[~][follower] updates. Read it on disk, and
   check changes against a branch with those that are pending.
3. Decide requests by the fixed *OpenFGA*[~][openfga] model, with an evaluator tested
   against it, and `BASINSYNC_ADMIN_KEY` as the first administrator.
4. Journal *authintents*[~][authintent] in the *Basin*[~][basin], push them to the
   *Jet*[~][jet], and confirm them. Finish what an earlier *leader*[~][leader] began.
5. Serve the key API, then the *OpenFGA*[~][openfga] subset.
6. Carry *followers'*[~][follower] clients' keys to the *leader*[~][leader].

Test keys and *grants*[~][grant] across both halves of several servers: each request's
need, new, revoked, expired, and disabled keys, a *leader*[~][leader] of either killed
between any two steps, a *Jet*[~][jet] that starts after the *Basin*[~][basin] has keys, a
revoked key on an open connection, and requests without one that send long bodies. An
*OpenFGA*[~][openfga] client must work unchanged. *Measure*[~][benchmark] what checks
add to a request, and how long a change takes. Run the
*development checks*[~][development].

Leave users who sign in, tokens from other issuers, models of the clients' own,
listing what a key may reach, paging and auditing keys, and reading
*Flows*[~][flow] for later.
