# Clean-room specification of the basinsync protocols

This repository holds only the basinsync documentation in `docs/`. Specify
basinsync's protocols in Quint from that documentation alone, so we can learn
whether the documentation determines them. Your specs will be replayed against
others written independently from the same documentation: wherever they
disagree, either a spec is wrong or the documentation is unclear.

You work unattended: nobody will answer questions. When the documentation is
ambiguous, silent, or contradictory, make the most reasonable choice, record it
as a gap, and keep going.

## Rules

- `docs/` is the only source of requirements. Do not look for, fetch, or read
  any other basinsync code, repository, issue, or discussion; that would
  invalidate the experiment. Package registries and documentation for your
  tools (Quint, Apalache) are fine.
- Do not edit `docs/`. Everything you write lives outside it.
- Scope is the protocols, not the server: no Rust, no codecs, no model-based
  tests. Read whatever you need, starting with the Epilogue, Basin Timeline,
  backup, and Heap pages, their tutorials, and their glossary entries.
- Follow `SPEC-INTERFACE.md` exactly. It fixes names and shapes, not
  behaviour. Allow everything the documentation allows and nothing it forbids:
  a spec that is too strict is as wrong as one that is too loose.
- Commit to git often with clear messages. There is no remote; do not add one.

## Deliverables

1. **`GAPS.md`, the primary deliverable.** One entry per gap: an id, the
   documentation file and line(s), the kind (omission, ambiguity,
   contradiction, or error), what is missing or unclear, the assumption you
   made, and the actions and invariants it affects. Say plainly when two pages
   cannot both hold, or when the documented protocol violates a property the
   documentation claims; include the trace. Also note documentation you found
   sufficient for tricky parts.
2. **`specs/epilogue.qnt`, `specs/timeline.qnt`, `specs/heap.qnt`**, per
   `SPEC-INTERFACE.md`. Cite the documentation for each action's guard. Keep
   private state to what the protocol needs.
3. **`specs/PROPERTIES.md`**: each invariant and witness, the documentation it
   comes from, and whether it holds, with the commands, bounds, and times. Show
   that the invariants are not vacuous: for each, name a small change to the
   spec that violates it, and check that it does.
4. **`README.md`** explaining how to check everything.

Check with `quint typecheck`, `quint run --invariant=safety`, each witness, and,
where the state space allows, `quint verify` (Apalache, bounded). A `quint run`
that explores far fewer than a thousand traces per second usually means `step`
is shaped wrongly; see `SPEC-INTERFACE.md`.

## Status and blockers

Keep `STATUS.md` current and commit it with your work: the phase you are in,
what is done, what is next, and anything blocking you. Start each blocking
problem's line with `BLOCKED:` and say what you tried; the people running the
rebuild watch for those lines. If you cannot make further progress, write the
blockers, commit, and stop rather than looping.

## Resources

Everything you start shares one memory cap, `$CLEANROOM_MEMORY_MAX`; exceeding
it kills the largest process. Run one Apalache job at a time, each under
`timeout`, starting with small bounds. Killing `quint` can leave its
`quint_evaluator` running: check for one after a timeout. Treat a kill or
timeout as a reason to shrink the bound, and record the bound you settled on.

## Environment

The Quint CLI (`quint`, with Apalache and the Rust evaluator cached), Java,
Node.js, and Python are on `PATH`. You run inside a sandbox: you can read and
write this repository and your tool caches, nothing else on the machine. Network
access is limited to the model API, package registries, and tool documentation.
If something you need is blocked, record it in `GAPS.md` and work around it.
