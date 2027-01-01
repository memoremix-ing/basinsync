/**
 * Branching Flows as this server does, for model-based tests of the server
 * (src/turso/compaction/mbt/branches.rs). Same state and actions as branching.qnt, whose
 * choices are all left open. What the server means to begin is one it worked out at `look`,
 * however late `begin` publishes it.
 *
 * `refuse…` are requests that the server must turn down, as branching.qnt has no such action
 * then: every such branch at once, as few of them matter. They change nothing.
 */
module branching_server {
  import branching.* from "./branching"

  action same: bool = all {
    events' = events, markers' = markers, locks' = locks, kept' = kept, erasing' = erasing, happened' = happened,
    sameFlows, sameRounds, sameGone,
  }
  type Branch = { d: str, s: str, m: int }
  def impossible: Set[Branch] = tuples(FLOWS, FLOWS, 0.to(LONGEST)).map(t => { d: t._1, s: t._2, m: t._3 })
    .filter(b => flows.contains(b.d) or not(flows.contains(b.s)) or b.m > events.get(b.s) or not(left(b.s, b.m)))
  action refuseBranches(branches: Set[Branch]): bool = same
  action refuseCommit(f: str, m: int): bool = all {
    flows.contains(f), count(f) < MARKERS,
    m < covers(f, count(f)) or m > events.get(f) or (isBranch(f) and count(f) == 0 and m != 0),
    same,
  }

  action clients: bool = any {
    nondet f = flows.oneOf()
    deliver(f),
    nondet f = flows.oneOf()
    nondet m = 0.to(events.get(f)).oneOf()
    commit(f, m),
    nondet d = FLOWS.oneOf()
    nondet s = flows.oneOf()
    nondet m = 0.to(events.get(s)).oneOf()
    serverBranch(d, s, m),
  }
  action serverBranch(d: str, s: str, m: int): bool = branch({ destination: d, source: s, milestone: m })
  action refusals: bool = any {
    nondet branches = Set(impossible).oneOf()
    refuseBranches(branches),
    nondet f = flows.oneOf()
    nondet m = 0.to(LONGEST).oneOf()
    refuseCommit(f, m),
  }
  action serverStep = any {
    clients,
    clients,
    nondet f = flows.oneOf()
    nondet vp = 1.to(MARKERS).oneOf()
    request(f, vp),
    nondet f = flows.oneOf()
    look(f),
    // Soon, if at all, as another request would undo it.
    nondet f = flows.oneOf()
    begin(f),
    nondet f = flows.oneOf()
    begin(f),
    nondet f = flows.oneOf()
    all { erasing.get(f) != Set(), nondet r = erasing.get(f).oneOf() erase(f, r) },
    refusals,
  }
}
