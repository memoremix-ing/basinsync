/**
 * The Heap as this server schedules it, for model-based tests of the server
 * (src/turso/mbt.rs). Same state and actions as heap.qnt; the server's
 * deterministic choices are pinned and one composite step added:
 *
 * - a sweep removes the lowest staged node id, and drops its task in the same
 *   transaction once none is left (sweepEdge, then finishSweep);
 * - a freed parent releases its lowest child id first;
 * - `verify` alone is left out: the server caches a child's ETag only in a
 *   request that also uses it.
 *
 * Server ids order complemented heights first, so `d`, `c`, then `a` and `b`,
 * whose tokens the driver picks to keep `a` before `b`.
 */
module heap_server {
  import heap.* from "./heap"

  pure val ORDER = ["d", "c", "a", "b"]
  pure def first(ns: Set[str]): str = ORDER.select(n => ns.contains(n)).head()
  def staged(vp: int): Set[str] = edges.filter(e => e._2 == STAGING.get(vp)).map(e => e._1)
  def held(p: str): Set[str] = edges.filter(e => e._2 == p).map(e => e._1)

  // sweepEdge(vp, n) on the last staged node, then finishSweep(vp).
  action sweepLast(vp: int, n: str): bool = all {
    sweeping.contains(vp),
    staged(vp) == Set(n),
    edges' = edges.exclude(Set((n, STAGING.get(vp)))),
    rows' = release(rows, edges.exclude(Set((n, STAGING.get(vp)))), n),
    sweeping' = sweeping.exclude(Set(vp)),
    young' = young, old' = old, viewpoint' = viewpoint, marking' = marking,
    signs' = signs, committed' = committed, issued' = issued, deletes' = deletes,
    deleted' = deleted, revisions' = revisions, happened' = happened, retired' = retired,
  }

  action serverSweep(vp: int): bool =
    if (staged(vp) == Set()) finishSweep(vp)
    else if (staged(vp).size() == 1) sweepLast(vp, first(staged(vp)))
    else sweepEdge(vp, first(staged(vp)))

  action serverRelease(p: str): bool = all {
    held(p) != Set(),
    releaseChild(p, first(held(p))),
  }

  action serverStep = any {
    nondet n = NODES.oneOf()
    reserve(n),
    nondet n = NODES.oneOf()
    nondet rev = REVISIONS.oneOf()
    upload(n, rev),
    nondet roots = NODES.powerset().oneOf()
    commit(roots),
    nondet vp = VIEWPOINTS.oneOf()
    serverSweep(vp),
    nondet p = NODES.oneOf()
    serverRelease(p),
    nondet n = NODES.oneOf()
    issueErase(n),
    nondet n = NODES.oneOf()
    nondet rev = REVISIONS.oneOf()
    landErase(n, rev),
    nondet n = NODES.oneOf()
    nondet rev = REVISIONS.oneOf()
    ackErase(n, rev),
    nondet vp = VIEWPOINTS.oneOf()
    nondet n = NODES.oneOf()
    markNode(vp, n),
    nondet n = NODES.oneOf()
    copyToOld(n),
    nondet n = NODES.oneOf()
    deleteYoung(n),
    nondet n = NODES.oneOf()
    recordPromoted(n),
    nondet vp = VIEWPOINTS.oneOf()
    publishSign(vp),
    nondet vp = VIEWPOINTS.oneOf()
    completeTask(vp),
  }
}
