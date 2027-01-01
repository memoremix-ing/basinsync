/**
 * The Heap as this server schedules it, for model-based tests of the server
 * (src/turso/mbt.rs). Same state and actions as heap.qnt; the server's
 * deterministic choices are pinned and one composite step added:
 *
 * - a sweep removes the lowest staged node id, and drops its task in the same
 *   transaction once none is left (sweepEdge, then finishSweep);
 * - a freed parent releases its lowest child id first;
 * - a compacted marker does too, and is forgotten in the same transaction once it has
 *   none left; one round is finished before the next begins;
 * - erasing a node that still retains others is asked for too, and refused, as are marks,
 *   promotions, and the ends of tasks that come before what they wait for;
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

  // A parent's id in use for the second time, and freed again but still holding its children, while DELETEs
  // of its first objects may still land and be acknowledged.
  action start_reused = all {
    rows' = Map(
      "a" -> { rev: 1, verified: true, freed: false, marked: false, promoted: false },
      "b" -> { rev: 2, verified: true, freed: false, marked: false, promoted: false },
      "c" -> { rev: 4, verified: false, freed: true, marked: false, promoted: false },
    ),
    edges' = Set(("a", "c"), ("b", "c")), young' = Set(("a", 1), ("b", 2)), old' = Set(), viewpoint' = 3,
    sweeping' = Set(), marking' = Set(1, 2), signs' = Set(), committed' = Map(1 -> Set(), 2 -> Set()),
    issued' = Set(("a", 1), ("b", 2), ("c", 3), ("c", 4)), deletes' = Set(("c", 3)), deleted' = Set(("c", 3)),
    retired' = Set(), revisions' = 5, happened' = Set(),
    oldest' = 0, kept' = 1, oldDeletes' = Set(), oldDeleted' = Set(),
  }

  // A parent that is committed, and only retained by that, whose graph waits to be marked.
  action start_committed = all {
    rows' = Map(
      "a" -> { rev: 1, verified: true, freed: false, marked: false, promoted: false },
      "b" -> { rev: 2, verified: true, freed: false, marked: false, promoted: false },
      "c" -> { rev: 3, verified: true, freed: false, marked: false, promoted: false },
    ),
    edges' = Set(("a", "c"), ("b", "c"), ("c", MARKER.get(1))), young' = Set(("a", 1), ("b", 2), ("c", 3)),
    old' = Set(), viewpoint' = 2, sweeping' = Set(), marking' = Set(1), signs' = Set(),
    committed' = Map(1 -> Set("c")), issued' = Set(("a", 1), ("b", 2), ("c", 3)), deletes' = Set(),
    deleted' = Set(), retired' = Set(), revisions' = 4, happened' = Set(),
    oldest' = 0, kept' = 1, oldDeletes' = Set(), oldDeleted' = Set(),
  }

  action refused: bool = all {
    rows' = rows, edges' = edges, young' = young, old' = old, viewpoint' = viewpoint, sweeping' = sweeping,
    marking' = marking, signs' = signs, committed' = committed, issued' = issued, deletes' = deletes,
    deleted' = deleted, revisions' = revisions, sameCompaction, happened' = happened, retired' = retired,
  }
  action refuseErase(n: str): bool = all {
    live(n), rows.get(n).freed, holds(n),
    refused,
  }
  action refuseMark(vp: int, n: str): bool = all {
    marking.contains(vp),
    live(n), not(rows.get(n).marked),
    rows.get(n).freed or CHILDREN.get(n).exists(c => live(c) and not(rows.get(c).marked)),
    refused,
  }
  action refusePromoted(n: str): bool = all {
    live(n), not(rows.get(n).promoted), not(promotable(n)),
    refused,
  }
  action refuseComplete(vp: int): bool = all {
    marking.contains(vp),
    graph(committed.get(vp)).exists(n => live(n) and not(rows.get(n).promoted)),
    refused,
  }

  // sweepEdge(vp, n) on the last staged node, then finishSweep(vp).
  action sweepLast(vp: int, n: str): bool = all {
    sweeping.contains(vp),
    staged(vp) == Set(n),
    edges' = edges.exclude(Set((n, STAGING.get(vp)))),
    rows' = release(rows, edges.exclude(Set((n, STAGING.get(vp)))), n),
    sweeping' = sweeping.exclude(Set(vp)),
    young' = young, old' = old, viewpoint' = viewpoint, marking' = marking,
    signs' = signs, committed' = committed, issued' = issued, deletes' = deletes,
    deleted' = deleted, revisions' = revisions, sameCompaction, happened' = happened, retired' = retired,
  }

  action serverSweep(vp: int): bool =
    if (staged(vp) == Set()) finishSweep(vp)
    else if (staged(vp).size() == 1) sweepLast(vp, first(staged(vp)))
    else sweepEdge(vp, first(staged(vp)))

  action serverRelease(p: str): bool = all {
    held(p) != Set(),
    releaseChild(p, first(held(p))),
  }

  // releaseMarker(n) on the marker's last node, then forgetMarker.
  action releaseLast(n: str): bool = all {
    kept < oldest, not(signs.contains(kept)),
    held(MARKER.get(kept)) == Set(n),
    edges' = edges.exclude(Set((n, MARKER.get(kept)))),
    rows' = release(rows, edges.exclude(Set((n, MARKER.get(kept)))), n),
    kept' = kept + 1,
    oldest' = oldest, oldDeletes' = oldDeletes, oldDeleted' = oldDeleted,
    young' = young, old' = old, viewpoint' = viewpoint, sweeping' = sweeping, marking' = marking,
    signs' = signs, committed' = committed, issued' = issued, deletes' = deletes,
    deleted' = deleted, revisions' = revisions, happened' = happened, retired' = retired,
  }

  action serverForget: bool =
    if (held(MARKER.get(kept)) == Set()) forgetMarker
    else if (held(MARKER.get(kept)).size() == 1) releaseLast(first(held(MARKER.get(kept))))
    else releaseMarker(first(held(MARKER.get(kept))))

  action serverCompact(vp: int): bool = all {
    kept >= oldest,
    compact(vp),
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
    refuseErase(n),
    nondet vp = VIEWPOINTS.oneOf()
    nondet n = NODES.oneOf()
    refuseMark(vp, n),
    nondet n = NODES.oneOf()
    refusePromoted(n),
    nondet vp = VIEWPOINTS.oneOf()
    refuseComplete(vp),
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
    nondet n = NODES.oneOf()
    nondet rev = REVISIONS.oneOf()
    landOldErase(n, rev),
    nondet vp = VIEWPOINTS.oneOf()
    serverCompact(vp),
    nondet vp = VIEWPOINTS.oneOf()
    unsign(vp),
    serverForget,
  }
}
