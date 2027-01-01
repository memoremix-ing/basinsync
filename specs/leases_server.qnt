/**
 * Leases as this server gives and releases them, for model-based tests of the server
 * (src/turso/compaction/mbt/leases.rs). Same state and actions as leases.qnt; the server's
 * deterministic choices are pinned:
 *
 * - a lock is a branch's, made at a Milestone that has none, and ends with its first marker;
 * - events are let go of once, and a task's markers are retired oldest first;
 * - the weakest lease is released first, and of those the least node's.
 *
 * `refuse…` are requests that the server must turn down, and steps that it must not take,
 * as leases.qnt has no such action then. They change nothing.
 */
module leases_server {
  import leases.* from "./leases"

  action same: bool = all { happened' = happened, sameFlow, sameHeap, sameRounds, sameErased }

  // What a round would release next, if it may: `node` is 0 without any.
  def weakest: Lease = {
    val going = leases.filter(l => not(needed(l.strength)))
    tuples(STRENGTHS, NODES).filter(p => going.contains({ node: p._2, strength: p._1 })).fold(
      { node: 0, strength: 0 },
      (a, p) => if (a.node == 0 or p._1 < a.strength or (p._1 == a.strength and p._2 < a.node))
        { node: p._2, strength: p._1 } else a)
  }
  // The first marker that a task still has, or 0.
  def oldest(r: Range): int = 1.to(MARKERS).filter(vp => vp >= r.first and vp < r.until and not(retired.contains(vp)))
    .fold(0, (a, vp) => if (a == 0 or vp < a) vp else a)
  def cleared(r: Range): bool = span(r).subseteq(erased)
  def finished(r: Range): bool = cleared(r) and oldest(r) == 0 and (refused implies weakest.node == 0)

  action serverLock(m: int): bool = all { not(locks.contains(m)), lock(m) }
  action serverErase(r: Range): bool = all { not(cleared(r)), erase(r) }
  action serverRetire(r: Range): bool = all { oldest(r) > 0, retire(r, oldest(r)) }
  action serverRelease: bool = all { weakest.node > 0, release(weakest) }

  action refuseReserve(n: int, s: int): bool = all { s < floor or freed.contains(n), same }
  action refuseDeliver(count: int, band: Band, strength: int): bool = all {
    events.length() + count <= LONGEST,
    strength < current or (band != NONE and band.lo < current),
    same,
  }
  action refuseCommit(roots: Set[int], band: Band, covers: int): bool = all {
    markers.length() < MARKERS,
    or {
      roots.exists(n => not(retained(n))),
      covers > events.length(),
      covers < coversAt(markers, markers.length()),
      band != NONE and covers <= events.length() and band.lo < strengthAt(events, covers),
    },
    same,
  }
  action refuseLock(m: int): bool = all {
    m > events.length() or
      (base(m) < target and not(kept.exists(k => k.over.after <= m and m < k.over.through))),
    same,
  }
  // With no task at all, nothing is left that a release must wait for. leases.qnt still leaves the
  // leases to the next task, as this server's rounds do, but a release then would harm nothing.
  action refuseRelease: bool = all { (tasks != Set() and not(refused)) or weakest.node == 0, same }
  action refuseRetire(r: Range): bool = all { not(cleared(r)), oldest(r) > 0, same }
  action refuseFinish(r: Range): bool = all { not(finished(r)), same }

  action serverStep = any {
    nondet n = NODES.oneOf()
    nondet s = STRENGTHS.oneOf()
    reserve(n, s),
    nondet count = 1.to(2).oneOf()
    nondet uses = USES.oneOf()
    nondet band = BANDS.oneOf()
    nondet strength = STRENGTHS.oneOf()
    deliver(if (count == 1) [uses] else [Set(), uses], band, strength),
    nondet roots = NODES.powerset().oneOf()
    nondet left = USES.oneOf()
    nondet band = BANDS.oneOf()
    nondet covers = 0.to(LONGEST).oneOf()
    commit(roots, left, band, covers),
    nondet m = 0.to(LONGEST).oneOf()
    serverLock(m),
    nondet m = 0.to(LONGEST).oneOf()
    unlock(m),
    nondet through = 1.to(MARKERS).oneOf()
    begin(through),
    all { tasks != Set(), nondet r = tasks.oneOf() serverErase(r) },
    all { tasks != Set(), nondet r = tasks.oneOf() serverRetire(r) },
    all { tasks != Set(), nondet r = tasks.oneOf() finish(r) },
    serverRelease,
    refusals,
  }
  // Together no likelier than one of the others.
  action refusals = any {
    nondet n = NODES.oneOf()
    nondet s = STRENGTHS.oneOf()
    refuseReserve(n, s),
    nondet count = 1.to(2).oneOf()
    nondet band = BANDS.oneOf()
    nondet strength = STRENGTHS.oneOf()
    refuseDeliver(count, band, strength),
    nondet roots = NODES.powerset().oneOf()
    nondet band = BANDS.oneOf()
    nondet covers = 0.to(LONGEST).oneOf()
    refuseCommit(roots, band, covers),
    nondet m = 0.to(LONGEST).oneOf()
    refuseLock(m),
    refuseRelease,
    all { tasks != Set(), nondet r = tasks.oneOf() refuseRetire(r) },
    all { tasks != Set(), nondet r = tasks.oneOf() refuseFinish(r) },
  }
}
