/**
 * Leases and branches: whether every node that a state needs, or that an event refers to,
 * stays for as long as somebody can still read that, whatever is compacted meanwhile. A
 * marker may leave a node to a lease, a branch keeps what it inherits by edges or leases of
 * its own, and there may be a branch of a branch.
 *
 * Docs: branching-protocol.md, lease-protocol.md; diy/0zge/261226-flow-branching.
 *
 * leases.qnt has the steps of a round, and branching.qnt what a branch reads. Here a round is
 * two steps: `begin` has it decided, and `release` takes away all that it may. Every delta is
 * one event. A strength is a number, and 0 the empty one. A node is one allocation, so one
 * that is freed never comes back.
 *
 * The server sees no `uses` or `drops`. What `deliver` and `commit` ask of those is up to the
 * clients, and the rest is what the server refuses.
 */
module branch_leases {
  pure val FLOWS = Set("a", "b", "c")  // "a" is no branch, and "c" may be one of "b"
  pure val NODES = 1.to(3)
  pure val LONGEST = 3   // Events of a Flow at most
  pure val MARKERS = 3

  // Leases that are relied on: `lo` is above `hi` if there are none.
  type Band = { lo: int, hi: int }
  // `strength` is the Flow's after the event.
  type Event = { uses: Set[int], drops: Set[int], leases: Band, strength: int }
  type Lease = { flow: str, node: int, strength: int }
  type Marker = { roots: Set[int], covers: int, leases: Band }
  type Origin = { source: str, milestone: int }
  // The marker at Viewpoint `vp`, and the events after `after` through `through`.
  type Range = { vp: int, after: int, through: int, band: Band }
  pure val NOWHERE: Origin = { source: "", milestone: 0 }

  // Observable.
  var events: str -> List[Event]
  var markers: str -> List[Marker]
  var origins: str -> Origin
  var opening: str -> int       // a Flow's strength before its first event
  var leases: Set[Lease]
  var freed: Set[int]
  var floor: str -> int
  var target: str -> int        // the Viewpoint compacted to, or 0
  var kept: str -> Set[Range]
  var erased: str -> Set[int]
  var retired: str -> Set[int]
  // Private.
  var confirmed: Set[Lease]     // leases that clients were told of, released or not

  // ----------------------------------------------------------------- helpers
  pure val NONE = { lo: 1, hi: 0 }
  pure def most(ms: Set[int]): int = ms.fold(0, (a, m) => if (m > a) m else a)
  pure def inside(b: Band, s: int): bool = b.lo <= s and s <= b.hi
  pure def join(a: Band, b: Band): Band =
    if (a.lo > a.hi) b else if (b.lo > b.hi) a
    else { lo: if (a.lo < b.lo) a.lo else b.lo, hi: if (a.hi > b.hi) a.hi else b.hi }
  pure def upTo(after: int, through: int): Set[int] = 1.to(LONGEST).filter(m => m > after and m <= through)
  def count(f: str): int = events.get(f).length()
  def last(f: str): int = markers.get(f).length()
  def strengthAt(f: str, m: int): int = if (m == 0) opening.get(f) else events.get(f)[m - 1].strength
  def current(f: str): int = strengthAt(f, count(f))
  def coversAt(f: str, vp: int): int = if (vp == 0) 0 else markers.get(f)[vp - 1].covers
  def isBranch(f: str): bool = origins.get(f) != NOWHERE
  def exists_(f: str): bool = f == "a" or isBranch(f)
  // A branch is read from its source, and locks that, until it has a marker.
  def locked(f: str): bool = isBranch(f) and last(f) == 0
  def base(f: str, m: int): int =
    most(1.to(MARKERS).filter(vp => vp <= last(f) and coversAt(f, vp) <= m))
  // What the events after one through another declare, and the marker that they follow.
  def declared(f: str, vp: int, through: int): Band =
    upTo(coversAt(f, vp), through).fold(
      if (vp == 0) NONE else markers.get(f)[vp - 1].leases,
      (a, m) => join(a, events.get(f)[m - 1].leases))
  def from(f: str, vp: int): Range =
    { vp: vp, after: coversAt(f, vp), through: coversAt(f, vp + 1), band: declared(f, vp, coversAt(f, vp + 1)) }

  // The nodes that a Flow's state needs after some of its events.
  def onward(f: str, before: Set[int], m: int): Set[int] =
    range(1, LONGEST + 1).foldl(before, (s, n) =>
      if (n > m) s else s.union(events.get(f)[n - 1].uses).exclude(events.get(f)[n - 1].drops))
  // What a branch goes on from. "c" may be from "b", and "b" is from "a".
  def inheritedB: Set[int] = if (isBranch("b")) onward("a", Set(), origins.get("b").milestone) else Set()
  def inherited(f: str): Set[int] =
    if (f == "b") inheritedB
    else if (not(isBranch(f))) Set()
    else onward(origins.get(f).source, if (origins.get(f).source == "b") inheritedB else Set(), origins.get(f).milestone)
  def state(f: str, m: int): Set[int] = onward(f, inherited(f), m)

  def rooted(n: int, gone: str -> Set[int]): bool = FLOWS.exists(f => markers.get(f).indices().exists(i =>
    not(gone.get(f).contains(i + 1)) and markers.get(f)[i].roots.contains(n)))
  def retained(n: int): bool = rooted(n, retired) or leases.exists(l => l.node == n)
  // A client knows of a lease of this Flow's on a node.
  def leased(f: str, n: int, band: Band): bool =
    confirmed.exists(l => l.node == n and inside(band, l.strength) and l.flow == f)
  def locksIn(f: str, k: Range, but: str): bool = FLOWS.exists(d => d != but and locked(d) and
    origins.get(d).source == f and k.after <= origins.get(d).milestone and origins.get(d).milestone < k.through)

  // ----------------------------------------------------------------- states to start from
  action sameFlows = all { events' = events, origins' = origins, opening' = opening, confirmed' = confirmed }
  action sameRounds = all { floor' = floor, target' = target, erased' = erased, retired' = retired }
  pure val NEVER: str -> Set[int] = FLOWS.mapBy(_ => Set())
  pure def just(strength: int): Band = { lo: strength, hi: strength }
  action fresh = all {
    freed' = Set(), floor' = FLOWS.mapBy(_ => 0), target' = FLOWS.mapBy(_ => 0),
    kept' = FLOWS.mapBy(_ => Set()), erased' = NEVER, retired' = NEVER,
  }
  action init = all {
    events' = FLOWS.mapBy(_ => []), markers' = FLOWS.mapBy(_ => []), origins' = FLOWS.mapBy(_ => NOWHERE),
    opening' = FLOWS.mapBy(_ => 0), leases' = Set(), confirmed' = Set(), fresh,
  }
  // A marker leaves a node to the lease that the event before it declared, or to one that
  // renewed that, which no event declares. A branch goes on from there, and then the source
  // gets stronger than any of them and drops the node, with a marker that can be compacted to.
  action start_left = {
    nondet renewed = Set(0, 1).oneOf()
    val held = Set(0, renewed).map(s => { flow: "a", node: 1, strength: s })
    all {
      events' = FLOWS.mapBy(_ => []).set("a", [
        { uses: Set(1), drops: Set(), leases: just(0), strength: 0 },
        { uses: Set(), drops: Set(1), leases: NONE, strength: 2 },
      ]),
      markers' = FLOWS.mapBy(_ => []).set("a", [
        { roots: Set(), covers: 1, leases: just(renewed) }, { roots: Set(), covers: 2, leases: NONE },
      ]),
      origins' = FLOWS.mapBy(_ => NOWHERE).set("b", { source: "a", milestone: 1 }),
      opening' = FLOWS.mapBy(_ => 0).set("b", renewed + 1),
      leases' = held, confirmed' = held, fresh,
    }
  }
  // A branch of a branch, neither with a marker, and a node from each Flow.
  action start_chain = {
    val held = Set({ flow: "a", node: 1, strength: 0 }, { flow: "b", node: 2, strength: 1 })
    all {
      events' = FLOWS.mapBy(_ => []).set("a", [
        { uses: Set(1), drops: Set(), leases: just(0), strength: 0 },
        { uses: Set(), drops: Set(1), leases: NONE, strength: 1 },
      ]).set("b", [{ uses: Set(2), drops: Set(), leases: just(1), strength: 1 }]),
      markers' = FLOWS.mapBy(_ => []).set("a", [
        { roots: Set(), covers: 1, leases: just(0) }, { roots: Set(), covers: 2, leases: NONE },
      ]),
      origins' = FLOWS.mapBy(_ => NOWHERE).set("b", { source: "a", milestone: 1 }).set("c", { source: "b", milestone: 1 }),
      opening' = FLOWS.mapBy(_ => 0).set("b", 1).set("c", 2),
      leases' = held, confirmed' = held, fresh,
    }
  }

  // ----------------------------------------------------------------- clients
  // Of a new node, or of one that is there already, uploaded or by its id alone.
  action reserve(l: Lease): bool = all {
    exists_(l.flow),
    not(freed.contains(l.node)),
    l.strength >= floor.get(l.flow),
    leases' = leases.union(Set(l)),
    confirmed' = confirmed.union(Set(l)),
    freed' = freed, markers' = markers, kept' = kept, sameRounds,
    events' = events, origins' = origins, opening' = opening,
  }
  // The client knows the state that its event follows, as a delta names that exactly. Any
  // node that isn't in there needs a lease, which the delta declares.
  action deliver(f: str, e: Event): bool = all {
    exists_(f),
    count(f) < LONGEST,
    e.uses.forall(n => state(f, count(f)).contains(n) or leased(f, n, e.leases)),
    e.leases == NONE or current(f) <= e.leases.lo,
    current(f) <= e.strength,
    events' = events.setBy(f, es => es.append(e)),
    origins' = origins, opening' = opening, confirmed' = confirmed, markers' = markers, kept' = kept,
    leases' = leases, freed' = freed, sameRounds,
  }
  // The first marker of a branch says what that inherited, and ends its lock in this step.
  action commit(f: str, m: Marker): bool = all {
    exists_(f),
    last(f) < MARKERS,
    m.roots.forall(n => retained(n)),
    m.covers >= coversAt(f, last(f)),
    if (locked(f)) m.covers == 0 else m.covers <= count(f),
    state(f, m.covers).forall(n => m.roots.contains(n) or leased(f, n, m.leases)),
    m.leases == NONE or strengthAt(f, m.covers) <= m.leases.lo,
    markers' = markers.setBy(f, ms => ms.append(m)),
    kept' = FLOWS.mapBy(g => kept.get(g).filter(k => locksIn(g, k, f))),
    leases' = leases, freed' = freed, sameFlows, sameRounds,
  }
  // Above every lease that the source's readers know of there, so a delta that relies on one
  // is refused if it is sent to the branch.
  action branch(d: str, from_: Origin): bool = {
    val s = from_.source
    val w = base(s, from_.milestone)
    all {
      d != "a", not(isBranch(d)), exists_(s), s != d, s != "c",
      from_.milestone <= count(s),
      w >= target.get(s) or kept.get(s).exists(k => k.after <= from_.milestone and from_.milestone < k.through),
      origins' = origins.set(d, from_),
      opening' = opening.set(d, most(Set(strengthAt(s, from_.milestone), declared(s, w, from_.milestone).hi + 1))),
      events' = events, confirmed' = confirmed, markers' = markers, kept' = kept,
      leases' = leases, freed' = freed, sameRounds,
    }
  }

  // -------------------------------------------------------------- compaction
  action begin(f: str, through: int): bool = {
    val bases = FLOWS.filter(d => locked(d) and origins.get(d).source == f).map(d => base(f, origins.get(d).milestone))
    all {
      through > target.get(f), through <= last(f),
      target' = target.set(f, through),
      floor' = if (coversAt(f, through) == 0) floor else floor.set(f, strengthAt(f, coversAt(f, through))),
      kept' = kept.setBy(f, ks => ks.union(bases.filter(w => w >= target.get(f) and w < through).map(w => from(f, w)))),
      erased' = erased, retired' = retired, markers' = markers, leases' = leases, freed' = freed, sameFlows,
    }
  }
  // All that nothing keeps, once the round has begun or a lock has ended.
  action release(f: str): bool = {
    val stays = kept.get(f)
    val going = upTo(0, coversAt(f, target.get(f))).filter(m => not(stays.exists(k => m > k.after and m <= k.through)))
    val passed = 1.to(MARKERS).filter(vp => vp < target.get(f) and not(stays.exists(k => k.vp == vp)))
    val left = leases.filter(l => l.flow != f or l.strength >= floor.get(f) or stays.exists(k => inside(k.band, l.strength)))
    val gone = retired.set(f, passed)
    all {
      target.get(f) > 0,
      erased' = erased.set(f, going),
      retired' = gone,
      leases' = left,
      freed' = freed.union(NODES.filter(n =>
        retained(n) and not(left.exists(l => l.node == n)) and not(rooted(n, gone)))),
      floor' = floor, target' = target, markers' = markers, kept' = kept, sameFlows,
    }
  }

  pure val FEW = NODES.powerset().filter(u => u.size() <= 2)
  action step = {
    nondet f = FLOWS.filter(g => exists_(g)).oneOf()
    // Most of what clients ask for is near what the Flow has.
    nondet up = 0.to(2).oneOf()
    nondet wide = 0.to(1).oneOf()
    any {
      nondet n = NODES.oneOf()
      reserve({ flow: f, node: n, strength: current(f) + up }),
      nondet uses = FEW.oneOf()
      nondet drops = Set(Set(), Set(1), Set(2), Set(3)).oneOf()
      nondet band = Set(NONE, { lo: current(f), hi: current(f) + wide }, { lo: current(f) + wide, hi: current(f) + wide }).oneOf()
      deliver(f, { uses: uses, drops: drops, leases: band, strength: current(f) + up }),
      nondet roots = NODES.powerset().oneOf()
      nondet covers = 0.to(LONGEST).oneOf()
      nondet low = Set(-1, 0, 1).oneOf()
      val at = if (covers <= count(f)) strengthAt(f, covers) else 0
      nondet band = Set(NONE, { lo: at + low, hi: at + low + wide }).oneOf()
      commit(f, { roots: roots, covers: covers, leases: band }),
      nondet d = Set("b", "c").oneOf()
      nondet m = 0.to(LONGEST).oneOf()
      branch(d, { source: f, milestone: m }),
      nondet vp = 1.to(MARKERS).oneOf()
      begin(f, vp),
      release(f),
    }
  }

  // ------------------------------------------------------------- invariants
  def whole(nodes: Set[int]): bool = nodes.forall(n => retained(n) and not(freed.contains(n)))
  // What an event refers to stays for as long as the event can be read.
  val reliedOn = FLOWS.forall(f => events.get(f).indices().forall(i =>
    erased.get(f).contains(i + 1) or whole(events.get(f)[i].uses)))
  // So does what the state of a marker needs, while it can be started from.
  val markersWhole = FLOWS.forall(f => markers.get(f).indices().forall(i =>
    retired.get(f).contains(i + 1) or whole(state(f, markers.get(f)[i].covers))))
  // And what a branch goes on from, until it has a marker.
  val inheritedWhole = FLOWS.forall(f => locked(f) implies {
    val s = origins.get(f).source
    val m = origins.get(f).milestone
    and {
      not(retired.get(s).contains(base(s, m))),
      upTo(coversAt(s, base(s, m)), m).forall(n => not(erased.get(s).contains(n))),
      whole(inherited(f)),
    }
  })
  // A delta of the source's that a branch can still read is refused there if it needs a lease.
  val refusedAgain = FLOWS.forall(f => locked(f) implies {
    val s = origins.get(f).source
    val m = origins.get(f).milestone
    upTo(coversAt(s, base(s, m)), m).forall(n => events.get(s)[n - 1].leases.hi < opening.get(f))
  })
  val safety = and { reliedOn, markersWhole, inheritedWhole, refusedAgain }

  // ------------------------------------------- witnesses, each reachable
  def gone(l: Lease): bool = confirmed.contains(l) and not(leases.contains(l))
  // Something goes while a kept marker leaves a node to its lease alone.
  val witness_left = not(FLOWS.exists(f => kept.get(f).exists(k => k.vp > 0 and
    leases.exists(l => l.flow == f and l.strength < floor.get(f) and not(rooted(l.node, retired)) and
      state(f, k.after).contains(l.node)))) and confirmed.exists(l => gone(l)))
  // The first marker of a branch leaves an inherited node to a lease of the branch's own, and
  // the source's is gone.
  val witness_owned = not(Set("b", "c").exists(f => last(f) > 0 and inherited(f).exists(n =>
    not(rooted(n, retired)) and confirmed.exists(l => l.flow == origins.get(f).source and l.node == n and gone(l)))))
  // An event refers to an inherited node without a lease, long after the source's is gone.
  val witness_unleased = not(Set("b", "c").exists(f => last(f) > 0 and events.get(f).indices().exists(i =>
    events.get(f)[i].uses.exists(n => inherited(f).contains(n) and not(confirmed.exists(l => l.flow == f and l.node == n)) and
      confirmed.exists(l => l.flow != f and l.node == n and gone(l))))))
  // A branch is compacted while a branch of it is still read from its first marker.
  val witness_chain = not(isBranch("c") and origins.get("c").source == "b" and locked("c") and
    kept.get("b").exists(k => k.vp == 1) and retired.get("a").contains(1))
  // A node that was dropped goes, though it was in a state that a branch started from.
  val witness_freed = not(freed.size() > 0 and Set("b", "c").exists(f => last(f) > 1 and
    inherited(f).exists(n => freed.contains(n))))
}
