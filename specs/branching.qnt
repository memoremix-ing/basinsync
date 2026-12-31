/**
 * Branching a Flow: a new Flow goes on from a point in another's history, which it reads
 * there until it has a marker of its own. Until then a lock on that point keeps what is
 * around it, however far compactions go past it.
 *
 * Docs: branching-protocol.md, compaction-protocol.md; diy/0zge/261226-flow-branching.
 *
 * All of this is decided in one order of events, and each action that changes the state is
 * one of them. What a leader looked at before asking for one may be out of date by then.
 * compaction.qnt has what erasing a range does: as reads of it are refused before anything
 * is deleted, here it is gone at once. leases.qnt has the leases that a range needs.
 */
module branching {
  pure val FLOWS = Set("a", "b", "c")  // "a" is no branch
  pure val LONGEST = 3                 // Events of a Flow at most
  pure val MARKERS = 3
  type Event = (str, int)
  type Marker = { covers: int, state: Set[Event] }  // the events that its state includes
  type Origin = { source: str, milestone: int }
  type Asked = { destination: str, source: str, milestone: int }
  // Viewpoints from `first` until `until`, and the events after `after` through `through`.
  type Range = { first: int, until: int, after: int, through: int }
  type Plan = { vp: int, kept: Set[Range] }
  pure val NOWHERE: Origin = { source: "", milestone: 0 }
  pure val NOTHING: Plan = { vp: 0, kept: Set() }

  var flows: Set[str]                // that exist
  var events: str -> int             // published
  var markers: str -> List[Marker]
  var origins: str -> Origin
  var locks: Set[str]                // branches whose origin is locked
  var threshold: str -> int          // the Viewpoint asked for
  var target: str -> int             // the last that a round has begun for
  var kept: str -> Set[Range]
  var erasing: str -> Set[Range]     // tasks
  var erased: str -> Set[int]        // events, and
  var retired: str -> Set[int]       // markers, that are gone or going
  // Private.
  var plans: str -> Plan             // what the leader means to begin
  var inherited: str -> Set[Event]   // what each branch was made from
  var bases: str -> int              // where it was to be read from then
  var happened: Set[str]

  // ----------------------------------------------------------------- helpers
  pure def within(f: str, after: int, through: int): Set[Event] =
    1.to(LONGEST).filter(m => m > after and m <= through).map(m => (f, m))
  pure def most(ms: Set[int]): int = ms.fold(0, (a, m) => if (m > a) m else a)
  pure def inside(r: Range, m: int): bool = r.after <= m and m < r.through
  def count(f: str): int = markers.get(f).length()
  def covers(f: str, vp: int): int = if (vp == 0 or vp > count(f)) 0 else markers.get(f)[vp - 1].covers
  def isBranch(f: str): bool = origins.get(f).source != ""
  // The Milestones of a Flow's that are locked.
  def locked(f: str): Set[int] =
    locks.filter(d => origins.get(d).source == f).map(d => origins.get(d).milestone)
  // The last marker that covers no more than a Milestone.
  def base(f: str, milestone: int): int =
    most(1.to(MARKERS).filter(vp => vp <= count(f) and covers(f, vp) <= milestone))
  def from(f: str, vp: int): Range =
    { first: vp, until: vp + 1, after: covers(f, vp), through: covers(f, vp + 1) }
  // Whether a branch from there could be read.
  def left(f: str, milestone: int): bool =
    base(f, milestone) >= target.get(f) or kept.get(f).exists(r => inside(r, milestone))

  // What a round to `vp` would have to keep.
  def needed(f: str, vp: int): Set[Range] =
    locked(f).map(m => base(f, m)).filter(w => w >= target.get(f) and w < vp).map(w => from(f, w))
  // The stretches between those.
  def between(f: str, vp: int, keep: Set[Range]): Set[Range] = {
    val stays = keep.map(r => r.first)
    val starts = 0.to(MARKERS).filter(w => w >= target.get(f) and w < vp and not(stays.contains(w)) and (w == target.get(f) or stays.contains(w - 1)))
    starts.map(w => {
      val end = 1.to(MARKERS).filter(x => x > w and (x == vp or stays.contains(x))).fold(vp, (a, x) => if (x < a) x else a)
      { first: w, until: end, after: covers(f, w), through: covers(f, end) }
    })
  }

  // What a reader finds for a branch without a marker, going from Flow to Flow.
  type Found = { ok: bool, state: Set[Event] }
  def follow(d: str, before: Found): Found = {
    val s = origins.get(d).source
    val m = origins.get(d).milestone
    val vp = base(s, m)
    val rest = within(s, covers(s, vp), m)
    val there = rest.forall(e => not(erased.get(s).contains(e._2)))
    if (vp > 0)
      { ok: there and not(retired.get(s).contains(vp)), state: markers.get(s)[vp - 1].state.union(rest) }
    else if (isBranch(s)) { ok: there and before.ok, state: before.state.union(rest) }
    else { ok: there, state: rest }
  }
  // Two branches at most follow each other here.
  def read(d: str): Found = {
    val s = origins.get(d).source
    follow(d, if (locks.contains(s)) follow(s, { ok: false, state: Set() }) else { ok: false, state: Set() })
  }

  action init = all {
    flows' = Set("a"), events' = FLOWS.mapBy(_ => 0),
    markers' = FLOWS.mapBy(_ => []), origins' = FLOWS.mapBy(_ => NOWHERE), locks' = Set(),
    threshold' = FLOWS.mapBy(_ => 0), target' = FLOWS.mapBy(_ => 0),
    kept' = FLOWS.mapBy(_ => Set()), erasing' = FLOWS.mapBy(_ => Set()),
    erased' = FLOWS.mapBy(_ => Set()), retired' = FLOWS.mapBy(_ => Set()),
    plans' = FLOWS.mapBy(_ => NOTHING), inherited' = FLOWS.mapBy(_ => Set()), bases' = FLOWS.mapBy(_ => 0),
    happened' = Set(),
  }
  // "b" is read from the first of three markers, and a round has gone past it.
  action start_kept = all {
    flows' = Set("a", "b"), events' = FLOWS.mapBy(_ => 0).set("a", 3),
    markers' = FLOWS.mapBy(_ => []).set("a", [1, 2, 3].foldl([], (l, c) => l.append({ covers: c, state: within("a", 0, c) }))),
    origins' = FLOWS.mapBy(_ => NOWHERE).set("b", { source: "a", milestone: 1 }), locks' = Set("b"),
    threshold' = FLOWS.mapBy(_ => 0).set("a", 3), target' = FLOWS.mapBy(_ => 0).set("a", 3),
    kept' = FLOWS.mapBy(_ => Set()).set("a", Set({ first: 1, until: 2, after: 1, through: 2 })),
    erasing' = FLOWS.mapBy(_ => Set()).set("a", Set(
      { first: 0, until: 1, after: 0, through: 1 }, { first: 2, until: 3, after: 2, through: 3 })),
    erased' = FLOWS.mapBy(_ => Set()), retired' = FLOWS.mapBy(_ => Set()),
    plans' = FLOWS.mapBy(_ => NOTHING), inherited' = FLOWS.mapBy(_ => Set()).set("b", within("a", 0, 1)),
    bases' = FLOWS.mapBy(_ => 0).set("b", 1), happened' = Set(),
  }
  // "b" and "c" are read from two of three markers, and a round to the last is asked for.
  action start_two = all {
    flows' = FLOWS, events' = FLOWS.mapBy(_ => 0).set("a", 3),
    markers' = FLOWS.mapBy(_ => []).set("a", [1, 2, 3].foldl([], (l, c) => l.append({ covers: c, state: within("a", 0, c) }))),
    origins' = Map("a" -> NOWHERE, "b" -> { source: "a", milestone: 1 }, "c" -> { source: "a", milestone: 2 }),
    locks' = Set("b", "c"),
    threshold' = FLOWS.mapBy(_ => 0).set("a", 3), target' = FLOWS.mapBy(_ => 0),
    kept' = FLOWS.mapBy(_ => Set()), erasing' = FLOWS.mapBy(_ => Set()),
    erased' = FLOWS.mapBy(_ => Set()), retired' = FLOWS.mapBy(_ => Set()),
    plans' = FLOWS.mapBy(_ => NOTHING),
    inherited' = Map("a" -> Set(), "b" -> within("a", 0, 1), "c" -> within("a", 0, 2)),
    bases' = Map("a" -> 0, "b" -> 1, "c" -> 2), happened' = Set(),
  }
  action sameFlows = all { flows' = flows, origins' = origins, inherited' = inherited, bases' = bases }
  action sameRounds = all { threshold' = threshold, target' = target, plans' = plans }
  action sameGone = all { erased' = erased, retired' = retired }

  // ----------------------------------------------------------------- clients
  action deliver(f: str): bool = all {
    flows.contains(f), events.get(f) < LONGEST,
    events' = events.setBy(f, n => n + 1),
    markers' = markers, locks' = locks, kept' = kept, erasing' = erasing, happened' = happened,
    sameFlows, sameRounds, sameGone,
  }
  // A branch's first marker is what it was made from, and ends its lock. With the last on a
  // range that is kept, that is to go.
  action commit(f: str, milestone: int): bool = {
    val first = count(f) == 0
    val o = origins.get(f)
    val left = if (first) locks.exclude(Set(f)) else locks
    val free = if (not(first) or not(isBranch(f))) Set() else kept.get(o.source).filter(r =>
      inside(r, o.milestone) and not(left.exists(d =>
        origins.get(d).source == o.source and inside(r, origins.get(d).milestone))))
    val before = if (first) inherited.get(f) else markers.get(f)[count(f) - 1].state
    all {
      flows.contains(f), count(f) < MARKERS,
      milestone >= covers(f, count(f)), milestone <= events.get(f),
      (first and isBranch(f)) implies milestone == 0,
      markers' = markers.setBy(f, l => l.append({
        covers: milestone, state: before.union(within(f, covers(f, count(f)), milestone)),
      })),
      locks' = left,
      kept' = if (free == Set()) kept else kept.setBy(o.source, rs => rs.exclude(free)),
      erasing' = if (free == Set()) erasing else erasing.setBy(o.source, rs => rs.union(free)),
      happened' = happened.union(if (free != Set()) Set("released") else Set())
        .union(if (first and isBranch(f) and locked(f) != Set()) Set("parent") else Set()),
      events' = events, sameFlows, sameRounds, sameGone,
    }
  }

  // --------------------------------------------------------------- branching
  // From any event there is, whether or not a marker covers more.
  action branch(asked: Asked): bool = {
    val d = asked.destination
    val s = asked.source
    val m = asked.milestone
    all {
      flows.contains(s), not(flows.contains(d)),
      m <= events.get(s), left(s, m),
      flows' = flows.union(Set(d)),
      origins' = origins.set(d, { source: s, milestone: m }),
      inherited' = inherited.set(d, inherited.get(s).union(within(s, 0, m))),
      bases' = bases.set(d, base(s, m)),
      locks' = locks.union(Set(d)),
      happened' = happened.union(if (base(s, m) < target.get(s)) Set("late") else Set()),
      events' = events, markers' = markers, kept' = kept, erasing' = erasing, sameRounds, sameGone,
    }
  }

  // -------------------------------------------------------------- compacting
  action request(f: str, vp: int): bool = all {
    vp <= count(f), vp > target.get(f), vp != threshold.get(f),
    threshold' = threshold.set(f, vp),
    target' = target, plans' = plans,
    events' = events, markers' = markers, locks' = locks, kept' = kept, erasing' = erasing,
    happened' = happened, sameFlows, sameGone,
  }
  // Work out what to keep, by the locks there are now.
  action look(f: str): bool = all {
    threshold.get(f) > target.get(f),
    plans.get(f) == NOTHING,
    plans' = plans.set(f, { vp: threshold.get(f), kept: needed(f, threshold.get(f)) }),
    threshold' = threshold, target' = target,
    events' = events, markers' = markers, locks' = locks, kept' = kept, erasing' = erasing,
    happened' = happened, sameFlows, sameGone,
  }
  // Begin, unless others are locked by now.
  action begin(f: str): bool = {
    val plan = plans.get(f)
    val sound = plan.vp == threshold.get(f) and plan.vp > target.get(f) and plan.kept == needed(f, plan.vp)
    all {
      plan != NOTHING,
      plans' = plans.set(f, NOTHING),
      target' = if (sound) target.set(f, plan.vp) else target,
      kept' = if (sound) kept.setBy(f, rs => rs.union(plan.kept)) else kept,
      erasing' = if (sound) erasing.setBy(f, rs => rs.union(between(f, plan.vp, plan.kept))) else erasing,
      happened' = happened.union(if (not(sound)) Set("again") else Set())
        .union(if (sound and plan.kept.size() > 1) Set("several") else Set())
        .union(if (sound and plan.kept != Set() and between(f, plan.vp, plan.kept).size() > 1) Set("around") else Set()),
      threshold' = threshold, events' = events, markers' = markers, locks' = locks, sameFlows, sameGone,
    }
  }
  action erase(f: str, r: Range): bool = all {
    erasing.get(f).contains(r),
    erasing' = erasing.setBy(f, rs => rs.exclude(Set(r))),
    erased' = erased.setBy(f, ms => ms.union(1.to(LONGEST).filter(m => m > r.after and m <= r.through))),
    retired' = retired.setBy(f, vps => vps.union(1.to(MARKERS).filter(vp => vp >= r.first and vp < r.until))),
    events' = events, markers' = markers, locks' = locks, kept' = kept, happened' = happened,
    sameFlows, sameRounds,
  }

  action step = any {
    nondet f = FLOWS.oneOf()
    deliver(f),
    nondet f = FLOWS.oneOf()
    nondet milestone = 0.to(LONGEST).oneOf()
    commit(f, milestone),
    nondet d = FLOWS.oneOf()
    nondet s = FLOWS.oneOf()
    nondet milestone = 0.to(LONGEST).oneOf()
    branch({ destination: d, source: s, milestone: milestone }),
    nondet f = FLOWS.oneOf()
    nondet vp = 1.to(MARKERS).oneOf()
    request(f, vp),
    nondet f = FLOWS.oneOf()
    look(f),
    nondet f = FLOWS.oneOf()
    begin(f),
    nondet f = FLOWS.oneOf()
    all { erasing.get(f) != Set(), nondet r = erasing.get(f).oneOf() erase(f, r) },
  }

  // ------------------------------------------------------------- invariants
  // A branch without a marker has its lock, and so can be read, wherever that leads, and is
  // what it was made from.
  val holding = flows.forall(d => (isBranch(d) and count(d) == 0) iff locks.contains(d))
  val readable = locks.forall(d => read(d) == { ok: true, state: inherited.get(d) })
  // A marker always says the same as the history before it.
  val faithful = flows.forall(f => markers.get(f).indices().forall(i => {
    val marker = markers.get(f)[i]
    marker.state == inherited.get(f).union(within(f, 0, marker.covers))
  }))
  // Anyone can start at the marker that a round was for, or later.
  val going = flows.forall(f => and {
    retired.get(f).forall(vp => vp < target.get(f)),
    erased.get(f).forall(m => m <= covers(f, target.get(f))),
  })
  // What a round went past is kept for a lock, or erased, or about to be, and only one of those.
  val accounted = flows.forall(f => {
    val done = erased.get(f).map(m => m)
    and {
      kept.get(f).forall(r => locked(f).exists(m => inside(r, m))),
      1.to(LONGEST).filter(m => m <= covers(f, target.get(f))).forall(m =>
        (if (done.contains(m)) 1 else 0)
          + kept.get(f).union(erasing.get(f)).filter(r => m > r.after and m <= r.through).size() == 1),
    }
  })

  val safety = and { holding, readable, faithful, going, accounted }

  // ------------------------------------------- witnesses, each reachable
  val witness_chain = not(locks == Set("b", "c") and origins.get("c").source == "b" and origins.get("c").milestone > 0)
  // The middle one has its marker, and both it and its source are compacted.
  val witness_parent = not(happened.contains("parent") and target.get("a") > 0 and origins.get("b").source == "a")
  // A marker came later that covers no more than the branch was made from, and the ones before
  // it went.
  val witness_moved = not(locks.exists(d => {
    val s = origins.get(d).source
    base(s, origins.get(d).milestone) > bases.get(d) and retired.get(s) != Set()
  }))
  // One came that covers more, so that a round could go past the lock.
  val witness_settled = not(locks.exists(d => {
    val s = origins.get(d).source
    target.get(s) > base(s, origins.get(d).milestone) and bases.get(d) == base(s, origins.get(d).milestone)
  }))
  val witness_released = not(happened.contains("released") and erasing == FLOWS.mapBy(_ => Set()))
  val witness_late = not(happened.contains("late"))
  val witness_again = not(happened.contains("again") and target.get("a") > 0)
  val witness_several = not(happened.contains("several"))
  val witness_around = not(happened.contains("around"))
  val witness_unmarked = not(kept.get("a").exists(r => r.first == 0))
}
