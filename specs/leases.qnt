/**
 * Leases: Heap nodes that a Flow's events rely on before any CommitMarker does,
 * and the sweep that releases them once one covers those events.
 *
 * Docs: lease-protocol.md; diy/0zgc/261225-heap-leases.
 *
 * There is one Flow. The Jet's Timeline and the Basin's are each a sequence of
 * steps here: jet.qnt and timeline.qnt check how events are published, jet.qnt how
 * BulkOrders are planned and uploaded, and heap.qnt what becomes of a freed node.
 * The two share only what the bucket holds, so a sweep learns of events from
 * BulkOrders alone. A strength is a number, and 0 the empty one. A node here is one
 * allocation, so one that is freed never comes back.
 */
module leases {
  pure val NODES = 1.to(4)
  pure val STRENGTHS = 0.to(3)
  pure val LONGEST = 5   // Events at most
  pure val MARKERS = 3
  pure val TARGET = 3    // Unplanned events that make a BulkOrder due
  pure val NEVER = 99    // A Milestone that never appears

  // `strength` is the Flow's after the event, and `last` whether it ends its delta.
  type Event = { uses: Set[int], strength: int, last: bool }
  type Lease = { node: int, strength: int }
  // `saw`: how many events its state includes, which `covers` should say.
  type Marker = { roots: Set[int], covers: int, saw: int }

  // Observable.
  var events: List[Event]
  var flushed: int            // how many of them BulkOrders hold
  var markers: List[Marker]
  var leases: Set[Lease]      // `_w_` edges
  var freed: Set[int]
  var basin: int              // the Flow's strength in the Basin
  var tasks: Set[int]         // rows of `sweeping_tasks`, by Viewpoint
  // Private.
  var confirmed: Set[Lease]   // leases that clients were told of, swept or not
  var raised: Set[int]        // tasks whose BulkOrder was found
  var aged: bool              // the oldest unplanned event has waited its hour
  var happened: Set[str]

  // ----------------------------------------------------------------- helpers
  pure def max(a: int, b: int): int = if (a > b) a else b
  pure def min(a: int, b: int): int = if (a < b) a else b
  // The Flow's strength at a Milestone.
  pure def strengthAt(es: List[Event], m: int): int = if (m == 0) 0 else es[m - 1].strength
  def jet: int = strengthAt(events, events.length())
  def coversOf(vp: int): int = markers[vp - 1].covers
  def rooted(n: int): bool = markers.select(m => m.roots.contains(n)) != []
  def retained(n: int): bool = leases.exists(l => l.node == n) or rooted(n)
  def covered(m: int): bool = markers.select(k => k.saw >= m) != []
  def pending: int = events.length() - flushed
  // When the Jet plans the Flow's next BulkOrder.
  def due: bool = pending >= TARGET or (pending > 0 and aged)
  def note(what: str, when: bool): Set[str] = if (when) happened.union(Set(what)) else happened

  action init = all {
    events' = [], flushed' = 0, markers' = [], leases' = Set(), freed' = Set(), basin' = 0, tasks' = Set(),
    confirmed' = Set(), raised' = Set(), aged' = false, happened' = Set(),
  }

  // ----------------------------------------------------------------- clients
  action reserve(n: int, s: int): bool = all {
    not(freed.contains(n)),
    s >= basin,
    leases' = leases.union(Set({ node: n, strength: s })),
    confirmed' = confirmed.union(Set({ node: n, strength: s })),
    happened' = note("leasedAgain", leases.exists(l => l.node == n and l.strength < s)),
    events' = events, flushed' = flushed, markers' = markers, freed' = freed, basin' = basin, tasks' = tasks,
    raised' = raised, aged' = aged,
  }

  // One delta of `uses.length()` events. Its client had every node it names leased at
  // `weakness` or above, but may not know which of those leases are gone.
  action deliver(uses: List[Set[int]], weakness: int, strength: int): bool = {
    val count = uses.length()
    all {
      events.length() + count <= LONGEST,
      uses.foldl(Set(), (a, u) => a.union(u)).forall(n =>
        confirmed.exists(l => l.node == n and l.strength >= weakness)),
      jet <= weakness,
      jet <= strength,
      events' = events.concat(uses.foldl([], (a, u) => a.append(
        { uses: u, last: a.length() == count - 1, strength: if (a.length() == count - 1) strength else jet }))),
      flushed' = flushed, markers' = markers, leases' = leases, freed' = freed, basin' = basin, tasks' = tasks,
      confirmed' = confirmed, raised' = raised, aged' = aged, happened' = happened,
    }
  }

  // The Basin records `covers` without checking it. A client covers only events it
  // was told are published, or makes a mistake that names none.
  action commit(roots: Set[int], covers: int): bool = all {
    markers.length() < MARKERS,
    roots.forall(n => retained(n)),
    covers <= events.length() or covers == NEVER,
    markers' = markers.append({ roots: roots, covers: covers, saw: min(covers, events.length()) }),
    tasks' = tasks.union(Set(markers.length() + 1)),
    events' = events, flushed' = flushed, leases' = leases, freed' = freed, basin' = basin,
    confirmed' = confirmed, raised' = raised, aged' = aged, happened' = happened,
  }

  // --------------------------------------------------------------------- Jet
  action age: bool = all {
    pending > 0, not(aged),
    aged' = true,
    events' = events, flushed' = flushed, markers' = markers, leases' = leases, freed' = freed, basin' = basin,
    tasks' = tasks, confirmed' = confirmed, raised' = raised, happened' = happened,
  }

  // Plan and upload a BulkOrder of whole deltas.
  action flush(through: int): bool = all {
    due,
    through > flushed,
    through <= events.length(),
    events[through - 1].last,
    flushed' = through,
    aged' = false,
    happened' = note("quiet", pending < TARGET),
    events' = events, markers' = markers, leases' = leases, freed' = freed, basin' = basin, tasks' = tasks,
    confirmed' = confirmed, raised' = raised,
  }

  // ------------------------------------------------------------------- sweep
  // Find the BulkOrder with the covered event, and raise the Basin's strength to
  // the Flow's there. Until there is one, the task waits.
  action raise(vp: int): bool = all {
    tasks.contains(vp),
    not(raised.contains(vp)),
    coversOf(vp) <= flushed,
    basin' = max(basin, strengthAt(events, coversOf(vp))),
    raised' = raised.union(Set(vp)),
    happened' = note("midDelta", coversOf(vp) > 0 and not(events[coversOf(vp) - 1].last)),
    events' = events, flushed' = flushed, markers' = markers, leases' = leases, freed' = freed, tasks' = tasks,
    confirmed' = confirmed, aged' = aged,
  }

  action release(l: Lease): bool = {
    val left = leases.exclude(Set(l))
    val gone = not(left.exists(k => k.node == l.node) or rooted(l.node))
    all {
      tasks.intersect(raised) != Set(),
      leases.contains(l),
      l.strength < basin,
      leases' = left,
      freed' = if (gone) freed.union(Set(l.node)) else freed,
      happened' = note("freed", gone),
      events' = events, flushed' = flushed, markers' = markers, basin' = basin, tasks' = tasks,
      confirmed' = confirmed, raised' = raised, aged' = aged,
    }
  }

  // The task ends with the last weaker lease, and takes with it any earlier one
  // that still waits.
  action finish(vp: int): bool = {
    val stuck = tasks.filter(t => t < vp and not(raised.contains(t)))
    all {
      tasks.contains(vp),
      raised.contains(vp),
      leases.forall(l => l.strength >= basin),
      tasks' = tasks.exclude(Set(vp)).exclude(stuck),
      happened' = note("unstuck", stuck.exists(t => coversOf(t) == NEVER)),
      events' = events, flushed' = flushed, markers' = markers, leases' = leases, freed' = freed, basin' = basin,
      confirmed' = confirmed, raised' = raised, aged' = aged,
    }
  }

  pure val USES = NODES.powerset().filter(u => u.size() <= 2)
  action step = any {
    nondet n = NODES.oneOf()
    nondet s = STRENGTHS.oneOf()
    reserve(n, s),
    nondet uses = USES.oneOf()
    nondet weakness = STRENGTHS.oneOf()
    nondet strength = STRENGTHS.oneOf()
    deliver([uses], weakness, strength),
    nondet uses = USES.oneOf()
    nondet weakness = STRENGTHS.oneOf()
    nondet strength = STRENGTHS.oneOf()
    deliver([Set(), uses], weakness, strength),
    nondet roots = NODES.powerset().oneOf()
    nondet covers = 0.to(LONGEST).union(Set(NEVER)).oneOf()
    commit(roots, covers),
    age,
    nondet through = 1.to(LONGEST).oneOf()
    flush(through),
    nondet vp = 1.to(MARKERS).oneOf()
    raise(vp),
    nondet l = tuples(NODES, STRENGTHS).oneOf()
    release({ node: l._1, strength: l._2 }),
    nondet vp = 1.to(MARKERS).oneOf()
    finish(vp),
  }

  // ------------------------------------------------------------- invariants
  // What an event relies on stays until a marker's state includes that event.
  val reliedOn = events.indices().forall(i => covered(i + 1) or
    events[i].uses.forall(n => retained(n) and not(freed.contains(n))))
  // Whatever the Basin releases, the Jet already refuses to rely on.
  val basinFollows = basin <= strengthAt(events, flushed) and basin <= jet
  val strengthsRise = events.indices().forall(i => strengthAt(events, i) <= events[i].strength)
  // Only what is retained is not freed.
  val freedUnretained = freed.forall(n => not(retained(n)))
  // No lease weaker than the Basin's strength outlives the sweeps that raised it.
  val nothingWeakStays = tasks.intersect(raised) != Set() or leases.forall(l => l.strength >= basin)
  // An event that has waited its hour gets its BulkOrder next, however quiet its Flow
  // is. orders.qnt checks that it does get one, and sweeps.qnt that sweeps then end.
  val nothingWaitsForever = (pending > 0 and aged) implies due
  val flushedWhole = flushed == 0 or events[flushed - 1].last

  val safety = and {
    reliedOn, basinFollows, strengthsRise, freedUnretained, nothingWeakStays, nothingWaitsForever, flushedWhole,
  }

  // ------------------------------------------- witnesses, each reachable
  val witness_freed = not(happened.contains("freed"))
  // An event outlives the sweep of what came before it.
  val witness_kept = not(happened.contains("freed") and events.indices().exists(i =>
    not(covered(i + 1)) and events[i].uses.exists(n => not(rooted(n)))))
  val witness_midDelta = not(happened.contains("midDelta") and basin > 0)
  val witness_quiet = not(happened.contains("quiet"))
  val witness_unstuck = not(happened.contains("unstuck"))
  // Leased again with more strength, and so kept when the first lease went.
  val witness_leasedAgain = not(happened.contains("leasedAgain") and confirmed.exists(l =>
    not(leases.contains(l)) and leases.exists(k => k.node == l.node and not(rooted(k.node)))))
  // Nothing refers to it, and its lease goes all the same.
  val witness_abandoned = not(freed.exists(n => events.indices().forall(i => not(events[i].uses.contains(n)))))
  val witness_overtaken = not(confirmed.exists(l => leases.contains(l) and l.strength >= basin and l.strength < jet))
}
