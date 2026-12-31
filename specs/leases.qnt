/**
 * Leases: Heap nodes that a Flow's events rely on before any CommitMarker does, and
 * compaction, which releases them once a marker covers those events, except for what a
 * lock keeps.
 *
 * Docs: lease-protocol.md, compaction-protocol.md; diy/0zgc/261225-heap-leases,
 * 0zgd/261226-flow-compaction, 0zge/261226-flow-branching.
 *
 * There is one Flow, and each published event or transaction is an action. compaction.qnt
 * has what a round does to BulkOrders and to the Epilogue, branching.qnt what a lock stands
 * for, and heap.qnt what becomes of a freed node. A strength is a number, and 0 the empty
 * one. A node here is one allocation, so one that is freed never comes back.
 */
module leases {
  pure val NODES = 1.to(3)
  pure val STRENGTHS = 0.to(3)
  pure val LONGEST = 5   // Events at most
  pure val MARKERS = 3

  // The leases of a delta, or of a range's events: `lo` is above `hi` if there are none.
  type Band = { lo: int, hi: int }
  // `strength` is the Flow's after the event, and `last` whether it ends its delta.
  type Event = { uses: Set[int], leases: Band, strength: int, last: bool }
  type Lease = { node: int, strength: int }
  // It retains its `roots`, and leaves what else its state needs to leases of those strengths.
  type Marker = { roots: Set[int], left: Set[int], leases: Band, covers: int }
  // Viewpoints from `first` until `until`, and the events after `after` through `through`.
  type Range = { first: int, until: int, after: int, through: int }

  // Observable.
  var events: List[Event]
  var markers: List[Marker]
  var leases: Set[Lease]      // `_w_` edges
  var freed: Set[int]
  var floor: int              // no weaker lease can be reserved
  var target: int             // the Viewpoint compacted to, or 0
  var locks: Set[int]         // Milestones
  var kept: Set[{ over: Range, band: Band }]
  var tasks: Set[Range]
  var erased: Set[int]        // events that no read has any more
  var retired: Set[int]       // markers whose edges are released
  // Private.
  var confirmed: Set[Lease]   // leases that clients were told of, released or not
  var owed: bool              // a round that kept everything left the leases to the next task
  var happened: Set[str]

  // ----------------------------------------------------------------- helpers
  pure val NONE = { lo: 1, hi: 0 }
  pure def most(ms: Set[int]): int = ms.fold(0, (a, m) => if (m > a) m else a)
  pure def inside(b: Band, s: int): bool = b.lo <= s and s <= b.hi
  pure def join(a: Band, b: Band): Band =
    if (a.lo > a.hi) b else if (b.lo > b.hi) a
    else { lo: if (a.lo < b.lo) a.lo else b.lo, hi: if (a.hi > b.hi) a.hi else b.hi }
  // The Flow's strength at a Milestone.
  pure def strengthAt(es: List[Event], m: int): int = if (m == 0) 0 else es[m - 1].strength
  pure def coversAt(ms: List[Marker], vp: int): int = if (vp == 0) 0 else ms[vp - 1].covers
  pure def span(r: Range): Set[int] = 1.to(LONGEST).filter(m => m > r.after and m <= r.through)
  def current: int = strengthAt(events, events.length())
  def base(m: int): int =
    most(1.to(MARKERS).filter(vp => vp <= markers.length() and markers[vp - 1].covers <= m))
  def rooted(n: int): bool = markers.indices().exists(i => not(retired.contains(i + 1)) and markers[i].roots.contains(n))
  def retained(n: int): bool = leases.exists(l => l.node == n) or rooted(n)
  def needed(s: int): bool = s >= floor or kept.exists(k => inside(k.band, s))
  // Every task shares the leases, so none goes until no task's events or markers can be read.
  def refused: bool = tasks != Set() and tasks.forall(r => span(r).subseteq(erased) and
    1.to(MARKERS).forall(vp => (vp >= r.first and vp < r.until) implies retired.contains(vp)))
  def note(what: str, when: bool): Set[str] = if (when) happened.union(Set(what)) else happened

  action init = all {
    events' = [], markers' = [], leases' = Set(), freed' = Set(), floor' = 0, target' = 0, locks' = Set(),
    kept' = Set(), tasks' = Set(), erased' = Set(), retired' = Set(), confirmed' = Set(), owed' = false, happened' = Set(),
  }
  // Three events, each with a node and a lease of its own strength, and a lock on the first. The
  // range to keep has one of the others, or both and so two leases.
  action start_locked = {
    nondet second = Set(2, 3).oneOf()
    all {
      events' = [
        { uses: Set(1), leases: { lo: 0, hi: 0 }, strength: 1, last: true },
        { uses: Set(2), leases: { lo: 1, hi: 1 }, strength: 2, last: true },
        { uses: Set(3), leases: { lo: 2, hi: 2 }, strength: 3, last: true },
      ],
      markers' = [1, second, 3].foldl([], (a, m) => a.append({ roots: Set(), left: Set(), leases: NONE, covers: m })),
      leases' = Set({ node: 1, strength: 0 }, { node: 2, strength: 1 }, { node: 3, strength: 2 }),
      confirmed' = Set({ node: 1, strength: 0 }, { node: 2, strength: 1 }, { node: 3, strength: 2 }),
      locks' = Set(1), freed' = Set(), floor' = 0, target' = 0, kept' = Set(), tasks' = Set(), erased' = Set(),
      retired' = Set(), owed' = false, happened' = Set(),
    }
  }
  // A marker leaves a node to a lease that only the event before it relies on, and is locked.
  action start_left = all {
    events' = [
      { uses: Set(1), leases: { lo: 0, hi: 0 }, strength: 0, last: true },
      { uses: Set(), leases: NONE, strength: 2, last: true },
    ],
    markers' = [
      { roots: Set(), left: Set(1), leases: { lo: 0, hi: 0 }, covers: 1 },
      { roots: Set(), left: Set(), leases: NONE, covers: 2 },
    ],
    leases' = Set({ node: 1, strength: 0 }), confirmed' = Set({ node: 1, strength: 0 }),
    locks' = Set(1), freed' = Set(), floor' = 0, target' = 0, kept' = Set(), tasks' = Set(), erased' = Set(),
    retired' = Set(), owed' = false, happened' = Set(),
  }
  action sameFlow = all { events' = events, markers' = markers, confirmed' = confirmed }
  action sameHeap = all { leases' = leases, freed' = freed }
  action sameRounds = all { floor' = floor, target' = target, locks' = locks, kept' = kept, tasks' = tasks, owed' = owed }
  action sameErased = all { erased' = erased, retired' = retired }

  // ----------------------------------------------------------------- clients
  action reserve(n: int, s: int): bool = all {
    not(freed.contains(n)),
    s >= floor,
    leases' = leases.union(Set({ node: n, strength: s })),
    confirmed' = confirmed.union(Set({ node: n, strength: s })),
    happened' = note("leasedAgain", leases.exists(l => l.node == n and l.strength < s)),
    events' = events, markers' = markers, freed' = freed, sameRounds, sameErased,
  }
  // One delta of `uses.length()` events. Its client was told of a lease in `band` for every
  // node that it names, but may not know which of those are gone.
  action deliver(uses: List[Set[int]], band: Band, strength: int): bool = {
    val count = uses.length()
    all {
      events.length() + count <= LONGEST,
      uses.foldl(Set(), (a, u) => a.union(u)).forall(n =>
        confirmed.exists(l => l.node == n and inside(band, l.strength))),
      band == NONE or current <= band.lo,
      current <= strength,
      events' = events.concat(uses.foldl([], (a, u) => a.append({
        uses: u, leases: band, last: a.length() == count - 1,
        strength: if (a.length() == count - 1) strength else current,
      }))),
      markers' = markers, confirmed' = confirmed, happened' = happened, sameHeap, sameRounds, sameErased,
    }
  }
  // `covers` never falls, and the Flow has that event. Its client was told of a lease in `band`
  // for every node that it leaves to one.
  action commit(roots: Set[int], left: Set[int], band: Band, covers: int): bool = all {
    markers.length() < MARKERS,
    roots.forall(n => retained(n)),
    left.forall(n => confirmed.exists(l => l.node == n and inside(band, l.strength))),
    covers <= events.length(),
    covers >= coversAt(markers, markers.length()),
    band == NONE or strengthAt(events, covers) <= band.lo,
    markers' = markers.append({ roots: roots, left: left, leases: band, covers: covers }),
    events' = events, confirmed' = confirmed, happened' = happened, sameHeap, sameRounds, sameErased,
  }
  action lock(m: int): bool = all {
    m <= events.length(),
    base(m) >= target or kept.exists(k => k.over.after <= m and m < k.over.through),
    locks' = locks.union(Set(m)),
    floor' = floor, target' = target, kept' = kept, tasks' = tasks, owed' = owed, happened' = happened,
    sameFlow, sameHeap, sameErased,
  }
  // The last on a range leaves it to be erased.
  action unlock(m: int): bool = {
    val free = kept.filter(k => locks.exclude(Set(m)).forall(n => n < k.over.after or n >= k.over.through))
    all {
      locks.contains(m),
      locks' = locks.exclude(Set(m)),
      kept' = kept.exclude(free),
      tasks' = tasks.union(free.map(k => k.over)),
      happened' = note("released", free != Set()),
      floor' = floor, target' = target, owed' = owed, sameFlow, sameHeap, sameErased,
    }
  }

  // -------------------------------------------------------------- compaction
  // The floor and the bands follow from events that markers cover, so they may be worked
  // out at any time before this.
  action begin(through: int): bool = {
    val bases = locks.map(m => base(m)).filter(w => w >= target and w < through)
    val keep = bases.map(w => {
      val whole = { first: w, until: w + 1, after: coversAt(markers, w), through: coversAt(markers, w + 1) }
      val own = if (w == 0) NONE else markers[w - 1].leases
      { over: whole, band: span(whole).fold(own, (a, m) => join(a, events[m - 1].leases)) }
    })
    val starts = 0.to(MARKERS).filter(w =>
      w >= target and w < through and not(bases.contains(w)) and (w == target or bases.contains(w - 1)))
    all {
      through > target, through <= markers.length(),
      target' = through,
      floor' = strengthAt(events, coversAt(markers, through)),
      kept' = kept.union(keep),
      tasks' = tasks.union(starts.map(w => {
        val end = 1.to(MARKERS).filter(x => x > w and (x == through or bases.contains(x))).fold(through, (a, x) => if (x < a) x else a)
        { first: w, until: end, after: coversAt(markers, w), through: coversAt(markers, end) }
      })),
      owed' = (owed or starts == Set()),
      happened' = note("midDelta", coversAt(markers, through) > 0 and not(events[coversAt(markers, through) - 1].last)),
      locks' = locks, sameFlow, sameHeap, sameErased,
    }
  }
  // Publish that BulkOrders without these events take the place of those that had them.
  action erase(r: Range): bool = all {
    tasks.contains(r),
    erased' = erased.union(span(r)),
    retired' = retired, happened' = happened, sameFlow, sameHeap, sameRounds,
  }
  action release(l: Lease): bool = {
    val left = leases.exclude(Set(l))
    val gone = not(left.exists(k => k.node == l.node) or rooted(l.node))
    all {
      refused,
      leases.contains(l),
      not(needed(l.strength)),
      leases' = left,
      freed' = if (gone) freed.union(Set(l.node)) else freed,
      happened' = note("freed", gone),
      sameFlow, sameRounds, sameErased,
    }
  }
  action retire(r: Range, vp: int): bool = all {
    tasks.contains(r), span(r).subseteq(erased),
    vp > 0, vp >= r.first, vp < r.until, not(retired.contains(vp)),
    retired' = retired.union(Set(vp)),
    freed' = freed.union(markers[vp - 1].roots.filter(n =>
      not(leases.exists(l => l.node == n)) and
        not(markers.indices().exists(i => i + 1 != vp and not(retired.contains(i + 1)) and markers[i].roots.contains(n))))),
    erased' = erased, leases' = leases, happened' = happened, sameFlow, sameRounds,
  }
  action finish(r: Range): bool = all {
    tasks.contains(r), span(r).subseteq(erased),
    1.to(MARKERS).forall(vp => (vp >= r.first and vp < r.until) implies retired.contains(vp)),
    refused implies leases.forall(l => needed(l.strength)),
    tasks' = tasks.exclude(Set(r)),
    owed' = if (refused) false else owed,
    floor' = floor, target' = target, locks' = locks, kept' = kept, happened' = happened,
    sameFlow, sameHeap, sameErased,
  }

  pure val USES = NODES.powerset().filter(u => u.size() <= 2)
  pure val BANDS = tuples(STRENGTHS, STRENGTHS).map(p => { lo: p._1, hi: p._2 }).filter(b => b.lo <= b.hi).union(Set(NONE))
  action step = any {
    nondet n = NODES.oneOf()
    nondet s = STRENGTHS.oneOf()
    reserve(n, s),
    nondet uses = USES.oneOf()
    nondet band = BANDS.oneOf()
    nondet strength = STRENGTHS.oneOf()
    deliver([uses], band, strength),
    nondet uses = USES.oneOf()
    nondet band = BANDS.oneOf()
    nondet strength = STRENGTHS.oneOf()
    deliver([Set(), uses], band, strength),
    nondet roots = NODES.powerset().oneOf()
    nondet left = USES.oneOf()
    nondet band = BANDS.oneOf()
    nondet covers = 0.to(LONGEST).oneOf()
    commit(roots, left, band, covers),
    nondet m = 0.to(LONGEST).oneOf()
    lock(m),
    nondet m = 0.to(LONGEST).oneOf()
    unlock(m),
    nondet vp = 1.to(MARKERS).oneOf()
    begin(vp),
    all { tasks != Set(), nondet r = tasks.oneOf() erase(r) },
    all { tasks != Set(), nondet r = tasks.oneOf() nondet vp = 1.to(MARKERS).oneOf() retire(r, vp) },
    all { tasks != Set(), nondet r = tasks.oneOf() finish(r) },
    nondet l = tuples(NODES, STRENGTHS).oneOf()
    release({ node: l._1, strength: l._2 }),
  }

  // ------------------------------------------------------------- invariants
  // What an event relies on stays for as long as the event can be read.
  val reliedOn = events.indices().forall(i => erased.contains(i + 1) or
    events[i].uses.forall(n => retained(n) and not(freed.contains(n))))
  // So does what the state of a marker needs, while it can be started from.
  val markersWhole = markers.indices().forall(i => retired.contains(i + 1) or
    markers[i].roots.union(markers[i].left).forall(n => retained(n) and not(freed.contains(n))))
  // Every lock's marker is there, and the events from it on.
  val locked = locks.forall(m => not(retired.contains(base(m))) and
    1.to(m).forall(n => n > coversAt(markers, base(m)) implies not(erased.contains(n))))
  // The marker that stays includes every event that is erased.
  val covered = erased.forall(m => m <= coversAt(markers, target)) and retired.forall(vp => vp < target)
  val floorFollows = floor <= current
  val strengthsRise = events.indices().forall(i => strengthAt(events, i) <= events[i].strength)
  // Only what is retained is not freed.
  val freedUnretained = freed.forall(n => not(retained(n)))
  // Nothing that is not needed outlives the last task.
  val nothingWeakStays = (tasks == Set() and not(owed)) implies leases.forall(l => needed(l.strength))

  val safety = and {
    reliedOn, markersWhole, locked, covered, floorFollows, strengthsRise, freedUnretained, nothingWeakStays,
  }

  // ------------------------------------------- witnesses, each reachable
  val done = target > 0 and tasks == Set()
  val witness_freed = not(happened.contains("freed") and done)
  // An event outlives the compaction of what came before it.
  val witness_later = not(happened.contains("freed") and events.indices().exists(i =>
    i >= coversAt(markers, target) and events[i].uses.exists(n => not(rooted(n)))))
  // A lock keeps a lease below the floor, while weaker and stronger ones go.
  val witness_kept = not(done and kept.exists(k => k.band.lo <= k.band.hi and k.band.hi < floor and
    leases.exists(l => inside(k.band, l.strength)) and
    confirmed.exists(l => l.strength < k.band.lo and not(leases.contains(l))) and
    confirmed.exists(l => l.strength > k.band.hi and not(leases.contains(l)))))
  val witness_released = not(happened.contains("released") and done and kept == Set())
  val witness_midDelta = not(happened.contains("midDelta") and floor > 0)
  // Leased again with more strength, and so kept when the first lease went.
  val witness_leasedAgain = not(happened.contains("leasedAgain") and confirmed.exists(l =>
    not(leases.contains(l)) and leases.exists(k => k.node == l.node and not(rooted(k.node)))))
  // Nothing refers to it, and its lease goes all the same.
  val witness_abandoned = not(freed.exists(n => events.indices().forall(i => not(events[i].uses.contains(n)))))
  // Compaction leaves what only a kept marker says that it relies on.
  val witness_left = not(done and kept.exists(k => k.over.first > 0 and {
    val m = markers[k.over.first - 1]
    m.leases.hi < floor and m.left.exists(n => not(rooted(n))) and
      span(k.over).forall(e => events[e - 1].leases == NONE)
  }))
  // Leases were left to a task that a later lock's end made.
  val witness_owed = not(owed and tasks != Set() and refused)

  // ------------------------------------------- an inductive invariant
  // Every state that satisfies `inductive` still does after any one step, so all that can be
  // reached do, however many steps that takes, and `safety` follows. Apalache checks both from
  // `anywhere`, which has as many of everything as the model allows.
  pure def proper(b: Band): bool = b == NONE or (b.lo.in(STRENGTHS) and b.hi.in(STRENGTHS) and b.lo <= b.hi)
  def told(uses: Set[int], b: Band): bool =
    uses.forall(n => confirmed.exists(l => l.node == n and inside(b, l.strength)))
  def whole(r: Range): bool = r.first >= 0 and r.first < r.until and r.until <= target and
    r.after == coversAt(markers, r.first) and r.through == coversAt(markers, r.until)
  val typed = and {
    events.length() <= LONGEST, markers.length() <= MARKERS,
    events.indices().forall(i => and {
      events[i].uses.subseteq(NODES), proper(events[i].leases), events[i].strength.in(STRENGTHS),
      told(events[i].uses, events[i].leases),
      events[i].leases == NONE or strengthAt(events, i) <= events[i].leases.lo,
      strengthAt(events, i) <= events[i].strength,
    }),
    markers.indices().forall(i => and {
      markers[i].roots.subseteq(NODES), markers[i].left.subseteq(NODES), proper(markers[i].leases),
      told(markers[i].left, markers[i].leases),
      markers[i].covers >= coversAt(markers, i), markers[i].covers <= events.length(),
      markers[i].leases == NONE or strengthAt(events, markers[i].covers) <= markers[i].leases.lo,
    }),
    confirmed.forall(l => l.node.in(NODES) and l.strength.in(STRENGTHS)),
    leases.subseteq(confirmed), freed.subseteq(NODES),
    target >= 0, target <= markers.length(),
    floor == strengthAt(events, coversAt(markers, target)),
    locks.subseteq(0.to(LONGEST)), locks.forall(m => m <= events.length()),
    erased.subseteq(1.to(LONGEST)), retired.subseteq(1.to(MARKERS)),
  }
  // What compaction keeps, what it erases, and that these leave nothing out.
  val divided = and {
    kept.forall(k => whole(k.over) and k.over.until == k.over.first + 1 and and {
      span(k.over).intersect(erased) == Set(), not(retired.contains(k.over.first)),
      proper(k.band),
      span(k.over).forall(m => events[m - 1].leases == NONE or
        (k.band.lo <= events[m - 1].leases.lo and events[m - 1].leases.hi <= k.band.hi)),
      k.over.first == 0 or markers[k.over.first - 1].leases == NONE or
        (k.band.lo <= markers[k.over.first - 1].leases.lo and markers[k.over.first - 1].leases.hi <= k.band.hi),
      tasks.forall(r => k.over.first < r.first or k.over.first >= r.until),
      locks.exists(m => m >= k.over.after and m < k.over.through),
    }),
    tasks.forall(whole),
    // So there are no more of either than of markers.
    kept.forall(k => kept.forall(j => j == k or j.over.first != k.over.first)),
    tasks.forall(r => tasks.forall(q => q == r or q.until <= r.first or r.until <= q.first)),
    1.to(MARKERS).forall(vp => vp < target implies or {
      retired.contains(vp), kept.exists(k => k.over.first == vp), tasks.exists(r => vp >= r.first and vp < r.until),
    }),
    1.to(LONGEST).forall(m => m <= coversAt(markers, target) implies or {
      erased.contains(m), kept.exists(k => span(k.over).contains(m)), tasks.exists(r => span(r).contains(m)),
    }),
    retired.forall(vp => vp < target), erased.forall(m => m <= coversAt(markers, target)),
    locks.forall(m => base(m) >= target or kept.exists(k => k.over.after <= m and m < k.over.through)),
  }
  // What is gone was not needed, and never is again.
  val ended = and {
    confirmed.forall(l => leases.contains(l) or not(needed(l.strength))),
    events.indices().forall(i => erased.contains(i + 1) or
      confirmed.forall(l => inside(events[i].leases, l.strength) implies leases.contains(l))),
    markers.indices().forall(i => retired.contains(i + 1) or and {
      confirmed.forall(l => inside(markers[i].leases, l.strength) implies leases.contains(l)),
      markers[i].roots.intersect(freed) == Set(),
    }),
    freed.forall(n => not(retained(n))),
    (tasks == Set() and not(owed)) implies leases.forall(l => needed(l.strength)),
  }
  val inductive = and { typed, divided, ended }
  action anywhere = {
    nondet e: List[Event] = apalache::generate(5)
    nondet m: List[Marker] = apalache::generate(3)
    // Any choice of what there can be is far easier to solve for than as many of anything.
    nondet co = tuples(NODES, STRENGTHS).map(l => { node: l._1, strength: l._2 }).powerset().oneOf()
    nondet le = tuples(NODES, STRENGTHS).map(l => { node: l._1, strength: l._2 }).powerset().oneOf()
    nondet lo = 0.to(LONGEST).powerset().oneOf()
    nondet ke: Set[{ over: Range, band: Band }] = apalache::generate(3)
    nondet ta: Set[Range] = apalache::generate(3)
    nondet fr = NODES.powerset().oneOf()
    nondet er = 1.to(LONGEST).powerset().oneOf()
    nondet re = 1.to(MARKERS).powerset().oneOf()
    nondet fl = STRENGTHS.oneOf()
    nondet tg = 0.to(MARKERS).oneOf()
    nondet ow = Set(true, false).oneOf()
    all {
      events' = e, markers' = m, leases' = le, confirmed' = co, locks' = lo, kept' = ke, tasks' = ta,
      freed' = fr, erased' = er, retired' = re, floor' = fl, target' = tg, owed' = ow, happened' = Set(),
      inductive,
    }
  }
}
