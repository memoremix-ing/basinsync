/**
 * That sweeps end: what a CommitMarker covers releases its leases, and no task stops
 * another's.
 *
 * Docs: lease-protocol.md, "Release"; diy/0zgc/261225-heap-leases.
 *
 * leases.qnt checks that nothing is released too early, which a sweep that does
 * nothing satisfies. This checks that enough happens: `temporal` properties, with TLC,
 * in every behaviour of a model small enough to visit all of it. Every published event
 * reaches a BulkOrder, as orders.qnt checks. A sweep's state is all journaled, so
 * servers that fail change nothing here. Each delta's strength is the Milestone of its
 * last event, so it is stronger than the one before.
 */
module sweeps {
  pure val LONGEST = 3   // Events at most
  pure val MARKERS = 2
  pure val NEVER = 9     // A Milestone that never appears

  var ends: Set[int]      // each published delta's last Milestone
  var flushed: int        // the last Milestone in a BulkOrder
  var markers: List[int]  // what each covers, or 0 for nothing
  var tasks: Set[int]     // rows of `sweeping_tasks`, by Viewpoint
  var due: List[int]      // those whose `prioritized` has passed, earliest first
  var basin: int          // the Flow's strength in the Basin
  var leases: Set[int]    // `_w_` edges, by strength

  // ----------------------------------------------------------------- helpers
  pure def last(ms: Set[int]): int = ms.fold(0, (a, m) => if (m > a) m else a)
  pure def strengthAt(deltas: Set[int], m: int): int = last(deltas.filter(e => e <= m))
  def published: int = last(ends)
  def coversOf(vp: int): int = markers[vp - 1]

  action init = all {
    ends' = Set(), flushed' = 0, markers' = [], tasks' = Set(), due' = [], basin' = 0, leases' = Set(),
  }
  action sameJet = all { ends' = ends, flushed' = flushed }
  action sameSweeps = all { markers' = markers, tasks' = tasks, due' = due, basin' = basin }

  // ----------------------------------------------------------------- clients
  // None of these has to happen.
  action deliver(count: int): bool = all {
    published + count <= LONGEST,
    ends' = ends.union(Set(published + count)),
    flushed' = flushed, leases' = leases, sameSweeps,
  }
  action reserve(strength: int): bool = all {
    strength >= basin,
    leases' = leases.union(Set(strength)),
    sameJet, sameSweeps,
  }
  action commit(covers: int): bool = all {
    markers.length() < MARKERS,
    covers <= published or covers == NEVER,
    markers' = markers.append(covers),
    tasks' = tasks.union(Set(markers.length() + 1)),
    due' = due.append(markers.length() + 1),
    basin' = basin, leases' = leases, sameJet,
  }

  // ----------------------------------------------------------------- servers
  // The Jet uploads a BulkOrder, which ends with any later delta.
  action flush(through: int): bool = all {
    ends.contains(through), through > flushed,
    flushed' = through,
    ends' = ends, leases' = leases, sameSweeps,
  }
  // One step of the task that has been due longest: a bounded transaction, here of one
  // lease, or a later `prioritized` if its BulkOrder isn't there.
  action sweep: bool = all {
    due != [],
    {
      val vp = due[0]
      val covers = coversOf(vp)
      val raised = last(Set(basin, strengthAt(ends, covers)))
      val weak = leases.filter(l => l < raised)
      val stuck = tasks.filter(t => t < vp and coversOf(t) > flushed)
      val ended = Set(vp).union(if (covers == 0) Set() else stuck)
      if (covers > flushed) all {
        due' = due.slice(1, due.length()),
        tasks' = tasks, basin' = basin, leases' = leases,
      } else if (covers == 0 or weak.size() <= 1) all {
        tasks' = tasks.exclude(ended),
        due' = due.select(t => not(ended.contains(t))),
        basin' = if (covers == 0) basin else raised,
        leases' = if (covers == 0) leases else leases.exclude(weak),
      } else all {
        basin' = raised,
        leases' = leases.exclude(Set(last(weak))),
        due' = due, tasks' = tasks,
      }
    },
    markers' = markers, sameJet,
  }
  // The time that a task was put off to comes.
  action comeDue(vp: int): bool = all {
    tasks.contains(vp), due.select(t => t == vp) == [],
    due' = due.append(vp),
    markers' = markers, tasks' = tasks, basin' = basin, leases' = leases, sameJet,
  }

  action step = any {
    nondet count = 1.to(2).oneOf()
    deliver(count),
    nondet strength = 0.to(LONGEST).oneOf()
    reserve(strength),
    nondet covers = 0.to(LONGEST).union(Set(NEVER)).oneOf()
    commit(covers),
    nondet through = 1.to(LONGEST).oneOf()
    flush(through),
    sweep,
    nondet vp = 1.to(MARKERS).oneOf()
    comeDue(vp),
  }

  // -------------------------------------------------------------- properties
  val safety = and {
    flushed <= published, basin <= strengthAt(ends, flushed),
    due.indices().forall(i => tasks.contains(due[i]) and due.indices().forall(j => due[i] == due[j] implies i == j)),
  }

  // A server does what it can go on doing.
  action flushAny: bool = { nondet through = 1.to(LONGEST).oneOf() flush(through) }
  temporal fair = {
    val state = (ends, flushed, markers, tasks, due, basin, leases)
    and {
      weakFair(flushAny, state), weakFair(sweep, state),
      weakFair(comeDue(1), state), weakFair(comeDue(2), state),
    }
  }

  // The marker covers published events, and its task is still there.
  def owed(vp: int): bool = tasks.contains(vp) and coversOf(vp) >= 1 and coversOf(vp) <= published
  // A task ends if what its marker covers is published, or a later one's is.
  temporal live_ends = fair implies 1.to(MARKERS).forall(vp =>
    always((tasks.contains(vp) and vp.to(MARKERS).exists(owed)) implies eventually(not(tasks.contains(vp)))))
  // Leases weaker than the Flow was where a marker covers it go, for good, if no later
  // marker covers less. After one that does, they wait for a marker that covers as much:
  // its sweep can't tell an earlier task's Milestone that never comes from one that is
  // in no BulkOrder yet.
  def advancing: bool = markers.indices().forall(i => markers.indices().forall(j =>
    (i < j and markers[i] != NEVER and markers[j] != 0) implies markers[i] <= markers[j]))
  temporal live_released = (fair and always(advancing)) implies 0.to(LONGEST).forall(l =>
    always(1.to(MARKERS).exists(vp => owed(vp) and strengthAt(ends, coversOf(vp)) > l) implies
      eventually(always(not(leases.contains(l))))))

  // ------------------------------------------- witnesses, each reachable
  val witness_unstuck = not(markers.length() == 2 and markers[0] == NEVER and not(tasks.contains(1)))
  val witness_batches = not(leases.filter(l => l < basin).size() >= 1 and basin == 3)
  val witness_deferred = not(tasks.exists(t => coversOf(t) <= published and due.select(d => d == t) == []))
}
