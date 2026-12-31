/**
 * Compacting a Flow: a round queues ranges of its history to erase, around those that a
 * lock keeps, and a worker then shortens BulkOrders, deletes objects, and retires markers.
 *
 * Docs: compaction-protocol.md; diy/0zgd/261226-flow-compaction, 0zge/261226-flow-branching.
 *
 * There is one Flow. Each object operation and each published event is an action, so a
 * server may stop between any two, and tasks may take turns. What a server had asked of S3
 * may still land, late and more than once: one that lost the lead wrote it, or a retry did.
 * leases.qnt has the leases that a compaction releases, heap.qnt what becomes of a freed
 * node, and branching.qnt what a lock stands for.
 */
module compaction {
  pure val LONGEST = 5   // Events at most
  pure val MARKERS = 3
  type Order = { lo: int, hi: int }  // its first and last event
  // Viewpoints from `first` until `until`, and the events after `after` through `through`.
  type Range = { first: int, until: int, after: int, through: int }

  // Observable.
  var events: int              // published
  var orders: Set[Order]       // the index
  var stored: Set[Order]       // of those, the ones with an ETag
  var objects: Set[Order]      // in the bucket
  var compacted: int           // the last event erased
  var covers: List[int]        // of each marker
  var threshold: int           // the Viewpoint asked for
  var target: int              // the last that a round has begun for
  var kept: Set[Range]
  var tasks: Set[Range]
  var recheck: bool            // the bucket is to be listed once more
  var rows: Set[int]           // markers whose rows are there
  var markers: Set[int]        // in the Epilogue
  var tombstones: Set[int]
  var signs: Set[int]
  var marking: Set[int]        // tasks
  var locks: Set[int]          // Milestones
  // Private.
  var erased: Set[int]         // events
  var uploads: Set[Order]      // PUTs ever sent, each of which may land again
  var deletes: Set[Order]      // DELETEs ever sent, likewise
  var cleared: Set[Range]      // tasks for which the leader found nothing left to delete
  var strays: Set[Order]       // came back after that
  var happened: Set[str]

  // ----------------------------------------------------------------- helpers
  pure def most(ms: Set[int]): int = ms.fold(0, (a, m) => if (m > a) m else a)
  pure def coversAt(cs: List[int], vp: int): int = if (vp == 0) 0 else cs[vp - 1]
  pure def between(after: int, through: int): Set[int] = 1.to(LONGEST).filter(m => m > after and m <= through)
  pure def span(r: Range): Set[int] = between(r.after, r.through)
  pure def within(o: Order): Set[int] = 1.to(LONGEST).filter(m => o.lo <= m and m <= o.hi)
  pure def holds(o: Order, m: int): bool = o.lo <= m and m <= o.hi
  pure def meets(o: Order, r: Range): bool = o.lo <= r.through and o.hi > r.after
  // What is left of a BulkOrder without a range.
  pure def rest(o: Order, r: Range): Set[Order] =
    (if (o.lo <= r.after) Set({ lo: o.lo, hi: r.after }) else Set())
      .union(if (o.hi > r.through) Set({ lo: r.through + 1, hi: o.hi }) else Set())
  // Where the next BulkOrder starts, less one: the index may be empty by now, or have only
  // what is kept from before.
  def planned: int = most(orders.map(o => o.hi).union(Set(compacted)))
  def base(m: int): int = most(1.to(MARKERS).filter(vp => vp <= covers.length() and covers[vp - 1] <= m))
  def from(vp: int): Range =
    { first: vp, until: vp + 1, after: coversAt(covers, vp), through: coversAt(covers, vp + 1) }
  // Every event before it is in a BulkOrder that is there, or erased.
  def archived(m: int): bool =
    planned >= m and orders.forall(o => o.lo <= m implies stored.contains(o))
  // What whoever has only the bucket finds: the last BulkOrder that starts no later.
  def found(m: int): bool = {
    val before = objects.filter(o => o.lo <= m)
    before.exists(o => holds(o, m) and before.forall(p => p.lo <= o.lo))
  }
  def erasing(r: Range): bool = span(r).subseteq(erased)
  def note(what: str, when: bool): Set[str] = if (when) happened.union(Set(what)) else happened

  action init = all {
    events' = 0, orders' = Set(), stored' = Set(), objects' = Set(), compacted' = 0, covers' = [],
    threshold' = 0, target' = 0, kept' = Set(), tasks' = Set(), recheck' = false, rows' = Set(), markers' = Set(),
    tombstones' = Set(), signs' = Set(), marking' = Set(), locks' = Set(), erased' = Set(), uploads' = Set(),
    deletes' = Set(), cleared' = Set(), strays' = Set(), happened' = Set(),
  }
  // The middle one of three markers is kept, and one BulkOrder has all three ranges.
  action start_shared = all {
    events' = 5, orders' = Set({ lo: 1, hi: 5 }), stored' = Set({ lo: 1, hi: 5 }), objects' = Set({ lo: 1, hi: 5 }),
    compacted' = 0, covers' = [1, 3, 4], threshold' = 3, target' = 3, kept' = Set({ first: 1, until: 2, after: 1, through: 3 }),
    tasks' = Set({ first: 0, until: 1, after: 0, through: 1 }, { first: 2, until: 3, after: 3, through: 4 }),
    recheck' = false, rows' = Set(1, 2, 3), markers' = Set(1, 2, 3), tombstones' = Set(), signs' = Set(1, 2, 3),
    marking' = Set(), locks' = Set(2), erased' = Set(), uploads' = Set({ lo: 1, hi: 5 }), deletes' = Set(),
    cleared' = Set(), strays' = Set(), happened' = Set(),
  }
  // One lock keeps a range that has no BulkOrder yet.
  action start_unarchived = all {
    events' = 5, orders' = Set({ lo: 1, hi: 1 }), stored' = Set({ lo: 1, hi: 1 }), objects' = Set({ lo: 1, hi: 1 }),
    compacted' = 0, covers' = [1, 3, 4], threshold' = 3, target' = 0, kept' = Set(), tasks' = Set(), recheck' = false,
    rows' = Set(1, 2, 3), markers' = Set(1, 2, 3), tombstones' = Set(), signs' = Set(1, 2, 3), marking' = Set(),
    locks' = Set(2), erased' = Set(), uploads' = Set({ lo: 1, hi: 1 }), deletes' = Set(), cleared' = Set(),
    strays' = Set(), happened' = Set(),
  }
  action sameFlow = all { events' = events, covers' = covers }
  action sameIndex = all { orders' = orders, stored' = stored, compacted' = compacted, erased' = erased }
  action sameTasks = all {
    threshold' = threshold, target' = target, kept' = kept, tasks' = tasks, recheck' = recheck, locks' = locks,
  }
  action sameEpilogue = all {
    rows' = rows, markers' = markers, tombstones' = tombstones, signs' = signs, marking' = marking,
  }
  action sameBucket = all { objects' = objects, strays' = strays }
  action sameSent = all { uploads' = uploads, deletes' = deletes }
  action sameWorker = all { cleared' = cleared, happened' = happened }

  // ----------------------------------------------------------------- clients
  action deliver(count: int): bool = all {
    events + count <= LONGEST,
    events' = events + count,
    covers' = covers, sameIndex, sameTasks, sameEpilogue, sameBucket, sameSent, sameWorker,
  }
  action commit(milestone: int): bool = all {
    covers.length() < MARKERS,
    milestone >= coversAt(covers, covers.length()),
    milestone <= events,
    covers' = covers.append(milestone),
    rows' = rows.union(Set(covers.length() + 1)),
    marking' = marking.union(Set(covers.length() + 1)),
    events' = events, markers' = markers, tombstones' = tombstones, signs' = signs,
    sameIndex, sameTasks, sameBucket, sameSent, sameWorker,
  }
  // The last request counts, for as long as no round has begun for it.
  action request(vp: int): bool = all {
    vp <= covers.length(), vp > target,
    threshold' = vp,
    target' = target, kept' = kept, tasks' = tasks, recheck' = recheck, locks' = locks,
    sameFlow, sameIndex, sameEpilogue, sameBucket, sameSent, sameWorker,
  }
  action lock(m: int): bool = all {
    m <= events, not(locks.contains(m)),
    base(m) >= target or kept.exists(r => r.after <= m and m < r.through),
    locks' = locks.union(Set(m)),
    threshold' = threshold, target' = target, kept' = kept, tasks' = tasks, recheck' = recheck,
    sameFlow, sameIndex, sameEpilogue, sameBucket, sameSent, sameWorker,
  }
  action unlock(m: int): bool = {
    val free = kept.filter(r => locks.exclude(Set(m)).forall(n => n < r.after or n >= r.through))
    all {
      locks.contains(m),
      locks' = locks.exclude(Set(m)),
      kept' = kept.exclude(free),
      tasks' = tasks.union(free),
      happened' = note("released", free != Set()),
      cleared' = cleared, threshold' = threshold, target' = target, recheck' = recheck,
      sameFlow, sameIndex, sameEpilogue, sameBucket, sameSent,
    }
  }

  // ----------------------------------------------- what goes on all the while
  action promote(vp: int): bool = all {
    marking.contains(vp),
    marking' = marking.exclude(Set(vp)),
    signs' = signs.union(Set(vp)),
    rows' = rows, markers' = markers, tombstones' = tombstones,
    sameFlow, sameIndex, sameTasks, sameBucket, sameSent, sameWorker,
  }
  // A backup's copy, or a compaction's own. It never replaces a tombstone.
  action replicate(vp: int): bool = all {
    rows.contains(vp), not(tombstones.contains(vp)),
    markers' = markers.union(Set(vp)),
    rows' = rows, tombstones' = tombstones, signs' = signs, marking' = marking,
    sameFlow, sameIndex, sameTasks, sameBucket, sameSent, sameWorker,
  }
  action plan(through: int): bool = all {
    through > planned, through <= events,
    orders' = orders.union(Set({ lo: planned + 1, hi: through })),
    uploads' = uploads.union(Set({ lo: planned + 1, hi: through })),
    happened' = note("emptied", compacted > 0 and orders.forall(o => o.hi < compacted)),
    stored' = stored, compacted' = compacted, erased' = erased, deletes' = deletes, cleared' = cleared,
    sameFlow, sameTasks, sameEpilogue, sameBucket,
  }
  action land(o: Order): bool = all {
    uploads.contains(o), not(objects.contains(o)),
    objects' = objects.union(Set(o)),
    strays' = if (within(o).intersect(erased) != Set()) strays.union(Set(o)) else strays,
    happened' = note("late", within(o).intersect(erased) != Set() and recheck),
    cleared' = cleared, sameFlow, sameIndex, sameTasks, sameEpilogue, sameSent,
  }
  action complete(o: Order): bool = all {
    orders.contains(o), objects.contains(o),
    stored' = stored.union(Set(o)),
    orders' = orders, compacted' = compacted, erased' = erased,
    sameFlow, sameTasks, sameEpilogue, sameBucket, sameSent, sameWorker,
  }

  // ------------------------------------------------------------------- a round
  // Nothing is promoted any more for a marker that is to go, nor for the one that stays,
  // which is in the Epilogue.
  action begin(through: int): bool = {
    val keep = locks.map(m => base(m)).filter(w => w >= target and w < through).map(w => from(w))
    val stays = keep.map(r => r.first)
    val starts = 0.to(MARKERS).filter(w => w >= target and w < through and not(stays.contains(w)) and (w == target or stays.contains(w - 1)))
    all {
      through == threshold, through > target,
      marking.forall(vp => vp > through),
      markers.contains(through),
      archived(coversAt(covers, through)),
      target' = through,
      kept' = kept.union(keep),
      tasks' = tasks.union(starts.map(w => {
        val end = 1.to(MARKERS).filter(x => x > w and (x == through or stays.contains(x))).fold(through, (a, x) => if (x < a) x else a)
        { first: w, until: end, after: coversAt(covers, w), through: coversAt(covers, end) }
      })),
      happened' = note("again", target > 0),
      cleared' = cleared, threshold' = threshold, recheck' = recheck, locks' = locks,
      sameFlow, sameIndex, sameEpilogue, sameBucket, sameSent,
    }
  }
  // Upload what will be left of a BulkOrder.
  action trim(r: Range, o: Order): bool = all {
    tasks.contains(r), stored.contains(o), meets(o, r), rest(o, r) != Set(),
    uploads' = uploads.union(rest(o, r)),
    deletes' = deletes,
    sameFlow, sameIndex, sameTasks, sameEpilogue, sameBucket, sameWorker,
  }
  // One event, for as long as the index is still what the rest was made from.
  action cut(r: Range): bool = {
    val whole = orders.filter(o => meets(o, r))
    val left = whole.map(o => rest(o, r)).flatten()
    all {
      tasks.contains(r), not(erasing(r)),
      whole.subseteq(stored), left.subseteq(objects),
      orders' = orders.exclude(whole).union(left),
      stored' = stored.exclude(whole).union(left),
      compacted' = if (r.through > compacted) r.through else compacted,
      erased' = erased.union(span(r)),
      happened' = note("split", whole.exists(o => rest(o, r).size() > 1)),
      cleared' = cleared, sameFlow, sameTasks, sameEpilogue, sameBucket, sameSent,
    }
  }
  // LIST, and DELETE what has any event of the task: nobody will ever need that again.
  action list(r: Range): bool = all {
    tasks.contains(r), erasing(r),
    deletes' = deletes.union(objects.filter(o => meets(o, r) and span(r) != Set())),
    cleared' = if (objects.exists(o => meets(o, r) and span(r) != Set())) cleared else cleared.union(Set(r)),
    uploads' = uploads, happened' = happened, sameFlow, sameIndex, sameTasks, sameEpilogue, sameBucket,
  }
  // After a sweep, or once more after the last task: whatever has an event that no row has.
  action relist: bool = all {
    compacted > 0,
    deletes' = deletes.union(objects.filter(o => within(o).exists(m => m <= compacted and orders.forall(p => not(holds(p, m)))))),
    recheck' = if (tasks == Set()) false else recheck,
    threshold' = threshold, target' = target, kept' = kept, tasks' = tasks, uploads' = uploads, locks' = locks,
    sameFlow, sameIndex, sameEpilogue, sameBucket, sameWorker,
  }
  action erase(o: Order): bool = all {
    deletes.contains(o), objects.contains(o),
    objects' = objects.exclude(Set(o)),
    strays' = strays.exclude(Set(o)),
    sameFlow, sameIndex, sameTasks, sameEpilogue, sameSent, sameWorker,
  }
  action retire(r: Range, vp: int): bool = all {
    cleared.contains(r),
    vp > 0, vp >= r.first, vp < r.until, not(tombstones.contains(vp)),
    tombstones' = tombstones.union(Set(vp)),
    markers' = markers.exclude(Set(vp)),
    rows' = rows, signs' = signs, marking' = marking,
    sameFlow, sameIndex, sameTasks, sameBucket, sameSent, sameWorker,
  }
  action unsign(vp: int): bool = all {
    tombstones.contains(vp), signs.contains(vp),
    signs' = signs.exclude(Set(vp)),
    rows' = rows, markers' = markers, tombstones' = tombstones, marking' = marking,
    sameFlow, sameIndex, sameTasks, sameBucket, sameSent, sameWorker,
  }
  // Release its edges and forget it.
  action drop(vp: int): bool = all {
    rows.contains(vp), tombstones.contains(vp), not(signs.contains(vp)),
    rows' = rows.exclude(Set(vp)),
    markers' = markers, tombstones' = tombstones, signs' = signs, marking' = marking,
    sameFlow, sameIndex, sameTasks, sameBucket, sameSent, sameWorker,
  }
  action finish(r: Range): bool = all {
    cleared.contains(r),
    rows.forall(vp => vp < r.first or vp >= r.until),
    tasks' = tasks.exclude(Set(r)),
    cleared' = cleared.exclude(Set(r)),
    recheck' = if (tasks == Set(r)) true else recheck,
    threshold' = threshold, target' = target, kept' = kept, locks' = locks, happened' = happened,
    sameFlow, sameIndex, sameEpilogue, sameBucket, sameSent,
  }
  // Another server takes the tasks up, and knows only what is published or stored.
  action crash: bool = all {
    cleared != Set(),
    cleared' = Set(),
    happened' = happened,
    sameFlow, sameIndex, sameTasks, sameEpilogue, sameBucket, sameSent,
  }

  pure val ORDERS = tuples(1.to(LONGEST), 1.to(LONGEST)).map(p => { lo: p._1, hi: p._2 }).filter(o => o.lo <= o.hi)
  action worker(r: Range): bool = any {
    nondet o = ORDERS.oneOf()
    trim(r, o),
    cut(r),
    list(r),
    nondet vp = 1.to(MARKERS).oneOf()
    retire(r, vp),
    finish(r),
  }
  action step = any {
    nondet count = 1.to(3).oneOf()
    deliver(count),
    nondet milestone = 0.to(LONGEST).oneOf()
    commit(milestone),
    nondet vp = 1.to(MARKERS).oneOf()
    request(vp),
    nondet m = 0.to(LONGEST).oneOf()
    lock(m),
    nondet m = 0.to(LONGEST).oneOf()
    unlock(m),
    nondet vp = 1.to(MARKERS).oneOf()
    promote(vp),
    nondet vp = 1.to(MARKERS).oneOf()
    replicate(vp),
    nondet through = 1.to(LONGEST).oneOf()
    plan(through),
    nondet o = ORDERS.oneOf()
    land(o),
    nondet o = ORDERS.oneOf()
    complete(o),
    nondet vp = 1.to(MARKERS).oneOf()
    begin(vp),
    all { tasks != Set(), nondet r = tasks.oneOf() worker(r) },
    all { tasks != Set(), nondet r = tasks.oneOf() worker(r) },
    relist,
    nondet o = ORDERS.oneOf()
    erase(o),
    nondet vp = 1.to(MARKERS).oneOf()
    unsign(vp),
    nondet vp = 1.to(MARKERS).oneOf()
    drop(vp),
    crash,
  }

  // ------------------------------------------------------------- invariants
  // A link that a server gives works.
  val linksWork = stored.subseteq(objects) and stored.subseteq(orders)
  // The index has every event once, but for those that are erased and those not planned yet.
  val whole = and {
    between(0, planned).forall(m =>
      orders.filter(o => holds(o, m)).size() == (if (erased.contains(m)) 0 else 1)),
    orders.forall(o => o.lo <= o.hi),
  }
  // Whoever has only the bucket can start from any marker that no round went past.
  val bucketReads = markers.filter(vp => vp >= target).forall(vp =>
    between(coversAt(covers, vp), planned).forall(m =>
      (archived(m) implies found(m))))
  // What is locked can be read, from its marker on.
  val lockedReads = locks.forall(m => {
    val vp = base(m)
    and {
      between(coversAt(covers, vp), m).intersect(erased) == Set(),
      vp == 0 or (rows.contains(vp) and not(tombstones.contains(vp))),
    }
  })
  // The one to start from is always there, promoted, once anything goes.
  val markerLeft = target > 0 implies (markers.contains(target) and signs.contains(target))
  // One that is gone never comes back, as what follows it is gone too.
  val markersGone = tombstones.intersect(markers) == Set()
  // A sign means that its whole graph is there.
  val signsHeld = signs.subseteq(rows)
  val nothingPromoting = marking.forall(vp => vp > target)
  // No marker goes before the events that follow it.
  val refusedFirst = and {
    compacted <= coversAt(covers, target),
    tombstones.forall(vp => vp < target and between(coversAt(covers, vp), coversAt(covers, vp + 1)).subseteq(erased)),
  }
  // Once no task has it, only an upload that lands afterwards brings any of it back.
  val waiting = tasks.map(r => span(r)).flatten()
  val gone = objects.forall(o => within(o).intersect(erased).exclude(waiting) == Set() or strays.contains(o)
    or within(o).intersect(waiting) != Set())
  // All that a round went past is kept, erased, or in a task.
  val accounted = and {
    between(0, coversAt(covers, target)).subseteq(erased.union(waiting).union(kept.map(r => span(r)).flatten())),
    kept.forall(r => span(r).intersect(erased) == Set()),
    tasks == Set() implies rows.forall(vp => vp >= target or kept.exists(r => r.first == vp)),
  }

  val safety = and {
    linksWork, whole, bucketReads, lockedReads, markerLeft, markersGone, signsHeld, nothingPromoting, refusedFirst, gone, accounted,
  }

  // ------------------------------------------- witnesses, each reachable
  val done = target > 0 and tasks == Set()
  val witness_finished = not(done and target > 1 and compacted > 0 and strays == Set())
  // One BulkOrder became two.
  val witness_split = not(done and happened.contains("split"))
  // Everything went, and the next BulkOrder starts where that ended.
  val witness_emptied = not(happened.contains("emptied") and stored != Set())
  val witness_late = not(happened.contains("late") and strays == Set() and not(recheck))
  val witness_again = not(happened.contains("again") and done)
  val witness_released = not(happened.contains("released") and done and kept == Set())
  val witness_kept = not(done and kept.exists(r => r.first > 0 and r.after > 0 and span(r) != Set()))
  val witness_noEvents = not(done and target > 1 and coversAt(covers, target) == 0)
  // The bucket has both for a while.
  val witness_overlap = not(objects.exists(o => objects.exists(p => p.lo > o.lo and p.hi == o.hi)))
}
