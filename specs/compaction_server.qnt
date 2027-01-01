/**
 * Compacting a Flow as this server does, for model-based tests of the server
 * (src/turso/compaction/mbt/rounds.rs). Same state and actions as compaction.qnt; the
 * server's deterministic choices are pinned, and what it does without a pause is one step:
 *
 * - a BulkOrder is planned of all the events that have none;
 * - all that is to be left of a task's BulkOrders is uploaded at once;
 * - a marker is copied to the Epilogue in time only for the round that it is for;
 * - what a LIST finds is deleted before anything else of the task (list, then erase), and that
 *   LIST is not to the end, so an upload that came back may wait for the later ones;
 * - a marker's sign goes right after the marker (retire, then unsign), the oldest first, and
 *   rows go in the same order.
 *
 * `looks` stands for `recheck`: whether the Flow's task is to look for late uploads. A
 * request takes its place, and a round that leaves nothing to erase makes one.
 *
 * `refuse…` are steps that the server must not take, as compaction.qnt has no such action
 * then. They change nothing.
 */
module compaction_server {
  import compaction.* from "./compaction"

  var looks: bool

  pure def least(vps: Set[int]): int = vps.fold(0, (a, vp) => if (a == 0 or vp < a) vp else a)
  def ofTask(r: Range): Set[int] = 1.to(MARKERS).filter(vp => vp >= r.first and vp < r.until)
  def wholes(r: Range): Set[Order] = orders.filter(o => meets(o, r))
  def rests(r: Range): Set[Order] = wholes(r).map(o => rest(o, r)).flatten()
  def due: bool = threshold > target and archived(coversAt(covers, threshold)) and marking.forall(vp => vp > threshold)
  action same: bool = all {
    looks' = looks, sameFlow, sameIndex, sameTasks, sameEpilogue, sameBucket, sameSent, sameWorker,
  }

  action begun: bool = all { init, looks' = false }
  // With `later`, the events of the second task are gone, and none came after them. Its marker isn't
  // in the Epilogue yet.
  action start_sharedServer: bool = {
    nondet later = Set(true, false).oneOf()
    val shared = Set({ lo: 1, hi: if (later) 4 else 5 })
    val shorter = Set({ lo: 1, hi: 3 })
    val last = { first: 2, until: 3, after: 3, through: 4 }
    val there = if (later) shorter else shared
    all {
      events' = if (later) 4 else 5, covers' = [1, 3, 4], orders' = there, stored' = there, objects' = there,
      compacted' = if (later) 4 else 0, erased' = if (later) Set(4) else Set(), threshold' = 3, target' = 3,
      kept' = Set({ first: 1, until: 2, after: 1, through: 3 }),
      tasks' = Set({ first: 0, until: 1, after: 0, through: 1 }, last), recheck' = false, looks' = false,
      rows' = Set(1, 2, 3), markers' = if (later) Set(1, 3) else Set(1, 2, 3), tombstones' = Set(),
      signs' = Set(1, 2, 3), marking' = Set(), locks' = Set(2), uploads' = shared.union(there),
      deletes' = if (later) shared else Set(), cleared' = if (later) Set(last) else Set(), strays' = Set(),
      happened' = Set(),
    }
  }
  action start_unarchivedServer: bool = all { start_unarchived, looks' = false }

  action serverRequest(vp: int): bool = all { vp != threshold, request(vp), looks' = false }
  // One that a round has begun for takes back what was asked since.
  action serverTakeBack(vp: int): bool = all {
    vp <= target, threshold > target, threshold' = target, looks' = (tasks == Set()), recheck' = (tasks == Set()),
    target' = target, kept' = kept, tasks' = tasks, locks' = locks,
    sameFlow, sameIndex, sameEpilogue, sameBucket, sameSent, sameWorker,
  }
  action refuseRequest: bool = all { threshold > 0, same }
  action serverPlan: bool = all { plan(events), looks' = looks }
  // Before a round, which may then not begin after all.
  action serverReady: bool = all {
    due, not(markers.contains(threshold)), replicate(threshold), looks' = looks,
  }
  action serverBegin: bool = all {
    begin(threshold),
    // Locks keep all of it.
    looks' = (tasks == Set() and 0.to(MARKERS).forall(vp =>
      (vp >= target and vp < threshold) implies locks.exists(m => base(m) == vp))),
  }

  action serverTrim(r: Range): bool = all {
    tasks.contains(r), not(erasing(r)), not(rests(r).subseteq(objects)),
    uploads' = uploads.union(rests(r)), deletes' = deletes, looks' = looks,
    sameFlow, sameIndex, sameTasks, sameEpilogue, sameBucket, sameWorker,
  }
  action serverCut(r: Range): bool = all { wholes(r) != Set(), cut(r), looks' = looks }
  // What a server that has no row of its events may delete.
  def late: Set[Order] =
    objects.filter(o => within(o).exists(m => m <= compacted and orders.forall(p => not(holds(p, m)))))
  // The later a BulkOrder begins, the earlier it is in a LIST, and of those that begin together
  // the longest is first. A task's LIST goes as far as the first that ends before its events.
  def beyond(o: Order, r: Range): bool =
    objects.exists(p => p.hi <= r.after and p.lo <= r.through and (p.lo > o.lo or (p.lo == o.lo and p.hi > o.hi)))
  // Each DELETE may land again later.
  action deleteAll(found: Set[Order]): bool = all {
    deletes' = deletes.union(found), objects' = objects.exclude(found), strays' = strays.exclude(found),
    uploads' = uploads, happened' = happened, sameFlow, sameIndex, sameEpilogue,
  }
  action serverList(r: Range): bool = all {
    tasks.contains(r), erasing(r),
    deleteAll(late.filter(o => meets(o, r) and not(beyond(o, r)))),
    cleared' = cleared.union(Set(r)), looks' = looks, sameTasks,
  }
  // After a sweep.
  action serverTidy: bool = all {
    compacted > 0, deleteAll(late), cleared' = cleared, looks' = looks, sameTasks,
  }
  // Once more after the last task.
  action serverLook: bool = all {
    looks, tasks == Set(), threshold == target,
    deleteAll(late), cleared' = cleared, looks' = false,
    recheck' = false, threshold' = threshold, target' = target, kept' = kept, tasks' = tasks, locks' = locks,
  }
  action serverRetire(r: Range): bool = {
    val vp = least(ofTask(r).exclude(tombstones))
    all {
      cleared.contains(r), vp > 0,
      tombstones' = tombstones.union(Set(vp)), markers' = markers.exclude(Set(vp)), signs' = signs.exclude(Set(vp)),
      rows' = rows, marking' = marking, looks' = looks,
      sameFlow, sameIndex, sameTasks, sameBucket, sameSent, sameWorker,
    }
  }
  action serverDrop(r: Range): bool = {
    val vp = least(ofTask(r).intersect(rows))
    all { vp > 0, cleared.contains(r), drop(vp), looks' = looks }
  }
  action serverFinish(r: Range): bool =
    all { finish(r), looks' = if (tasks == Set(r)) threshold == target else looks }

  action refuseBegin: bool = all { threshold > target, not(due), same }
  // With nothing in place of the BulkOrders that have other events too, or once more.
  action refuseCut(r: Range): bool = all { tasks.contains(r), erasing(r) or rests(r) != Set(), same }
  action refuseFinish(r: Range): bool = all {
    tasks.contains(r), not(erasing(r)) or ofTask(r).intersect(rows) != Set(), same,
  }

  // What is likelier to lead somewhere is likelier here.
  action round(r: Range): bool = any {
    serverTrim(r), serverCut(r), serverList(r), serverRetire(r), serverDrop(r), serverFinish(r),
  }
  action clients: bool = any {
    nondet count = 1.to(3).oneOf()
    all { deliver(count), looks' = looks },
    nondet milestone = 0.to(events).oneOf()
    all { commit(milestone), looks' = looks },
    nondet vp = 1.to(MARKERS).oneOf()
    serverRequest(vp),
    nondet vp = 1.to(MARKERS).oneOf()
    serverTakeBack(vp),
    nondet m = 0.to(events).oneOf()
    all { lock(m), looks' = looks },
    all { locks != Set(), nondet m = locks.oneOf() all { unlock(m), looks' = looks } },
  }
  action upkeep: bool = any {
    all { marking != Set(), nondet vp = marking.oneOf() all { promote(vp), looks' = looks } },
    all { rows != Set(), nondet vp = rows.oneOf() all { not(markers.contains(vp)), replicate(vp), looks' = looks } },
    serverPlan,
    all { orders != stored, nondet o = orders.exclude(stored).oneOf() all { complete(o), looks' = looks } },
    serverReady,
    serverTidy,
    serverLook,
  }
  // PUTs and DELETEs that were sent, and may have been before.
  action storage: bool = any {
    all { uploads.exclude(objects) != Set(), nondet o = uploads.exclude(objects).oneOf() all { land(o), looks' = looks } },
    all { deletes != Set(), nondet o = deletes.oneOf() all { erase(o), looks' = looks } },
  }
  action asides: bool = any {
    refuseBegin,
    refuseRequest,
    all { tasks != Set(), nondet r = tasks.oneOf() refuseCut(r) },
    all { tasks != Set(), nondet r = tasks.oneOf() refuseFinish(r) },
    all { crash, looks' = looks },
  }
  action serverStep = any {
    clients,
    upkeep,
    storage,
    serverBegin,
    all { tasks != Set(), nondet r = tasks.oneOf() round(r) },
    all { tasks != Set(), nondet r = tasks.oneOf() round(r) },
    asides,
  }

  // The bucket is looked at again only once nothing is asked for.
  val lookedFor = looks implies (target > 0 and threshold == target)
  val serverSafety = safety and lookedFor
}
