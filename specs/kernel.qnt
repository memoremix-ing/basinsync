/**
 * Compacting the Basin itself: evicting its Timeline and deleting its BulkOrders through what a
 * backup covers, and retiring the backups before that one, while servers start, race for the
 * lead, and write what they were asked to long after.
 *
 * Docs: kernel-compaction-protocol.md; diy/0zge/261226-kernel-compaction.
 *
 * An event is the one request that it carries. The events that a compaction publishes of its
 * own are left out: what they say is `asked`, `target`, and `finished`. Each object
 * operation is an action, so a server may stop between any two, and any server may do any
 * step of a round. timeline.qnt has the pipeline and epilogue.qnt how a create is arbitrated.
 */
module kernel {
  pure val SERVERS = Set("s1", "s2")
  pure val REQUESTS = 1.to(4)
  pure val LONGEST = 4
  pure val GONE = 0            // a tombstone in the Timeline
  type Order = { lo: int, hi: int }  // its first and last event
  // `sound`: whether its images are what its root says.
  type Backup = { through: int, sound: bool }

  // Observable.
  var timeline: int -> int     // what is at each Milestone: a request, or GONE
  var orders: Set[Order]
  var backups: List[Backup]    // by Viewpoint
  var markers: Set[int]        // Viewpoints with a root in the Epilogue
  var images: Set[int]         // and with images
  var asked: int               // the Milestone to compact through
  var target: int              // the Viewpoint that a round has begun for
  var finished: int            // and that of the last one finished
  var answers: int -> str      // "", "ok", or "unknown"
  // Private.
  var history: List[int]       // everything ever published, in order
  var rewritten: bool          // whether a Milestone was ever published twice
  var mode: str -> str         // "down", "loading", "replaying", or "up"
  var seen: str -> List[int]   // the state that each server has, as what led to it
  var base: str -> int         // the backup that a server is loading, or 0 for none
  var pending: str -> int      // the request whose event a server creates, or 0
  var uploads: Set[Order]      // PUTs ever sent, each of which may land again
  var strays: Set[Order]       // came back after they were to go
  var happened: Set[str]

  // ----------------------------------------------------------------- helpers
  pure def most(ms: Set[int]): int = ms.fold(0, (a, m) => if (m > a) m else a)
  def through(vp: int): int = if (vp == 0) 0 else backups[vp - 1].through
  def upcoming(s: str): int = seen.get(s).length() + 1
  def taken(m: int): bool = timeline.keys().contains(m)
  def latest: int = most(markers)
  // Nothing that the backup covers can be read any more.
  def evicted(vp: int): bool = 1.to(LONGEST).forall(m =>
    m <= through(vp) implies (not(taken(m)) or timeline.get(m) == GONE))
  pure def old(o: Order, m: int): bool = o.lo <= m

  action init = all {
    timeline' = Map(), orders' = Set(), backups' = [], markers' = Set(), images' = Set(),
    asked' = 0, target' = 0, finished' = 0, answers' = REQUESTS.mapBy(_ => ""),
    history' = [], rewritten' = false,
    mode' = SERVERS.mapBy(_ => "up"), seen' = SERVERS.mapBy(_ => []), base' = SERVERS.mapBy(_ => 0),
    pending' = SERVERS.mapBy(_ => 0), uploads' = Set(), strays' = Set(), happened' = Set(),
  }
  action sameTimeline = all { timeline' = timeline, history' = history, rewritten' = rewritten }
  action sameOrders = all { orders' = orders, uploads' = uploads, strays' = strays }
  action sameEpilogue = all { backups' = backups, markers' = markers, images' = images }
  action sameRound = all { asked' = asked, target' = target, finished' = finished }
  action sameClients = all { answers' = answers, pending' = pending }
  action sameServers = all { mode' = mode, seen' = seen, base' = base }

  // ----------------------------------------------------------------- leading
  // Only what no server has yet, nor any client an answer to.
  action prepare(s: str, r: int): bool = all {
    mode.get(s) == "up", pending.get(s) == 0,
    answers.get(r) == "",
    SERVERS.forall(t => pending.get(t) != r),
    upcoming(s) <= LONGEST,
    pending' = pending.set(s, r),
    answers' = answers, happened' = happened,
    sameTimeline, sameOrders, sameEpilogue, sameRound, sameServers,
  }
  // The answer to a PUT may be lost, and the PUT is then repeated.
  action create(s: str, heard: bool): bool = {
    val r = pending.get(s)
    val m = upcoming(s)
    all {
      mode.get(s) == "up", r != 0,
      not(taken(m)),
      timeline' = timeline.put(m, r),
      rewritten' = (rewritten or m <= history.length()),
      history' = if (m <= history.length()) history else history.append(r),
      if (heard) all {
        seen' = seen.set(s, seen.get(s).append(r)),
        pending' = pending.set(s, 0), answers' = answers.set(r, "ok"),
      } else all { seen' = seen, pending' = pending, answers' = answers },
      mode' = mode, base' = base, happened' = happened,
      sameOrders, sameEpilogue, sameRound,
    }
  }
  // Something is there already. An event tells whose it is, and a tombstone doesn't.
  action refused(s: str): bool = {
    val r = pending.get(s)
    val there = timeline.get(upcoming(s))
    all {
      mode.get(s) == "up", r != 0,
      taken(upcoming(s)),
      pending' = pending.set(s, 0),
      if (there == r) all {
        answers' = answers.set(r, "ok"),
        seen' = seen.set(s, seen.get(s).append(r)), mode' = mode,
        happened' = happened,
      } else all {
        // The request is kept for the next leader, unless it may have been published.
        answers' = if (there == GONE) answers.set(r, "unknown") else answers,
        seen' = seen, mode' = mode.set(s, "replaying"),
        happened' = happened.union(if (there == GONE) Set("unsure") else Set("lost")),
      },
      base' = base,
      sameTimeline, sameOrders, sameEpilogue, sameRound,
    }
  }
  action backup(s: str, sound: bool): bool = all {
    mode.get(s) == "up",
    seen.get(s).length() > (if (backups.length() == 0) 0 else backups[backups.length() - 1].through),
    // No other server has published past it, or this one's would not have been.
    not(taken(upcoming(s))),
    backups' = backups.append({ through: seen.get(s).length(), sound: sound }),
    markers' = markers.union(Set(backups.length() + 1)),
    images' = images.union(Set(backups.length() + 1)),
    happened' = happened,
    sameTimeline, sameOrders, sameRound, sameClients, sameServers,
  }
  // Made from events that the server has on its own disk.
  action upload(s: str, o: Order): bool = all {
    mode.get(s) == "up",
    o.lo <= o.hi, o.hi <= seen.get(s).length(), o.lo > through(target),
    not(uploads.contains(o)),
    uploads' = uploads.union(Set(o)),
    orders' = orders, strays' = strays, happened' = happened,
    sameTimeline, sameEpilogue, sameRound, sameClients, sameServers,
  }
  action land(o: Order): bool = all {
    uploads.contains(o), not(orders.contains(o)),
    orders' = orders.union(Set(o)),
    strays' = if (o.lo <= through(target)) strays.union(Set(o)) else strays,
    uploads' = uploads,
    happened' = if (o.lo <= through(finished)) happened.union(Set("late")) else happened,
    sameTimeline, sameEpilogue, sameRound, sameClients, sameServers,
  }

  // ----------------------------------------------------------------- a round
  action ask(m: int): bool = all {
    m > asked, m <= history.length(),
    asked' = m, target' = target, finished' = finished, happened' = happened,
    sameTimeline, sameOrders, sameEpilogue, sameClients, sameServers,
  }
  // Whoever begins one has read the images, and they are what the root says.
  action begin(vp: int): bool = all {
    target == finished, vp > target, vp <= backups.length(),
    through(target) < asked, through(vp) >= asked,
    backups[vp - 1].sound,
    target' = vp, asked' = asked, finished' = finished, happened' = happened,
    sameTimeline, sameOrders, sameEpilogue, sameClients, sameServers,
  }
  action evict(m: int): bool = all {
    m <= through(target), taken(m), timeline.get(m) != GONE,
    timeline' = timeline.put(m, GONE),
    history' = history, rewritten' = rewritten, happened' = happened,
    sameOrders, sameEpilogue, sameRound, sameClients, sameServers,
  }
  action purge(o: Order): bool = all {
    orders.contains(o), old(o, through(target)),
    orders' = orders.exclude(Set(o)), strays' = strays.exclude(Set(o)), uploads' = uploads,
    happened' = if (o.hi > through(target)) happened.union(Set("straddles")) else happened,
    sameTimeline, sameEpilogue, sameRound, sameClients, sameServers,
  }
  action retire(vp: int): bool = all {
    markers.contains(vp), vp < target,
    markers' = markers.exclude(Set(vp)),
    backups' = backups, images' = images, happened' = happened,
    sameTimeline, sameOrders, sameRound, sameClients, sameServers,
  }
  action free(vp: int): bool = all {
    images.contains(vp), vp < target, not(markers.contains(vp)),
    images' = images.exclude(Set(vp)),
    backups' = backups, markers' = markers, happened' = happened,
    sameTimeline, sameOrders, sameRound, sameClients, sameServers,
  }
  action finish: bool = all {
    target > finished,
    evicted(target),
    orders.forall(o => not(old(o, through(target))) or strays.contains(o)),
    images.forall(vp => vp >= target),
    finished' = target, asked' = asked, target' = target,
    happened' = happened.union(if (asked > through(target)) Set("another") else Set()),
    sameTimeline, sameOrders, sameEpilogue, sameClients, sameServers,
  }

  // --------------------------------------------------------------- recovering
  action crash(s: str): bool = all {
    mode.get(s) != "down",
    mode' = mode.set(s, "down"), seen' = seen.set(s, []), base' = base.set(s, 0),
    pending' = pending.set(s, 0),
    answers' = if (pending.get(s) == 0) answers else answers.set(pending.get(s), "unknown"),
    happened' = happened,
    sameTimeline, sameOrders, sameEpilogue, sameRound,
  }
  action start(s: str): bool = all {
    mode.get(s) == "down",
    mode' = mode.set(s, "loading"), base' = base.set(s, latest), seen' = seen, happened' = happened,
    sameTimeline, sameOrders, sameEpilogue, sameRound, sameClients,
  }
  // From the latest backup, or if that is damaged the one before, or none. If its images are
  // gone, there is a later one by now.
  action load(s: str): bool = {
    val vp = base.get(s)
    val gone = vp > 0 and not(images.contains(vp))
    val damaged = vp > 0 and not(backups[vp - 1].sound)
    all {
      mode.get(s) == "loading",
      if (gone) all {
        base' = base.set(s, latest), mode' = mode, seen' = seen,
        happened' = happened.union(Set("reloads")),
      } else if (damaged) all {
        base' = base.set(s, most(markers.filter(older => older < vp))), mode' = mode, seen' = seen,
        happened' = happened,
      } else all {
        seen' = seen.set(s, history.slice(0, through(vp))),
        mode' = mode.set(s, "replaying"), base' = base, happened' = happened,
      },
      sameTimeline, sameOrders, sameEpilogue, sameRound, sameClients,
    }
  }
  action replay(s: str): bool = {
    val m = upcoming(s)
    all {
      mode.get(s) == "replaying",
      if (not(taken(m))) all {
        mode' = mode.set(s, "up"), seen' = seen, base' = base, happened' = happened,
      } else if (timeline.get(m) == GONE) all {
        // A backup covers it.
        mode' = mode.set(s, "loading"), base' = base.set(s, latest), seen' = seen,
        happened' = happened.union(Set("overtaken")),
      } else all {
        seen' = seen.set(s, seen.get(s).append(timeline.get(m))),
        mode' = mode, base' = base, happened' = happened,
      },
      sameTimeline, sameOrders, sameEpilogue, sameRound, sameClients,
    }
  }

  // s1 never heard that its event was created, and s2 has gone on and backed up twice.
  action start_unsure = all {
    timeline' = Map(1 -> 1, 2 -> 2, 3 -> 3), orders' = Set(),
    backups' = [{ through: 2, sound: true }, { through: 3, sound: true }],
    markers' = Set(1, 2), images' = Set(1, 2), asked' = 1, target' = 0, finished' = 0,
    answers' = REQUESTS.mapBy(r => if (r == 2 or r == 3) "ok" else ""),
    history' = [1, 2, 3], rewritten' = false,
    mode' = SERVERS.mapBy(_ => "up"), seen' = Map("s1" -> [], "s2" -> [1, 2, 3]),
    base' = SERVERS.mapBy(_ => 0), pending' = Map("s1" -> 1, "s2" -> 0),
    uploads' = Set({ lo: 1, hi: 3 }), strays' = Set(), happened' = Set(),
  }
  // s1 is about to load a backup that a later one makes useless.
  action start_loading = all {
    timeline' = Map(1 -> 1, 2 -> 2), orders' = Set(),
    backups' = [{ through: 1, sound: true }, { through: 2, sound: true }],
    markers' = Set(1, 2), images' = Set(1, 2), asked' = 2, target' = 0, finished' = 0,
    answers' = REQUESTS.mapBy(r => if (r <= 2) "ok" else ""),
    history' = [1, 2], rewritten' = false,
    mode' = Map("s1" -> "loading", "s2" -> "up"), seen' = Map("s1" -> [], "s2" -> [1, 2]),
    base' = Map("s1" -> 1, "s2" -> 0), pending' = SERVERS.mapBy(_ => 0),
    uploads' = Set(), strays' = Set(), happened' = Set(),
  }

  action step = {
    nondet s = SERVERS.oneOf()
    nondet r = REQUESTS.oneOf()
    nondet m = 1.to(LONGEST).oneOf()
    nondet n = 1.to(LONGEST).oneOf()
    nondet yes = Set(true, false).oneOf()
    any {
      prepare(s, r), create(s, yes), refused(s), backup(s, yes),
      upload(s, { lo: m, hi: n }), land({ lo: m, hi: n }),
      ask(m), begin(m), evict(m), purge({ lo: m, hi: n }), retire(m), free(m), finish,
      crash(s), start(s), load(s), replay(s),
    }
  }

  // -------------------------------------------------------------- invariants
  // Nothing is published at a Milestone that had something, even once that is gone.
  val arbitrated = not(rewritten)
  // No server has any state but what was published.
  val faithful = SERVERS.forall(s =>
    seen.get(s).length() <= history.length() and seen.get(s) == history.slice(0, seen.get(s).length()))
  // No request takes effect twice, and one that was answered so took effect.
  val once = REQUESTS.forall(r => {
    val times = history.indices().filter(i => history[i] == r).size()
    and { times <= 1, answers.get(r) == "ok" implies times == 1 }
  })
  // The latest backup that can be loaded, or else the beginning, leads to the end.
  val recoverable = {
    val from = through(most(markers.filter(vp => images.contains(vp) and backups[vp - 1].sound)))
    1.to(LONGEST).forall(m => (m > from and m <= history.length()) implies (taken(m) and timeline.get(m) == history[m - 1]))
  }
  // Whoever finds a root finds its images.
  val whole = markers.subseteq(images)
  // Once a round is over, only what lands late has any of what it was to remove.
  val erased = finished > 0 implies and {
    evicted(finished),
    orders.forall(o => o.lo > through(finished) or strays.contains(o)),
    markers.forall(vp => vp >= finished),
    images.forall(vp => vp >= finished),
  }
  val safety = and { arbitrated, faithful, once, recoverable, whole, erased }

  val witness_unsure = not(happened.contains("unsure"))
  val witness_lost = not(happened.contains("lost"))
  val witness_late = not(happened.contains("late"))
  val witness_straddles = not(happened.contains("straddles"))
  val witness_reloads = not(happened.contains("reloads"))
  val witness_overtaken = not(happened.contains("overtaken"))
  val witness_twice = not(finished > 1 and happened.contains("another"))

  // A leader that didn't hear that its event was created finds a tombstone there.
  run unsureTest = init
    .then(prepare("s1", 1)).then(create("s1", false))
    .then(prepare("s2", 2)).then(refused("s2")).then(replay("s2")).then(replay("s2"))
    .then(prepare("s2", 2)).then(create("s2", true)).then(backup("s2", true))
    .then(ask(1)).then(begin(1)).then(evict(1)).then(evict(2)).then(finish)
    .then(refused("s1"))
    .expect(and { answers.get(1) == "unknown", safety })
    .then(replay("s1")).then(load("s1")).then(replay("s1"))
    .expect(and { seen.get("s1") == [1, 2], mode.get("s1") == "up" })
}
