/**
 * Atomic appends to several Flows, beside commits, on the Basin's Timeline: optimistic
 * pipelining, racing servers, and the BulkOrders that hold each Flow's events, and the
 * Basin's own, before a backup covers them.
 *
 * Docs: deltaflow-protocol.md; basin-backup.md, "BulkOrders of the Basin";
 * diy/0zg8/261223-deltaflow.
 *
 * The pipeline is timeline.qnt's, reduced: predecessor digests, publishing and repairing
 * anchors, and recovery from them are checked there, and a restart here replays the whole
 * Timeline. The Flows already exist. Channels are left out: requests reach a server in any
 * order, which allows more than a channel does.
 *
 * An update id is a positive number, and 0 the empty id of Milestone zero. Each
 * delta has one, however many events it adds. leases.qnt has what is checked of
 * strengths, and orders.qnt when BulkOrders are planned.
 */
module deltaflow {
  pure val SERVERS = Set("s1", "s2")
  // "m1" is the markers of "f1": a commit takes its Flow's next Viewpoint as a delta takes
  // its next Milestone.
  pure val FLOWS = Set("f1", "f2", "m1")
  pure val BASIN = "basin"
  pure val ARCHIVED = Set("f1", "f2", BASIN)  // whatever has BulkOrders
  pure val BATCH_MAX = 2
  pure val PIPELINE = 2
  pure val MILESTONES = 1.to(6)

  type Position = { milestone: int, id: int }
  // `at` is the last event the client saw, and `id` names the `count` events it
  // adds; both are 0 for a null feed.
  type Delta = { at: Position, id: int, count: int }
  // `last`: the event ends its delta.
  type Append = { req: str, flow: str, milestone: int, id: int, last: bool }
  // A BulkOrder of the events from `lowest` to below `highest`, of a Flow or the Basin, and
  // the update id of a Flow's last, which its metadata has.
  type Order = { flow: str, lowest: int, highest: int, id: int }

  pure val ZERO: Position = { milestone: 0, id: 0 }
  // "both" appends to two Flows; "next" builds on it unanswered, and "third" on
  // that. "rival"
  // wants the same start, so that "next" finds its Milestone under another id.
  // "mixed" appends to one Flow if the other still ends with the rival's event;
  // "confirm" appends nothing. "mark" commits a marker that covers the first event of "f1".
  pure val REQUESTS: str -> (str -> Delta) = Map(
    "both" -> Map("f1" -> { at: ZERO, id: 11, count: 1 }, "f2" -> { at: ZERO, id: 21, count: 2 }),
    "next" -> Map("f1" -> { at: { milestone: 1, id: 11 }, id: 12, count: 1 }),
    "third" -> Map("f1" -> { at: { milestone: 2, id: 12 }, id: 13, count: 1 }),
    "rival" -> Map("f1" -> { at: ZERO, id: 31, count: 1 }),
    "mixed" -> Map("f1" -> { at: { milestone: 1, id: 31 }, id: 0, count: 0 }, "f2" -> { at: ZERO, id: 41, count: 1 }),
    "confirm" -> Map("f1" -> { at: { milestone: 1, id: 11 }, id: 0, count: 0 }),
    "mark" -> Map("m1" -> { at: ZERO, id: 51, count: 1 })
  )
  pure def covers(r: str): int = if (r == "mark") 1 else 0
  pure val NAMES = REQUESTS.keys()

  // status: "" while unanswered, "success", "conflict", "stopped", or "lost" when
  // the connection ends first. `latest` is a conflict's.
  type Reply = { status: str, milestone: int, latest: str -> Position }
  // What an event records of BulkOrders: those to upload, and those found uploaded.
  // `covered`: the Milestone a backup's event covers, or -1.
  type Upkeep = { planned: Set[Order], uploaded: Set[Order], covered: int }
  type Event = { writer: str, appends: Set[Append], upkeep: Upkeep }
  // `landed`: the event is written, though its server may not know. `durable`:
  // it knows, or the batch has none.
  type Batch = { n: int, milestone: int, appends: Set[Append], accepted: Set[str],
    rejected: str -> (str -> Position), landed: bool, durable: bool, upkeep: Upkeep }

  pure val NONE: Upkeep = { planned: Set(), uploaded: Set(), covered: -1 }
  pure val NO_REPLY: Reply = { status: "", milestone: 0, latest: Map() }

  // Observable. `objects`: the BulkOrders in Analogues, and their events.
  var timeline: int -> Event
  var objects: Order -> Set[Append]
  var up: str -> bool
  var applied: str -> int
  var replies: str -> Reply
  // Private. `arrived`: each Flow's published position when a request arrived.
  var pipeline: str -> List[Batch]
  var queue: str -> List[str]
  var holder: str -> str
  var arrived: str -> (str -> Position)
  var batches: int
  var happened: Set[str]

  // ----------------------------------------------------------------- helpers
  pure def isEvent(tl: int -> Event, m: int): bool = tl.keys().contains(m)
  pure def tailOf(tl: int -> Event): int = MILESTONES.fold(0, (a, m) => if (isEvent(tl, m) and m > a) m else a)
  pure def appendsOf(r: str): Set[Append] = REQUESTS.get(r).keys().map(f => {
    val d = REQUESTS.get(r).get(f)
    1.to(2).filter(i => i <= d.count).map(i => { req: r, flow: f, milestone: d.at.milestone + i, id: d.id, last: i == d.count })
  }).flatten()
  // Every named Flow must be where the request expects it, and have what a marker covers.
  pure def matches(flows: str -> Position, r: str): bool = and {
    REQUESTS.get(r).keys().forall(f => flows.get(f) == REQUESTS.get(r).get(f).at),
    covers(r) <= flows.get("f1").milestone,
  }
  pure def advance(flows: str -> Position, cs: Set[Append]): str -> Position =
    FLOWS.mapBy(f => cs.filter(c => c.flow == f).fold(flows.get(f), (p, c) =>
      if (c.milestone > p.milestone) { milestone: c.milestone, id: c.id } else p))
  pure def replay(tl: int -> Event, upto: int): str -> Position =
    advance(FLOWS.mapBy(_ => ZERO), MILESTONES.filter(m => m <= upto and isEvent(tl, m)).map(m => tl.get(m).appends).flatten())
  pure def writes(b: Batch): bool = b.appends != Set() or b.upkeep != NONE

  // The index of BulkOrders after replaying events through `upto`.
  pure def upkeeps(tl: int -> Event, upto: int): Set[Upkeep] =
    MILESTONES.filter(m => m <= upto and isEvent(tl, m)).map(m => tl.get(m).upkeep)
  pure def plannedBy(tl: int -> Event, upto: int): Set[Order] = upkeeps(tl, upto).map(u => u.planned).flatten()
  pure def uploadedBy(tl: int -> Event, upto: int): Set[Order] = upkeeps(tl, upto).map(u => u.uploaded).flatten()
  // All that BulkOrders are to have of the events through `upto`: the Basin's have those
  // that plan and complete BulkOrders too.
  pure def logged(tl: int -> Event, upto: int): Set[Append] = {
    val there = MILESTONES.filter(m => m <= upto and isEvent(tl, m))
    there.map(m => tl.get(m).appends).flatten().filter(a => a.flow != "m1")
      .union(there.map(m => { req: "", flow: BASIN, milestone: m, id: 0, last: true }))
  }
  // Where the next BulkOrder of a Flow, or the Basin, starts.
  pure def endOf(orders: Set[Order], f: str): int =
    orders.filter(o => o.flow == f).fold(1, (a, o) => if (o.highest > a) o.highest else a)
  pure def holds(o: Order, a: Append): bool = a.flow == o.flow and a.milestone >= o.lowest and a.milestone < o.highest

  def published: Set[Append] = timeline.keys().map(m => timeline.get(m).appends).flatten()
  def open(s: str): List[Batch] = pipeline.get(s).select(b => not(b.durable))
  def drained(s: str): bool = open(s).length() == 0
  // The Flows after everything prepared so far, and the Milestone that takes.
  def prefix(s: str): str -> Position =
    open(s).foldl(replay(timeline, applied.get(s)), (v, b) => advance(v, b.appends))
  def reached(s: str): int = applied.get(s) + open(s).length()
  // A drained server probes the next Milestone before it prepares.
  def probes(s: str): bool = drained(s) implies not(isEvent(timeline, applied.get(s) + 1))

  action init = all {
    timeline' = Map(),
    objects' = Map(),
    up' = SERVERS.mapBy(_ => true),
    applied' = SERVERS.mapBy(_ => 0),
    replies' = NAMES.mapBy(_ => NO_REPLY),
    pipeline' = SERVERS.mapBy(_ => []),
    queue' = SERVERS.mapBy(_ => []),
    holder' = NAMES.mapBy(_ => ""),
    arrived' = NAMES.mapBy(_ => FLOWS.mapBy(_ => ZERO)),
    batches' = 0,
    happened' = Set(),
  }
  action sameServers = all { up' = up, applied' = applied }

  // ----------------------------------------------------------------- actions
  // A client sends a request, or resends one whose outcome it does not know.
  action submit(s: str, r: str): bool = all {
    up.get(s),
    holder.get(r) == "",
    replies.get(r).status.in(Set("", "stopped", "lost", "conflict")),
    queue.get(s).length() < PIPELINE * BATCH_MAX,
    queue' = queue.set(s, queue.get(s).append(r)),
    holder' = holder.set(r, s),
    replies' = replies.set(r, NO_REPLY),
    arrived' = arrived.set(r, replay(timeline, tailOf(timeline))),
    timeline' = timeline, objects' = objects, pipeline' = pipeline, batches' = batches, happened' = happened,
    sameServers,
  }

  // Close a batch of the `n` oldest requests, deciding each against the prefix
  // that includes earlier ones. A batch that appends nothing publishes nothing, so
  // it needs a drained pipeline: another server may have published after an open
  // batch landed, and only a probe would tell.
  action prepare(s: str, n: int): bool = {
    val taken = queue.get(s).slice(0, n)
    val r = taken.foldl({ flows: prefix(s), appends: Set(), accepted: Set(), rejected: Map() }, (st, q) =>
      if (matches(st.flows, q)) { ...st, flows: advance(st.flows, appendsOf(q)),
        appends: st.appends.union(appendsOf(q)), accepted: st.accepted.union(Set(q)) }
      else { ...st, rejected: st.rejected.put(q, REQUESTS.get(q).keys().mapBy(f => st.flows.get(f))) })
    val b: Batch = { n: batches, milestone: reached(s) + 1, appends: r.appends, accepted: r.accepted,
      rejected: r.rejected, landed: false, durable: r.appends == Set(), upkeep: NONE }
    all {
      up.get(s),
      n <= queue.get(s).length(),
      open(s).length() < PIPELINE,
      writes(b) implies MILESTONES.contains(b.milestone),
      probes(s),
      writes(b) or drained(s),
      pipeline' = pipeline.set(s, pipeline.get(s).append(b)),
      queue' = queue.set(s, queue.get(s).slice(n, queue.get(s).length())),
      batches' = batches + 1,
      happened' = if (writes(b) and open(s).length() == 1) happened.union(Set("twoInFlight")) else happened,
      timeline' = timeline, objects' = objects, replies' = replies, holder' = holder, arrived' = arrived,
      sameServers,
    }
  }

  def answer(b: Batch, r: str): Reply =
    if (b.accepted.contains(r)) { status: "success", milestone: b.milestone, latest: Map() }
    else { status: "conflict", milestone: 0, latest: b.rejected.get(r) }
  def answers(b: Batch): Set[str] = b.accepted.union(b.rejected.keys())

  // The server stops: published batches keep their outcome, and everything else is
  // "stopped", its outcome unknown.
  action stopping(s: str): bool = {
    val settled = pipeline.get(s).select(b => b.durable)
    val said = settled.foldl(replies, (a, b) => NAMES.mapBy(r => if (answers(b).contains(r)) answer(b, r) else a.get(r)))
    val done = settled.foldl(Set(), (a, b) => a.union(answers(b)))
    all {
      replies' = NAMES.mapBy(r => if (holder.get(r) == s and not(done.contains(r)))
        { ...NO_REPLY, status: "stopped" } else said.get(r)),
      down(s),
    }
  }
  action down(s: str): bool = all {
    up' = up.set(s, false),
    applied' = applied.set(s, 0),
    pipeline' = pipeline.set(s, []),
    queue' = queue.set(s, []),
    holder' = NAMES.mapBy(r => if (holder.get(r) == s) "" else holder.get(r)),
    objects' = objects, arrived' = arrived, batches' = batches,
  }

  // Conditionally create the oldest open batch's event, or lose the race.
  action publish(s: str): bool = all {
    up.get(s),
    not(drained(s)),
    not(open(s)[0].landed),
    {
      val b = open(s)[0]
      if (not(isEvent(timeline, b.milestone))) all {
        timeline' = timeline.put(b.milestone, { writer: s, appends: b.appends, upkeep: b.upkeep }),
        pipeline' = pipeline.set(s, pipeline.get(s).foldl([], (a, x) =>
          a.append(if (x.n == b.n) { ...x, landed: true } else x))),
        up' = up, applied' = applied, objects' = objects, replies' = replies, queue' = queue, holder' = holder,
        arrived' = arrived, batches' = batches, happened' = happened,
      } else all {
        timeline' = timeline,
        stopping(s),
        happened' = happened.union(Set("raceLost")),
      }
    },
  }

  // The PUT's response arrives.
  action confirm(s: str): bool = all {
    up.get(s),
    not(drained(s)),
    open(s)[0].landed,
    {
      val b = open(s)[0]
      all {
        pipeline' = pipeline.set(s, pipeline.get(s).foldl([], (a, x) =>
          a.append(if (x.n == b.n) { ...x, durable: true } else x))),
        applied' = applied.set(s, b.milestone),
        up' = up, timeline' = timeline, objects' = objects, replies' = replies, queue' = queue, holder' = holder,
        arrived' = arrived, batches' = batches, happened' = happened,
      }
    },
  }

  // The PUT fails with an unknown outcome: it may have been written.
  action publishFail(s: str, written: bool): bool = all {
    up.get(s),
    not(drained(s)),
    {
      val b = open(s)[0]
      timeline' = if (written and not(b.landed) and not(isEvent(timeline, b.milestone)))
        timeline.put(b.milestone, { writer: s, appends: b.appends, upkeep: b.upkeep }) else timeline
    },
    stopping(s),
    happened' = happened,
  }

  // Answer the oldest batch once it and every earlier one are published.
  action ack(s: str): bool = all {
    up.get(s),
    pipeline.get(s).length() > 0,
    pipeline.get(s)[0].durable,
    {
      val b = pipeline.get(s)[0]
      all {
        replies' = NAMES.mapBy(r => if (answers(b).contains(r)) answer(b, r) else replies.get(r)),
        holder' = NAMES.mapBy(r => if (answers(b).contains(r)) "" else holder.get(r)),
      }
    },
    pipeline' = pipeline.set(s, pipeline.get(s).slice(1, pipeline.get(s).length())),
    timeline' = timeline, objects' = objects, queue' = queue, arrived' = arrived, batches' = batches,
    happened' = happened,
    sameServers,
  }

  // Ingest the next event, only from a drained pipeline.
  action catchUp(s: str): bool = all {
    up.get(s),
    drained(s),
    isEvent(timeline, applied.get(s) + 1),
    applied' = applied.set(s, applied.get(s) + 1),
    up' = up, timeline' = timeline, objects' = objects, replies' = replies, pipeline' = pipeline, queue' = queue,
    holder' = holder, arrived' = arrived, batches' = batches, happened' = happened,
  }

  // The process dies, and its connections with it.
  action crash(s: str): bool = all {
    up.get(s),
    replies' = NAMES.mapBy(r => if (holder.get(r) == s) { ...NO_REPLY, status: "lost" } else replies.get(r)),
    down(s),
    timeline' = timeline, happened' = happened,
  }

  action restart(s: str): bool = all {
    not(up.get(s)),
    up' = up.set(s, true),
    applied' = applied.set(s, tailOf(timeline)),
    timeline' = timeline, objects' = objects, replies' = replies, pipeline' = pipeline, queue' = queue,
    holder' = holder, arrived' = arrived, batches' = batches, happened' = happened,
  }

  // The worker awaits each event of its own before the next.
  def workerIdle(s: str): bool = pipeline.get(s).foldl(true, (none, p) => none and p.upkeep == NONE)
  action upkeepOf(s: str, u: Upkeep): bool = {
    val b: Batch = { n: batches, milestone: reached(s) + 1, appends: Set(), accepted: Set(), rejected: Map(),
      landed: false, durable: false, upkeep: u }
    all {
      up.get(s),
      workerIdle(s),
      open(s).length() < PIPELINE,
      MILESTONES.contains(b.milestone),
      probes(s),
      pipeline' = pipeline.set(s, pipeline.get(s).append(b)),
      batches' = batches + 1,
      timeline' = timeline, objects' = objects, replies' = replies, queue' = queue, holder' = holder,
      arrived' = arrived, happened' = happened,
      sameServers,
    }
  }

  // Plan the next BulkOrder of each Flow and of the Basin, from where its last one ends to
  // `cuts`, if that is known to be published, before uploading any of them. Each of a
  // Flow's ends with a delta.
  action plan(s: str, cuts: str -> int): bool = {
    val appended = logged(timeline, applied.get(s))
    val planned = ARCHIVED.map(f => { flow: f, lowest: endOf(plannedBy(timeline, applied.get(s)), f), highest: cuts.get(f),
        id: appended.filter(a => a.flow == f and a.milestone == cuts.get(f) - 1).fold(0, (_, a) => a.id) })
      .filter(o => o.lowest < o.highest)
      .filter(o => appended.exists(a => a.flow == o.flow and a.milestone == o.highest - 1 and a.last))
    all {
      planned != Set(),
      upkeepOf(s, { ...NONE, planned: planned }),
    }
  }

  // Upload a planned BulkOrder, whichever server planned it. One that exists is
  // the same.
  action upload(s: str): bool = {
    val waiting = plannedBy(timeline, applied.get(s)).exclude(uploadedBy(timeline, applied.get(s)))
    all {
      up.get(s),
      waiting != Set(),
      nondet o = waiting.oneOf()
      objects' = if (objects.keys().contains(o)) objects else objects.put(o,
        logged(timeline, applied.get(s)).filter(a => holds(o, a))),
      timeline' = timeline, replies' = replies, pipeline' = pipeline, queue' = queue, holder' = holder,
      arrived' = arrived, batches' = batches, happened' = happened,
      sameServers,
    }
  }

  // Record the ETags of planned BulkOrders that are there.
  action complete(s: str): bool = {
    val waiting = plannedBy(timeline, applied.get(s)).exclude(uploadedBy(timeline, applied.get(s)))
      .filter(o => objects.keys().contains(o))
    all {
      waiting != Set(),
      nondet done = waiting.powerset().exclude(Set(Set())).oneOf()
      upkeepOf(s, { ...NONE, uploaded: done }),
    }
  }

  // Request `commitkernel` for a published Milestone once uploaded BulkOrders hold
  // every event through it, and one of the Basin's ends exactly there. It must cover more
  // requests than the last backup did.
  action backup(s: str, m: int): bool = {
    val prior = upkeeps(timeline, applied.get(s)).map(u => u.covered).fold(0, (a, c) => if (c > a) c else a)
    val done = uploadedBy(timeline, applied.get(s))
    all {
      m > prior,
      m <= applied.get(s),
      MILESTONES.exists(k => k > prior and k <= m and timeline.get(k).appends != Set()),
      logged(timeline, m).forall(a => done.exists(o => holds(o, a))),
      done.exists(o => o.flow == BASIN and o.highest == m + 1),
      upkeepOf(s, { ...NONE, covered: m }),
    }
  }

  action step = {
    nondet s = SERVERS.oneOf()
    any {
      nondet r = NAMES.oneOf()
      submit(s, r),
      nondet n = 1.to(BATCH_MAX).oneOf()
      prepare(s, n),
      publish(s),
      confirm(s),
      nondet written = Set(true, false).oneOf()
      publishFail(s, written),
      ack(s),
      catchUp(s),
      crash(s),
      restart(s),
      nondet cuts = ARCHIVED.setOfMaps(2.to(5)).oneOf()
      plan(s, cuts),
      upload(s),
      complete(s),
      nondet m = MILESTONES.oneOf()
      backup(s, m),
    }
  }

  // ------------------------------------------------------------- invariants
  val gapless = MILESTONES.forall(m => m <= tailOf(timeline) implies isEvent(timeline, m))
  val pipelineBound = SERVERS.forall(s => open(s).length() <= PIPELINE)
  // The next event a server publishes follows its applied prefix.
  val publishesNext = SERVERS.forall(s => not(drained(s)) implies open(s)[0].milestone == applied.get(s) + 1)
  // Each Flow's Milestones run from one without gaps or repeats.
  val flowsGapless = FLOWS.forall(f => {
    val cs = published.filter(c => c.flow == f)
    cs.forall(c => c.milestone >= 1 and c.milestone <= cs.size()
      and cs.forall(d => c.milestone == d.milestone implies c == d))
  })
  // A request appends to every Flow it names, in one event, or to none.
  val atomic = NAMES.forall(r => MILESTONES.forall(m => isEvent(timeline, m) implies {
    val own = timeline.get(m).appends.filter(c => c.req == r)
    own == Set() or own == appendsOf(r)
  }))
  // A marker covers only events that are published by then, if only in the same event.
  val coveredIsThere = timeline.keys().forall(m => timeline.get(m).appends.forall(a =>
    covers(a.req) <= replay(timeline, m).get("f1").milestone))
  // Null feeds alone journal nothing.
  val noEmptyEvents = timeline.keys().forall(m => timeline.get(m).appends != Set() or timeline.get(m).upkeep != NONE)
  val appendedOnce = NAMES.forall(r => timeline.keys().filter(m => timeline.get(m).appends.exists(c => c.req == r)).size() <= 1)
  // What a request built on is there, under the id it named, so a request built
  // on a failed one never succeeds.
  val buildsOnSeen = NAMES.forall(r =>
    (replies.get(r).status == "success" or published.exists(c => c.req == r)) implies
      REQUESTS.get(r).keys().forall(f => {
        val at = REQUESTS.get(r).get(f).at
        at == ZERO or published.exists(c => c.flow == f and c.milestone == at.milestone and c.id == at.id)
      }))
  // A success that appends names the event holding it.
  val successIsDurable = NAMES.forall(r => (replies.get(r).status == "success" and appendsOf(r) != Set()) implies
    (isEvent(timeline, replies.get(r).milestone) and
      appendsOf(r).subseteq(timeline.get(replies.get(r).milestone).appends)))
  // No Flow had progressed past what a successful request expected when it
  // arrived, null feeds included.
  val successIsFresh = NAMES.forall(r => replies.get(r).status == "success" implies
    REQUESTS.get(r).keys().forall(f => arrived.get(r).get(f).milestone <= REQUESTS.get(r).get(f).at.milestone))
  // A conflict tells only of published events, at least as new as any the client
  // could have seen, and one that names the request's own id means
  // that the request had succeeded.
  val conflictIsTrue = NAMES.forall(r => replies.get(r).status == "conflict" implies
    replies.get(r).latest.keys().forall(f => {
      val p = replies.get(r).latest.get(f)
      val own = REQUESTS.get(r).get(f).id
      and {
        p == ZERO or published.exists(c => c.flow == f and c.milestone == p.milestone and c.id == p.id),
        p.milestone >= arrived.get(r).get(f).milestone,
        (own != 0 and p.id == own) implies appendsOf(r).subseteq(published),
      }
    }))
  // Planned BulkOrders tile the Milestones of each Flow, and the Basin's, from one: no gap,
  // no overlap.
  val ordersTile = {
    val planned = plannedBy(timeline, tailOf(timeline))
    planned.forall(o => and {
      o.lowest < o.highest,
      o.lowest == 1 or planned.exists(p => p.flow == o.flow and p.highest == o.lowest),
      planned.forall(p => (p.flow == o.flow and p != o) implies (p.highest <= o.lowest or o.highest <= p.lowest)),
    })
  }
  // Nothing is uploaded that the Timeline does not plan, and each BulkOrder holds
  // exactly the events its key says.
  val objectsAreTrue = objects.keys().forall(o => and {
    plannedBy(timeline, tailOf(timeline)).contains(o),
    objects.get(o) == logged(timeline, tailOf(timeline)).filter(a => holds(o, a)),
    objects.get(o).size() == o.highest - o.lowest,
  })
  // Whoever reads only the bucket finds in a Flow's last BulkOrder what the next
  // request names, and the events of one delta are never apart.
  val ordersEndDeltas = plannedBy(timeline, tailOf(timeline)).forall(o =>
    logged(timeline, tailOf(timeline)).exists(a =>
      a.flow == o.flow and a.milestone == o.highest - 1 and a.last and a.id == o.id))
  val uploadedAreThere = timeline.keys().forall(m =>
    timeline.get(m).upkeep.uploaded.forall(o => objects.keys().contains(o) and plannedBy(timeline, m - 1).contains(o)))
  // What a backup covers needs no Timeline: BulkOrders that its event's prefix
  // records as uploaded hold it. With the events after it, clients have everything. None of
  // the Basin's has events on both sides, so a compaction to it need not shorten one.
  val coveredIsArchived = timeline.keys().forall(m => {
    val covered = timeline.get(m).upkeep.covered
    covered >= 0 implies and {
      covered < m,
      logged(timeline, covered).forall(a =>
        uploadedBy(timeline, m - 1).exists(o => holds(o, a) and objects.get(o).contains(a))),
      plannedBy(timeline, tailOf(timeline)).forall(o =>
        o.flow == BASIN implies (o.highest <= covered + 1 or o.lowest > covered)),
    }
  })

  val safety = and {
    gapless, pipelineBound, publishesNext, flowsGapless, atomic, coveredIsThere, noEmptyEvents, appendedOnce,
    buildsOnSeen, successIsDurable, successIsFresh, conflictIsTrue, ordersTile, objectsAreTrue,
    ordersEndDeltas, uploadedAreThere, coveredIsArchived,
  }

  // ------------------------------------------- witnesses, each reachable
  def succeeded(r: str): bool = replies.get(r).status == "success"
  def refused(r: str): bool = replies.get(r).status == "conflict"
  val witness_pipelined = not(succeeded("both") and succeeded("next"))
  val witness_twoInFlight = not(happened.contains("twoInFlight"))
  val witness_batchOfTwo = not(timeline.keys().exists(m => timeline.get(m).appends.map(c => c.req).size() == 2))
  // One event has a delta, and a marker that covers it.
  val witness_together = not(timeline.keys().exists(m =>
    Set("both", "mark").subseteq(timeline.get(m).appends.map(c => c.req))))
  val witness_raceLost = not(happened.contains("raceLost"))
  // The Milestone matches, but another client's event holds it.
  val witness_wrongId = not(refused("next") and replies.get("next").latest.get("f1") == { milestone: 1, id: 31 })
  val witness_partialMatch = not(refused("both") and replies.get("both").latest.get("f2") == ZERO)
  val witness_mixed = not(succeeded("mixed"))
  val witness_confirmed = not(succeeded("confirm"))
  // Another server publishes after an event whose own server still awaits its response.
  val witness_landedUnknown = not(SERVERS.exists(s => not(drained(s)) and open(s)[0].landed
    and isEvent(timeline, open(s)[0].milestone + 1)))
  val witness_confirmRefused = not(refused("confirm") and replies.get("confirm").latest.get("f1").milestone == 2)
  // An unknown outcome that was a success, and a resent request that learns so.
  val witness_unknownSuccess = not(NAMES.exists(r => replies.get(r).status.in(Set("stopped", "lost"))
    and published.exists(c => c.req == r)))
  val witness_resolved = not(refused("both") and replies.get("both").latest.get("f1").id == 11)
  val witness_backedUp = not(timeline.keys().exists(m => timeline.get(m).upkeep.covered >= 2))
  // Another server finishes what one planned.
  val witness_resumed = not(timeline.keys().exists(m => timeline.keys().exists(k =>
    timeline.get(m).writer != timeline.get(k).writer and
    timeline.get(k).upkeep.planned.intersect(timeline.get(m).upkeep.uploaded) != Set())))
  // A Flow's second BulkOrder, and an event appended after what a backup covers.
  val witness_secondOrder = not(plannedBy(timeline, tailOf(timeline)).exists(o => o.lowest > 1))
  val witness_wholeDelta = not(objects.keys().exists(o => objects.get(o).exists(a => not(a.last))))
  val witness_tail = not(timeline.keys().exists(m => timeline.keys().exists(k =>
    k < m and timeline.get(m).upkeep.covered >= 1 and timeline.get(m).upkeep.covered < k and timeline.get(k).appends != Set())))
}
