/**
 * The Basin Timeline: racing servers, a two-batch pipeline, recovery.
 *
 * Docs: basin-timeline.md, epilogue-protocol.md, turso-state.md (predecessor
 * digests), basin-backup.md; diy/0zg1, diy/0zg3/261024.
 *
 * Creating an event is atomic here; epilogue.qnt covers conditional creates.
 * A request names one commit, and the materialized
 * state is each Flow's next Viewpoint. Content checks (400, 422) happen before
 * queuing. An event's digest is its unique `id`. A backup's reservation and
 * `commitkernel` events are one `backup` event, which commits no Flow and is
 * accepted only if its covered Milestone advances past the last committed
 * backup's; its Basin marker, the anchor, is published once it is durable.
 */
module timeline {
  pure val SERVERS = Set("s1", "s2")
  pure val FLOWS = Set("f1", "f2")
  pure val REQUESTS = Set("r1", "r2", "r3", "r4")
  // r4 wants the same Viewpoint as r1.
  pure val FLOW = Map("r1" -> "f1", "r2" -> "f1", "r3" -> "f2", "r4" -> "f1")
  pure val VIEWPOINT = Map("r1" -> 0, "r2" -> 1, "r3" -> 0, "r4" -> 0)
  pure val BATCH_MAX = 2
  pure val PIPELINE = 2
  pure val MILESTONES = 1.to(4)

  type Commit = { req: str, flow: str, viewpoint: int }
  // `parent`: the commits of the event whose digest it names.
  type Event = { kind: str, writer: str, commits: Set[Commit], parent: Set[Commit] }
  type Reply = { status: int, milestone: int }
  // `covered`: the Milestone the last committed backup covers.
  type View = { milestone: int, digest: int, commits: Set[Commit], flows: str -> int, covered: int }
  // `backup`: the Milestone a backup event anchors, or -1.
  type Link = { id: int, parent: int, backup: int }
  // A backup batch has no requests; `image` is the state it pinned at `backup`.
  type Batch = { id: int, parent: int, follows: Set[Commit], milestone: int, commits: Set[Commit],
                 accepted: Set[str], rejected: Set[str], durable: bool, backup: int, image: View }

  pure val GENESIS: View = { milestone: 0, digest: 0, commits: Set(), flows: FLOWS.mapBy(_ => 0), covered: 0 }
  // The view after an event or batch, given its commits and any backup's coverage.
  pure def after(v: View, m: int, digest: int, cs: Set[Commit], backup: int): View =
    { milestone: m, digest: digest, commits: cs, flows: commitsOn(v.flows, cs),
      covered: if (backup >= 0) backup else v.covered }
  pure val NO_REPLY: Reply = { status: 0, milestone: 0 }

  // Observable. `replies`: 0 unanswered, -1 no reply (crash), else HTTP; the
  // Milestone is kept for 201 only, where the docs fix it exactly.
  var timeline: int -> Event
  var up: str -> bool
  var applied: str -> int
  var replies: str -> Reply
  var anchors: int -> (str -> int)   // each Flow's next Viewpoint in the backup
  // Private.
  var links: int -> Link               // digests of published events
  var view: str -> View
  var pipeline: str -> List[Batch]     // prepared, not yet acknowledged
  var queue: str -> List[str]         // admitted, oldest first
  var holder: str -> str               // server holding each open request
  var images: int -> View              // what each anchor holds
  var ids: int
  var probed: str -> int               // tail when the pipeline last drained and probed
  var known: str -> int                // latest anchor the server has discovered or published
  var happened: Set[str]

  // ----------------------------------------------------------------- helpers
  pure def isEvent(tl: int -> Event, m: int): bool = tl.keys().contains(m)
  pure def writes(b: Batch): bool = b.accepted != Set() or b.backup >= 0
  // Activity: the last Milestone through m whose event is not a backup's.
  pure def activity(tl: int -> Event, m: int): int =
    MILESTONES.fold(0, (a, k) => if (k <= m and k > a and tl.keys().contains(k) and tl.get(k).kind == "event") k else a)
  pure def tailOf(tl: int -> Event): int =
    MILESTONES.fold(0, (a, m) => if (isEvent(tl, m) and m > a) m else a)
  pure def commitsOn(v: str -> int, cs: Set[Commit]): str -> int =
    FLOWS.mapBy(f => v.get(f) + cs.filter(c => c.flow == f).size())
  def ingest(v: View, m: int): View = after(v, m, links.get(m).id, timeline.get(m).commits, links.get(m).backup)
  def replay(base: View, upto: int): View =
    [1, 2, 3, 4].foldl(base, (v, m) =>
      if (m > base.milestone and m <= upto and isEvent(timeline, m)) ingest(v, m) else v)
  def published: Set[Commit] =
    MILESTONES.filter(m => isEvent(timeline, m)).map(m => timeline.get(m).commits).flatten()

  def open(s: str): List[Batch] = pipeline.get(s).select(b => not(b.durable))
  def drained(s: str): bool = open(s).length() == 0
  // Batches not yet durable, counting an all-rejected one until every batch
  // before it is durable.
  def occupied(s: str): int = pipeline.get(s).foldl({ behind: false, n: 0 }, (a, b) =>
    if (a.behind or not(b.durable)) { behind: true, n: a.n + 1 } else a).n
  // The view after everything prepared so far.
  def prefix(s: str): View = open(s).foldl(view.get(s), (v, b) => after(v, b.milestone, b.id, b.commits, b.backup))
  def held(s: str): Set[str] = REQUESTS.filter(r => holder.get(r) == s)

  action init = all {
    timeline' = Map(),
    up' = SERVERS.mapBy(_ => true),
    applied' = SERVERS.mapBy(_ => 0),
    replies' = REQUESTS.mapBy(_ => NO_REPLY),
    anchors' = Map(),
    links' = Map(),
    view' = SERVERS.mapBy(_ => GENESIS),
    pipeline' = SERVERS.mapBy(_ => []),
    queue' = SERVERS.mapBy(_ => []),
    holder' = REQUESTS.mapBy(_ => ""),
    images' = Map(),
    ids' = 1,
    probed' = SERVERS.mapBy(_ => 0),
    known' = SERVERS.mapBy(_ => 0),
    happened' = Set(),
  }

  action sameStore = all { timeline' = timeline, links' = links }
  action sameAnchors = all { anchors' = anchors, images' = images, known' = known }
  val latestAnchor = anchors.keys().fold(0, (x, m) => if (m > x) m else x)

  // ----------------------------------------------------------------- actions
  // Admission holds at most two full batches. Requests are retried after 503
  // or no reply.
  action submit(s: str, r: str): bool = all {
    up.get(s),
    holder.get(r) == "",
    replies.get(r).status.in(Set(0, -1, 503)),
    queue.get(s).length() < PIPELINE * BATCH_MAX,
    queue' = queue.set(s, queue.get(s).append(r)),
    holder' = holder.set(r, s),
    replies' = replies.set(r, NO_REPLY),
    sameStore, sameAnchors,
    up' = up, applied' = applied, view' = view, pipeline' = pipeline, ids' = ids,
    probed' = probed, happened' = happened,
  }

  // Close a batch of the oldest queued requests. From a drained pipeline, probe the next Milestone first.
  // Viewpoints are checked in admission order against the prepared prefix; a
  // batch with nothing accepted publishes nothing but still waits its turn.
  action prepare(s: str, batch: Set[str]): bool = {
    val before = prefix(s)
    val taken = queue.get(s).slice(0, batch.size())
    val r = taken.foldl({ flows: before.flows, commits: Set(), accepted: Set() }, (st, q) =>
      if (VIEWPOINT.get(q) == st.flows.get(FLOW.get(q)))
        { flows: st.flows.set(FLOW.get(q), st.flows.get(FLOW.get(q)) + 1),
          commits: st.commits.union(Set({ req: q, flow: FLOW.get(q), viewpoint: VIEWPOINT.get(q) })),
          accepted: st.accepted.union(Set(q)) }
      else st)
    val writes = r.accepted != Set()
    val b: Batch = { id: ids, parent: before.digest, follows: before.commits, milestone: before.milestone + 1,
      commits: r.commits, accepted: r.accepted, rejected: batch.exclude(r.accepted), durable: not(writes),
      backup: -1, image: GENESIS }
    all {
      up.get(s),
      batch != Set(), batch.size() <= BATCH_MAX, batch.size() <= queue.get(s).length(),
      taken.foldl(Set(), (a, q) => a.union(Set(q))) == batch,
      occupied(s) < PIPELINE,
      writes implies MILESTONES.contains(b.milestone),  // backups also spend Milestones
      drained(s) implies not(isEvent(timeline, applied.get(s) + 1)),
      pipeline' = pipeline.set(s, pipeline.get(s).append(b)),
      queue' = queue.set(s, queue.get(s).slice(batch.size(), queue.get(s).length())),
      ids' = ids + 1,
      probed' = if (drained(s)) probed.set(s, tailOf(timeline)) else probed,
      happened' = happened
        .union(if (not(writes)) Set("allRejected") else Set())
        .union(if (writes and open(s).length() == 1) Set("twoInFlight") else Set()),
      sameStore, sameAnchors,
      up' = up, applied' = applied, replies' = replies, view' = view, holder' = holder,
    }
  }

  // Stop: durable batches behind only durable ones keep their outcome; other
  // batches, their 409s, and queued requests get 503.
  action stopping(s: str): bool = {
    val settled = pipeline.get(s).foldl({ on: true, bs: [] }, (a, b) =>
      if (a.on and b.durable) { on: true, bs: a.bs.append(b) } else { on: false, bs: a.bs }).bs
    val answered = settled.foldl(replies, (a, b) => REQUESTS.mapBy(r =>
      if (b.accepted.contains(r)) { status: 201, milestone: b.milestone }
      else if (b.rejected.contains(r)) { status: 409, milestone: 0 }
      else a.get(r)))
    val done = settled.foldl(Set(), (a, b) => a.union(b.accepted).union(b.rejected))
    all {
      replies' = REQUESTS.mapBy(r =>
        if (held(s).contains(r) and not(done.contains(r))) { status: 503, milestone: 0 }
        else answered.get(r)),
      up' = up.set(s, false),
      applied' = applied.set(s, 0), view' = view.set(s, GENESIS),
      pipeline' = pipeline.set(s, []), queue' = queue.set(s, []),
      holder' = REQUESTS.mapBy(r => if (holder.get(r) == s) "" else holder.get(r)),
      ids' = ids, probed' = probed,
    }
  }

  action write(s: str, b: Batch): bool = all {
    timeline' = timeline.put(b.milestone, { kind: if (b.backup >= 0) "backup" else "event", writer: s,
      commits: b.commits, parent: b.follows }),
    links' = links.put(b.milestone, { id: b.id, parent: b.parent, backup: b.backup }),
  }

  // Conditionally create the oldest open batch's event, one PUT at a time.
  action publish(s: str): bool = all {
    up.get(s),
    not(drained(s)),
    sameAnchors,
    {
      val b = open(s)[0]
      if (not(isEvent(timeline, b.milestone))) all {
        write(s, b),
        pipeline' = pipeline.set(s, pipeline.get(s).foldl([], (a, x) =>
          a.append(if (x.id == b.id) { ...x, durable: true } else x))),
        applied' = applied.set(s, b.milestone),
        view' = view.set(s, after(view.get(s), b.milestone, b.id, b.commits, b.backup)),
        up' = up, replies' = replies, queue' = queue, holder' = holder, ids' = ids, probed' = probed,
        happened' = happened,
      } else all {
        sameStore,
        stopping(s),
        happened' = happened.union(Set("raceLost"))
          .union(if (b.milestone <= probed.get(s)) Set("staleLoss") else Set()),
      }
    },
  }

  // The PUT fails with an unknown outcome: it may have been written.
  action publishFail(s: str, written: bool): bool = all {
    up.get(s),
    not(drained(s)),
    sameAnchors,
    {
      val b = open(s)[0]
      val lands = written and not(isEvent(timeline, b.milestone))
      all {
        if (lands) write(s, b) else sameStore,
        stopping(s),
        happened' = if (lands) happened.union(Set("ambiguous")) else happened,
      }
    },
  }

  // A probe or catch-up read fails: the server stops.
  action probeFail(s: str): bool = all {
    up.get(s),
    drained(s),
    queue.get(s).length() > 0,
    sameStore, sameAnchors,
    stopping(s),
    happened' = happened.union(Set("probeFailed")),
  }

  // Answer the oldest batch once it is durable. For a backup, publish its
  // anchor, perhaps after a later one: anchors are ordered by Basin Viewpoint.
  action ack(s: str): bool = all {
    up.get(s),
    pipeline.get(s).length() > 0,
    pipeline.get(s)[0].durable,
    {
      val b = pipeline.get(s)[0]
      all {
        anchors' = if (b.backup >= 0) anchors.put(b.backup, b.image.flows) else anchors,
        images' = if (b.backup >= 0) images.put(b.backup, b.image) else images,
        known' = if (b.backup > known.get(s)) known.set(s, b.backup) else known,
        happened' = happened
          .union(if (b.backup >= 0 and anchors.keys().exists(m => m > b.backup)) Set("lateAnchor") else Set()),
        replies' = REQUESTS.mapBy(r =>
          if (b.accepted.contains(r)) { status: 201, milestone: b.milestone }
          else if (b.rejected.contains(r)) { status: 409, milestone: 0 }
          else replies.get(r)),
        holder' = REQUESTS.mapBy(r => if (b.accepted.union(b.rejected).contains(r)) "" else holder.get(r)),
        pipeline' = pipeline.set(s, pipeline.get(s).slice(1, pipeline.get(s).length())),
      }
    },
    sameStore,
    up' = up, applied' = applied, view' = view, queue' = queue, ids' = ids, probed' = probed,
  }

  // Ingest the next event, only from a drained pipeline.
  action catchUp(s: str): bool = all {
    up.get(s),
    drained(s),
    isEvent(timeline, applied.get(s) + 1),
    applied' = applied.set(s, applied.get(s) + 1),
    view' = view.set(s, ingest(view.get(s), applied.get(s) + 1)),
    // Every catch-up looks for the latest anchor.
    sameStore, anchors' = anchors, images' = images, known' = known.set(s, latestAnchor),
    up' = up, replies' = replies, pipeline' = pipeline, queue' = queue, holder' = holder, ids' = ids,
    probed' = probed, happened' = happened.union(Set("caughtUp")),
  }

  action crash(s: str): bool = all {
    up.get(s),
    up' = up.set(s, false),
    replies' = REQUESTS.mapBy(r => if (holder.get(r) == s) { status: -1, milestone: 0 } else replies.get(r)),
    holder' = REQUESTS.mapBy(r => if (holder.get(r) == s) "" else holder.get(r)),
    applied' = applied.set(s, 0), view' = view.set(s, GENESIS),
    pipeline' = pipeline.set(s, []), queue' = queue.set(s, []),
    sameStore, sameAnchors,
    ids' = ids, probed' = probed, happened' = happened,
  }

  // Recover from the latest anchor, then replay to the lowest published key.
  // Restarting repairs interrupted anchor publication: every durable backup
  // event whose anchor is missing is published, as a late anchor if need be.
  action restart(s: str): bool = {
    val missing = MILESTONES.filter(m => isEvent(timeline, m) and timeline.get(m).kind == "backup")
      .map(m => links.get(m).backup).filter(b => not(anchors.keys().contains(b)))
    val repaired = missing.fold(anchors, (x, b) => x.put(b, replay(GENESIS, b).flows))
    val pinned = missing.fold(images, (x, b) => x.put(b, replay(GENESIS, b)))
    val a = repaired.keys().fold(0, (x, m) => if (m > x) m else x)
    val v = replay(if (a > 0) pinned.get(a) else GENESIS, tailOf(timeline))
    all {
      not(up.get(s)),
      up' = up.set(s, true),
      view' = view.set(s, v), applied' = applied.set(s, v.milestone),
      sameStore, anchors' = repaired, images' = pinned,
      known' = known.set(s, a),
      replies' = replies, pipeline' = pipeline, queue' = queue, holder' = holder, ids' = ids,
      probed' = probed,
      happened' = happened.union(if (a > 0) Set("fromAnchor") else Set())
        .union(if (missing != Set()) Set("repairsAnchor") else Set())
        .union(if (a > 0 and MILESTONES.exists(m => m > a and m <= v.milestone and timeline.get(m).kind == "backup"))
          Set("replaysBackup") else Set()),
    }
  }

  // A Basin backup first publishes the anchor of every backup event in the
  // server's applied prefix that lacks one, as a restart does. It then pins the
  // applied Milestone M and queues its own event, which follows M like any
  // batch, if activity still passes the latest anchor it knows; `commitkernel`
  // requires M to advance past the prepared prefix's last backup. `ack`
  // publishes the new anchor.
  action backup(s: str): bool = {
    val missing = MILESTONES.filter(m => m <= applied.get(s) and isEvent(timeline, m) and timeline.get(m).kind == "backup")
      .map(m => links.get(m).backup).filter(a => not(anchors.keys().contains(a)))
    val k = missing.fold(known.get(s), (x, a) => if (a > x) a else x)
    val before = prefix(s)
    val b: Batch = { id: ids, parent: before.digest, follows: before.commits, milestone: before.milestone + 1,
      commits: Set(), accepted: Set(), rejected: Set(), durable: false,
      backup: applied.get(s), image: view.get(s) }
    // Only once activity passes the latest anchor it knows.
    val starts = and {
      activity(timeline, applied.get(s)) > k,
      MILESTONES.contains(b.milestone),
      occupied(s) < PIPELINE,
      drained(s) implies not(isEvent(timeline, applied.get(s) + 1)),
    }
    all {
      up.get(s),
      // One backup at a time, its repair included: none waits in the pipeline.
      pipeline.get(s).foldl(true, (none, p) => none and p.backup < 0),
      missing != Set() or starts,
      anchors' = missing.fold(anchors, (x, a) => x.put(a, replay(GENESIS, a).flows)),
      images' = missing.fold(images, (x, a) => x.put(a, replay(GENESIS, a))),
      known' = known.set(s, k),
      if (starts) all {
        pipeline' = pipeline.set(s, pipeline.get(s).append(b)),
        ids' = ids + 1,
        probed' = if (drained(s)) probed.set(s, tailOf(timeline)) else probed,
      } else all { pipeline' = pipeline, ids' = ids, probed' = probed },
      sameStore,
      up' = up, applied' = applied, replies' = replies, view' = view, queue' = queue, holder' = holder,
      happened' = happened.union(if (missing != Set()) Set("repairsBeforeBackup") else Set()),
    }
  }

  action step = any {
    nondet s = SERVERS.oneOf()
    nondet r = REQUESTS.oneOf()
    submit(s, r),
    nondet s = SERVERS.oneOf()
    nondet batch = REQUESTS.powerset().oneOf()
    prepare(s, batch),
    nondet s = SERVERS.oneOf()
    publish(s),
    nondet s = SERVERS.oneOf()
    nondet written = Set(true, false).oneOf()
    publishFail(s, written),
    nondet s = SERVERS.oneOf()
    probeFail(s),
    nondet s = SERVERS.oneOf()
    ack(s),
    nondet s = SERVERS.oneOf()
    catchUp(s),
    nondet s = SERVERS.oneOf()
    crash(s),
    nondet s = SERVERS.oneOf()
    restart(s),
    nondet s = SERVERS.oneOf()
    backup(s),
  }

  // ------------------------------------------------------------- invariants
  val pipelineBound = SERVERS.forall(s => occupied(s) <= PIPELINE)
  val gapless = MILESTONES.forall(m => m <= tailOf(timeline) implies isEvent(timeline, m))
  // Each event names its predecessor's digest; the first has none.
  val parentChain = MILESTONES.forall(m => isEvent(timeline, m) implies
    links.get(m).parent == if (m == 1) 0 else links.get(m - 1).id)
  // Per Flow, Viewpoints are 0..n-1 and grow with the Milestone.
  val flowsGapless = FLOWS.forall(f => {
    val cs = published.filter(c => c.flow == f)
    cs.forall(c => c.viewpoint < cs.size() and cs.forall(d => c.viewpoint == d.viewpoint implies c == d))
  })
  val flowsOrdered = MILESTONES.forall(m => MILESTONES.forall(n =>
    (m < n and isEvent(timeline, m) and isEvent(timeline, n)) implies
      timeline.get(m).commits.forall(c => timeline.get(n).commits.forall(d =>
        c.flow == d.flow implies c.viewpoint < d.viewpoint))))
  // Retries never commit a request twice, and no event is empty.
  val committedOnce = REQUESTS.forall(r => published.filter(c => c.req == r).size() <= 1)
  val noEmptyEvents = MILESTONES.forall(m => (isEvent(timeline, m) and timeline.get(m).kind == "event") implies
    timeline.get(m).commits != Set())
  // A 201 names the durable event holding its commit.
  val ackedDurable = REQUESTS.forall(r => replies.get(r).status == 201 implies
    (isEvent(timeline, replies.get(r).milestone) and
     timeline.get(replies.get(r).milestone).commits.exists(c => c.req == r)))
  val repliesDurable = REQUESTS.forall(r => replies.get(r).milestone <= tailOf(timeline))
  // A running server's state is the replay of the prefix it reports.
  val viewIsReplay = SERVERS.forall(s => up.get(s) implies and {
    applied.get(s) <= tailOf(timeline),
    view.get(s) == replay(GENESIS, applied.get(s)),
    view.get(s).milestone == applied.get(s),
  })
  // Durable batches are the events they say they are; the next PUT is next.
  val durableIsPublished = SERVERS.forall(s => pipeline.get(s).select(b => b.durable and writes(b))
    .foldl(true, (a, b) => a and isEvent(timeline, b.milestone) and links.get(b.milestone).id == b.id))
  val publishesNext = SERVERS.forall(s => (up.get(s) and not(drained(s))) implies
    open(s)[0].milestone == applied.get(s) + 1)
  val anchorsAreReplay = anchors.keys().forall(m => m <= tailOf(timeline) and images.get(m) == replay(GENESIS, m))
  // Committed backups cover strictly increasing Milestones.
  val backupsAdvance = MILESTONES.forall(m => MILESTONES.forall(n =>
    (m < n and isEvent(timeline, m) and isEvent(timeline, n) and timeline.get(m).kind == "backup"
      and timeline.get(n).kind == "backup") implies links.get(m).backup < links.get(n).backup))
  // An anchor at M is published only after its own backup event, past M, is durable.
  val anchorsFollowTheirEvents = anchors.keys().forall(a => MILESTONES.exists(m =>
    m > a and isEvent(timeline, m) and timeline.get(m).kind == "backup" and links.get(m).backup == a))
  // No anchor is published past an accepted backup that still lacks one: the
  // Basin's Epilogue stays gapless.
  val anchorsGapless = MILESTONES.forall(m => MILESTONES.forall(n =>
    (m < n and isEvent(timeline, m) and isEvent(timeline, n) and timeline.get(m).kind == "backup"
      and timeline.get(n).kind == "backup" and anchors.keys().contains(links.get(n).backup))
      implies anchors.keys().contains(links.get(m).backup)))
  // A drained server probes first, so it loses only races that begin later.
  val losesOnlyLaterRaces = not(happened.contains("staleLoss"))

  val safety = and {
    pipelineBound, gapless, parentChain, flowsGapless, flowsOrdered, committedOnce,
    noEmptyEvents, ackedDurable, repliesDurable, viewIsReplay, durableIsPublished, publishesNext,
    anchorsAreReplay, backupsAdvance, anchorsFollowTheirEvents, anchorsGapless, losesOnlyLaterRaces,
  }

  // ------------------------------------------- witnesses, each reachable
  val witness_raceLost = not(happened.contains("raceLost"))
  val witness_twoInFlight = not(happened.contains("twoInFlight"))
  val witness_allRejected = not(happened.contains("allRejected"))
  val witness_ambiguous = not(happened.contains("ambiguous"))
  val witness_probeFailed = not(happened.contains("probeFailed"))
  val witness_caughtUp = not(happened.contains("caughtUp"))
  val witness_fromAnchor = not(happened.contains("fromAnchor"))
  val witness_replaysBackup = not(happened.contains("replaysBackup"))
  val witness_lateAnchor = not(happened.contains("lateAnchor"))
  val witness_repairsAnchor = not(happened.contains("repairsAnchor"))
  val witness_repairsBeforeBackup = not(happened.contains("repairsBeforeBackup"))
  val witness_batchOfTwo = not(MILESTONES.exists(m => isEvent(timeline, m) and timeline.get(m).commits.size() == 2))
  val witness_twoWriters = not(MILESTONES.exists(m => MILESTONES.exists(n => isEvent(timeline, m) and isEvent(timeline, n)
    and timeline.get(m).writer != timeline.get(n).writer)))
  // An unanswered or failed request whose commit is durable.
  val witness_unknownOutcome = not(REQUESTS.exists(r => replies.get(r).status.in(Set(-1, 503))
    and published.exists(c => c.req == r)))
}
