/**
 * Followers: servers that lose a race, forward requests to the leader, apply
 * the updates it broadcasts, and take over when it can't be reached.
 *
 * Docs: follower-protocol.md; diy/0zg9/261223-iroh-followers.
 *
 * One Reservoir. A request here always applies, so nothing but the protocol
 * keeps one from applying twice; timeline.qnt and jet.qnt check what a real
 * request is validated against, and the two-batch pipeline. Only a batch's first
 * PUT can lose, so one batch at a time is enough here. Timeouts are untimed: a
 * follower may lose contact with a live leader whenever it likes. A PUT whose
 * outcome is unknown needs no action of its own: it is `create`d or not, and
 * repeating it leads to `confirm` or `lose`.
 */
module follower {
  pure val SERVERS = Set("s1", "s2", "s3")
  pure val NAMES = Set("r1", "r2", "r3")
  pure val MILESTONES = 1.to(4)

  type Event = { writer: str, reqs: Set[str] }
  // `landed`: written, though its server may not know.
  type Batch = { open: bool, reqs: Set[str], landed: bool }
  // An event as its leader broadcast it.
  type Update = { milestone: int, reqs: Set[str] }

  pure val NO_BATCH: Batch = { open: false, reqs: Set(), landed: false }

  // Observable.
  var timeline: int -> Event
  var role: str -> str            // "leading", "following", or "down"
  var replies: str -> str         // "" until "success", or "stopped" if unknown
  // Private.
  var state: str -> List[Set[str]]  // each server's materialized events, in order
  var clean: str -> bool            // false until a follower has rebuilt its state
  var batch: str -> Batch
  var work: str -> Set[str]         // requests a leader has yet to put in a batch
  var client: str -> str            // the server whose client awaits a request, or ""
  var sent: str -> str              // the leader that request was forwarded to, or ""
  var follows: str -> str           // the leader a follower is connected to, or ""
  var hint: str -> str              // whom a follower was last told leads, or ""
  var base: str -> int              // the Milestone it subscribed at
  var updates: str -> List[Update]
  var happened: Set[str]

  // ----------------------------------------------------------------- helpers
  pure def isEvent(tl: int -> Event, m: int): bool = tl.keys().contains(m)
  pure def tailOf(tl: int -> Event): int = MILESTONES.fold(0, (a, m) => if (isEvent(tl, m) and m > a) m else a)
  pure def prefixOf(tl: int -> Event, n: int): List[Set[str]] =
    range(1, 5).foldl([], (a, m) => if (m <= n) a.append(tl.get(m).reqs) else a)
  def newest: int = tailOf(timeline)
  def applied(s: str): int = state.get(s).length()
  def published: Set[str] = timeline.keys().map(m => timeline.get(m).reqs).flatten()
  def followersOf(s: str): Set[str] = SERVERS.filter(f => follows.get(f) == s)

  action init = all {
    timeline' = Map(),
    role' = SERVERS.mapBy(_ => "leading"),
    replies' = NAMES.mapBy(_ => ""),
    state' = SERVERS.mapBy(_ => []),
    clean' = SERVERS.mapBy(_ => true),
    batch' = SERVERS.mapBy(_ => NO_BATCH),
    work' = SERVERS.mapBy(_ => Set()),
    client' = NAMES.mapBy(_ => ""),
    sent' = NAMES.mapBy(_ => ""),
    follows' = SERVERS.mapBy(_ => ""),
    hint' = SERVERS.mapBy(_ => ""),
    base' = SERVERS.mapBy(_ => 0),
    updates' = SERVERS.mapBy(_ => []),
    happened' = Set(),
  }

  // s1 leads, s2 follows it and has forwarded r2, and s3 is about to race s1.
  action start_following = all {
    timeline' = Map(1 -> { writer: "s1", reqs: Set("r1") }),
    role' = Map("s1" -> "leading", "s2" -> "following", "s3" -> "leading"),
    replies' = Map("r1" -> "success", "r2" -> "", "r3" -> ""),
    state' = SERVERS.mapBy(_ => [Set("r1")]),
    clean' = SERVERS.mapBy(_ => true),
    batch' = SERVERS.mapBy(_ => NO_BATCH).set("s3", { open: true, reqs: Set("r3"), landed: false }),
    work' = SERVERS.mapBy(_ => Set()).set("s1", Set("r2")),
    client' = Map("r1" -> "", "r2" -> "s2", "r3" -> "s3"),
    sent' = NAMES.mapBy(_ => "").set("r2", "s1"),
    follows' = SERVERS.mapBy(_ => "").set("s2", "s1"),
    hint' = SERVERS.mapBy(_ => ""),
    base' = SERVERS.mapBy(_ => 0).set("s2", 1),
    updates' = SERVERS.mapBy(_ => []),
    happened' = Set(),
  }

  // s2 follows s1, two updates behind.
  action start_behind = all {
    timeline' = Map(1 -> { writer: "s1", reqs: Set("r1") }, 2 -> { writer: "s1", reqs: Set("r2") }),
    role' = Map("s1" -> "leading", "s2" -> "following", "s3" -> "down"),
    replies' = Map("r1" -> "success", "r2" -> "success", "r3" -> ""),
    state' = Map("s1" -> [Set("r1"), Set("r2")], "s2" -> [], "s3" -> []),
    clean' = SERVERS.mapBy(_ => true),
    batch' = SERVERS.mapBy(_ => NO_BATCH),
    work' = SERVERS.mapBy(_ => Set()),
    client' = NAMES.mapBy(_ => ""),
    sent' = NAMES.mapBy(_ => ""),
    follows' = SERVERS.mapBy(_ => "").set("s2", "s1"),
    hint' = SERVERS.mapBy(_ => ""),
    base' = SERVERS.mapBy(_ => 0),
    updates' = SERVERS.mapBy(_ => []).set("s2", [{ milestone: 1, reqs: Set("r1") }, { milestone: 2, reqs: Set("r2") }]),
    happened' = Set(),
  }

  // s1 lost to s3 and was sent to it, but s3 has lost to s2 since, and follows it.
  action start_outdated = all {
    timeline' = Map(1 -> { writer: "s1", reqs: Set("r1") }, 2 -> { writer: "s3", reqs: Set("r2") }, 3 -> { writer: "s2", reqs: Set("r3") }),
    role' = Map("s1" -> "following", "s2" -> "leading", "s3" -> "following"),
    replies' = NAMES.mapBy(_ => "success"),
    state' = SERVERS.mapBy(_ => [Set("r1"), Set("r2"), Set("r3")]).set("s1", [Set("r1")]),
    clean' = SERVERS.mapBy(_ => true),
    batch' = SERVERS.mapBy(_ => NO_BATCH),
    work' = SERVERS.mapBy(_ => Set()),
    client' = NAMES.mapBy(_ => ""),
    sent' = NAMES.mapBy(_ => ""),
    follows' = SERVERS.mapBy(_ => "").set("s3", "s2"),
    hint' = SERVERS.mapBy(_ => "").set("s1", "s3"),
    base' = SERVERS.mapBy(_ => 0).set("s3", 3),
    updates' = SERVERS.mapBy(_ => []),
    happened' = Set(),
  }

  action sameRequests = all { replies' = replies, client' = client, sent' = sent, work' = work }
  action sameServers = all { role' = role, state' = state, clean' = clean, batch' = batch }
  action sameLinks = all { follows' = follows, hint' = hint, base' = base, updates' = updates }

  // ---------------------------------------------------------------- requests
  action submit(s: str, r: str): bool = all {
    role.get(s) != "down",
    client.get(r) == "",
    replies.get(r) == "",
    client' = client.set(r, s),
    work' = if (role.get(s) == "leading") work.setBy(s, w => w.union(Set(r))) else work,
    sent' = sent, replies' = replies, timeline' = timeline, happened' = happened,
    sameServers, sameLinks,
  }

  // A follower forwards a request it holds.
  action forward(f: str, r: str): bool = {
    val l = follows.get(f)
    all {
      role.get(f) == "following",
      l != "",
      client.get(r) == f,
      sent.get(r) == "",
      sent' = sent.set(r, l),
      work' = work.setBy(l, w => w.union(Set(r))),
      client' = client, replies' = replies, timeline' = timeline,
      happened' = happened.union(Set("forwarded")),
      sameServers, sameLinks,
    }
  }

  // ----------------------------------------------------------------- leading
  // A drained leader probes, then closes a batch.
  action prepare(s: str, reqs: Set[str]): bool = all {
    role.get(s) == "leading",
    not(batch.get(s).open),
    reqs != Set(),
    reqs.subseteq(work.get(s)),
    applied(s) == newest,
    MILESTONES.contains(applied(s) + 1),
    batch' = batch.set(s, { open: true, reqs: reqs, landed: false }),
    work' = work.setBy(s, w => w.exclude(reqs)),
    replies' = replies, client' = client, sent' = sent,
    role' = role, state' = state, clean' = clean, timeline' = timeline, happened' = happened,
    sameLinks,
  }

  // Create the batch's event if its Milestone is free.
  action create(s: str): bool = all {
    batch.get(s).open,
    not(batch.get(s).landed),
    not(isEvent(timeline, applied(s) + 1)),
    timeline' = timeline.put(applied(s) + 1, { writer: s, reqs: batch.get(s).reqs }),
    batch' = batch.setBy(s, b => { ...b, landed: true }),
    role' = role, state' = state, clean' = clean, happened' = happened,
    sameRequests, sameLinks,
  }

  // Learn that it was written, from its response or from the event that refused a
  // repeated PUT naming this server: apply it, answer it, and broadcast it. A request
  // whose follower has lost contact has no one to answer.
  action confirm(s: str): bool = {
    val done = batch.get(s).reqs.filter(r =>
      (client.get(r) == s and sent.get(r) == "") or sent.get(r) == s)
    all {
      batch.get(s).open,
      batch.get(s).landed,
      state' = state.setBy(s, x => x.append(batch.get(s).reqs)),
      updates' = SERVERS.mapBy(f => if (follows.get(f) == s)
        updates.get(f).append({ milestone: applied(s) + 1, reqs: batch.get(s).reqs }) else updates.get(f)),
      batch' = batch.set(s, NO_BATCH),
      replies' = NAMES.mapBy(r => if (done.contains(r)) "success" else replies.get(r)),
      client' = NAMES.mapBy(r => if (done.contains(r)) "" else client.get(r)),
      sent' = NAMES.mapBy(r => if (done.contains(r)) "" else sent.get(r)),
      happened' = if (done.exists(r => sent.get(r) == s)) happened.union(Set("proxied")) else happened,
      work' = work, role' = role, clean' = clean, timeline' = timeline, follows' = follows, base' = base,
      hint' = hint,
    }
  }

  // Lose: another server's event is at the next Milestone. Nothing unanswered was
  // written, so its own clients' requests wait to be forwarded, and its
  // followers' are handed back. It tells them who won as they leave. Its state may hold the
  // batch until it rebuilds.
  action lose(s: str): bool = {
    val back = NAMES.filter(r => sent.get(r) == s)
    val b = batch.get(s)
    all {
      role.get(s) == "leading",
      not(b.landed),
      isEvent(timeline, applied(s) + 1),
      role' = role.set(s, "following"),
      state' = if (b.open) state.setBy(s, x => x.append(b.reqs)) else state,
      clean' = clean.set(s, false),
      batch' = batch.set(s, NO_BATCH),
      work' = work.set(s, Set()),
      sent' = NAMES.mapBy(r => if (back.contains(r)) "" else sent.get(r)),
      follows' = SERVERS.mapBy(f => if (f == s or follows.get(f) == s) "" else follows.get(f)),
      updates' = SERVERS.mapBy(f => if (f == s or follows.get(f) == s) [] else updates.get(f)),
      base' = base, client' = client, replies' = replies, timeline' = timeline,
      hint' = SERVERS.mapBy(f => if (f == s or follows.get(f) == s)
        timeline.get(applied(s) + 1).writer else hint.get(f)),
      happened' = happened.union(Set("lost")).union(if (back != Set()) Set("handedBack") else Set())
        .union(if (b.open) Set("lostBatch") else Set()),
    }
  }

  // -------------------------------------------------------------- following
  // Whom a follower dials: the server it was told of, or the latest event's.
  def dialled(f: str): str =
    if (hint.get(f) != "") hint.get(f) else if (newest > 0) timeline.get(newest).writer else ""

  // Dial a server and subscribe, if it leads. One told of may have lost without
  // knowing; the latest event's can't have. A restarted server has a new endpoint, so
  // one that restarted as a follower can't be dialled by its old one.
  action subscribe(f: str): bool = {
    val l = dialled(f)
    all {
      role.get(f) == "following",
      follows.get(f) == "",
      l != "",
      l != f,
      role.get(l) == "leading",
      follows' = follows.set(f, l),
      hint' = hint.set(f, ""),
      base' = base.set(f, applied(l)),
      updates' = updates.set(f, []),
      role' = role, state' = state, clean' = clean, batch' = batch, timeline' = timeline,
      happened' = if (hint.get(f) != "") happened.union(Set("redirected")) else happened,
      sameRequests,
    }
  }

  // The server dialled follows another, and says whom.
  action redirect(f: str): bool = {
    val l = dialled(f)
    all {
      role.get(f) == "following",
      follows.get(f) == "",
      l != "",
      l != f,
      role.get(l) == "following",
      follows.get(l) != "",
      hint' = hint.set(f, follows.get(l)),
      happened' = happened.union(Set("askedFollower")),
      follows' = follows, base' = base, updates' = updates, timeline' = timeline,
      sameRequests, sameServers,
    }
  }

  // Whom it was told of doesn't answer: go by the latest event again.
  action forget(f: str): bool = all {
    hint.get(f) != "",
    hint' = hint.set(f, ""),
    follows' = follows, base' = base, updates' = updates, timeline' = timeline, happened' = happened,
    sameRequests, sameServers,
  }

  // Having lost, rebuild from the Timeline through the subscription point.
  action rebuild(f: str): bool = all {
    role.get(f) == "following",
    not(clean.get(f)),
    state' = state.set(f, prefixOf(timeline, if (follows.get(f) == "") newest else base.get(f))),
    clean' = clean.set(f, true),
    role' = role, batch' = batch, timeline' = timeline, happened' = happened,
    sameRequests, sameLinks,
  }

  // Apply the oldest collected update, or drop one already applied.
  action applyUpdate(f: str): bool = all {
    role.get(f) == "following",
    clean.get(f),
    updates.get(f).length() > 0,
    updates.get(f)[0].milestone <= applied(f) + 1,
    {
      val u = updates.get(f)[0]
      all {
        state' = if (u.milestone > applied(f)) state.setBy(f, x => x.append(u.reqs)) else state,
        happened' = if (u.milestone > applied(f)) happened.union(Set("updated")) else happened,
      }
    },
    updates' = updates.setBy(f, x => x.tail()),
    role' = role, clean' = clean, batch' = batch, timeline' = timeline, follows' = follows, base' = base,
    hint' = hint,
    sameRequests,
  }

  // The broadcast loses an update.
  action dropUpdate(f: str): bool = all {
    updates.get(f).length() > 0,
    updates' = updates.setBy(f, x => x.tail()),
    timeline' = timeline, follows' = follows, hint' = hint, base' = base, happened' = happened.union(Set("dropped")),
    sameRequests, sameServers,
  }

  // Take the next event from the Timeline.
  action catchUp(f: str): bool = all {
    role.get(f) == "following",
    clean.get(f),
    isEvent(timeline, applied(f) + 1),
    state' = state.setBy(f, x => x.append(timeline.get(applied(f) + 1).reqs)),
    role' = role, clean' = clean, batch' = batch, timeline' = timeline, happened' = happened,
    sameRequests, sameLinks,
  }

  // The connection ends while the leader lives. What it was sent may yet be
  // written, so those outcomes are unknown.
  action loseContact(f: str): bool = {
    val unknown = NAMES.filter(r => client.get(r) == f and sent.get(r) != "")
    all {
      follows.get(f) != "",
      follows' = follows.set(f, ""),
      updates' = updates.set(f, []),
      replies' = NAMES.mapBy(r => if (unknown.contains(r)) "stopped" else replies.get(r)),
      client' = NAMES.mapBy(r => if (unknown.contains(r)) "" else client.get(r)),
      sent' = NAMES.mapBy(r => if (unknown.contains(r)) "" else sent.get(r)),
      work' = work, base' = base, hint' = hint, timeline' = timeline,
      happened' = if (unknown != Set()) happened.union(Set("unknown")) else happened,
      sameServers,
    }
  }

  // A follower that is caught up and can't reach the leader leads, and decides
  // the requests it holds.
  action takeOver(f: str): bool = all {
    role.get(f) == "following",
    follows.get(f) == "",
    clean.get(f),
    applied(f) == newest,
    role' = role.set(f, "leading"),
    work' = work.set(f, NAMES.filter(r => client.get(r) == f)),
    state' = state, clean' = clean, batch' = batch, timeline' = timeline,
    replies' = replies, client' = client, sent' = sent,
    happened' = happened.union(Set("tookOver")),
    hint' = hint.set(f, ""),
    follows' = follows, base' = base, updates' = updates,
  }

  // -------------------------------------------------------------- processes
  // A crash. Its
  // clients and followers learn nothing of what it held.
  action stop(s: str): bool = {
    val unknown = NAMES.filter(r => client.get(r) == s or sent.get(r) == s)
    all {
      role.get(s) != "down",
      role' = role.set(s, "down"),
      state' = state.set(s, []),
      clean' = clean.set(s, true),
      batch' = batch.set(s, NO_BATCH),
      work' = work.set(s, Set()),
      replies' = NAMES.mapBy(r => if (unknown.contains(r)) "stopped" else replies.get(r)),
      client' = NAMES.mapBy(r => if (unknown.contains(r)) "" else client.get(r)),
      sent' = NAMES.mapBy(r => if (unknown.contains(r)) "" else sent.get(r)),
      follows' = SERVERS.mapBy(f => if (f == s or follows.get(f) == s) "" else follows.get(f)),
      updates' = SERVERS.mapBy(f => if (f == s or follows.get(f) == s) [] else updates.get(f)),
      // No one can dial it again.
      hint' = SERVERS.mapBy(f => if (f == s or hint.get(f) == s) "" else hint.get(f)),
      base' = base, timeline' = timeline, happened' = happened,
    }
  }

  // It follows if the latest event's server answers in time (`subscribe`), or leads.
  action start(s: str, as: str): bool = all {
    role.get(s) == "down",
    role' = role.set(s, as),
    state' = state.set(s, prefixOf(timeline, newest)),
    clean' = clean, batch' = batch, timeline' = timeline, happened' = happened,
    sameRequests, sameLinks,
  }

  action step = {
    nondet s = SERVERS.oneOf()
    nondet r = NAMES.oneOf()
    any {
      submit(s, r),
      forward(s, r),
      nondet reqs = NAMES.powerset().oneOf()
      prepare(s, reqs),
      create(s),
      confirm(s),
      lose(s),
      subscribe(s),
      redirect(s),
      forget(s),
      rebuild(s),
      applyUpdate(s),
      dropUpdate(s),
      catchUp(s),
      loseContact(s),
      takeOver(s),
      stop(s),
      nondet as = Set("leading", "following").oneOf()
      start(s, as),
    }
  }

  // ------------------------------------------------------------- invariants
  val gapless = MILESTONES.forall(m => m <= newest implies isEvent(timeline, m))
  // However often it is forwarded.
  val appliedOnce = NAMES.forall(r => timeline.keys().filter(m => timeline.get(m).reqs.contains(r)).size() <= 1)
  val successIsDurable = NAMES.forall(r => replies.get(r) == "success" implies published.contains(r))
  // A request that its server holds, handed back or never sent, is written only
  // as that server's own batch.
  val heldIsUnwritten = NAMES.forall(r =>
    (client.get(r) != "" and sent.get(r) == "" and published.contains(r)) implies
      (batch.get(client.get(r)).landed and batch.get(client.get(r)).reqs.contains(r)))
  // No server but the one deciding it can still write a request that is held.
  val oneDecider = NAMES.forall(r => client.get(r) != "" implies
    SERVERS.filter(s => work.get(s).contains(r) or batch.get(s).reqs.contains(r)).size() <= 1)
  // Rebuilt state, and any leader's, is a prefix of the Timeline.
  val stateIsPrefix = SERVERS.forall(s => clean.get(s) implies
    (applied(s) <= newest and state.get(s) == prefixOf(timeline, applied(s))))
  val leadersAreClean = SERVERS.forall(s => role.get(s) == "leading" implies clean.get(s))
  // No server forwards for another: whom one follows was leading, and still is.
  val noChains = SERVERS.forall(s => follows.get(s) != "" implies role.get(follows.get(s)) == "leading")

  val safety = and {
    gapless, appliedOnce, successIsDurable, heldIsUnwritten, oneDecider, stateIsPrefix, leadersAreClean, noChains,
  }

  // ------------------------------------------------------- scripted tests
  // A request that one leader hands back when it loses succeeds at the winner.
  run forwardedOnTest =
    start_following
      .then(create("s3")).then(confirm("s3")).then(lose("s1"))
      .expect(client.get("r2") == "s2" and sent.get("r2") == "" and not(published.contains("r2")))
      .then(subscribe("s2")).then(forward("s2", "r2"))
      .then(prepare("s3", Set("r2"))).then(create("s3")).then(confirm("s3"))
      .expect(replies.get("r2") == "success" and timeline.get(3).writer == "s3")

  // Followers go where the loser sends them, and a server that follows sends on
  // whoever dials it.
  run redirectedTest =
    start_following
      .then(create("s3")).then(confirm("s3")).then(lose("s1"))
      .expect(hint.get("s1") == "s3" and hint.get("s2") == "s3")
      .then(subscribe("s1")).then(loseContact("s1"))
      .then(subscribe("s1")).then(subscribe("s2"))
      .expect(follows.get("s1") == "s3" and follows.get("s2") == "s3" and hint.get("s2") == "")

  // ------------------------------------------- witnesses, each reachable
  val witness_lostBatch = not(happened.contains("lostBatch"))
  val witness_proxied = not(happened.contains("proxied"))
  val witness_updated = not(happened.contains("updated"))
  val witness_handedBack = not(happened.contains("handedBack"))
  val witness_redirected = not(happened.contains("redirected"))
  val witness_askedFollower = not(happened.contains("askedFollower"))
  val witness_tookOver = not(happened.contains("tookOver"))
  val witness_unknownSuccess = not(NAMES.exists(r => replies.get(r) == "stopped" and published.contains(r)))
  val witness_twoLeaders = not(SERVERS.filter(s => role.get(s) == "leading" and applied(s) > 0).size() >= 2)
  // A lost update is made up from the Timeline.
  val witness_filledGap = not(happened.contains("dropped") and SERVERS.exists(f =>
    follows.get(f) != "" and clean.get(f) and applied(f) == newest and base.get(f) < newest))
  // A server that took over is followed in turn.
  val witness_newLeader = not(happened.contains("tookOver") and SERVERS.exists(f =>
    follows.get(f) != "" and timeline.keys().exists(m => timeline.get(m).writer != follows.get(f))))
}
