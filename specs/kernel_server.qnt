/**
 * Compacting the Basin as this server does, for model-based tests of the server
 * (src/kernel/compaction/mbt.rs). Same state as kernel.qnt; the server's deterministic
 * choices are pinned, and what it does without a pause is one step:
 *
 * - a round deletes BulkOrders, evicts events, retires backups, deletes their images, and
 *   finishes, in that order, unless the server stops after one of these;
 * - it begins with the first backup that covers what was asked for and can be read, and one
 *   that is asked for in vain has another backup made;
 * - a server that loses the lead starts over, and replays all that there is at once.
 *
 * A backup is a whole image, or a file of what changed since the one before, with all that the one
 * before has. A server builds on that only if it read or made it itself. What is stored is named
 * here by the backup that it was made for, and `images` has the backups that aren't let go of.
 *
 * What the server publishes of its own, which kernel.qnt leaves out, stands in `log` as a 0
 * for each step, however many events that takes. A server that lacks any of it can publish
 * nothing, and may find it evicted.
 *
 * `refuse` has the steps that the server must not take, as kernel.qnt has no such action
 * then. It changes nothing.
 */
module kernel_server {
  import kernel.* from "./kernel"

  type Start = { vp: int, through: int }  // a round, and what is said that its backup covers
  // What a server knows of the rounds: also the last backup whose root it has let go of.
  type Round = { asked: int, target: int, finished: int, forgot: int }

  var log: List[int]          // all that was published: requests, and 0 for the servers' own
  var place: str -> int       // how much of it each server has
  var view: str -> Round      // and what that says of the rounds
  var covers: List[int]       // how much of it each backup has
  var gone: int               // how much of it is evicted
  var forgot: int
  var marked: int             // through which backup marking is over
  var signs: Set[int]
  var parts: List[Set[int]]   // the files that each backup has, its own among them
  var stored: Set[int]        // files that are there
  var nodes: Set[int]         // and those that are remembered
  var trusts: str -> int      // the backup that a server has read or made last, or 0
  var looks: bool             // whether late uploads are to be looked for
  var rooted: Set[str]        // servers that have read the root of the backup that they load

  pure def least(ms: Set[int]): int = ms.fold(0, (a, m) => if (a == 0 or m < a) m else a)
  def round: Round = { asked: asked, target: target, finished: finished, forgot: forgot }
  def reach(vp: int): int = if (vp == 0) 0 else covers[vp - 1]
  def current(s: str): bool = mode.get(s) == "up" and place.get(s) == log.length()
  // It has nothing under way, and what it publishes is next.
  def leads(s: str): bool = current(s) and pending.get(s) == 0
  def covering: Set[int] = 1.to(backups.length()).filter(vp => vp > forgot and through(vp) >= asked)
  // What the backups from this one on have.
  def needed(vp: int): Set[int] = parts.indices().filter(i => i + 1 >= vp).map(i => parts[i]).flatten()
  def keep(files: Set[int], vp: int): Set[int] = files.intersect(needed(vp))
  def due: bool = target == finished and asked > through(target)
  def fit: int = least(covering.filter(vp => backups[vp - 1].sound))
  pure def after(os: Set[Order], m: int): Set[Order] = os.filter(o => not(old(o, m)))
  def tombs(m: int): int -> int = timeline.keys().mapBy(n => if (n <= m) GONE else timeline.get(n))

  action sameLog = all { log' = log, place' = place, view' = view, covers' = covers }
  action sameWork = all { gone' = gone, forgot' = forgot, marked' = marked, signs' = signs, nodes' = nodes, looks' = looks, sameParts }
  action sameParts = all { parts' = parts, stored' = stored, trusts' = trusts }
  action sameOwn = all { sameLog, sameWork, rooted' = rooted }
  action same = all { sameTimeline, sameOrders, sameEpilogue, sameRound, sameClients, sameServers, happened' = happened, sameOwn }
  // An event of the server's own, after which that is what it knows of the rounds.
  action publish(s: str, says: Round): bool = all {
    log' = log.append(0), place' = place.set(s, log.length() + 1), view' = view.set(s, says),
  }
  // Start over from the latest backup, of those with these roots.
  action restart(s: str, roots: Set[int]): bool = all {
    mode' = mode.set(s, "loading"), seen' = seen.set(s, []), base' = base.set(s, most(roots)),
    rooted' = rooted.exclude(Set(s)), place' = place.set(s, 0), view' = view,
    trusts' = trusts.set(s, 0),
  }

  // ----------------------------------------------------------------- starts
  pure val NONE: Round = { asked: 0, target: 0, finished: 0, forgot: 0 }
  action fresh: bool = all {
    init,
    log' = [], place' = SERVERS.mapBy(_ => 0), view' = SERVERS.mapBy(_ => NONE), covers' = [], gone' = 0,
    forgot' = 0, marked' = 0, signs' = Set(), nodes' = Set(), looks' = false, rooted' = Set(),
    parts' = [], stored' = Set(), trusts' = SERVERS.mapBy(_ => 0),
  }
  // s1 never heard that its event was created. s2 has gone on, backed up twice, and evicted
  // that event, but stopped before the round was over, with another asked for and ready to begin.
  action start_unsureServer: bool = {
    pure val says: Round = { asked: 3, target: 1, finished: 0, forgot: 0 }
    all {
      timeline' = Map(1 -> GONE, 2 -> GONE, 3 -> 3), orders' = Set(),
      backups' = [{ through: 2, sound: true }, { through: 3, sound: true }],
      markers' = Set(1, 2), images' = Set(1, 2), asked' = 3, target' = 1, finished' = 0,
      answers' = REQUESTS.mapBy(r => if (r == 2 or r == 3) "ok" else ""),
      history' = [1, 2, 3], rewritten' = false,
      mode' = Map("s1" -> "up", "s2" -> "down"), seen' = SERVERS.mapBy(_ => []),
      base' = SERVERS.mapBy(_ => 0), pending' = Map("s1" -> 1, "s2" -> 0),
      uploads' = Set({ lo: 1, hi: 3 }), strays' = Set(), happened' = Set(),
      // Two backups, each with its marks, a request, the round's beginning, and another request.
      log' = [1, 2, 0, 0, 3, 0, 0, 0, 0, 0], place' = SERVERS.mapBy(_ => 0),
      view' = Map("s1" -> NONE, "s2" -> says), covers' = [2, 5],
      gone' = 2, forgot' = 0, marked' = 2, signs' = Set(1, 2), nodes' = Set(1, 2),
      looks' = false, rooted' = Set(),
      parts' = [Set(1), Set(1, 2)], stored' = Set(1, 2), trusts' = SERVERS.mapBy(_ => 0),
    }
  }
  // After two rounds. Before them, s1 has read the root of a backup that the second retired, or
  // found none when it started. The last backup shares the files of those before it, or none.
  action start_againServer: bool = {
    nondet early = Set(true, false).oneOf()
    nondet whole = Set(true, false).oneOf()
    pure val says: Round = { asked: 3, target: 3, finished: 3, forgot: 2 }
    all {
      timeline' = 1.to(3).mapBy(_ => GONE), orders' = Set(),
      backups' = [{ through: 1, sound: true }, { through: 2, sound: true }, { through: 3, sound: true }],
      markers' = Set(3), images' = Set(3), asked' = 3, target' = 3, finished' = 3,
      answers' = REQUESTS.mapBy(r => if (r <= 3) "ok" else ""),
      history' = [1, 2, 3], rewritten' = false,
      mode' = Map("s1" -> "loading", "s2" -> "up"), seen' = Map("s1" -> [], "s2" -> [1, 2, 3]),
      base' = Map("s1" -> if (early) 0 else 2, "s2" -> 0), pending' = SERVERS.mapBy(_ => 0),
      uploads' = Set({ lo: 1, hi: 2 }), strays' = Set(), happened' = Set(),
      // A backup, its marks, a request, and a round; two more backups with theirs; and again a
      // request and a round.
      log' = [1, 0, 0, 0, 0, 0, 2, 0, 0, 3, 0, 0, 0, 0, 0], place' = Map("s1" -> 0, "s2" -> 15),
      view' = Map("s1" -> NONE, "s2" -> says), covers' = [1, 7, 10],
      gone' = 10, forgot' = 2, marked' = 3, signs' = Set(3), nodes' = Set(1, 2, 3),
      looks' = true, rooted' = if (early) Set() else Set("s1"),
      parts' = [Set(1), Set(1, 2), if (whole) Set(3) else Set(1, 2, 3)],
      stored' = if (whole) Set(3) else Set(1, 2, 3), trusts' = Map("s1" -> 0, "s2" -> 3),
    }
  }

  // ----------------------------------------------------------------- leading
  action serverCreate(s: str, heard: bool): bool = {
    val r = pending.get(s)
    all {
      current(s), r != 0,
      timeline' = timeline.put(history.length() + 1, r), rewritten' = rewritten, history' = history.append(r),
      log' = log.append(r), view' = view, covers' = covers,
      if (heard) all {
        seen' = seen.set(s, seen.get(s).append(r)), pending' = pending.set(s, 0), answers' = answers.set(r, "ok"),
        place' = place.set(s, log.length() + 1),
      } else all { seen' = seen, pending' = pending, answers' = answers, place' = place },
      mode' = mode, base' = base, happened' = happened, rooted' = rooted,
      sameOrders, sameEpilogue, sameRound, sameWork,
    }
  }
  action serverRefused(s: str): bool = {
    val r = pending.get(s)
    val evicted = place.get(s) < gone
    all {
      mode.get(s) == "up", r != 0, place.get(s) < log.length(),
      pending' = pending.set(s, 0),
      if (not(evicted) and log[place.get(s)] == r) all {
        answers' = answers.set(r, "ok"), seen' = seen.set(s, seen.get(s).append(r)), mode' = mode, base' = base,
        place' = place.set(s, place.get(s) + 1), view' = view, rooted' = rooted, happened' = happened,
        trusts' = trusts,
      } else all {
        answers' = if (evicted) answers.set(r, "unknown") else answers,
        restart(s, markers), happened' = happened.union(if (evicted) Set("unsure") else Set("lost")),
      },
      log' = log, covers' = covers,
      sameTimeline, sameOrders, sameEpilogue, sameRound,
      gone' = gone, forgot' = forgot, marked' = marked, signs' = signs, nodes' = nodes, looks' = looks,
      parts' = parts, stored' = stored,
    }
  }
  // Its next event is refused, whatever it is. If it knows of a round, it first does what it
  // finds of that to do.
  action serverOutdated(s: str): bool = {
    val v = view.get(s)
    val m = if (v.target > v.finished) through(v.target) else 0
    val before = if (v.target > v.finished) v.target else 0
    val roots = markers.filter(vp => vp >= before)
    all {
      mode.get(s) == "up", pending.get(s) == 0, place.get(s) < log.length(),
      orders' = after(orders, m), strays' = after(strays, m), uploads' = uploads,
      timeline' = tombs(m), history' = history, rewritten' = rewritten, gone' = most(Set(gone, reach(before))),
      markers' = roots, signs' = signs.filter(vp => vp >= before), backups' = backups,
      // It publishes that it has let go of backups before their images go.
      images' = if (v.forgot < before - 1) images else images.filter(vp => vp >= before),
      stored' = if (v.forgot < before - 1) stored else keep(stored, before), parts' = parts,
      restart(s, roots), answers' = answers, pending' = pending,
      happened' = if (before > 0) happened.union(Set("outdated")) else happened,
      log' = log, covers' = covers, forgot' = forgot, marked' = marked, nodes' = nodes, looks' = looks,
      sameRound,
    }
  }
  action backUp(s: str, sound: bool, whole: bool): bool = val vp = backups.length() + 1 all {
    leads(s), vp <= LONGEST,
    // It shares whatever is wrong with what it is built on.
    backups' = backups.append({
      through: seen.get(s).length(), sound: sound and (whole or backups[vp - 2].sound),
    }),
    parts' = parts.append(if (whole) Set(vp) else parts[vp - 2].union(Set(vp))), stored' = stored.union(Set(vp)),
    trusts' = trusts.set(s, vp),
    markers' = markers.union(Set(vp)), images' = images.union(Set(vp)),
    nodes' = nodes.union(Set(vp)), covers' = covers.append(log.length()),
    publish(s, round), happened' = happened, rooted' = rooted,
    gone' = gone, forgot' = forgot, marked' = marked, signs' = signs, looks' = looks,
    sameTimeline, sameOrders, sameRound, sameClients, sameServers,
  }
  // It makes a whole image if the changes would take too much of the last one.
  action serverBackup(s: str, sound: bool, much: bool): bool = all {
    seen.get(s).length() > through(backups.length()),
    backUp(s, sound, much or trusts.get(s) == 0 or trusts.get(s) != backups.length()),
  }
  // Copy images to where they stay, and sign their roots.
  action serverMark(s: str): bool = all {
    leads(s), marked < backups.length(),
    marked' = backups.length(), signs' = signs.union((marked + 1).to(backups.length())),
    publish(s, round), covers' = covers, gone' = gone, forgot' = forgot, nodes' = nodes, looks' = looks,
    rooted' = rooted, happened' = happened, sameParts,
    sameTimeline, sameOrders, sameEpilogue, sameRound, sameClients, sameServers,
  }

  // ----------------------------------------------------------------- a round
  // A request for less than there was changes nothing.
  action serverAsk(s: str, m: int): bool = all {
    leads(s), m <= seen.get(s).length(),
    asked' = most(Set(asked, m)), target' = target, finished' = finished,
    publish(s, { ...round, asked: most(Set(asked, m)) }), covers' = covers, rooted' = rooted, happened' = happened,
    sameTimeline, sameOrders, sameEpilogue, sameClients, sameServers, sameWork,
  }
  action serverBegin(s: str): bool = all {
    leads(s), due, fit > 0, fit <= marked,
    target' = fit, asked' = asked, finished' = finished,
    publish(s, { ...round, target: fit }), covers' = covers, rooted' = rooted, happened' = happened,
    sameTimeline, sameOrders, sameEpilogue, sameClients, sameServers, sameWork,
  }
  action serverWait(s: str): bool = all {
    leads(s), due, covering.exists(vp => vp > marked and (fit == 0 or vp <= fit)), same,
  }
  // None covers what was asked for, or those that do are damaged, so this one shares nothing.
  action serverDemand(s: str): bool = all {
    due, fit == 0, covering.forall(vp => vp <= marked), backUp(s, true, true),
  }
  // Work on a round until it is over, or until the server stops after its first steps.
  action serverRound(s: str, steps: int): bool = {
    val m = through(target)
    val released = if (steps > 2) target - 1 else forgot
    val says = { ...round, forgot: released, finished: if (steps == 4) target else finished }
    all {
      leads(s), target > finished,
      orders' = after(orders, m), strays' = after(strays, m), uploads' = uploads,
      timeline' = if (steps > 1) tombs(m) else timeline, history' = history, rewritten' = rewritten,
      gone' = if (steps > 1) reach(target) else gone,
      markers' = if (steps > 2) markers.filter(vp => vp >= target) else markers,
      signs' = if (steps > 2) signs.filter(vp => vp >= target) else signs,
      forgot' = released, backups' = backups,
      images' = if (steps == 4) images.filter(vp => vp >= target) else images,
      // Files that the backups left have too stay.
      stored' = if (steps == 4) keep(stored, target) else stored, parts' = parts,
      finished' = says.finished, asked' = asked, target' = target,
      looks' = (looks or steps == 4),
      if (steps == 4) all {
        publish(s, says), rooted' = rooted, trusts' = trusts, sameServers,
      } else all {
        log' = if (released > forgot) log.append(0) else log,
        mode' = mode.set(s, "down"), seen' = seen.set(s, []), base' = base.set(s, 0),
        place' = place.set(s, 0), view' = view, rooted' = rooted, trusts' = trusts.set(s, 0),
      },
      happened' = happened
        .union(if (orders.exists(o => old(o, m) and o.hi > m)) Set("straddles") else Set())
        .union(if (steps == 4 and asked > m) Set("another") else Set()),
      covers' = covers, marked' = marked, nodes' = nodes, sameClients,
    }
  }
  action serverLook(s: str): bool = {
    val m = through(target)
    all {
      leads(s), target == finished, asked <= m, looks,
      orders' = after(orders, m), strays' = after(strays, m), uploads' = uploads,
      nodes' = keep(nodes, forgot + 1), looks' = false, sameParts,
      publish(s, round), covers' = covers, gone' = gone, forgot' = forgot, marked' = marked, signs' = signs,
      rooted' = rooted, happened' = happened,
      sameTimeline, sameEpilogue, sameRound, sameClients, sameServers,
    }
  }

  // To forget the images of backups that are still there changes nothing.
  action serverForget(s: str): bool = all {
    leads(s), nodes.exists(vp => vp > forgot),
    publish(s, round), covers' = covers, rooted' = rooted, happened' = happened,
    sameTimeline, sameOrders, sameEpilogue, sameRound, sameClients, sameServers, sameWork,
  }
  // Rounds that may not begin, backups that may not be let go of, and whether no round may end.
  def begins: Set[Start] = 1.to(backups.length()).map(vp => 1.to(LONGEST).map(m => { vp: vp, through: m })).flatten()
    .filter(b => b.vp > forgot and not(due and b.vp <= marked and b.through == through(b.vp) and b.through >= asked))
  def releases: Set[int] = 1.to(LONGEST).filter(vp => target == finished or vp >= target)
  // Under a name of its own, as only named arguments reach the driver.
  action stand(s: str, early: Set[Start], needed: Set[int], over: bool): bool = all { leads(s), same }

  // --------------------------------------------------------------- recovering
  // One that is recovering has nothing to lose.
  action serverCrash(s: str): bool = all {
    mode.get(s) == "up", crash(s), log' = log, covers' = covers, place' = place.set(s, 0), view' = view, rooted' = rooted.exclude(Set(s)),
    trusts' = trusts.set(s, 0), parts' = parts, stored' = stored,
    gone' = gone, forgot' = forgot, marked' = marked, signs' = signs, nodes' = nodes, looks' = looks,
  }
  action serverStart(s: str, far: bool): bool = all {
    start(s), rooted' = if (far and latest > 0) rooted.union(Set(s)) else rooted, sameLog, sameWork,
  }
  // The files that a root names, or the root before them.
  action serverLoad(s: str): bool = {
    val vp = base.get(s)
    val lost = vp > 0 and not(if (rooted.contains(s)) parts[vp - 1].subseteq(stored) else markers.contains(vp))
    val damaged = vp > 0 and not(backups[vp - 1].sound)
    all {
      mode.get(s) == "loading",
      if (lost) all {
        restart(s, markers), happened' = happened.union(Set("reloads")),
      } else if (damaged) all {
        restart(s, markers.filter(older => older < vp)), happened' = happened,
      } else all {
        seen' = seen.set(s, history.slice(0, through(vp))), mode' = mode.set(s, "replaying"), base' = base,
        place' = place.set(s, reach(vp)), view' = view, rooted' = rooted.exclude(Set(s)), happened' = happened,
        trusts' = trusts.set(s, vp),
      },
      log' = log, covers' = covers,
      sameTimeline, sameOrders, sameEpilogue, sameRound, sameClients,
      gone' = gone, forgot' = forgot, marked' = marked, signs' = signs, nodes' = nodes, looks' = looks,
      parts' = parts, stored' = stored,
    }
  }
  action serverReplay(s: str): bool = all {
    mode.get(s) == "replaying",
    if (place.get(s) < gone) all {
      restart(s, markers), happened' = happened.union(Set("overtaken")),
    } else all {
      mode' = mode.set(s, "up"), seen' = seen.set(s, history), base' = base,
      place' = place.set(s, log.length()), view' = view.set(s, round), rooted' = rooted, happened' = happened,
      trusts' = trusts,
    },
    log' = log, covers' = covers,
    sameTimeline, sameOrders, sameEpilogue, sameRound, sameClients,
    gone' = gone, forgot' = forgot, marked' = marked, signs' = signs, nodes' = nodes, looks' = looks,
    parts' = parts, stored' = stored,
  }

  // What is likelier to lead somewhere is likelier here.
  action clients(s: str): bool = any {
    nondet r = REQUESTS.oneOf()
    all { prepare(s, r), sameOwn },
    nondet heard = Set(true, false).oneOf()
    serverCreate(s, heard),
    serverRefused(s),
    serverOutdated(s),
  }
  action upkeep(s: str): bool = any {
    nondet sound = Set(true, false).oneOf()
    nondet much = Set(true, false).oneOf()
    serverBackup(s, sound, much),
    serverMark(s),
    nondet m = 1.to(LONGEST).oneOf()
    all { m > asked or asked == LONGEST, serverAsk(s, m) },
  }
  action rounds(s: str): bool = any {
    serverBegin(s),
    serverWait(s),
    serverDemand(s),
    nondet steps = 1.to(4).oneOf()
    serverRound(s, steps),
    nondet steps = Set(4).oneOf()
    serverRound(s, steps),
    serverLook(s),
  }
  action storage(s: str): bool = any {
    nondet lo = 1.to(LONGEST).oneOf()
    nondet hi = 1.to(LONGEST).oneOf()
    all { upload(s, { lo: lo, hi: hi }), sameOwn },
    all { uploads.exclude(orders) != Set(), nondet o = uploads.exclude(orders).oneOf() all { land(o), sameOwn } },
  }
  action recovering(s: str): bool = any {
    nondet far = Set(true, false).oneOf()
    serverStart(s, far),
    serverLoad(s),
    serverReplay(s),
  }
  action asides(s: str): bool = any {
    serverCrash(s),
    serverForget(s),
    // For less than was asked for.
    nondet m = 1.to(LONGEST).oneOf()
    serverAsk(s, m),
  }
  action refuse(s: str): bool = {
    nondet early = Set(begins).oneOf()
    nondet needed = Set(releases).oneOf()
    nondet over = Set(target == finished).oneOf()
    stand(s, early, needed, over)
  }
  action serverStep = {
    nondet s = SERVERS.oneOf()
    any {
      clients(s), clients(s), upkeep(s), rounds(s), rounds(s), storage(s), recovering(s), asides(s), refuse(s),
    }
  }

  val placed = SERVERS.forall(s => and {
    place.get(s) <= log.length(),
    mode.get(s) == "up" implies seen.get(s) == log.slice(0, place.get(s)).select(r => r != 0),
  })
  val evictedTogether = history.indices().forall(i => {
    val at = log.indices().filter(n => log[n] == history[i])
    (timeline.get(i + 1) == GONE) == at.forall(n => n < gone)
  })
  val serverSafety = and {
    safety, placed, evictedTogether, signs.subseteq(markers), stored.subseteq(nodes),
    // Every backup that isn't let go of has all its files, and no other file is there.
    images.forall(vp => parts[vp - 1].subseteq(stored)),
    stored.subseteq(images.map(vp => parts[vp - 1]).flatten()),
  }
  val witness_outdated = not(happened.contains("outdated"))
}
