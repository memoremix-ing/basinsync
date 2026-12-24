/**
 * Authorization changes: journaled by the Basin, pushed to the Jet, and in effect
 * in the Basin only once the Jet's Timeline has them.
 *
 * Docs: auth-protocol.md; diy/0zga/261223-api-keys.
 *
 * Each server runs both Reservoirs' halves. timeline.qnt and follower.qnt check
 * how a server comes to append an event, so here one that has applied its whole
 * Timeline just appends: that is what a successful conditional PUT means. A
 * server that is behind loses the race, or finds out when it probes. Pushes may
 * be lost, repeated, late, and out of order, whoever sent them.
 *
 * A change grants or revokes one key's only permission. The server without a Jet
 * is left out: it journals an intent and its effect in one event.
 */
module auth {
  pure val SERVERS = Set("s1", "s2")
  pure val KEYS = Set("k1", "k2")
  pure val HALVES = Set("basin", "jet")
  pure val LAST = 4   // Intents at most
  pure val LONGEST = 7 // Events at most, in each Timeline

  type Change = { key: str, grant: bool }
  type Intent = { number: int, change: Change }
  // `effect`: the last intent a Basin event puts in effect, or 0. An event with
  // neither stands for everything else a Timeline holds.
  type BasinEvent = { intents: List[Intent], effect: int }
  type JetEvent = { intents: List[Intent] }
  // A request by `key`, since when `known` was the last change its client could
  // know to be made; `number` is the last in effect where it was decided. A Basin
  // status shows what the first `shown` events of its Timeline hold.
  type Request = { half: str, status: bool, key: str, known: int, allowed: bool, number: int, shown: int }

  // Observable.
  var basin: List[BasinEvent]
  var jet: List[JetEvent]
  var answered: Set[int]       // the intents reported as made
  var decided: Set[Request]
  // Private: how much of each Timeline a server's halves have applied, the intents
  // whose administrators it must answer, pushes under way, and undecided requests.
  var applied: str -> { basin: int, jet: int }
  var waiting: str -> Set[int]
  var pushes: Set[Intent]
  var asking: Set[Request]
  var happened: Set[str]

  // ----------------------------------------------------------------- helpers
  pure def max(a: int, b: int): int = if (a > b) a else b
  pure def largest(s: Set[int]): int = s.fold(0, (a, b) => max(a, b))
  pure def intentsOf(events: List[JetEvent]): List[Intent] =
    events.foldl([], (a, e) => a.concat(e.intents))
  pure def journaled(events: List[BasinEvent]): List[Intent] =
    events.foldl([], (a, e) => a.concat(e.intents))
  pure def effective(events: List[BasinEvent]): int = events.foldl(0, (a, e) => max(a, e.effect))
  // Who may do anything once these changes are made, in order.
  pure def granted(changes: List[Intent]): Set[str] = changes.foldl(Set(), (a, i) =>
    if (i.change.grant) a.union(Set(i.change.key)) else a.exclude(Set(i.change.key)))
  pure def through(changes: List[Intent], n: int): List[Intent] = changes.select(i => i.number <= n)

  def basinOf(s: str): List[BasinEvent] = basin.slice(0, applied.get(s).basin)
  def jetOf(s: str): List[JetEvent] = jet.slice(0, applied.get(s).jet)
  def basinCurrent(s: str): bool = applied.get(s).basin == basin.length()
  def jetCurrent(s: str): bool = applied.get(s).jet == jet.length()
  // The last change in effect in what a server has applied.
  def inBasin(s: str): int = effective(basinOf(s))
  def inJet(s: str): int = intentsOf(jetOf(s)).length()

  action init = all {
    basin' = [], jet' = [], answered' = Set(), decided' = Set(),
    applied' = SERVERS.mapBy(_ => { basin: 0, jet: 0 }),
    waiting' = SERVERS.mapBy(_ => Set()),
    pushes' = Set(), asking' = Set(), happened' = Set(),
  }

  action appendBasin(s: str, e: BasinEvent): bool = all {
    basinCurrent(s),
    basin.length() < LONGEST,
    basin' = basin.append(e),
    applied' = applied.setBy(s, a => { ...a, basin: a.basin + 1 }),
  }
  action appendJet(s: str, e: JetEvent): bool = all {
    jetCurrent(s),
    jet.length() < LONGEST,
    jet' = jet.append(e),
    applied' = applied.setBy(s, a => { ...a, jet: a.jet + 1 }),
  }

  // ----------------------------------------------------------------- actions
  // An administrator asks for a change. It must be valid once every earlier intent
  // is made, in effect or not: a grant of what is granted fails, and so on.
  action change(s: str, c: Change): bool = {
    val before = journaled(basinOf(s))
    val intent = { number: before.length() + 1, change: c }
    all {
      before.length() < LAST,
      c.grant != granted(before).contains(c.key),
      appendBasin(s, { intents: [intent], effect: 0 }),
      waiting' = waiting.setBy(s, w => w.union(Set(intent.number))),
      happened' = if (before.length() > inBasin(s)) happened.union(Set("changedWhilePending")) else happened,
      jet' = jet, answered' = answered, decided' = decided, pushes' = pushes, asking' = asking,
    }
  }

  // A server whose Basin half knows of intents that its Jet half does not have
  // pushes them to whoever leads the Jet.
  action push(s: str): bool = {
    val missing = journaled(basinOf(s)).select(i => i.number > inJet(s))
    all {
      missing.length() > 0,
      pushes' = pushes.union(missing.indices().map(n => missing[n])),
      basin' = basin, jet' = jet, answered' = answered, decided' = decided, applied' = applied,
      waiting' = waiting, asking' = asking, happened' = happened,
    }
  }
  action lose(i: Intent): bool = all {
    pushes' = pushes.exclude(Set(i)),
    basin' = basin, jet' = jet, answered' = answered, decided' = decided, applied' = applied,
    waiting' = waiting, asking' = asking, happened' = happened,
  }

  // The Jet's leader journals the pushed intent that is next, and no other. It
  // stays in `pushes`, for a repeat.
  action accept(s: str, i: Intent): bool = all {
    i.number == inJet(s) + 1,
    appendJet(s, { intents: [i] }),
    basin' = basin, answered' = answered, decided' = decided, waiting' = waiting, pushes' = pushes,
    asking' = asking, happened' = happened,
  }

  // The Basin's leader sees more intents in the Jet's Timeline, and puts them in
  // effect in its own.
  action confirm(s: str): bool = all {
    inJet(s) > inBasin(s),
    appendBasin(s, { intents: [], effect: inJet(s) }),
    happened' = if (waiting.get(s).filter(n => n > inBasin(s) and n <= inJet(s)) == Set())
      happened.union(Set("finishedForAnother")) else happened,
    jet' = jet, answered' = answered, decided' = decided, waiting' = waiting, pushes' = pushes, asking' = asking,
  }

  action answer(s: str, n: int): bool = all {
    waiting.get(s).contains(n),
    n <= inBasin(s),
    answered' = answered.union(Set(n)),
    waiting' = waiting.setBy(s, w => w.exclude(Set(n))),
    basin' = basin, jet' = jet, decided' = decided, applied' = applied, pushes' = pushes, asking' = asking,
    happened' = happened,
  }

  // A client sends a request, knowing of every change reported so far.
  action request(half: str, status: bool, key: str): bool = all {
    status implies half == "basin",
    asking' = asking.union(Set({ half: half, status: status, key: key, known: largest(answered),
      allowed: false, number: 0, shown: 0 })),
    basin' = basin, jet' = jet, answered' = answered, decided' = decided, applied' = applied,
    waiting' = waiting, pushes' = pushes, happened' = happened,
  }

  // Decide it by what the Reservoir's own Timeline has put in effect, once an
  // event or a probe has shown that no server is ahead. A status that is allowed
  // may reuse an earlier probe, however late: it shows only what that found.
  action decide(s: str, r: Request): bool = {
    val number = if (r.half == "basin") inBasin(s) else inJet(s)
    val changes = if (r.half == "basin") through(journaled(basinOf(s)), number) else intentsOf(jetOf(s))
    val decision = { ...r, number: number, allowed: granted(changes).contains(r.key),
      shown: if (r.status) applied.get(s).basin else 0 }
    all {
      or {
        r.status and decision.allowed,
        if (r.half == "basin") basinCurrent(s) else jetCurrent(s),
      },
      decided' = decided.union(Set(decision)),
      asking' = asking.exclude(Set(r)),
      basin' = basin, jet' = jet, answered' = answered, applied' = applied, waiting' = waiting,
      pushes' = pushes, happened' = happened,
    }
  }

  action catchUp(s: str, half: str): bool = all {
    if (half == "basin") not(basinCurrent(s)) else not(jetCurrent(s)),
    applied' = applied.setBy(s, a =>
      if (half == "basin") { ...a, basin: a.basin + 1 } else { ...a, jet: a.jet + 1 }),
    basin' = basin, jet' = jet, answered' = answered, decided' = decided, waiting' = waiting,
    pushes' = pushes, asking' = asking, happened' = happened,
  }

  // A server dies and restarts, having read both Timelines again. Nobody is told
  // what becomes of the changes it was asked for.
  action restart(s: str): bool = all {
    applied' = applied.set(s, { basin: basin.length(), jet: jet.length() }),
    waiting' = waiting.set(s, Set()),
    happened' = if (waiting.get(s) != Set()) happened.union(Set("forgot")) else happened,
    basin' = basin, jet' = jet, answered' = answered, decided' = decided, pushes' = pushes, asking' = asking,
  }

  action step = {
    nondet s = SERVERS.oneOf()
    nondet key = KEYS.oneOf()
    nondet grant = Set(true, false).oneOf()
    nondet half = HALVES.oneOf()
    nondet status = Set(true, false).oneOf()
    any {
      change(s, { key: key, grant: grant }),
      push(s),
      all { pushes != Set(), { nondet i = pushes.oneOf() any { accept(s, i), lose(i) } } },
      confirm(s),
      all { waiting.get(s) != Set(), { nondet n = waiting.get(s).oneOf() answer(s, n) } },
      request(half, status, key),
      all { asking != Set(), { nondet r = asking.oneOf() decide(s, r) } },
      catchUp(s, half),
      restart(s),
    }
  }

  // ----------------------------------------------------------------- invariants
  // The Jet's intents are the Basin's first ones, each once, in order.
  val jetFollows = intentsOf(jet) == through(journaled(basin), intentsOf(jet).length())
  val numbered = journaled(basin).indices().forall(i => journaled(basin)[i].number == i + 1)
  // Nothing takes effect in the Basin before the Jet's Timeline has it.
  val jetFirst = effective(basin) <= intentsOf(jet).length()
  // A change reported as made is in effect in both.
  val answersAreMade = answered.forall(n => n <= effective(basin) and n <= intentsOf(jet).length())
  // So requests sent afterwards all see it, wherever they go: a new key works, and
  // a revoked one does not, except for a status answered from before.
  val changesShow = decided.forall(r => r.number >= r.known or (r.status and r.allowed))
  // Such a status shows nothing written since its key was revoked.
  val nothingNewer = decided.forall(r => (r.status and r.allowed) implies
    granted(through(journaled(basin), effective(basin.slice(0, r.shown)))).contains(r.key))
  // One order of changes explains every decision.
  val oneOrder = decided.forall(r =>
    r.allowed == granted(through(journaled(basin), r.number)).contains(r.key))
  // No change is made twice, or undoes nothing.
  val changesAreValid = journaled(basin).indices().forall(n => {
    val c = journaled(basin)[n].change
    c.grant != granted(journaled(basin).slice(0, n)).contains(c.key)
  })
  val safety = and { jetFollows, numbered, jetFirst, answersAreMade, changesShow, nothingNewer, oneOrder, changesAreValid }

  // ----------------------------------------------------------------- witnesses
  val witness_revoked = not(decided.exists(r => r.known >= 2 and not(r.allowed)
    and granted(through(journaled(basin), r.known - 1)).contains(r.key)))
  val witness_halvesDisagree = not(effective(basin) < intentsOf(jet).length() and decided.exists(r =>
    r.half == "jet" and r.number > effective(basin)))
  val witness_statusFromBefore = not(decided.exists(r => r.status and r.number < r.known
    and not(granted(through(journaled(basin), r.known)).contains(r.key))))
  val witness_changedWhilePending = not(happened.contains("changedWhilePending") and effective(basin) >= 2)
  val witness_finishedForAnother = not(happened.contains("finishedForAnother") and happened.contains("forgot"))
  val witness_allMade = not(answered.size() >= 3)

  // ----------------------------------------------------------------- tests
  pure val GRANT: Change = { key: "k1", grant: true }
  pure val REVOKE: Change = { key: "k1", grant: false }

  // The Basin's leader dies after journaling; the next finishes the change.
  run takeoverTest =
    init
      .then(change("s1", GRANT))
      .then(restart("s1"))
      .then(catchUp("s2", "basin"))
      .then(push("s2"))
      .then(accept("s1", { number: 1, change: GRANT }))
      .then(all { assert(inJet("s1") == 1 and inJet("s2") == 0), catchUp("s2", "jet") })
      .then(confirm("s2"))
      .expect(effective(basin) == 1 and answered == Set())

  // One answer covers both of two changes pushed and confirmed together.
  run togetherTest =
    init
      .then(change("s1", GRANT))
      .then(change("s1", REVOKE))
      .then(push("s1"))
      .then(accept("s1", { number: 1, change: GRANT }))
      .then(accept("s1", { number: 2, change: REVOKE }))
      .then(confirm("s1"))
      .then(answer("s1", 2))
      .expect(answered == Set(2) and effective(basin) == 2 and intentsOf(jet).length() == 2)
}
