/**
 * Authorization changes: each an event of the Basin's Timeline, in effect for whatever is
 * decided after it.
 *
 * Docs: auth-protocol.md; diy/0zga/261223-api-keys.
 *
 * timeline.qnt and follower.qnt check how a server comes to publish an event, so here one
 * that has applied the whole Timeline just does, and may hear of it later: until then it
 * answers nobody. A server that is behind loses the race, or finds out when it probes.
 *
 * A change grants or revokes one key's only permission.
 */
module auth {
  pure val SERVERS = Set("s1", "s2")
  pure val KEYS = Set("k1", "k2")
  pure val LONGEST = 6   // Events at most

  type Change = { key: str, grant: bool }
  // A request by `key`, sent when `known` was the last Milestone at which its client could
  // know of a change; decided by what the first `at` events had made. A status is one
  // that a server that is behind may allow, and shows only what those events hold.
  type Request = { status: bool, key: str, known: int, at: int, allowed: bool }

  // Observable. An event without a change stands for everything else a Timeline holds.
  var timeline: List[Set[Change]]
  var answered: Set[int]       // the Milestones of changes reported as made
  var decided: Set[Request]
  // Private: how much of the Timeline each server has applied, the changes whose
  // administrators it must answer, and requests that no server has decided.
  var applied: str -> int
  var waiting: str -> Set[int]
  var asking: Set[Request]
  var happened: Set[str]

  // ----------------------------------------------------------------- helpers
  pure def largest(s: Set[int]): int = s.fold(0, (a, b) => if (b > a) b else a)
  // Who may do anything after these events.
  pure def granted(events: List[Set[Change]]): Set[str] = events.foldl(Set(), (a, e) =>
    a.union(e.filter(c => c.grant).map(c => c.key)).exclude(e.filter(c => not(c.grant)).map(c => c.key)))
  def after(m: int): Set[str] = granted(timeline.slice(0, m))
  def current(s: str): bool = applied.get(s) == timeline.length()

  action init = all {
    timeline' = [], answered' = Set(), decided' = Set(),
    applied' = SERVERS.mapBy(_ => 0), waiting' = SERVERS.mapBy(_ => Set()),
    asking' = Set(), happened' = Set(),
  }

  // ----------------------------------------------------------------- actions
  // An administrator asks for a change. One that grants what is granted fails, and so on.
  action change(s: str, c: Change): bool = all {
    current(s), timeline.length() < LONGEST,
    c.grant != after(applied.get(s)).contains(c.key),
    timeline' = timeline.append(Set(c)),
    waiting' = waiting.setBy(s, w => w.union(Set(timeline.length() + 1))),
    answered' = answered, decided' = decided, applied' = applied, asking' = asking, happened' = happened,
  }
  // Anything else that is journaled.
  action write(s: str): bool = all {
    current(s), timeline.length() < LONGEST,
    timeline' = timeline.append(Set()),
    applied' = applied.setBy(s, n => n + 1),
    answered' = answered, decided' = decided, waiting' = waiting, asking' = asking, happened' = happened,
  }
  // It hears that its event is published, or finds another's.
  action catchUp(s: str): bool = all {
    not(current(s)),
    applied' = applied.setBy(s, n => n + 1),
    timeline' = timeline, answered' = answered, decided' = decided, waiting' = waiting, asking' = asking,
    happened' = happened,
  }
  action answer(s: str, m: int): bool = all {
    waiting.get(s).contains(m),
    m <= applied.get(s),
    answered' = answered.union(Set(m)),
    waiting' = waiting.setBy(s, w => w.exclude(Set(m))),
    timeline' = timeline, decided' = decided, applied' = applied, asking' = asking, happened' = happened,
  }

  // A client sends a request, knowing of every change reported so far.
  action request(status: bool, key: str): bool = all {
    asking' = asking.union(Set({ status: status, key: key, known: largest(answered), at: 0, allowed: false })),
    timeline' = timeline, answered' = answered, decided' = decided, applied' = applied, waiting' = waiting,
    happened' = happened,
  }
  // Decide it once an event or a probe has shown that no server is ahead. A status that is
  // allowed may reuse an earlier probe, however late: it shows only what that found.
  action decide(s: str, r: Request): bool = {
    val decision = { ...r, at: applied.get(s), allowed: after(applied.get(s)).contains(r.key) }
    all {
      (r.status and decision.allowed) or current(s),
      decided' = decided.union(Set(decision)),
      asking' = asking.exclude(Set(r)),
      timeline' = timeline, answered' = answered, applied' = applied, waiting' = waiting, happened' = happened,
    }
  }
  // A server dies and restarts, having read the Timeline again. Nobody is told what becomes
  // of the changes it was asked for.
  action restart(s: str): bool = all {
    applied' = applied.set(s, timeline.length()),
    waiting' = waiting.set(s, Set()),
    happened' = if (waiting.get(s) != Set()) happened.union(Set("forgot")) else happened,
    timeline' = timeline, answered' = answered, decided' = decided, asking' = asking,
  }

  action step = {
    nondet s = SERVERS.oneOf()
    nondet key = KEYS.oneOf()
    nondet grant = Set(true, false).oneOf()
    nondet status = Set(true, false).oneOf()
    any {
      change(s, { key: key, grant: grant }),
      write(s),
      catchUp(s),
      all { waiting.get(s) != Set(), { nondet m = waiting.get(s).oneOf() answer(s, m) } },
      request(status, key),
      all { asking != Set(), { nondet r = asking.oneOf() decide(s, r) } },
      restart(s),
    }
  }

  // ----------------------------------------------------------------- invariants
  // Requests sent after a change was reported all see it, wherever they go: a new key
  // works, and a revoked one does not, except for a status answered from before.
  val changesShow = decided.forall(r => r.at >= r.known or (r.status and r.allowed))
  // One order of events explains every decision. So a status from before a key was revoked
  // shows nothing written since.
  val oneOrder = decided.forall(r => r.at <= timeline.length() and r.allowed == after(r.at).contains(r.key))
  // A change reported as made is there, and none is made twice, or undoes nothing.
  val changesAreValid = and {
    answered.forall(m => m <= timeline.length() and timeline[m - 1] != Set()),
    timeline.indices().forall(i => timeline[i].forall(c => c.grant != after(i).contains(c.key))),
  }
  val safety = and { changesShow, oneOrder, changesAreValid }

  // ----------------------------------------------------------------- witnesses
  val witness_revoked = not(decided.exists(r => not(r.allowed) and r.known >= 2 and after(r.known - 1).contains(r.key)))
  val witness_statusFromBefore = not(decided.exists(r => r.status and r.at < r.known
    and not(after(r.known).contains(r.key))))
  // One that nobody was told of, and that later requests are decided by.
  val witness_forgotten = not(happened.contains("forgot") and decided.exists(r => r.allowed and
    timeline.indices().exists(i => timeline[i] != Set() and i < r.at and not(answered.contains(i + 1)))))
  val witness_severalMade = not(answered.size() >= 3)
}
