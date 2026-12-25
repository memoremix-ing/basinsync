/**
 * That every event a Jet publishes ends up in one of its Flow's BulkOrders, however
 * quiet the Flow is, once servers stop failing.
 *
 * Docs: jet-timeline.md, "Backup"; diy/0zg8/261223-jet-deltaflow.
 *
 * jet.qnt checks that no step does anything wrong, which a Jet that does nothing
 * satisfies. This checks that enough happens: a `temporal` property, with TLC, in
 * every behaviour of a model small enough to visit all of it. Backups are left out,
 * since they only plan more. sweeps.qnt goes on from here.
 */
module orders {
  pure val SERVERS = Set("s1", "s2")
  pure val LONGEST = 5   // Events at most
  pure val TARGET = 3    // Unplanned events that make a BulkOrder due

  var ends: Set[int]      // each published delta's last Milestone
  var planned: Set[int]   // each planned BulkOrder's last Milestone
  var uploaded: Set[int]
  var up: Set[str]
  var leader: str         // whose Jet leads, or ""
  var aged: bool          // the leader has known its oldest unplanned event for an hour
  // Once this is set, no server fails, nor takes the lead from one that has it.
  var calm: bool

  // ----------------------------------------------------------------- helpers
  pure def last(ms: Set[int]): int = ms.fold(0, (a, m) => if (m > a) m else a)
  def published: int = last(ends)
  def pending: int = published - last(planned)
  def due: bool = aged or pending >= TARGET
  // A BulkOrder holds that Milestone, and nothing before it is missing.
  def held(m: int): bool = uploaded.exists(o => o >= m and planned.filter(p => p <= o).subseteq(uploaded))

  action init = all {
    ends' = Set(), planned' = Set(), uploaded' = Set(), up' = SERVERS, leader' = "s1", aged' = false, calm' = false,
  }
  action sameEvents = all { ends' = ends, planned' = planned, uploaded' = uploaded }
  action sameServers = all { up' = up, leader' = leader, calm' = calm }

  // ----------------------------------------------------------------- actions
  // A client appends a delta. None has to.
  action deliver(count: int): bool = all {
    leader != "",
    published + count <= LONGEST,
    ends' = ends.union(Set(published + count)),
    planned' = planned, uploaded' = uploaded, aged' = aged, sameServers,
  }

  action crash(s: str): bool = all {
    not(calm), up.contains(s),
    up' = up.exclude(Set(s)),
    leader' = if (leader == s) "" else leader,
    aged' = if (leader == s) false else aged,
    calm' = calm, sameEvents,
  }
  action restart(s: str): bool = all {
    not(up.contains(s)),
    up' = up.union(Set(s)),
    leader' = leader, aged' = aged, calm' = calm, sameEvents,
  }
  // A server leads if none does, or if it can't reach the one that does. It has only
  // just learned of the events there are.
  action takeOver(s: str): bool = all {
    up.contains(s), leader != s,
    leader == "" or not(calm),
    leader' = s,
    aged' = false,
    up' = up, calm' = calm, sameEvents,
  }
  action settle: bool = all {
    not(calm),
    calm' = true,
    up' = up, leader' = leader, aged' = aged, sameEvents,
  }

  action age: bool = all {
    leader != "", pending > 0, not(aged),
    aged' = true,
    sameEvents, sameServers,
  }
  // The next BulkOrder ends with any later delta, and waits for those before it.
  action plan(through: int): bool = all {
    leader != "", due,
    planned == uploaded,
    ends.contains(through), through > last(planned),
    planned' = planned.union(Set(through)),
    aged' = false,
    ends' = ends, uploaded' = uploaded, sameServers,
  }
  // Whichever server planned it.
  action upload: bool = all {
    leader != "", planned != uploaded,
    uploaded' = planned,
    ends' = ends, planned' = planned, aged' = aged, sameServers,
  }

  action step = any {
    nondet count = 1.to(2).oneOf()
    deliver(count),
    nondet s = SERVERS.oneOf()
    crash(s),
    nondet s = SERVERS.oneOf()
    restart(s),
    nondet s = SERVERS.oneOf()
    takeOver(s),
    settle,
    age,
    nondet through = 1.to(LONGEST).oneOf()
    plan(through),
    upload,
  }

  // -------------------------------------------------------------- properties
  val safety = and {
    uploaded.subseteq(planned), planned.subseteq(ends), up.contains(leader) or leader == "",
  }

  // One server comes back if all are down, and one that is up leads if none does.
  action revive: bool = { nondet s = SERVERS.oneOf() all { up == Set(), restart(s) } }
  action succeed: bool = { nondet s = SERVERS.oneOf() all { leader == "", takeOver(s) } }
  action planAny: bool = { nondet through = 1.to(LONGEST).oneOf() plan(through) }

  // Failures end, and a server does what it can go on doing.
  temporal fair = {
    val state = (ends, planned, uploaded, up, leader, aged, calm)
    and {
      weakFair(settle, state), weakFair(revive, state), weakFair(succeed, state),
      weakFair(age, state), weakFair(planAny, state), weakFair(upload, state),
    }
  }
  temporal live_ordered = fair implies
    1.to(LONGEST).forall(m => always(published >= m implies eventually(held(m))))

  // ------------------------------------------- witnesses, each reachable
  val witness_quiet = not(uploaded == Set(1) and published == 1)
  val witness_resumed = not(leader == "s2" and planned != uploaded)
  val witness_last = not(held(LONGEST))
}
