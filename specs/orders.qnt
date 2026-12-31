/**
 * That every event a client had published ends up in BulkOrders, however quiet the Basin
 * is, once servers stop failing, and that servers then go quiet too: planning and
 * completing BulkOrders is journaled in events that need BulkOrders themselves.
 *
 * Docs: deltaflow-protocol.md, "BulkOrders"; basin-backup.md, "BulkOrders of the Basin".
 *
 * deltaflow.qnt checks that no step does anything wrong, which a server that does nothing
 * satisfies. This checks that enough happens: `temporal` properties, with TLC, in every
 * behaviour of a model small enough to visit all of it. Every client event is in the one
 * Flow. BulkOrders planned for their size only come sooner, so they are left out.
 */
module orders {
  pure val SERVERS = Set("s1", "s2")
  pure val CLIENTS = 2    // events at most
  pure val FAILURES = 2
  pure val LONGEST = 30   // Milestones: more than all of this can take

  // The last Milestone that BulkOrders, planned or stored, have.
  type Orders = { planned: int, stored: int }

  var latest: int         // the Basin's Milestone
  var clients: Set[int]   // those of client events, which alone are activity
  var basin: Orders
  var flow: Orders        // counted in the Basin's Milestones too
  var covered: int        // by the last backup
  var backups: bool       // whether servers make any
  var up: Set[str]
  var leader: str         // or ""
  // What the leader remembers: the Milestone its backup is to cover, or 0, and whether it
  // has known the first activity after the Basin's last BulkOrder for long enough.
  var backing: int
  var aged: bool
  var failures: int

  // ----------------------------------------------------------------- helpers
  def activity: int = clients.fold(0, (a, m) => if (m > a) m else a)
  def waiting: bool = basin.planned != basin.stored or flow.planned != flow.stored
  // Whether a backup has the BulkOrders it needs: the Basin's end exactly there.
  def ready: bool = basin.stored == backing and flow.stored >= backing

  action init = all {
    latest' = 0, clients' = Set(), basin' = { planned: 0, stored: 0 }, flow' = { planned: 0, stored: 0 },
    covered' = 0, nondet b = Set(true, false).oneOf() backups' = b,
    up' = SERVERS, leader' = "s1", backing' = 0, aged' = false, failures' = 0,
  }
  action sameOrders = all { basin' = basin, flow' = flow, covered' = covered }
  action sameServers = all { up' = up, leader' = leader, failures' = failures, backups' = backups }
  action sameWork = all { backing' = backing, aged' = aged }
  action sameEvents = all { latest' = latest, clients' = clients }
  // The leader journals something of its own.
  action journal = all { leader != "", latest < LONGEST, latest' = latest + 1, clients' = clients }

  // ----------------------------------------------------------------- actions
  // A client appends an event. None has to.
  action deliver: bool = all {
    leader != "", clients.size() < CLIENTS, latest < LONGEST,
    latest' = latest + 1,
    clients' = clients.union(Set(latest + 1)),
    sameOrders, sameServers, sameWork,
  }

  action crash(s: str): bool = all {
    failures < FAILURES, up.contains(s),
    failures' = failures + 1,
    up' = up.exclude(Set(s)),
    leader' = if (leader == s) "" else leader,
    backing' = if (leader == s) 0 else backing,
    aged' = if (leader == s) false else aged,
    backups' = backups, sameEvents, sameOrders,
  }
  action restart(s: str): bool = all {
    not(up.contains(s)),
    up' = up.union(Set(s)),
    leader' = leader, failures' = failures, backups' = backups, sameEvents, sameOrders, sameWork,
  }
  // A server leads if none does, or if it can't reach the one that does. It has only just
  // learned of the events there are.
  action takeOver(s: str): bool = all {
    up.contains(s), leader != s,
    leader == "" or failures < FAILURES,
    failures' = if (leader == "") failures else failures + 1,
    leader' = s, backing' = 0, aged' = false,
    up' = up, backups' = backups, sameEvents, sameOrders,
  }

  action age: bool = all {
    leader != "", activity > basin.planned, not(aged),
    aged' = true,
    backing' = backing, sameEvents, sameOrders, sameServers,
  }
  action begin: bool = all {
    leader != "", backups, backing == 0, activity > covered,
    backing' = latest,
    aged' = aged, sameEvents, sameOrders, sameServers,
  }
  // One event plans the BulkOrders of both, up to what is published before it.
  action plan: bool = all {
    not(waiting),
    or {
      backing > 0 and not(ready),
      backing == 0 and aged,
    },
    journal,
    if (backing > 0) all {
      basin' = { ...basin, planned: backing }, flow' = { ...flow, planned: backing },
    } else all {
      basin' = { ...basin, planned: latest }, flow' = flow,
    },
    aged' = false, backing' = backing, covered' = covered, sameServers,
  }
  // Upload them, whichever server planned them, and record that.
  action store: bool = all {
    waiting,
    journal,
    basin' = { ...basin, stored: basin.planned }, flow' = { ...flow, stored: flow.planned },
    covered' = covered, sameServers, sameWork,
  }
  action backup: bool = all {
    backing > 0, ready,
    journal,
    covered' = backing, backing' = 0,
    aged' = aged, basin' = basin, flow' = flow, sameServers,
  }

  action step = any {
    deliver,
    nondet s = SERVERS.oneOf()
    crash(s),
    nondet s = SERVERS.oneOf()
    restart(s),
    nondet s = SERVERS.oneOf()
    takeOver(s),
    age, begin, plan, store, backup,
  }

  // -------------------------------------------------------------- properties
  val safety = and {
    basin.stored <= basin.planned, basin.planned <= latest,
    flow.stored <= flow.planned, flow.planned <= latest,
    covered <= basin.stored, covered <= flow.stored,
    latest < LONGEST,
    up.contains(leader) or leader == "",
  }

  // One server comes back if all are down, and one that is up leads if none does.
  action revive: bool = { nondet s = SERVERS.oneOf() all { up == Set(), restart(s) } }
  action succeed: bool = { nondet s = SERVERS.oneOf() all { leader == "", takeOver(s) } }

  // A server does what it can go on doing.
  temporal fair = {
    val state = (latest, clients, basin, flow, covered, backups, up, leader, backing, aged, failures)
    and {
      weakFair(revive, state), weakFair(succeed, state), weakFair(age, state), weakFair(begin, state),
      weakFair(plan, state), weakFair(store, state), weakFair(backup, state),
    }
  }
  // With backups or without, the Basin's BulkOrders get every client event: they never lose
  // one, so it is enough that they catch up again and again.
  temporal live_archived = fair implies always(eventually(basin.stored >= activity))
  // Only a backup, or size, needs the Flow's.
  temporal live_backedUp = (fair and backups) implies
    always(eventually(flow.stored >= activity and covered >= activity))
  // Nothing goes on once clients have stopped.
  temporal live_quiet = fair implies
    eventually(always(not(waiting) and activity <= basin.planned and backing == 0))

  // ------------------------------------------- witnesses, each reachable
  val witness_quiet = not(not(backups) and clients.size() == 1 and basin.stored >= 1 and latest > basin.stored)
  val witness_resumed = not(leader == "s2" and waiting)
  val witness_backedUp = not(covered > 0 and activity <= covered)
  val witness_all = not(clients.size() == CLIENTS and basin.stored >= activity and failures == FAILURES)
}
