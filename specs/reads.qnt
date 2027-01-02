/**
 * Reading a Flow from any server: links to its BulkOrders, and what no backup
 * covers from the server's own disk.
 *
 * Docs: flow-reads.md; diy/0zgb/261223-flow-reads.
 *
 * deltaflow.qnt checks how BulkOrders come to be planned and uploaded, and follower.qnt
 * how servers come to agree on one Timeline, so here a server that has applied all
 * of it just appends. There is one Flow, and one reader with one key, who asks again
 * wherever it was cut off. A Flow's event is named by the Milestone of the Basin's
 * event that appends it.
 */
module reads {
  pure val SERVERS = Set("s1", "s2")
  pure val LONGEST = 14 // Events at most in the Timeline

  type Event =
    | Append         // an event of the Flow
    | Allow(bool)    // whether the reader's key may read it
    | Plan(int)      // a BulkOrder of the Flow's events up to this one
    | Complete(int)  // the ETag of this BulkOrder, counted from one
    | Backup(int)    // which covers this many of the Basin's events
  type Order = { highest: int, complete: bool }
  // What the Basin's events so far say: its rows, with those of keys and grants.
  type State = { at: int, flow: List[int], allowed: bool, orders: List[Order], backup: int }
  // `recent` is what its own disk has of the Flow, and `base` how many of the Basin's
  // events the backup covers that it was recovered from.
  type Server = { applied: int, recent: Set[int], base: int }
  type Read = { open: bool, server: str, after: int, through: int, tail: bool, asked: int, probed: int }
  // Made from the first `at` of the Basin's events, for a request that arrived when
  // there were `asked`. `link` is a BulkOrder, or 0.
  type Reply = { at: int, asked: int, after: int, through: int, tail: bool, events: List[int], link: int, end: str }

  // Observable.
  var timeline: List[Event]
  var uploaded: Set[int]
  var replies: Set[Reply]
  var first: int       // where the reader first began
  var got: List[int]   // what it has been given since
  // Private.
  var servers: str -> Server
  var read: Read
  var happened: Set[str]

  // ----------------------------------------------------------------- helpers
  pure def follow(s: State, e: Event): State = {
    val at = s.at + 1
    match e {
      | Append => { ...s, at: at, flow: s.flow.append(at) }
      | Allow(yes) => { ...s, at: at, allowed: yes }
      | Plan(highest) => { ...s, at: at, orders: s.orders.append({ highest: highest, complete: false }) }
      | Complete(n) => { ...s, at: at, orders: s.orders.replaceAt(n - 1, { ...s.orders[n - 1], complete: true }) }
      | Backup(through) => { ...s, at: at, backup: through }
    }
  }
  pure def stateOf(events: List[Event]): State =
    events.foldl({ at: 0, flow: [], allowed: false, orders: [], backup: 0 }, follow)
  pure def min(a: int, b: int): int = if (a < b) a else b
  // How many of the Flow's events are among the Basin's first `through`.
  pure def upTo(s: State, through: int): int = s.flow.select(e => e <= through).length()
  pure def planned(s: State): int = if (s.orders == []) 0 else s.orders[s.orders.length() - 1].highest
  // The BulkOrder with the Flow's event after `after`, or 0.
  pure def covering(s: State, after: int): int =
    s.orders.foldl({ n: 0, found: 0 }, (a, o) =>
      { n: a.n + 1, found: if (a.found == 0 and o.highest > after) a.n + 1 else a.found }).found
  pure def linkable(s: State, after: int): int = {
    val n = covering(s, after)
    if (n > 0 and s.orders[n - 1].complete) n else 0
  }
  // Consecutive events after `after` that a server's disk has.
  pure def onDisk(s: State, recent: Set[int], after: int): List[int] =
    s.flow.slice(after, s.flow.length()).foldl({ events: [], on: true }, (a, e) =>
      if (a.on and recent.contains(e)) { ...a, events: a.events.append(e) } else { ...a, on: false }).events

  def stateAt(n: int): State = stateOf(timeline.slice(0, n))
  def seen(s: str): State = stateAt(servers.get(s).applied)
  def current(s: str): bool = servers.get(s).applied == timeline.length()
  // Recovered from a backup, and past the event that makes it one.
  def ready(s: str): bool = seen(s).backup >= servers.get(s).base

  pure def apply(server: Server, e: Event): Server = {
    val at = server.applied + 1
    match e {
      | Append => { ...server, applied: at, recent: server.recent.union(Set(at)) }
      | Backup(through) => { ...server, applied: at, recent: server.recent.filter(e2 => e2 > through) }
      | _ => { ...server, applied: at }
    }
  }

  action init = {
    nondet after = 0.to(2).oneOf()
    all {
      timeline' = [], uploaded' = Set(), replies' = Set(), first' = after, got' = [],
      servers' = SERVERS.mapBy(_ => { applied: 0, recent: Set(), base: 0 }),
      read' = { open: false, server: "s1", after: after, through: 0, tail: false, asked: 0, probed: -1 },
      happened' = Set(),
    }
  }

  // ----------------------------------------------------------------- actions
  action journal(s: str, e: Event): bool = all {
    current(s),
    ready(s),
    timeline.length() < LONGEST,
    timeline' = timeline.append(e),
    servers' = servers.setBy(s, server => apply(server, e)),
    uploaded' = uploaded, replies' = replies, first' = first, got' = got, read' = read, happened' = happened,
  }
  action plan(s: str, highest: int): bool = all {
    highest > planned(seen(s)),
    highest <= seen(s).flow.length(),
    journal(s, Plan(highest)),
  }
  action upload(n: int): bool = all {
    n <= stateAt(timeline.length()).orders.length(),
    not(uploaded.contains(n)),
    uploaded' = uploaded.union(Set(n)),
    timeline' = timeline, replies' = replies, first' = first, got' = got, servers' = servers, read' = read,
    happened' = happened,
  }
  action complete(s: str, n: int): bool = all {
    uploaded.contains(n),
    n <= seen(s).orders.length(),
    not(seen(s).orders[n - 1].complete),
    journal(s, Complete(n)),
  }
  action backUp(s: str, through: int): bool = all {
    through > seen(s).backup,
    through <= servers.get(s).applied,
    seen(s).orders.select(o => not(o.complete)) == [],
    planned(seen(s)) >= upTo(seen(s), through),
    journal(s, Backup(through)),
  }

  action catchUp(s: str): bool = all {
    not(current(s)),
    servers' = servers.setBy(s, server => apply(server, timeline[server.applied])),
    timeline' = timeline, uploaded' = uploaded, replies' = replies, first' = first, got' = got, read' = read,
    happened' = happened,
  }
  // A server dies, or falls too far behind, and begins again from the last backup.
  // Its disk then has nothing. Its reader has to ask again.
  action recover(s: str): bool = {
    val backup = stateAt(timeline.length()).backup
    all {
      servers' = servers.set(s, { applied: backup, recent: Set(), base: backup }),
      read' = if (read.server == s) { ...read, open: false } else read,
      happened' = if (backup > 0) happened.union(Set("recovered")) else happened,
      timeline' = timeline, uploaded' = uploaded, replies' = replies, first' = first, got' = got,
    }
  }

  // `through` is 0 for every event.
  action ask(s: str, through: int, waits: bool): bool = all {
    not(read.open),
    through == 0 or through >= read.after,
    read' = { ...read, open: true, server: s, through: through, tail: waits, asked: timeline.length(), probed: -1 },
    happened' = if (got != [] and read.server != s) happened.union(Set("moved")) else happened,
    timeline' = timeline, uploaded' = uploaded, replies' = replies, first' = first, got' = got, servers' = servers,
  }
  // The reader's server learns that nothing comes after what it has applied.
  action probe: bool = all {
    read.open,
    read.probed < 0,
    current(read.server),
    read' = { ...read, probed: servers.get(read.server).applied },
    timeline' = timeline, uploaded' = uploaded, replies' = replies, first' = first, got' = got, servers' = servers,
    happened' = happened,
  }

  action say(events: List[int], link: int, end: str): bool = {
    val after = read.after + events.length()
    // Its last event was wanted, so this ends it too.
    val reached = read.through > 0 and after == read.through and end == ""
    all {
      replies' = replies.union(Set({ at: servers.get(read.server).applied, asked: read.asked, after: read.after,
        through: read.through, tail: read.tail, events: events, link: link, end: if (reached) "through" else end })),
      got' = got.concat(events),
      read' = { ...read, open: end == "" and not(reached), after: after },
      timeline' = timeline, uploaded' = uploaded, first' = first, servers' = servers,
    }
  }
  // Up to `most` events, linked to if they can be.
  action give(most: int): bool = {
    val s = read.server
    val state = seen(s)
    val n = linkable(state, read.after)
    val there = if (n > 0) state.flow.slice(read.after, state.orders[n - 1].highest)
      else onDisk(state, servers.get(s).recent, read.after)
    val wanted = if (read.through > 0) min(most, read.through - read.after) else most
    val events = there.slice(0, min(wanted, there.length()))
    all {
      read.open,
      ready(s),
      state.allowed,
      state.flow.length() > read.after,
      events != [],
      say(events, n, ""),
      happened' = if (n > 1 and read.after > state.orders[n - 2].highest) happened.union(Set("midway")) else happened,
    }
  }
  action refuse: bool = all {
    read.open,
    read.probed >= 0,
    not(seen(read.server).allowed),
    say([], 0, "forbidden"),
    happened' = happened,
  }
  action finish: bool = {
    val state = seen(read.server)
    all {
      read.open,
      read.probed >= 0,
      state.allowed,
      state.flow.length() <= read.after,
      state.flow.length() < read.after or not(read.tail),
      say([], 0, if (state.flow.length() < read.after) "conflict" else "done"),
      happened' = happened,
    }
  }

  action step = {
    nondet s = SERVERS.oneOf()
    nondet yes = Set(true, true, false).oneOf()
    nondet n = 1.to(4).oneOf()
    nondet back = 0.to(3).oneOf()
    nondet through = 0.to(5).oneOf()
    any {
      journal(s, Append),
      all { yes != seen(s).allowed, journal(s, Allow(yes)) },
      plan(s, seen(s).flow.length() - back),
      upload(n),
      complete(s, n),
      backUp(s, servers.get(s).applied - back),
      catchUp(s),
      recover(s),
      ask(s, through, yes),
      probe,
      give(n),
      refuse,
      finish,
    }
  }

  // ----------------------------------------------------------------- invariants
  def flow: List[int] = stateAt(timeline.length()).flow
  // The reader has the Flow's events, each once, in order, whoever it asked.
  val gapless = got != [] implies
    first + got.length() <= flow.length() and got == flow.slice(first, first + got.length())
  // It is never past what it asked for.
  val wanted = replies.forall(r => r.through > 0 implies r.after + r.events.length() <= r.through)
  // Events and the grant that shows them are of one prefix, so none that was
  // written while the grant was gone is shown by it.
  val granted = replies.forall(r => r.events != [] implies and {
    stateAt(r.at).allowed,
    r.after + r.events.length() <= stateAt(r.at).flow.length(),
  })
  // A link's object is there, and has those events.
  val linked = replies.forall(r => r.link > 0 implies and {
    uploaded.contains(r.link),
    r.after + r.events.length() <= stateAt(r.at).orders[r.link - 1].highest,
    r.link > 1 implies r.after >= stateAt(r.at).orders[r.link - 2].highest,
  })
  // What isn't given is no older than the request.
  val fresh = replies.forall(r => Set("forbidden", "conflict", "done").contains(r.end) implies r.at >= r.asked)
  val ends = replies.forall(r => {
    val state = stateAt(r.at)
    and {
      r.end == "forbidden" implies not(state.allowed),
      r.end == "conflict" implies r.after > state.flow.length(),
      r.end == "done" implies not(r.tail) and r.after == state.flow.length(),
    }
  })
  // A server has whatever it can't link to, so it never needs the bucket.
  val served = SERVERS.forall(s => ready(s) implies {
    val state = seen(s)
    state.flow.indices().forall(i =>
      linkable(state, i) > 0 or servers.get(s).recent.contains(state.flow[i]))
  })
  val safety = and { gapless, wanted, granted, linked, fresh, ends, served }

  // ----------------------------------------------------------------- witnesses
  val witness_linkThenDisk = not(replies.exists(r => r.link > 0) and
    replies.exists(r => r.link == 0 and r.events != [] and r.after > 0 and stateAt(r.at).backup > 0))
  val witness_midway = not(happened.contains("midway"))
  val witness_diskOverPlanned = not(replies.exists(r => r.events != [] and r.link == 0
    and covering(stateAt(r.at), r.after) > 0))
  val witness_moved = not(happened.contains("moved") and got.length() >= 4)
  val witness_behind = not(replies.exists(r => r.events != [] and r.at < r.asked and not(stateAt(r.asked).allowed)))
  val witness_cutOff = not(got != [] and replies.exists(r => r.end == "forbidden" and r.tail and r.after > first))
  val witness_conflict = not(replies.exists(r => r.end == "conflict"))
  val witness_done = not(replies.exists(r => r.end == "done" and r.after > first))
  val witness_through = not(replies.exists(r => r.end == "through" and r.tail and r.events.length() > 1))
  val witness_recovered = not(happened.contains("recovered") and got.length() >= 3
    and SERVERS.forall(s => servers.get(s).base > 0 and ready(s)))
}
