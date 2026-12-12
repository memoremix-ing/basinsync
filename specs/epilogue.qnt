/**
 * One sequence of conditionally written objects: an Epilogue shared by racing
 * servers. The Basin Timeline writes its events by the same rules.
 *
 * Docs: epilogue-protocol.md; glossary/conditional-write.md,
 * conditional-read.md, tombstone.md, epilogue-compaction.md; diy/0zg0.
 *
 * Positions are Viewpoints. A create is `PutObject` with `If-None-Match: *`:
 * it stores the entry if the position is absent, and otherwise fails with 412
 * and stores nothing. A zero-byte object at a position is an operator's
 * invalid entry, which halts a server that reads it; operators place none
 * here. `bucket`, `up`, `expected` and `reply` are the observable state of
 * spec-interface.md.
 */
module epilogue {
  pure val SERVERS = Set("s1", "s2")
  pure val BODIES = Set("x", "y")
  pure val VIEWPOINTS = 0.to(2)
  pure val END = 3

  type Entry = { kind: str, body: str }
  type Write = { phase: str, vp: int, body: str }
  type Reply = { server: str, status: int, viewpoint: int }

  pure val ABSENT: Entry = { kind: "absent", body: "" }
  pure val NONE: Write = { phase: "idle", vp: -1, body: "" }

  // Observable.
  var bucket: int -> Entry
  var up: str -> bool
  var expected: str -> int
  var reply: Reply
  // Private: each server's write, every 201 sent, entries a recovering server
  // has materialized, and events for witnesses.
  var write: str -> Write
  var acks: Set[{ vp: int, body: str, server: str }]
  var recovered: Set[{ vp: int, body: str }]
  var events: Set[str]

  pure def published(e: Entry): bool = e.kind == "data" or e.kind == "tombstone"
  pure def tailOf(b: int -> Entry): int =
    VIEWPOINTS.fold(0, (a, v) => if (published(b.get(v)) and v + 1 > a) v + 1 else a)

  action init = all {
    bucket' = VIEWPOINTS.mapBy(_ => ABSENT),
    up' = SERVERS.mapBy(_ => true),
    expected' = SERVERS.mapBy(_ => 0),
    reply' = { server: "", status: 0, viewpoint: 0 },
    write' = SERVERS.mapBy(_ => NONE),
    acks' = Set(),
    recovered' = Set(),
    events' = Set(),
  }

  action sameServers = all { up' = up, expected' = expected, reply' = reply, write' = write, acks' = acks }

  action accepted(s: str, w: Write): bool = all {
    write' = write.set(s, NONE),
    expected' = expected.set(s, w.vp + 1),
    reply' = { server: s, status: 201, viewpoint: w.vp },
    acks' = acks.union(Set({ vp: w.vp, body: w.body, server: s })),
    up' = up,
  }

  // Another writer won: 503 `stopped`, then exit.
  action lost(s: str): bool = all {
    write' = write.set(s, NONE),
    up' = up.set(s, false),
    expected' = expected.set(s, 0),
    reply' = { server: s, status: 503, viewpoint: 0 },
    acks' = acks,
  }

  action submit(s: str, vp: int, body: str, valid: bool): bool = all {
    up.get(s),
    // Content (422) is answered even while a write is in progress, and precedes
    // the Viewpoint (409); neither advances.
    valid implies write.get(s).phase == "idle",
    if (not(valid)) all {
      reply' = { server: s, status: 422, viewpoint: 0 }, write' = write,
    } else if (vp != expected.get(s)) all {
      reply' = { server: s, status: 409, viewpoint: expected.get(s) }, write' = write,
    } else all {
      reply' = reply, write' = write.set(s, { phase: "new", vp: vp, body: body }),
    },
    bucket' = bucket,
    up' = up, expected' = expected, acks' = acks, recovered' = recovered,
    events' = if (valid and vp != expected.get(s)) events.union(Set("conflict")) else events,
  }

  // PUT If-None-Match: *. 412 means another writer won.
  action putNew(s: str): bool = {
    val w = write.get(s)
    all {
      w.phase == "new",
      if (bucket.get(w.vp).kind == "absent") all {
        bucket' = bucket.set(w.vp, { kind: "data", body: w.body }),
        accepted(s, w),
        events' = events,
      } else all {
        bucket' = bucket,
        lost(s),
        events' = events.union(Set("raceLost")),
      },
      recovered' = recovered,
    }
  }

  action crash(s: str): bool = all {
    up.get(s),
    up' = up.set(s, false), expected' = expected.set(s, 0), write' = write.set(s, NONE),
    reply' = reply, acks' = acks,
    bucket' = bucket, recovered' = recovered, events' = events,
  }

  // Recover the published prefix and serve from its tail.
  action restart(s: str): bool = {
    val t = tailOf(bucket)
    all {
      not(up.get(s)),
      up' = up.set(s, true), expected' = expected.set(s, t),
      recovered' = recovered.union(VIEWPOINTS.filter(v => bucket.get(v).kind == "data")
        .map(v => { vp: v, body: bucket.get(v).body })),
      events' = if (t > 0) events.union(Set("recovered")) else events,
      write' = write, bucket' = bucket, reply' = reply, acks' = acks,
    }
  }

  // Epilogue compaction replaces the oldest marker, below a retained one.
  action compact(vp: int): bool = all {
    bucket.get(vp).kind == "data",
    VIEWPOINTS.forall(v => v < vp implies bucket.get(v).kind == "tombstone"),
    VIEWPOINTS.exists(v => v > vp and bucket.get(v).kind == "data"),
    bucket' = bucket.set(vp, { kind: "tombstone", body: "" }),
    sameServers, recovered' = recovered, events' = events.union(Set("compacted")),
  }

  action step = any {
    nondet s = SERVERS.oneOf()
    nondet vp = VIEWPOINTS.oneOf()
    nondet body = BODIES.oneOf()
    nondet valid = Set(true, false).oneOf()
    submit(s, vp, body, valid),
    nondet s = SERVERS.oneOf()
    putNew(s),
    nondet s = SERVERS.oneOf()
    crash(s),
    nondet s = SERVERS.oneOf()
    restart(s),
    nondet vp = VIEWPOINTS.oneOf()
    compact(vp),
  }

  // ------------------------------------------------------------- invariants
  // An acknowledged commit stays published with its own bytes, or a tombstone.
  val ackedPublished = acks.forall(a => {
    val e = bucket.get(a.vp)
    e.kind == "tombstone" or (e.kind == "data" and e.body == a.body)
  })
  // First writer wins: one acknowledgement per position.
  val oneWinner = acks.forall(a => acks.forall(b => a.vp == b.vp implies a == b))
  val gapless = VIEWPOINTS.forall(v => v < tailOf(bucket) implies published(bucket.get(v)))
  val tombstonesLead = VIEWPOINTS.forall(v => VIEWPOINTS.forall(u =>
    (u < v and bucket.get(v).kind == "tombstone") implies bucket.get(u).kind == "tombstone"))
  // Compaction never replaces the latest entry.
  val latestRetained = VIEWPOINTS.forall(v => v == tailOf(bucket) - 1 implies bucket.get(v).kind == "data")
  // A running server never expects a Viewpoint past the published tail, and
  // writes only at the one it expects.
  val nextPublished = SERVERS.forall(s => up.get(s) implies expected.get(s) <= tailOf(bucket))
  val writesAtNext = SERVERS.forall(s => write.get(s).phase == "new" implies write.get(s).vp == expected.get(s))
  val conflictNamesNext = reply.status == 409 implies reply.viewpoint <= tailOf(bucket)
  val downIdle = SERVERS.forall(s => not(up.get(s)) implies
    (write.get(s).phase == "idle" and expected.get(s) == 0))
  // Bytes a server materialized are never replaced, except by a tombstone.
  val recoveredNeverReplaced = recovered.forall(r =>
    bucket.get(r.vp).kind == "tombstone" or bucket.get(r.vp).body == r.body)

  val safety = and {
    ackedPublished, oneWinner, gapless, tombstonesLead, latestRetained, nextPublished, writesAtNext,
    conflictNamesNext, downIdle, recoveredNeverReplaced,
  }

  // ------------------------------------------- witnesses, each reachable
  val witness_conflict = not(events.contains("conflict"))
  val witness_raceLost = not(events.contains("raceLost"))
  val witness_recovered = not(events.contains("recovered"))
  val witness_compacted = not(events.contains("compacted"))
  val witness_twoWriters = not(acks.exists(a => acks.exists(b => a.server != b.server)))
  val witness_full = tailOf(bucket) < END

  // Two servers race for Viewpoint 0: the first create wins, the second stops.
  run raceTest = init
    .then(submit("s1", 0, "x", true)).then(submit("s2", 0, "y", true))
    .then(putNew("s1")).then(putNew("s2"))
    .expect(safety and not(up.get("s2")) and reply.status == 503 and bucket.get(0).body == "x")
  // The loser restarts at the winner's tail and commits after it.
  run recoverTest = init
    .then(submit("s1", 0, "x", true)).then(submit("s2", 0, "y", true))
    .then(putNew("s1")).then(putNew("s2")).then(restart("s2"))
    .expect(expected.get("s2") == 1)
    .then(submit("s2", 1, "y", true)).then(putNew("s2"))
    .expect(safety and reply.status == 201 and tailOf(bucket) == 2)
}
