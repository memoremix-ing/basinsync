/**
 * One sequence of conditionally written objects: an Epilogue shared by racing
 * servers. The Basin Timeline writes its events by the same rules.
 *
 * Docs: epilogue-protocol.md; glossary/conditional-write.md,
 * conditional-read.md, empty-sentinel.md, margin.md, tombstone.md,
 * epilogue-compaction.md; diy/0zg0.
 *
 * Positions are Viewpoints. An ETag is an integer, EMPTY for the bucket's
 * empty-reference ETag. A PUT returns a fresh ETag, or `collide`s with EMPTY
 * while its margin is below MAX_MARGIN. RETRY_LIMIT is
 * BASINSYNC_MARGIN_RETRY_LIMIT, kept below MAX_MARGIN so that spending it is
 * reachable. `store` holds what S3 holds; `bucket`, `up`, `expected` and
 * `reply` are the observable state of spec-interface.md.
 */
module epilogue {
  pure val SERVERS = Set("s1", "s2")
  pure val BODIES = Set("x", "y")
  pure val VIEWPOINTS = 0.to(2)
  pure val END = 3
  pure val MAX_MARGIN = 2
  pure val RETRY_LIMIT = 1
  pure val EMPTY = 0

  type Object = { kind: str, body: str, etag: int, margin: int }
  // `tries`: margin retries of this publication, or PUTs of this republication.
  type Write = { phase: str, vp: int, body: str, margin: int, tries: int }
  type Entry = { kind: str, body: str, pending: bool }
  type Reply = { server: str, status: int, viewpoint: int }

  pure val ABSENT: Object = { kind: "absent", body: "", etag: -1, margin: 0 }
  pure val NONE: Write = { phase: "idle", vp: -1, body: "", margin: 0, tries: 0 }

  // Observable.
  var bucket: int -> Entry
  var up: str -> bool
  var expected: str -> int
  var reply: Reply
  // Private: exact objects, each server's write, the ETag supply, every 201
  // sent, entries a recovering server has materialized, and counters.
  var store: int -> Object
  var write: str -> Write
  var etags: int
  var acks: Set[{ vp: int, body: str, server: str }]
  var recovered: Set[{ vp: int, body: str }]
  // Positions whose republication a running server gave up on: its own next
  // publication there may replace the entry in progress.
  var abandoned: Set[(str, int)]
  var events: Set[str]

  pure def published(o: Object): bool = o.kind == "data" or o.kind == "tombstone"
  pure def tailOf(st: int -> Object): int =
    VIEWPOINTS.fold(0, (a, v) => if (published(st.get(v)) and v + 1 > a) v + 1 else a)
  pure def entry(o: Object): Entry =
    { kind: o.kind, body: o.body, pending: o.kind == "data" and o.etag == EMPTY }

  action stores(st: int -> Object): bool = all {
    store' = st,
    bucket' = VIEWPOINTS.mapBy(v => entry(st.get(v))),
  }

  action init = all {
    stores(VIEWPOINTS.mapBy(_ => ABSENT)),
    up' = SERVERS.mapBy(_ => true),
    expected' = SERVERS.mapBy(_ => 0),
    reply' = { server: "", status: 0, viewpoint: 0 },
    write' = SERVERS.mapBy(_ => NONE),
    etags' = 1,
    acks' = Set(),
    recovered' = Set(),
    abandoned' = Set(),
    events' = Set(),
  }

  action sameServers = all { up' = up, expected' = expected, reply' = reply, write' = write, acks' = acks }

  // S3 accepted the bytes. Acknowledge only if the ETag postcondition holds;
  // otherwise retry the margin, or fail the publication once the limit is
  // spent, leaving the entry in progress, and stop like any failed publication.
  action accepted(s: str, w: Write, etag: int): bool =
    if (etag == EMPTY and w.tries == RETRY_LIMIT) all {
      write' = write.set(s, NONE),
      up' = up.set(s, false),
      expected' = expected.set(s, 0),
      reply' = { server: s, status: 503, viewpoint: 0 },
      acks' = acks,
    } else if (etag == EMPTY) all {
      write' = write.set(s, { ...w, phase: "rewrite" }),
      up' = up, expected' = expected, reply' = reply, acks' = acks,
    } else all {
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
      reply' = reply, write' = write.set(s, { phase: "new", vp: vp, body: body, margin: 0, tries: 0 }),
    },
    stores(store),
    up' = up, expected' = expected, etags' = etags, acks' = acks, recovered' = recovered, abandoned' = abandoned,
    events' = if (valid and vp != expected.get(s)) events.union(Set("conflict")) else events,
  }

  // PUT If-None-Match: *
  action putNew(s: str, collide: bool): bool = {
    val w = write.get(s)
    val etag = if (collide) EMPTY else etags
    all {
      w.phase == "new",
      collide implies w.margin < MAX_MARGIN,
      if (store.get(w.vp).kind == "absent") all {
        stores(store.set(w.vp, { kind: "data", body: w.body, etag: etag, margin: w.margin })),
        etags' = etags + 1,
        accepted(s, w, etag),
      } else all {
        not(collide), // the PUT stored nothing, so `collide` means nothing
        stores(store),
        etags' = etags,
        write' = write.set(s, { ...w, phase: "inspect" }),
        up' = up, expected' = expected, reply' = reply, acks' = acks,
      },
      recovered' = recovered, abandoned' = abandoned,
      events' = if (collide and w.tries == RETRY_LIMIT) events.union(Set("exhausted")) else events,
    }
  }

  // Read the key after 412. Zero length is a sentinel; anything else won, unless
  // it is an entry still in progress whose republication this server gave up on.
  action inspect(s: str): bool = {
    val w = write.get(s)
    val o = store.get(w.vp)
    all {
      w.phase == "inspect",
      if (o.kind == "sentinel" or (o.kind == "data" and o.etag == EMPTY and abandoned.contains((s, w.vp)))) all {
        write' = write.set(s, { ...w, phase: "over" }),
        up' = up, expected' = expected, reply' = reply, acks' = acks,
        events' = if (o.kind == "data") events.union(Set("takeover")) else events,
      } else all {
        lost(s),
        events' = events.union(Set("raceLost")),
      },
      stores(store), etags' = etags, recovered' = recovered, abandoned' = abandoned,
    }
  }

  // PUT If-Match: EMPTY. S3 compares ETags only, so any object whose ETag is
  // EMPTY satisfies it, including another writer's publication in progress.
  action replaceEmpty(s: str, w: Write, collide: bool): bool = {
    val o = store.get(w.vp)
    val etag = if (collide) EMPTY else etags
    all {
      collide implies w.margin < MAX_MARGIN,
      if (o.kind != "absent" and o.etag == EMPTY) all {
        stores(store.set(w.vp, { kind: "data", body: w.body, etag: etag, margin: w.margin })),
        etags' = etags + 1,
        accepted(s, w, etag),
        events' = events.union(if (o.kind == "sentinel") Set("sentinelReplaced")
          else if (o.body != w.body) Set("inProgressReplaced") else Set("marginBumped"))
          .union(if (collide and w.tries == RETRY_LIMIT) Set("exhausted") else Set()),
      } else all {
        not(collide),
        stores(store), etags' = etags,
        lost(s),
        events' = events.union(Set("raceLost")),
      },
      recovered' = recovered, abandoned' = abandoned,
    }
  }

  action putOver(s: str, collide: bool): bool = all {
    write.get(s).phase == "over",
    replaceEmpty(s, write.get(s), collide),
  }

  // ETag postcondition failed: bump the trailing margin and PUT If-Match.
  action rewrite(s: str, collide: bool): bool = all {
    write.get(s).phase == "rewrite",
    replaceEmpty(s, { ...write.get(s), margin: write.get(s).margin + 1, tries: write.get(s).tries + 1 }, collide),
  }

  action crash(s: str): bool = all {
    up.get(s) or write.get(s).phase == "settle",
    up' = up.set(s, false), expected' = expected.set(s, 0), write' = write.set(s, NONE),
    reply' = reply, acks' = acks,
    stores(store), etags' = etags, recovered' = recovered, events' = events,
    abandoned' = abandoned.filter(a => a._1 != s),
  }

  // Serve from the published tail, or, while its last entry is still in
  // progress, read it and prepare to republish it (phase "settle").
  action recover(s: str): bool = {
    val t = tailOf(store)
    if (t > 0 and store.get(t - 1).kind == "data" and store.get(t - 1).etag == EMPTY) all {
      write' = write.set(s, { phase: "settle", vp: t - 1, body: store.get(t - 1).body,
                            margin: store.get(t - 1).margin, tries: 0 }),
      up' = up, expected' = expected, recovered' = recovered, events' = events,
    } else all {
      write' = write.set(s, NONE),
      up' = up.set(s, true), expected' = expected.set(s, t),
      recovered' = recovered.union(VIEWPOINTS.filter(v => store.get(v).kind == "data")
        .map(v => { vp: v, body: store.get(v).body })),
      events' = if (t > 0) events.union(Set("recovered")) else events,
    }
  }

  action restart(s: str): bool = all {
    not(up.get(s)), write.get(s).phase == "idle",
    recover(s),
    stores(store), etags' = etags, reply' = reply, acks' = acks, abandoned' = abandoned,
  }

  // PUT the bytes read, with a later margin, If-Match: EMPTY. A writer that
  // replaced the entry meanwhile with a distinct ETag wins: read again. After
  // RETRY_LIMIT PUTs that collide, serve below the entry, without stopping.
  action republish(s: str, collide: bool): bool = {
    val w = { ...write.get(s), margin: write.get(s).margin + 1, tries: write.get(s).tries + 1 }
    val o = store.get(w.vp)
    all {
      w.phase == "settle",
      collide implies w.margin < MAX_MARGIN,
      reply' = reply, acks' = acks,
      if (o.etag == EMPTY and o.kind != "absent") all {
        val stored = store.set(w.vp, { kind: "data", body: w.body, etag: if (collide) EMPTY else etags, margin: w.margin })
        all {
          stores(stored),
          etags' = etags + 1,
          events' = events.union(Set("republished"))
            .union(if (o.body != w.body) Set("republishedOver") else Set())
            .union(if (collide and w.tries == RETRY_LIMIT) Set("abandoned") else Set()),
          if (collide and w.tries == RETRY_LIMIT) all {
            write' = write.set(s, NONE),
            up' = up.set(s, true), expected' = expected.set(s, w.vp),
            recovered' = recovered.union(VIEWPOINTS.filter(v => v < w.vp and stored.get(v).kind == "data")
              .map(v => { vp: v, body: stored.get(v).body })),
            abandoned' = abandoned.union(Set((s, w.vp))),
          } else if (collide) all {
            write' = write.set(s, w), up' = up, expected' = expected, recovered' = recovered,
            abandoned' = abandoned,
          } else all {
            write' = write.set(s, NONE),
            up' = up.set(s, true), expected' = expected.set(s, tailOf(stored)),
            recovered' = recovered.union(VIEWPOINTS.filter(v => stored.get(v).kind == "data")
              .map(v => { vp: v, body: stored.get(v).body })),
            abandoned' = abandoned,
          },
        },
      } else all {
        not(collide),
        stores(store), etags' = etags,
        write' = write.set(s, NONE), up' = up, expected' = expected, recovered' = recovered,
        abandoned' = abandoned,
        events' = events.union(Set("republishLost")),
      },
    }
  }

  action placeSentinel(vp: int): bool = all {
    store.get(vp).kind == "absent",
    stores(store.set(vp, { kind: "sentinel", body: "", etag: EMPTY, margin: 0 })),
    sameServers, etags' = etags, recovered' = recovered, abandoned' = abandoned, events' = events,
  }

  // Epilogue compaction replaces the oldest marker, below a retained one.
  action compact(vp: int): bool = all {
    store.get(vp).kind == "data", store.get(vp).etag != EMPTY,
    VIEWPOINTS.forall(v => v < vp implies store.get(v).kind == "tombstone"),
    VIEWPOINTS.exists(v => v > vp and store.get(v).kind == "data" and store.get(v).etag != EMPTY),
    stores(store.set(vp, { kind: "tombstone", body: "", etag: etags, margin: 0 })),
    etags' = etags + 1,
    sameServers, recovered' = recovered, abandoned' = abandoned, events' = events.union(Set("compacted")),
  }

  action step = any {
    nondet s = SERVERS.oneOf()
    nondet vp = VIEWPOINTS.oneOf()
    nondet body = BODIES.oneOf()
    nondet valid = Set(true, false).oneOf()
    submit(s, vp, body, valid),
    nondet s = SERVERS.oneOf()
    nondet collide = Set(true, false).oneOf()
    putNew(s, collide),
    nondet s = SERVERS.oneOf()
    inspect(s),
    nondet s = SERVERS.oneOf()
    nondet collide = Set(true, false).oneOf()
    putOver(s, collide),
    nondet s = SERVERS.oneOf()
    nondet collide = Set(true, false).oneOf()
    rewrite(s, collide),
    nondet s = SERVERS.oneOf()
    crash(s),
    nondet s = SERVERS.oneOf()
    restart(s),
    nondet s = SERVERS.oneOf()
    nondet collide = Set(true, false).oneOf()
    republish(s, collide),
    nondet vp = VIEWPOINTS.oneOf()
    placeSentinel(vp),
    nondet vp = VIEWPOINTS.oneOf()
    compact(vp),
  }

  // ------------------------------------------------------------- invariants
  // An acknowledged commit stays durable with its own bytes, or a tombstone.
  val ackedDurable = acks.forall(a => {
    val o = store.get(a.vp)
    o.kind == "tombstone" or (o.kind == "data" and o.body == a.body and o.etag != EMPTY)
  })
  // First writer wins: one acknowledgement per position.
  val oneWinner = acks.forall(a => acks.forall(b => a.vp == b.vp implies a == b))
  val gapless = VIEWPOINTS.forall(v => v < tailOf(store) implies published(store.get(v)))
  val sentinelsTrail = VIEWPOINTS.forall(v => store.get(v).kind == "sentinel" implies v >= tailOf(store))
  val tombstonesLead = VIEWPOINTS.forall(v => VIEWPOINTS.forall(u =>
    (u < v and store.get(v).kind == "tombstone") implies store.get(u).kind == "tombstone"))
  // Compaction never replaces the latest entry.
  val latestRetained = VIEWPOINTS.forall(v => v == tailOf(store) - 1 implies store.get(v).kind == "data")
  // A running server never expects a Viewpoint past the published tail, and
  // writes only at the one it expects.
  val nextPublished = SERVERS.forall(s => up.get(s) implies expected.get(s) <= tailOf(store))
  val writesAtNext = SERVERS.forall(s => write.get(s).phase != "idle" implies
    (write.get(s).phase == "settle" or write.get(s).vp == expected.get(s)))
  val conflictNamesNext = reply.status == 409 implies reply.viewpoint <= tailOf(store)
  val downIdle = SERVERS.forall(s => not(up.get(s)) implies
    (write.get(s).phase.in(Set("idle", "settle")) and expected.get(s) == 0))
  // Bytes a server materialized are never replaced, except by a tombstone.
  val recoveredNeverReplaced = recovered.forall(r =>
    store.get(r.vp).kind == "tombstone" or store.get(r.vp).body == r.body)

  val safety = and {
    ackedDurable, oneWinner, gapless, sentinelsTrail, tombstonesLead, latestRetained, nextPublished, writesAtNext,
    conflictNamesNext, downIdle, recoveredNeverReplaced,
  }

  // ------------------------------------------- witnesses, each reachable
  val witness_conflict = not(events.contains("conflict"))
  val witness_raceLost = not(events.contains("raceLost"))
  val witness_sentinelReplaced = not(events.contains("sentinelReplaced"))
  val witness_marginBumped = not(events.contains("marginBumped"))
  val witness_inProgressReplaced = not(events.contains("inProgressReplaced"))
  val witness_recovered = not(events.contains("recovered"))
  val witness_republished = not(events.contains("republished"))
  val witness_republishLost = not(events.contains("republishLost"))
  val witness_republishedOver = not(events.contains("republishedOver"))
  val witness_compacted = not(events.contains("compacted"))
  val witness_exhausted = not(events.contains("exhausted"))
  val witness_abandoned = not(events.contains("abandoned"))
  val witness_takeover = not(events.contains("takeover"))
  val witness_twoWriters = not(acks.exists(a => acks.exists(b => a.server != b.server)))
  val witness_full = tailOf(store) < END

  // A rare state that check.py also explores from: s1 saw a sentinel; s2
  // replaced it, collided with EMPTY, crashed, and is recovering.
  action start_orphaned = init
    .then(placeSentinel(0))
    .then(submit("s1", 0, "x", true)).then(putNew("s1", false)).then(inspect("s1"))
    .then(submit("s2", 0, "y", true)).then(putNew("s2", false)).then(inspect("s2"))
    .then(putOver("s2", true)).then(crash("s2")).then(restart("s2"))
  // Republished first: s1 loses, and s2 serves what it read.
  run republishWinsTest = start_orphaned
    .then(republish("s2", false)).expect(up.get("s2") and expected.get("s2") == 1)
    .then(putOver("s1", false))
    .expect(safety and not(up.get("s1")) and reply.status == 503 and store.get(0).body == "y")
  // Replaced first: s2 loses the race and recovers what s1 wrote.
  run republishLosesTest = start_orphaned
    .then(putOver("s1", false))
    .then(republish("s2", false)).expect(not(up.get("s2")))
    .then(restart("s2"))
    .expect(safety and up.get("s2") and reply.status == 201 and store.get(0).body == "x")
  // Replaced by another publication in progress, which republishing overwrites
  // before it is ever acknowledged.
  run republishOverwritesTest = start_orphaned
    .then(putOver("s1", true))
    .then(republish("s2", false))
    .then(rewrite("s1", false))
    .expect(safety and not(up.get("s1")) and acks == Set() and store.get(0).body == "y")
  // s1's publication collided and s1 died; s2's one republication collides too,
  // so it serves below the entry, and its own next commit there replaces it.
  run takeoverTest = init
    .then(submit("s1", 0, "x", true)).then(putNew("s1", true)).then(crash("s1"))
    .then(crash("s2")).then(restart("s2"))
    .then(republish("s2", true)).expect(up.get("s2") and expected.get("s2") == 0 and bucket.get(0).pending)
    .then(submit("s2", 0, "y", true)).then(putNew("s2", false)).then(inspect("s2"))
    .then(putOver("s2", false))
    .expect(safety and reply.status == 201 and store.get(0).body == "y" and not(bucket.get(0).pending))
  // A server that never gave up on the entry still loses to it.
  run noTakeoverTest = init
    .then(submit("s1", 0, "x", true)).then(putNew("s1", true))
    .then(submit("s2", 0, "y", true)).then(putNew("s2", false)).then(inspect("s2"))
    .expect(safety and not(up.get("s2")) and reply.status == 503)
  // A writer whose own margin retries spend the limit fails and stops.
  run exhaustedTest = init
    .then(submit("s1", 0, "x", true)).then(putNew("s1", true)).then(rewrite("s1", true))
    .expect(safety and not(up.get("s1")) and reply.status == 503 and bucket.get(0).pending)
}
