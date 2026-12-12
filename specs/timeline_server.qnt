/**
 * The Basin Timeline as this server schedules it, for model-based tests of the
 * server's pipeline (src/server_pipeline/mbt.rs). Same state and actions as
 * timeline.qnt, with the server's deterministic choices pinned:
 *
 * - a batch holds the oldest queued requests, up to BATCH_MAX;
 * - a backup pass reads the latest anchor from the bucket, and backs up
 *   whenever activity passes it.
 *
 * The server's backup also publishes a reservation event before its
 * `commitkernel`, which timeline.qnt folds into the one backup event. The
 * reservation is invisible to the spec but takes a Milestone, so passes run
 * only where it cannot race: every pipeline drained.
 *
 * `start_racing` and `start_backedUp` are further initial states for the
 * driver to explore from.
 */
module timeline_server {
  import timeline.* from "./timeline"

  pure def oldest(q: List[str]): Set[str] =
    q.slice(0, if (q.length() < BATCH_MAX) q.length() else BATCH_MAX).foldl(Set(), (a, r) => a.union(Set(r)))

  // The latest anchor once a pass by `s` has repaired those its prefix lacks.
  def repairedAnchor(s: str): int =
    MILESTONES.filter(m => m <= applied.get(s) and isEvent(timeline, m) and timeline.get(m).kind == "backup")
      .map(m => links.get(m).backup).fold(known.get(s), (x, a) => if (a > x) a else x)

  // A pass by `s` that the server would run as the spec does.
  def passes(s: str): bool = and {
    SERVERS.forall(t => drained(t)),
    queue.get(s).length() == 0,
    not(isEvent(timeline, applied.get(s) + 1)),
    known.get(s) >= latestAnchor,
    activity(timeline, applied.get(s)) > repairedAnchor(s) implies MILESTONES.contains(applied.get(s) + 1),
  }

  action serverStep = any {
    nondet s = SERVERS.oneOf()
    nondet r = REQUESTS.oneOf()
    submit(s, r),
    nondet s = SERVERS.oneOf()
    prepare(s, oldest(queue.get(s))),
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
    all { passes(s), backup(s) },
  }

  // Both servers have prepared Milestone 1 from a drained pipeline: one of
  // their PUTs will lose. Random traces rarely get here.
  action start_racing = init
    .then(submit("s1", "r1")).then(prepare("s1", Set("r1")))
    .then(submit("s2", "r3")).then(prepare("s2", Set("r3")))

  // s1 has published r1 and queued a backup of it.
  action start_backedUp = init
    .then(submit("s1", "r1")).then(prepare("s1", Set("r1"))).then(publish("s1")).then(ack("s1"))
    .then(backup("s1"))
}
