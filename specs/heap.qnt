/**
 * The Heap: reservations, staging, sweeping and reclaiming young objects,
 * depth-first marking, children-first promotion, PromotionSigns, and what a
 * compaction of the Flow releases and reclaims.
 *
 * Docs: heap-protocol.md, compaction-protocol.md, object-keys.md; diy/0zg3/261111,
 * 0zg4, 0zg5, 0zg6, 0zgd;
 * glossary/retainer.md, heap-reservation.md, revision.md, sweeping-task.md,
 * marking-task.md, node-promotion.md, promotion-sign.md, dusting.md.
 *
 * One Flow and a fixed graph. Each database transaction is one action, and so
 * is each object operation, so every interleaving is explored. An S3 DELETE is
 * issued, lands (perhaps late, after its id is reused), and is acknowledged
 * separately. The first reservation or commit creates the Flow.
 * Dusting is deferred by the docs. compaction.qnt has the rest of a compaction.
 */
module heap {
  pure val NODES = Set("a", "b", "c", "d")
  pure val HEIGHT = Map("a" -> 0, "b" -> 0, "c" -> 1, "d" -> 2)
  pure val CHILDREN = Map("a" -> Set(), "b" -> Set(), "c" -> Set("a", "b"), "d" -> Set("b", "c"))
  pure val VIEWPOINTS = 1.to(3)
  pure val END = 4
  pure val REVISIONS = 1.to(7)
  // Retainers: staging `_a_` and CommitMarker `_m_` edges per Viewpoint; a
  // node retains its children by its own id.
  pure val STAGING = Map(1 -> "_a_1", 2 -> "_a_2", 3 -> "_a_3")
  pure val MARKER = Map(1 -> "_m_1", 2 -> "_m_2", 3 -> "_m_3")
  pure val ROOTS: Set[str] = Set("_a_1", "_a_2", "_a_3", "_m_1", "_m_2", "_m_3")

  type Row = { rev: int, verified: bool, freed: bool, marked: bool, promoted: bool }

  // Observable.
  var rows: str -> Row
  var edges: Set[(str, str)]        // (node, retainer)
  var young: Set[(str, int)]        // objects by (node, revision)
  var old: Set[(str, int)]
  var viewpoint: int                // the Flow's next Viewpoint
  var sweeping: Set[int]
  var marking: Set[int]
  var signs: Set[int]
  var oldest: int                   // the Viewpoint compacted to, or 0
  var kept: int                     // the first marker that has not been let go of
  // Private.
  var committed: int -> Set[str]    // roots of each CommitMarker
  var issued: Set[(str, int)]       // write URLs handed out
  var deletes: Set[(str, int)]      // DELETEs in flight
  var deleted: Set[(str, int)]      // DELETEs that landed
  var retired: Set[(str, int)]      // promotion's young DELETEs that succeeded
  var oldDeletes: Set[(str, int)]   // DELETEs of old objects in flight
  var oldDeleted: Set[(str, int)]   // and those that landed
  var revisions: int
  var happened: Set[str]

  // ----------------------------------------------------------------- helpers
  def live(n: str): bool = rows.keys().contains(n)
  def key(n: str): (str, int) = (n, rows.get(n).rev)
  def stored(n: str): bool = young.contains(key(n)) or old.contains(key(n))
  def retained(n: str): bool = edges.exists(e => e._1 == n)
  def holds(n: str): bool = edges.exists(e => e._2 == n)
  // Not awaiting reclamation, and its upload observed.
  def usable(n: str): bool = live(n) and not(rows.get(n).freed) and (rows.get(n).verified or stored(n))
  pure def graph(roots: Set[str]): Set[str] =
    1.to(2).fold(roots, (a, _) => a.union(a.map(n => CHILDREN.get(n)).flatten()))
  def reachable: Set[str] = graph(edges.filter(e => e._2.in(ROOTS)).map(e => e._1))
  pure def observe(rs: str -> Row, ns: Set[str]): str -> Row =
    ns.fold(rs, (m, n) => m.set(n, { ...m.get(n), verified: true }))
  // Free a node in the transaction that removes its last retainer.
  pure def release(rs: str -> Row, es: Set[(str, str)], n: str): str -> Row =
    if (es.exists(e => e._1 == n)) rs else rs.set(n, { ...rs.get(n), freed: true })
  def promotable(n: str): bool = live(n) and rows.get(n).marked and not(rows.get(n).promoted) and
    CHILDREN.get(n).forall(c => live(c) and rows.get(c).promoted)

  action init = all {
    rows' = Map(), edges' = Set(), young' = Set(), old' = Set(), viewpoint' = 1,
    sweeping' = Set(), marking' = Set(), signs' = Set(), committed' = Map(), issued' = Set(),
    deletes' = Set(), deleted' = Set(), retired' = Set(), revisions' = 1, happened' = Set(),
    oldest' = 0, kept' = 1, oldDeletes' = Set(), oldDeleted' = Set(),
  }
  action sameCompaction = all {
    oldest' = oldest, kept' = kept, oldDeletes' = oldDeletes, oldDeleted' = oldDeleted,
  }

  // ------------------------------------------------- reservations and commits
  // Stage a node at the next Viewpoint. A new node needs usable children and
  // retains them; an existing one must not be freed.
  action reserve(n: str): bool = all {
    viewpoint < END,
    if (live(n)) all {
      not(rows.get(n).freed),
      rows' = rows,
      edges' = edges.union(Set((n, STAGING.get(viewpoint)))),
      revisions' = revisions, issued' = issued, happened' = happened,
    } else all {
      revisions.in(REVISIONS),
      CHILDREN.get(n).forall(c => usable(c)),
      rows' = observe(rows, CHILDREN.get(n)).put(n,
        { rev: revisions, verified: false, freed: false, marked: false, promoted: false }),
      edges' = edges.union(Set((n, STAGING.get(viewpoint)))).union(CHILDREN.get(n).map(c => (c, n))),
      revisions' = revisions + 1,
      issued' = issued.union(Set((n, revisions))),
      happened' = if (issued.exists(k => k._1 == n)) happened.union(Set("idReused")) else happened,
    },
    young' = young, old' = old, viewpoint' = viewpoint, sweeping' = sweeping, marking' = marking,
    signs' = signs, committed' = committed, deletes' = deletes, deleted' = deleted, retired' = retired, sameCompaction,
  }

  // Client PUT If-None-Match: * through any write URL ever issued.
  action upload(n: str, rev: int): bool = all {
    issued.contains((n, rev)),
    not(young.contains((n, rev))),
    young' = young.union(Set((n, rev))),
    rows' = rows, edges' = edges, old' = old, viewpoint' = viewpoint, sweeping' = sweeping,
    marking' = marking, signs' = signs, committed' = committed, issued' = issued,
    deletes' = deletes, deleted' = deleted, revisions' = revisions, sameCompaction, happened' = happened, retired' = retired,
  }

  // Observe the upload and cache its ETag.
  action verify(n: str): bool = all {
    live(n), not(rows.get(n).freed), not(rows.get(n).verified), stored(n),
    rows' = rows.set(n, { ...rows.get(n), verified: true }),
    edges' = edges, young' = young, old' = old, viewpoint' = viewpoint, sweeping' = sweeping,
    marking' = marking, signs' = signs, committed' = committed, issued' = issued,
    deletes' = deletes, deleted' = deleted, revisions' = revisions, sameCompaction, happened' = happened, retired' = retired,
  }

  action commit(roots: Set[str]): bool = all {
    viewpoint < END,
    roots.forall(r => usable(r)),
    rows' = observe(rows, roots),
    edges' = edges.union(roots.map(r => (r, MARKER.get(viewpoint)))),
    committed' = committed.put(viewpoint, roots),
    sweeping' = sweeping.union(Set(viewpoint)),
    marking' = marking.union(Set(viewpoint)),
    viewpoint' = viewpoint + 1,
    young' = young, old' = old, signs' = signs, issued' = issued, deletes' = deletes,
    deleted' = deleted, revisions' = revisions, sameCompaction, happened' = happened, retired' = retired,
  }

  // ------------------------------------------------ sweeping and reclamation
  action sweepEdge(vp: int, n: str): bool = all {
    sweeping.contains(vp),
    edges.contains((n, STAGING.get(vp))),
    edges' = edges.exclude(Set((n, STAGING.get(vp)))),
    rows' = release(rows, edges.exclude(Set((n, STAGING.get(vp)))), n),
    young' = young, old' = old, viewpoint' = viewpoint, sweeping' = sweeping, marking' = marking,
    signs' = signs, committed' = committed, issued' = issued, deletes' = deletes,
    deleted' = deleted, revisions' = revisions, sameCompaction, happened' = happened, retired' = retired,
  }

  action finishSweep(vp: int): bool = all {
    sweeping.contains(vp),
    not(holds(STAGING.get(vp))),
    sweeping' = sweeping.exclude(Set(vp)),
    rows' = rows, edges' = edges, young' = young, old' = old, viewpoint' = viewpoint,
    marking' = marking, signs' = signs, committed' = committed, issued' = issued,
    deletes' = deletes, deleted' = deleted, revisions' = revisions, sameCompaction, happened' = happened, retired' = retired,
  }

  // A freed parent releases one child.
  action releaseChild(p: str, c: str): bool = all {
    live(p), rows.get(p).freed,
    edges.contains((c, p)),
    edges' = edges.exclude(Set((c, p))),
    rows' = release(rows, edges.exclude(Set((c, p))), c),
    happened' = if (edges.exists(e => e._1 == c and e._2 != p)) happened else happened.union(Set("recursiveFree")),
    young' = young, old' = old, viewpoint' = viewpoint, sweeping' = sweeping, marking' = marking,
    signs' = signs, committed' = committed, issued' = issued, deletes' = deletes,
    deleted' = deleted, revisions' = revisions, sameCompaction, retired' = retired,
  }

  // DELETE the freed allocation's exact keys, once it holds no children: the young one,
  // which a stale write URL may have recreated, and the old one if it was promoted.
  action issueErase(n: str): bool = all {
    live(n), rows.get(n).freed,
    not(holds(n)),
    deletes' = deletes.union(Set(key(n))),
    oldDeletes' = if (rows.get(n).promoted) oldDeletes.union(Set(key(n))) else oldDeletes,
    oldest' = oldest, kept' = kept, oldDeleted' = oldDeleted,
    rows' = rows, edges' = edges, young' = young, old' = old, viewpoint' = viewpoint,
    sweeping' = sweeping, marking' = marking, signs' = signs, committed' = committed,
    issued' = issued, deleted' = deleted, revisions' = revisions, happened' = happened, retired' = retired,
  }

  // S3 applies the DELETE. It may land again later: the request was retried,
  // or its response was lost.
  action landErase(n: str, rev: int): bool = all {
    deletes.contains((n, rev)),
    young' = young.exclude(Set((n, rev))),
    deleted' = deleted.union(Set((n, rev))),
    happened' = if (live(n) and rows.get(n).rev != rev) happened.union(Set("lateDelete")) else happened,
    rows' = rows, edges' = edges, old' = old, viewpoint' = viewpoint, sweeping' = sweeping,
    marking' = marking, signs' = signs, committed' = committed, issued' = issued,
    deletes' = deletes, revisions' = revisions, sameCompaction, retired' = retired,
  }

  action landOldErase(n: str, rev: int): bool = all {
    oldDeletes.contains((n, rev)),
    old' = old.exclude(Set((n, rev))),
    oldDeleted' = oldDeleted.union(Set((n, rev))),
    oldest' = oldest, kept' = kept, oldDeletes' = oldDeletes,
    rows' = rows, edges' = edges, young' = young, viewpoint' = viewpoint, sweeping' = sweeping,
    marking' = marking, signs' = signs, committed' = committed, issued' = issued, deletes' = deletes,
    deleted' = deleted, revisions' = revisions, happened' = happened, retired' = retired,
  }

  // Remove the row on the DELETEs' acknowledgement, if its revision is still
  // the freed allocation's and no edge names it either way.
  action ackErase(n: str, rev: int): bool = all {
    deleted.contains((n, rev)),
    oldDeletes.contains((n, rev)) implies oldDeleted.contains((n, rev)),
    if (live(n) and rows.get(n).rev == rev and rows.get(n).freed and not(retained(n)) and not(holds(n))) all {
      rows' = rows.keys().exclude(Set(n)).mapBy(k => rows.get(k)),
      happened' = happened.union(Set("reclaimed", if (rows.get(n).promoted) "oldReclaimed" else "reclaimed")),
    } else all {
      rows' = rows,
      happened' = happened.union(Set("staleAck")),
    },
    edges' = edges, young' = young, old' = old, viewpoint' = viewpoint, sweeping' = sweeping,
    marking' = marking, signs' = signs, committed' = committed, issued' = issued,
    deletes' = deletes, revisions' = revisions, sameCompaction, retired' = retired, deleted' = deleted,
  }

  // ---------------------------------------------------- marking and promotion
  action markNode(vp: int, n: str): bool = all {
    marking.contains(vp),
    graph(committed.get(vp)).contains(n),
    live(n), not(rows.get(n).marked),
    CHILDREN.get(n).forall(c => live(c) and rows.get(c).marked),
    rows' = rows.set(n, { ...rows.get(n), marked: true }),
    edges' = edges, young' = young, old' = old, viewpoint' = viewpoint, sweeping' = sweeping,
    marking' = marking, signs' = signs, committed' = committed, issued' = issued,
    deletes' = deletes, deleted' = deleted, revisions' = revisions, sameCompaction, happened' = happened, retired' = retired,
  }

  // COPY the exact young revision, creating the destination conditionally.
  action copyToOld(n: str): bool = all {
    promotable(n),
    young.contains(key(n)),
    not(old.contains(key(n))),
    old' = old.union(Set(key(n))),
    rows' = rows, edges' = edges, young' = young, viewpoint' = viewpoint, sweeping' = sweeping,
    marking' = marking, signs' = signs, committed' = committed, issued' = issued,
    deletes' = deletes, deleted' = deleted, revisions' = revisions, sameCompaction, happened' = happened, retired' = retired,
  }

  // Delete young only once the destination has been observed present. Finding
  // no object is success too.
  action deleteYoung(n: str): bool = all {
    promotable(n),
    old.contains(key(n)),
    young' = young.exclude(Set(key(n))),
    retired' = retired.union(Set(key(n))),
    rows' = rows, edges' = edges, old' = old, viewpoint' = viewpoint, sweeping' = sweeping,
    marking' = marking, signs' = signs, committed' = committed, issued' = issued,
    deletes' = deletes, deleted' = deleted, revisions' = revisions, sameCompaction, happened' = happened,
  }

  // Recorded once that DELETE succeeded, without rechecking young: a stale
  // write URL may have recreated it.
  action recordPromoted(n: str): bool = all {
    promotable(n),
    old.contains(key(n)),
    retired.contains(key(n)),
    rows' = rows.set(n, { ...rows.get(n), promoted: true }),
    edges' = edges, young' = young, old' = old, viewpoint' = viewpoint, sweeping' = sweeping,
    marking' = marking, signs' = signs, committed' = committed, issued' = issued,
    deletes' = deletes, deleted' = deleted, revisions' = revisions, sameCompaction, happened' = happened, retired' = retired,
  }

  action publishSign(vp: int): bool = all {
    marking.contains(vp),
    not(signs.contains(vp)),
    graph(committed.get(vp)).forall(n => live(n) and rows.get(n).promoted),
    signs' = signs.union(Set(vp)),
    rows' = rows, edges' = edges, young' = young, old' = old, viewpoint' = viewpoint,
    sweeping' = sweeping, marking' = marking, committed' = committed, issued' = issued,
    deletes' = deletes, deleted' = deleted, revisions' = revisions, sameCompaction, happened' = happened, retired' = retired,
  }

  action completeTask(vp: int): bool = all {
    marking.contains(vp),
    signs.contains(vp),
    marking' = marking.exclude(Set(vp)),
    rows' = rows, edges' = edges, young' = young, old' = old, viewpoint' = viewpoint,
    sweeping' = sweeping, signs' = signs, committed' = committed, issued' = issued,
    deletes' = deletes, deleted' = deleted, revisions' = revisions, sameCompaction, happened' = happened, retired' = retired,
  }

  // ------------------------------------------------------------- compaction
  // Everything before a Viewpoint is to go, once nothing is left to do for it.
  action compact(vp: int): bool = all {
    vp > oldest, vp < viewpoint,
    sweeping.union(marking).forall(t => t > vp),
    oldest' = vp,
    kept' = kept, oldDeletes' = oldDeletes, oldDeleted' = oldDeleted,
    rows' = rows, edges' = edges, young' = young, old' = old, viewpoint' = viewpoint,
    sweeping' = sweeping, marking' = marking, signs' = signs, committed' = committed, issued' = issued,
    deletes' = deletes, deleted' = deleted, revisions' = revisions, happened' = happened, retired' = retired,
  }

  action unsign(vp: int): bool = all {
    vp < oldest, signs.contains(vp),
    signs' = signs.exclude(Set(vp)),
    rows' = rows, edges' = edges, young' = young, old' = old, viewpoint' = viewpoint,
    sweeping' = sweeping, marking' = marking, committed' = committed, issued' = issued,
    deletes' = deletes, deleted' = deleted, revisions' = revisions, sameCompaction, happened' = happened, retired' = retired,
  }

  // A sign says that the graph is there, so it goes first.
  action releaseMarker(n: str): bool = all {
    kept < oldest, not(signs.contains(kept)),
    edges.contains((n, MARKER.get(kept))),
    edges' = edges.exclude(Set((n, MARKER.get(kept)))),
    rows' = release(rows, edges.exclude(Set((n, MARKER.get(kept)))), n),
    happened' = if (edges.exists(e => e._1 == n and e._2 != MARKER.get(kept))) happened.union(Set("shared")) else happened,
    young' = young, old' = old, viewpoint' = viewpoint, sweeping' = sweeping, marking' = marking,
    signs' = signs, committed' = committed, issued' = issued, deletes' = deletes,
    deleted' = deleted, revisions' = revisions, sameCompaction, retired' = retired,
  }

  action forgetMarker: bool = all {
    kept < oldest, not(signs.contains(kept)),
    not(holds(MARKER.get(kept))),
    kept' = kept + 1,
    oldest' = oldest, oldDeletes' = oldDeletes, oldDeleted' = oldDeleted,
    rows' = rows, edges' = edges, young' = young, old' = old, viewpoint' = viewpoint,
    sweeping' = sweeping, marking' = marking, signs' = signs, committed' = committed, issued' = issued,
    deletes' = deletes, deleted' = deleted, revisions' = revisions, happened' = happened, retired' = retired,
  }

  action step = any {
    nondet n = NODES.oneOf()
    reserve(n),
    nondet n = NODES.oneOf()
    nondet rev = REVISIONS.oneOf()
    upload(n, rev),
    nondet n = NODES.oneOf()
    verify(n),
    nondet roots = NODES.powerset().oneOf()
    commit(roots),
    nondet vp = VIEWPOINTS.oneOf()
    nondet n = NODES.oneOf()
    sweepEdge(vp, n),
    nondet vp = VIEWPOINTS.oneOf()
    finishSweep(vp),
    nondet p = NODES.oneOf()
    nondet c = NODES.oneOf()
    releaseChild(p, c),
    nondet n = NODES.oneOf()
    issueErase(n),
    nondet n = NODES.oneOf()
    nondet rev = REVISIONS.oneOf()
    landErase(n, rev),
    nondet n = NODES.oneOf()
    nondet rev = REVISIONS.oneOf()
    landOldErase(n, rev),
    nondet n = NODES.oneOf()
    nondet rev = REVISIONS.oneOf()
    ackErase(n, rev),
    nondet vp = VIEWPOINTS.oneOf()
    nondet n = NODES.oneOf()
    markNode(vp, n),
    nondet n = NODES.oneOf()
    copyToOld(n),
    nondet n = NODES.oneOf()
    deleteYoung(n),
    nondet n = NODES.oneOf()
    recordPromoted(n),
    nondet vp = VIEWPOINTS.oneOf()
    publishSign(vp),
    nondet vp = VIEWPOINTS.oneOf()
    completeTask(vp),
    nondet vp = VIEWPOINTS.oneOf()
    compact(vp),
    nondet vp = VIEWPOINTS.oneOf()
    unsign(vp),
    nondet n = NODES.oneOf()
    releaseMarker(n),
    forgetMarker,
  }

  // ------------------------------------------------------------- invariants
  // Reclamation safety: an observed, unfreed allocation stays stored.
  val retainedStored = rows.keys().forall(n => (rows.get(n).verified and not(rows.get(n).freed)) implies stored(n))
  val freedIffUnretained = rows.keys().forall(n => rows.get(n).freed iff not(retained(n)))
  val reachableLive = reachable.forall(n => live(n) and not(rows.get(n).freed))
  val committedLive = committed.keys().filter(vp => vp >= oldest).forall(vp => graph(committed.get(vp)).forall(n =>
    live(n) and rows.get(n).verified and not(rows.get(n).freed)))
  // Unfreed parents retain every child; edges join rows and go down in height.
  val parentsRetain = rows.keys().forall(p => not(rows.get(p).freed) implies
    CHILDREN.get(p).forall(c => edges.contains((c, p))))
  val edgesWellFormed = edges.forall(e => live(e._1) and
    (e._2.in(ROOTS) or (live(e._2) and HEIGHT.get(e._2) > HEIGHT.get(e._1))))
  // Only a live, freed allocation, or one already gone, has a DELETE in flight.
  val deletesFreed = deletes.union(oldDeletes).forall(k => not(live(k._1)) or rows.get(k._1).rev != k._2 or rows.get(k._1).freed)
  val promotedStored = rows.keys().forall(n =>
    (rows.get(n).promoted and not(rows.get(n).freed)) implies old.contains(key(n)))
  // What is freed has no more to do with its children, and was not left half promoted.
  val markedAfterChildren = rows.keys().forall(n => (rows.get(n).marked and not(rows.get(n).freed)) implies
    CHILDREN.get(n).forall(c => live(c) and rows.get(c).marked))
  val freedWhole = rows.keys().forall(n => rows.get(n).freed implies (rows.get(n).marked iff rows.get(n).promoted))
  val promotedAfterChildren = rows.keys().forall(n => (rows.get(n).promoted and not(rows.get(n).freed)) implies
    (rows.get(n).marked and CHILDREN.get(n).forall(c => live(c) and rows.get(c).promoted)))
  val oldOnlyMarked = old.forall(k => live(k._1) and rows.get(k._1).rev == k._2 and rows.get(k._1).marked)
  val signsPromoted = signs.forall(vp => graph(committed.get(vp)).forall(n => live(n) and rows.get(n).promoted))
  val tasksUntilSigned = committed.keys().forall(vp => marking.contains(vp) or signs.contains(vp) or vp < oldest)
  // A forgotten marker leaves no edges, and only what is compacted is forgotten.
  val forgottenWhole = committed.keys().forall(vp => vp < kept implies (vp < oldest and not(holds(MARKER.get(vp)))))
  // Staging exists only for the next Viewpoint or one still being swept.
  val stagingSwept = VIEWPOINTS.forall(vp => holds(STAGING.get(vp)) implies (vp == viewpoint or sweeping.contains(vp)))

  val safety = and {
    retainedStored, freedIffUnretained, reachableLive, committedLive, parentsRetain, edgesWellFormed,
    deletesFreed, promotedStored, markedAfterChildren, promotedAfterChildren, freedWhole,
    oldOnlyMarked, signsPromoted, tasksUntilSigned, stagingSwept, forgottenWhole,
  }

  // ------------------------------------------- witnesses, each reachable
  val witness_stagedFirst = not(committed.keys().contains(1) and committed.get(1) != Set())
  val witness_recursiveFree = not(happened.contains("recursiveFree"))
  val witness_reclaimed = not(happened.contains("reclaimed"))
  val witness_idReused = not(happened.contains("idReused"))
  val witness_lateDelete = not(happened.contains("lateDelete"))
  val witness_staleAck = not(happened.contains("staleAck"))
  val witness_orphan = not(young.exists(k => not(live(k._1) and rows.get(k._1).rev == k._2)))
  val witness_promoted = not(rows.keys().exists(n => rows.get(n).promoted))
  val witness_deepPromoted = not(rows.keys().exists(n => rows.get(n).promoted and HEIGHT.get(n) == 1))
  val witness_signed = not(signs.exists(vp => committed.get(vp) != Set()))
  val witness_emptySigned = not(signs.exists(vp => committed.get(vp) == Set()))
  val witness_oldReclaimed = not(happened.contains("oldReclaimed"))
  // A later marker still needs what an earlier one let go of.
  val witness_compactedShared = not(happened.contains("shared") and kept == 2)
  val witness_taskDone = not(committed.keys().exists(vp => committed.get(vp) != Set() and not(marking.contains(vp))))
}
