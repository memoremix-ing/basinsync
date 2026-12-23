/**
 * One RSocket connection between a client and a server, without LEASE or
 * RESUME: establishment, the four interactions, credit, fragments,
 * cancellation, errors, keepalive, and closing.
 *
 * Docs: rsocket.md, which orders the sources this follows: the protocol's
 * explicit requirements, then rsocket-java.
 *
 * Each endpoint's frames wait in one queue per stream, and `deliver` takes the
 * oldest of any queue. A transport also orders frames across streams; nothing
 * here relies on that, so fragments of one stream interleave with other
 * streams' frames. Only SETUP comes first and `eof` last.
 *
 * A payload is its number in its direction of its stream: a request's own
 * payload is 0. `split` sends it as two fragments. `wire`, `ends`, and `seen`
 * are what an implementation is compared on.
 */
module rsocket {
  pure val ENDS = Set("client", "server")
  // The client's streams are odd, the server's even; 0 is the connection.
  pure val IDS = Set(1, 2, 3)
  pure val KINDS = Set("fnf", "response", "stream", "channel")
  pure val SETUPS = Set("valid", "version", "resume", "lease", "missing")
  // Bounds on one stream's payloads each way, and on pings.
  pure val PAYLOADS = 3
  pure val PINGS = 2

  // kind: "SETUP" | "REQUEST" | "PAYLOAD" | "REQUEST_N" | "CANCEL" | "ERROR" |
  // "PING" | "PONG". `text` is a SETUP's variant, a REQUEST's interaction, or an
  // ERROR's code. `n` is the credit of a REQUEST or REQUEST_N, a payload's
  // number, or a ping's. `part` is 0 for a whole payload, else 1 or 2.
  type Frame = { kind: str, text: str, n: int, part: int, value: bool, last: bool }

  // One side of a live stream. `inOpen`: the peer may still send payloads, and
  // `credit` is how many it was granted and has not sent. `outOpen` and
  // `demand` mirror them. `part` is set while fragments are missing, `asked`
  // once the request is whole, and `first` until the responder's first grant
  // on a channel, which counts the request's own payload.
  type Stream = { kind: str, inOpen: bool, credit: int, outOpen: bool, demand: int,
    part: bool, asked: bool, first: bool }

  // phase: "opening" (a client awaiting any sign of acceptance), "awaiting" (a
  // server with no SETUP yet), "deciding" (its application has the SETUP),
  // "open", "draining", "closed".
  type End = { phase: str, accepted: bool, ids: int, streams: int -> Stream, pings: int, pongs: List[int] }

  // What an endpoint's application observes of a stream, in order: "request",
  // "payload" (both with a number), "complete", "error" and "cancel" from the
  // peer, and "stop" when it ends receiving itself.
  type Signal = { kind: str, n: int, text: str }

  pure val NOTHING: Stream = { kind: "none", inOpen: false, credit: 0, outOpen: false, demand: 0,
    part: false, asked: false, first: false }

  // Observable.
  var wire: str -> (int -> List[Frame])
  var ends: str -> End
  var seen: str -> (int -> List[Signal])
  // Private: payloads sent and credit granted per stream, whether the last
  // nonsensical frame changed anything, and events for witnesses.
  var sent: str -> (int -> int)
  var granted: str -> (int -> int)
  var strayIgnored: bool
  var events: Set[str]

  pure def other(e: str): str = if (e == "client") "server" else "client"
  // Whether `e` is the requester of stream `id`.
  pure def mine(e: str, id: int): bool = if (e == "client") id % 2 == 1 else id % 2 == 0
  pure def live(s: Stream): bool = s.kind != "none"
  pure def frame(kind: str, text: str, n: int): Frame =
    { kind: kind, text: text, n: n, part: 0, value: false, last: false }
  pure def signal(kind: str, n: int, text: str): Signal = { kind: kind, n: n, text: text }
  // A payload as one frame, or as two fragments of which the second is `last`.
  pure def payload(n: int, split: bool, last: bool): List[Frame] = {
    val whole = { kind: "PAYLOAD", text: "", n: n, part: 0, value: true, last: last }
    if (split) [{ ...whole, part: 1, last: false }, { ...whole, part: 2 }] else [whole]
  }

  // An endpoint's reaction: its new state, frames to send, and signals raised.
  // `closing` sends one last frame on stream 0 and closes.
  type Reaction = { end: End, out: List[Frame], signals: List[Signal] }
  pure def quiet(end: End): Reaction = { end: end, out: [], signals: [] }

  // A stream is forgotten once neither side may send on it.
  pure def update(end: End, id: int, s: Stream): End =
    { ...end, streams: end.streams.set(id, if (s.inOpen or s.outOpen) s else NOTHING) }
  pure def idle(end: End): bool = IDS.forall(id => not(live(end.streams.get(id))))
  // A draining endpoint closes once its last stream ends.
  pure def settle(end: End): End =
    if (end.phase == "draining" and idle(end)) { ...end, phase: "closed" } else end
  // How a live stream's application learns that the whole stream ended.
  pure def ending(s: Stream, code: str): List[Signal] =
    if (not(s.asked)) [] else if (s.inOpen) [signal("error", 0, code)] else [signal("cancel", 0, "")]

  // -------------------------------------------------- receiving on a stream
  pure def opened(kind: str, n: int): Stream = {
    kind: kind, asked: false, part: false, first: kind == "channel",
    inOpen: kind == "channel", credit: 0,
    outOpen: kind != "fnf", demand: if (kind == "response") 1 else n,
  }

  // The request's payload is whole: tell the application.
  pure def asking(end: End, id: int, s: Stream, last: bool): Reaction = {
    end: update(end, id, { ...s, asked: true, part: false, inOpen: s.inOpen and not(last) }),
    out: [],
    signals: [signal("request", 0, s.kind)].concat(
      if (s.kind == "channel" and last) [signal("complete", 0, "")] else []),
  }

  pure def onRequest(e: str, end: End, id: int, f: Frame): Reaction = {
    val s = end.streams.get(id)
    // A request on a stream in use, or numbered as this endpoint's own.
    if (live(s) or mine(e, id)) quiet(end)
    else if (end.phase == "draining")
      { ...quiet(end), out: if (f.text == "fnf") [] else [frame("ERROR", "REJECTED", 0)] }
    else if (f.part == 1)
      // Held even for "fnf", whose stream otherwise ends on arrival.
      quiet({ ...end, streams: end.streams.set(id, { ...opened(f.text, f.n), part: true }) })
    else asking(end, id, opened(f.text, f.n), f.last)
  }

  pure def onPayload(e: str, end: End, id: int, f: Frame): Reaction = {
    val s = end.streams.get(id)
    val last = f.last or s.kind == "response"
    val finished = if (last) [signal("complete", 0, "")] else []
    if (not(live(s))) quiet(end)
    // The rest of a request.
    else if (not(s.asked)) (if (f.part == 2) asking(end, id, s, f.last) else quiet(end))
    else if (not(s.inOpen)) quiet(end)
    // COMPLETE alone, even amid fragments.
    else if (not(f.value))
      { ...quiet(update(end, id, { ...s, inOpen: false, part: false })), signals: [signal("complete", 0, "")] }
    // The rest of a payload that already spent its credit.
    else if (s.part) (
      if (f.part == 1) quiet(end)
      else { end: update(end, id, { ...s, part: false, inOpen: not(last) }), out: [],
        signals: [signal("payload", f.n, "")].concat(finished) })
    // More payloads than were granted end the stream: a requester cancels, a
    // responder answers with an error.
    else if (s.credit == 0) {
      end: update(end, id, NOTHING),
      out: if (mine(e, id)) [frame("CANCEL", "", 0)] else [frame("ERROR", "CANCELED", 0)],
      signals: [signal("error", 0, "OVERRUN")],
    }
    else if (f.part == 1) quiet(update(end, id, { ...s, credit: s.credit - 1, part: true }))
    else { end: update(end, id, { ...s, credit: s.credit - 1, inOpen: not(last) }), out: [],
      signals: [signal("payload", f.n, "")].concat(finished) }
  }

  pure def onStream(e: str, end: End, id: int, f: Frame): Reaction = {
    val s = end.streams.get(id)
    if (f.kind == "REQUEST") onRequest(e, end, id, f)
    else if (not(live(s))) quiet(end)
    else if (f.kind == "PAYLOAD") onPayload(e, end, id, f)
    else if (f.kind == "REQUEST_N")
      (if (s.outOpen and s.kind != "response") quiet(update(end, id, { ...s, demand: s.demand + f.n })) else quiet(end))
    else if (f.kind == "ERROR") { ...quiet(update(end, id, NOTHING)), signals: ending(s, f.text) }
    else if (f.kind == "CANCEL") (
      // The requester ends the stream; the responder only stops a channel's
      // payloads to it.
      if (not(mine(e, id)))
        { ...quiet(update(end, id, NOTHING)), signals: if (s.asked) [signal("cancel", 0, "")] else [] }
      else if (s.outOpen)
        { ...quiet(update(end, id, { ...s, outOpen: false })), signals: [signal("cancel", 0, "")] }
      else quiet(end))
    else quiet(end)
  }

  // ------------------------------------------------- receiving on stream 0
  pure val SETUP_CODES = Set("INVALID_SETUP", "REJECTED_SETUP")
  pure def refusal(setup: str): str = if (setup == "resume") "REJECTED_SETUP" else "INVALID_SETUP"

  pure def onConnection(e: str, end: End, f: Frame): Reaction = {
    if (end.phase == "awaiting") (
      if (f.kind == "SETUP" and f.text == "valid") quiet({ ...end, phase: "deciding" })
      else { ...quiet({ ...end, phase: "closed" }), out: [frame("ERROR", refusal(f.text), 0)] })
    else if (f.kind == "PING") { ...quiet(end), out: [frame("PONG", "", f.n)] }
    else if (f.kind == "PONG") quiet({ ...end, pongs: end.pongs.append(f.n) })
    else if (f.kind == "ERROR") (
      if (SETUP_CODES.contains(f.text))
        quiet(if (e == "client" and not(end.accepted)) { ...end, phase: "closed" } else end)
      else if (f.text == "CONNECTION_CLOSE") quiet({ ...end, phase: "draining" })
      else quiet(end))
    // A second SETUP, or one sent to a client.
    else quiet(end)
  }

  // Everything but a refusal tells a client that its SETUP was accepted.
  pure def heard(end: End, f: Frame): End =
    if (f.kind == "ERROR" and SETUP_CODES.contains(f.text)) end
    else { ...end, accepted: true, phase: if (end.phase == "opening") "open" else end.phase }

  pure def receive(e: str, end: End, id: int, f: Frame): Reaction = {
    val base = if (e == "client") heard(end, f) else end
    val r = if (id == 0) onConnection(e, base, f) else onStream(e, base, id, f)
    { ...r, end: settle(r.end) }
  }

  // ---------------------------------------------------------------- state
  pure val EMPTY_WIRE: int -> List[Frame] = IDS.union(Set(0)).mapBy(_ => [])
  pure def fresh(e: str): End = { phase: if (e == "client") "opening" else "awaiting", accepted: false,
    ids: 0, streams: IDS.mapBy(_ => NOTHING), pings: 0, pongs: [] }

  // The client connects and sends its SETUP.
  action connect(setup: str): bool = all {
    wire' = ENDS.mapBy(e => if (e == "client")
      EMPTY_WIRE.set(0, [frame(if (setup == "missing") "PING" else "SETUP", setup, 0)]) else EMPTY_WIRE),
    ends' = ENDS.mapBy(e => fresh(e)),
    seen' = ENDS.mapBy(_ => IDS.mapBy(_ => [])),
    sent' = ENDS.mapBy(_ => IDS.mapBy(_ => 0)),
    granted' = ENDS.mapBy(_ => IDS.mapBy(_ => 0)),
    strayIgnored' = true,
    events' = Set(),
  }
  action init = {
    nondet setup = SETUPS.oneOf()
    connect(setup)
  }
  // Refusals end most of `init`'s runs early.
  action start_valid = connect("valid")

  // Endpoint `e` becomes `end`, sends `out` on `id`, and raises `signals`. A
  // stream still live at an endpoint that closes ends with an error.
  pure def closed(end: End, code: str): Set[(int, List[Signal])] =
    if (end.phase == "closed") IDS.filter(id => live(end.streams.get(id))).map(id => (id, ending(end.streams.get(id), code)))
    else Set()
  pure def buried(end: End): End =
    if (end.phase == "closed") { ...end, streams: IDS.mapBy(_ => NOTHING) } else end

  action become(e: str, end: End, id: int, out: List[Frame], raised: List[Signal], consumed: str -> (int -> List[Frame])): bool = all {
    ends' = ends.set(e, buried(end)),
    wire' = consumed.set(e, consumed.get(e).setBy(id, q => q.concat(out))),
    seen' = {
      val mineSeen = if (id == 0) seen.get(e) else seen.get(e).setBy(id, q => q.concat(raised))
      seen.set(e, closed(end, "CLOSED").fold(mineSeen, (all_, p) => all_.setBy(p._1, q => q.concat(p._2))))
    },
  }

  // Stream 1 is a channel with a grant each way.
  pure val CHANNEL: Stream = { kind: "channel", inOpen: true, credit: 1, outOpen: true, demand: 1,
    part: false, asked: true, first: false }
  action start_channel = all {
    wire' = ENDS.mapBy(_ => EMPTY_WIRE),
    ends' = ENDS.mapBy(e => { ...fresh(e), phase: "open", accepted: true, ids: if (e == "client") 1 else 0,
      streams: IDS.mapBy(id => if (id == 1) CHANNEL else NOTHING) }),
    seen' = ENDS.mapBy(e => IDS.mapBy(id =>
      if (e == "server" and id == 1) [signal("request", 0, "channel")] else [])),
    sent' = ENDS.mapBy(_ => IDS.mapBy(_ => 0)),
    granted' = ENDS.mapBy(_ => IDS.mapBy(id => if (id == 1) 1 else 0)),
    strayIgnored' = true,
    events' = Set(),
  }

  def running(e: str): bool = not(Set("closed", "awaiting", "deciding").contains(ends.get(e).phase))
  def stream(e: str, id: int): Stream = ends.get(e).streams.get(id)
  // A stream its application knows.
  def known(e: str, id: int): bool = running(e) and live(stream(e, id)) and stream(e, id).asked

  // ------------------------------------------------------------- transport
  // `e` handles the oldest frame its peer sent on `id`.
  action deliver(e: str, id: int): bool = {
    val queue = wire.get(other(e)).get(id)
    all {
      queue.length() > 0,
      if (id == 0) not(Set("closed", "deciding").contains(ends.get(e).phase)) else running(e),
      val f = queue[0]
      val r = receive(e, ends.get(e), id, f)
      all {
        become(e, r.end, id, r.out, r.signals, wire.set(other(e), wire.get(other(e)).set(id, queue.slice(1, queue.length())))),
        events' = events.union(if (r.signals.length() > 0 and f.part == 2) Set("reassembled") else Set())
          .union(if (r.out.select(o => o.text == "REJECTED").length() > 0) Set("drainRejected") else Set())
          .union(if (not(live(stream(e, id_(id)))) and f.kind == "CANCEL") Set("lateCancel") else Set())
          .union(if (e == "client" and r.end.phase == "closed" and not(r.end.accepted)) Set("refused") else Set()),
      },
      sent' = sent, granted' = granted, strayIgnored' = strayIgnored,
    }
  }
  pure def id_(id: int): int = if (id == 0) 1 else id

  // `e` has read everything its closed peer sent.
  action eof(e: str): bool = all {
    ends.get(e).phase != "closed",
    ends.get(e).phase != "deciding",
    ends.get(other(e)).phase == "closed",
    wire.get(other(e)).keys().forall(id => wire.get(other(e)).get(id) == []),
    become(e, { ...ends.get(e), phase: "closed" }, 0, [], [], wire),
    sent' = sent, granted' = granted, strayIgnored' = strayIgnored, events' = events,
  }

  // The transport fails under both: frames in flight are lost.
  action hangup: bool = all {
    ENDS.exists(e => ends.get(e).phase != "closed"),
    ends' = ENDS.mapBy(e => buried({ ...ends.get(e), phase: "closed" })),
    wire' = ENDS.mapBy(_ => EMPTY_WIRE),
    seen' = ENDS.mapBy(e => closed({ ...ends.get(e), phase: "closed" }, "CLOSED")
      .fold(seen.get(e), (all_, p) => all_.setBy(p._1, q => q.concat(p._2)))),
    sent' = sent, granted' = granted, strayIgnored' = strayIgnored, events' = events,
  }

  // ----------------------------------------------------------- application
  action act(e: str, end: End, id: int, out: List[Frame], raised: List[Signal]): bool = all {
    become(e, settle(end), id, out, raised, wire),
    strayIgnored' = strayIgnored,
  }
  action same = all { sent' = sent, granted' = granted, events' = events }

  // The server's application accepts or rejects a valid SETUP.
  action answer(accept: bool): bool = all {
    ends.get("server").phase == "deciding",
    act("server", { ...ends.get("server"), phase: if (accept) "open" else "closed", accepted: accept }, 0,
      if (accept) [] else [frame("ERROR", "REJECTED_SETUP", 0)], []),
    same,
  }

  // A client may ask before its SETUP is answered.
  action request(e: str, kind: str, n: int, split: bool, last: bool): bool = {
    val id = 2 * ends.get(e).ids + (if (e == "client") 1 else 2)
    val s = { ...opened(kind, n), asked: true, first: false,
      inOpen: kind != "fnf", credit: if (kind == "response") 1 else n,
      outOpen: kind == "channel" and not(last), demand: 0 }
    val f = { kind: "REQUEST", text: kind, n: if (kind == "stream" or kind == "channel") n else 0,
      part: 0, value: true, last: last }
    all {
      Set("opening", "open").contains(ends.get(e).phase),
      IDS.contains(id),
      last implies kind == "channel",
      act(e, update({ ...ends.get(e), ids: ends.get(e).ids + 1 }, id, s), id,
        if (split) [{ ...f, part: 1, last: false }, { ...payload(0, true, last)[1], n: 0 }] else [f], []),
      granted' = granted.set(e, granted.get(e).set(id, s.credit)),
      sent' = sent,
      events' = if (e == "server") events.union(Set("serverRequest")) else events,
    }
  }

  // `last` sets COMPLETE on the payload's last frame; a response always does.
  action send(e: str, id: int, split: bool, last: bool): bool = {
    val s = stream(e, id)
    val n = sent.get(e).get(id) + 1
    all {
      known(e, id), s.outOpen, s.demand > 0, n <= PAYLOADS,
      s.kind == "response" implies last,
      act(e, update(ends.get(e), id, { ...s, demand: s.demand - 1, outOpen: not(last) }), id, payload(n, split, last), []),
      sent' = sent.set(e, sent.get(e).set(id, n)),
      granted' = granted, events' = events,
    }
  }

  action complete(e: str, id: int): bool = all {
    known(e, id), stream(e, id).outOpen,
    act(e, update(ends.get(e), id, { ...stream(e, id), outOpen: false }), id,
      [{ ...frame("PAYLOAD", "", 0), last: true }], []),
    same,
  }

  // The application fails its side, which ends the stream.
  action abort(e: str, id: int): bool = all {
    known(e, id), stream(e, id).outOpen,
    act(e, update(ends.get(e), id, NOTHING), id, [frame("ERROR", "APPLICATION_ERROR", 0)], [signal("stop", 0, "")]),
    same,
  }

  // The application wants no more payloads.
  action cancel(e: str, id: int): bool = all {
    known(e, id), stream(e, id).inOpen,
    act(e, update(ends.get(e), id, if (mine(e, id)) NOTHING else { ...stream(e, id), inOpen: false, part: false }), id,
      [frame("CANCEL", "", 0)], [signal("stop", 0, "")]),
    sent' = sent, granted' = granted,
    events' = if (mine(e, id)) events else events.union(Set("halfCancel")),
  }

  // A responder's first grant on a channel counts the request's own payload.
  action grant(e: str, id: int, n: int): bool = {
    val s = stream(e, id)
    val more = if (s.first) n - 1 else n
    all {
      known(e, id), s.inOpen, s.kind != "response",
      granted.get(e).get(id) + more <= PAYLOADS,
      act(e, update(ends.get(e), id, { ...s, credit: s.credit + more, first: false }), id,
        if (more > 0) [frame("REQUEST_N", "", more)] else [], []),
      granted' = granted.set(e, granted.get(e).set(id, granted.get(e).get(id) + more)),
      sent' = sent, events' = events,
    }
  }

  action ping(e: str): bool = all {
    running(e), ends.get(e).pings < PINGS,
    act(e, { ...ends.get(e), pings: ends.get(e).pings + 1 }, 0, [frame("PING", "", ends.get(e).pings + 1)], []),
    same,
  }

  // Finish the live streams, admit no more, then close.
  action drain(e: str): bool = all {
    Set("opening", "open").contains(ends.get(e).phase),
    act(e, { ...ends.get(e), phase: "draining" }, 0, [frame("ERROR", "CONNECTION_CLOSE", 0)], []),
    same,
  }

  // --------------------------------------------------- misbehaving peers
  // A frame that makes no sense where it arrives.
  pure val STRAYS = Set(
    (0, frame("SETUP", "valid", 0)), (0, frame("ERROR", "REJECTED_SETUP", 0)), (0, frame("CANCEL", "", 0)),
  ).union(IDS.map(id => (id, { ...frame("REQUEST", "channel", 1), value: true })))
   .union(IDS.map(id => (id, { ...frame("PAYLOAD", "", 1), value: true })))
   .union(IDS.map(id => (id, frame("REQUEST_N", "", 1))))
   .union(IDS.map(id => (id, frame("CANCEL", "", 0))))
   .union(IDS.map(id => (id, frame("ERROR", "APPLICATION_ERROR", 0))))
  def nonsense(e: str, id: int, f: Frame): bool =
    if (id == 0) true
    else if (f.kind == "REQUEST") live(stream(e, id)) or mine(e, id)
    else if (f.kind == "PAYLOAD") not(live(stream(e, id))) or (stream(e, id).asked and not(stream(e, id).inOpen))
    else not(live(stream(e, id)))

  action stray(e: str, s: (int, Frame)): bool = {
    val r = receive(e, ends.get(e), s._1, s._2)
    all {
      running(e), ends.get(e).accepted, nonsense(e, s._1, s._2),
      become(e, r.end, s._1, r.out, r.signals, wire),
      strayIgnored' = (r == quiet(ends.get(e))),
      sent' = sent, granted' = granted,
      events' = if (live(stream(e, id_(s._1)))) events.union(Set("strayOnLive")) else events,
    }
  }

  // The peer sends a payload it has no credit for.
  action overrun(e: str, id: int): bool = {
    val s = stream(e, id)
    val r = receive(e, ends.get(e), id, payload(PAYLOADS + 1, false, false)[0])
    all {
      known(e, id), s.inOpen, s.credit == 0, not(s.part),
      become(e, r.end, id, r.out, r.signals, wire),
      sent' = sent, granted' = granted, strayIgnored' = strayIgnored,
      events' = events.union(Set("overrun")),
    }
  }

  // Streams each kind of step applies to; picking others would end most runs
  // within a few steps.
  def streams(p: (str, int) => bool): Set[(str, int)] =
    tuples(ENDS, IDS.union(Set(0))).filter(x => p(x._1, x._2))
  def knownWith(p: Stream => bool): Set[(str, int)] =
    streams((e, id) => id > 0 and known(e, id) and p(stream(e, id)))
  val deliverable = streams((e, id) => wire.get(other(e)).get(id) != []
    and (if (id == 0) not(Set("closed", "deciding").contains(ends.get(e).phase)) else running(e)))
  val requesting = ENDS.filter(e => Set("opening", "open").contains(ends.get(e).phase)
    and IDS.contains(2 * ends.get(e).ids + (if (e == "client") 1 else 2)))
  val pinging = ENDS.filter(e => running(e) and ends.get(e).pings < PINGS)

  action use = any {
    nondet x = deliverable.oneOf()
    deliver(x._1, x._2),
    nondet accept = 0.to(9).oneOf()
    answer(accept > 0),
    nondet e = requesting.oneOf()
    nondet kind = KINDS.oneOf()
    nondet n = 1.to(2).oneOf()
    nondet split = Set(true, false).oneOf()
    nondet last = (if (kind == "channel") Set(true, false) else Set(false)).oneOf()
    request(e, kind, n, split, last),
    nondet x = knownWith(s => s.outOpen and s.demand > 0).oneOf()
    nondet split = Set(true, false).oneOf()
    nondet last = (if (stream(x._1, x._2).kind == "response") Set(true) else Set(true, false)).oneOf()
    send(x._1, x._2, split, last),
    nondet x = knownWith(s => s.outOpen).oneOf()
    complete(x._1, x._2),
    nondet x = knownWith(s => s.inOpen and s.kind != "response").oneOf()
    nondet n = 1.to(2).oneOf()
    grant(x._1, x._2, n),
    nondet e = pinging.oneOf()
    ping(e),
    nondet e = ENDS.oneOf()
    eof(e),
  }
  action disrupt = any {
    nondet x = knownWith(s => s.outOpen).oneOf()
    abort(x._1, x._2),
    nondet x = knownWith(s => s.inOpen).oneOf()
    cancel(x._1, x._2),
    nondet e = ENDS.oneOf()
    nondet f = STRAYS.oneOf()
    stray(e, f),
    nondet x = knownWith(s => s.inOpen and s.credit == 0 and not(s.part)).oneOf()
    overrun(x._1, x._2),
  }
  // Endings are rare, so that streams and runs last. Simulation retries a pick that
  // a guard rejects, so only an `if` makes a step rare.
  val drainable = ENDS.filter(e => Set("opening", "open").contains(ends.get(e).phase))
  // An action outside an `any` would be missing from recorded traces.
  action step = {
    nondet roll = 1.to(100).oneOf()
    if (roll == 1 and ENDS.exists(e => ends.get(e).phase != "closed")) any { hangup }
    else if (roll <= 4 and drainable != Set()) {
      nondet e = drainable.oneOf()
      any { drain(e) }
    } else if (roll <= 20 and knownWith(_ => true) != Set()) disrupt
    else use
  }

  // ------------------------------------------------------------- invariants
  def signals(e: str, id: int): List[Signal] = seen.get(e).get(id)
  def count(e: str, id: int, kind: str): int = signals(e, id).select(s => s.kind == kind).length()
  def eachStream(p: (str, int) => bool): bool = ENDS.forall(e => IDS.forall(id => p(e, id)))
  def inFlight(e: str, id: int, p: Frame => int): int = wire.get(e).get(id).foldl(0, (n, f) => n + p(f))

  // No request reaches a server that did not accept the SETUP.
  val setupFirst = not(ends.get("server").accepted) implies IDS.forall(id => signals("server", id) == [])
  // Nobody sends more payloads than its peer granted.
  val withinCredit = eachStream((e, id) => sent.get(e).get(id) <= granted.get(other(e)).get(id))
  // An application receives a stream's payloads whole, in order, once each.
  val inOrder = eachStream((e, id) => {
    val got = signals(e, id).select(s => s.kind == "payload")
    got.indices().forall(i => got[i].n == i + 1) and got.length() <= sent.get(other(e)).get(id)
  })
  val requestedOnce = eachStream((e, id) => count(e, id, "request") <= (if (mine(e, id)) 0 else 1))
  // What may follow each signal. Receiving ends once, though sending may still
  // end after it: a responder can stop a channel's payloads, then its own.
  pure def follows(e: str, id: int, before: Signal, after: Signal): bool =
    if (before.kind == "error") false
    else if (before.kind == "complete") Set("cancel", "stop").contains(after.kind)
    else if (before.kind == "stop") Set("cancel", "stop").contains(after.kind) and not(mine(e, id))
    else if (before.kind == "cancel") mine(e, id) and after.kind != "cancel"
    else after.kind != "request"
  val endsOnce = eachStream((e, id) => signals(e, id).indices().forall(j =>
    signals(e, id).indices().forall(i => i < j implies follows(e, id, signals(e, id)[i], signals(e, id)[j]))))
  // COMPLETE means every payload sent has arrived.
  val completeIsWhole = eachStream((e, id) => count(e, id, "complete") > 0 implies
    count(e, id, "payload") == sent.get(other(e)).get(id))
  // A responder that rejects a request never processed it.
  val rejectedUnseen = eachStream((e, id) => signals(e, id).select(s => s.text == "REJECTED").length() > 0 implies
    signals(other(e), id) == [])
  // Credit is conserved: what a receiver awaits is what its peer may still
  // send, plus grants and payloads in flight.
  val creditConserved = eachStream((e, id) => {
    val s = stream(e, id)
    val p = stream(other(e), id)
    (live(s) and live(p) and s.asked and p.asked and s.inOpen and p.outOpen) implies
      s.credit == p.demand + inFlight(e, id, f => if (f.kind == "REQUEST_N") f.n else 0)
        + inFlight(other(e), id, f => if (f.kind == "PAYLOAD" and f.value and f.part != 2) 1 else 0)
  })
  // With nothing in flight, both ends agree on every stream: none leaks.
  val quiet_ = ENDS.forall(e => ends.get(e).phase != "closed" and ends.get(e).phase != "awaiting"
    and ends.get(e).phase != "deciding" and wire.get(e).keys().forall(id => wire.get(e).get(id) == []))
  val agreement = quiet_ implies eachStream((e, id) => {
    val s = stream(e, id)
    val p = stream(other(e), id)
    live(s) == live(p) and s.inOpen == p.outOpen and (s.inOpen implies s.credit == p.demand)
      and not(s.part) and (live(s) implies s.asked)
  })
  val pingsAnswered = ENDS.forall(e => {
    val got = ends.get(e).pongs
    got.indices().forall(i => got[i] == i + 1) and got.length() <= ends.get(e).pings
      and (quiet_ implies got.length() == ends.get(e).pings)
  })
  val closedIdle = ENDS.forall(e => ends.get(e).phase == "closed" implies idle(ends.get(e)))

  val safety = and {
    setupFirst, withinCredit, inOrder, requestedOnce, endsOnce, completeIsWhole, rejectedUnseen,
    creditConserved, agreement, pingsAnswered, closedIdle, strayIgnored,
  }

  // ------------------------------------------- witnesses, each reachable
  val witness_refused = not(events.contains("refused"))
  val witness_reassembled = not(events.contains("reassembled"))
  val witness_serverRequest = not(events.contains("serverRequest") and count("client", 2, "request") > 0)
  val witness_halfCancel = not(events.contains("halfCancel") and count("client", 1, "cancel") > 0)
  val witness_lateCancel = not(events.contains("lateCancel"))
  val witness_overrun = not(events.contains("overrun"))
  val witness_strayOnLive = not(events.contains("strayOnLive"))
  val witness_drainRejected = not(events.contains("drainRejected"))
  val witness_channelCompletes = not(IDS.exists(id => ENDS.forall(e =>
    count(e, id, "complete") > 0 and count(e, id, "payload") > 0)))
  val witness_streamRefilled = not(IDS.exists(id => ENDS.exists(e => count(e, id, "payload") == PAYLOADS)))
  val witness_quietOpen = not(quiet_ and ENDS.forall(e => IDS.exists(id => live(stream(e, id)))))

  // The example of flow control: three payloads, a grant, then two more would
  // follow; here one grant of two and one of one.
  run flowTest = connect("valid")
    .then(deliver("server", 0)).then(answer(true))
    .then(request("client", "stream", 2, false, false)).then(deliver("server", 1))
    .then(send("server", 1, true, false)).then(send("server", 1, false, false))
    .expect(stream("server", 1).demand == 0)
    .then(grant("client", 1, 1)).then(deliver("server", 1)).then(send("server", 1, false, true))
    .then(deliver("client", 1)).then(deliver("client", 1)).then(deliver("client", 1)).then(deliver("client", 1))
    .expect(safety and count("client", 1, "payload") == 3 and count("client", 1, "complete") == 1
      and not(live(stream("client", 1))) and not(live(stream("server", 1))))
}
