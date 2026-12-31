// What the spec abstracts from: sizes, encodings, limits, and refusals.
import { heapStats } from "bun:jsc";
import { expect, test } from "bun:test";
import { Connection, EMPTY, LIMITS, SETUP, type Event, type Limits } from "./connection";
import { CODE, MAX_FRAME, MAX_N, MIN_MTU, TYPE, decode, encode, utf8, type Body, type Interaction, type Payload, type SetupFrame } from "./frame";

const SMALL: Limits = { mtu: MIN_MTU, maxPayload: 1000, maxStreams: 1024, maxUnfinished: 1 << 20 };
const CASES = Number(Bun.env.PROPTEST_CASES ?? 256);
const bytes = (length: number, fill = 7) => new Uint8Array(length).fill(fill);
const payload = (data: Uint8Array | string, metadata: Uint8Array | null = null): Payload => ({ metadata, data: typeof data === "string" ? utf8(data) : data });
const frame = (stream: number, body: Body) => encode({ stream, body });
const part = (content: Payload, follows = false): Body => ({ kind: "payload", follows, complete: false, next: true, content });
const ask = (content: Payload, follows = false): Body => ({ kind: "request", interaction: "channel", n: 1, follows, complete: false, content });

/** A repeatable source of choices; a failure names its seed. */
function choices(seed: number) {
  const below = (n: number) => {
    seed = seed + 0x6d2b79f5 | 0;
    let t = Math.imul(seed ^ seed >>> 15, 1 | seed);
    t = t + Math.imul(t ^ t >>> 7, 61 | t) ^ t;
    return ((t ^ t >>> 14) >>> 0) % n;
  };
  const some = (length: number) => Uint8Array.from({ length }, () => below(3) ? below(4) : below(256));
  const content = () => some(below(2) ? below(8) : 40 + below(260));
  return { below, some, payload: () => payload(content(), below(2) ? content() : null) };
}
function cases(run: (choose: ReturnType<typeof choices>) => void): void {
  const first = Math.floor(Math.random() * 2 ** 31);
  for (let seed = first; seed < first + CASES; seed++) try { run(choices(seed)); } catch (error) { throw new Error(`seed ${seed}`, { cause: error }); }
}

/** Deliver everything both sides have to say, and return the longest frame's length. */
function exchange(a: Connection, b: Connection): number {
  let longest = 0;
  for (let quiet = false; !quiet;) {
    quiet = true;
    for (const [from, to] of [[a, b], [b, a]] as const) for (let next; (next = from.pollFrame()); quiet = false) {
      longest = Math.max(longest, next.length);
      to.receive(next);
      if (to.phase === "deciding") to.accept();
    }
  }
  return longest;
}
function pair(client = SMALL, server = SMALL): [client: Connection, server: Connection] {
  const a = Connection.client(SETUP, client), b = Connection.server(server);
  exchange(a, b);
  b.takeEvents();
  return [a, b];
}
/** The stream and code of the ERROR that waits to be sent. */
function refusal(from: Connection): [stream: number, code: number] {
  const { stream, body } = decode(from.pollFrame()!);
  if (body.kind !== "error") throw new Error(`sent ${body.kind}`);
  return [stream, body.code];
}

test("requests and answers of any size arrive whole, in frames within the mtu", () => cases(choose => {
  const interaction = (["fnf", "response", "stream", "channel"] as Interaction[])[choose.below(4)]!, last = choose.below(2) === 1;
  const mtu = MIN_MTU + choose.below(140), [a, b] = pair({ ...LIMITS, mtu }, { ...LIMITS, mtu });
  const request = choose.payload(), answer = choose.payload(), id = a.request(interaction, 1, request);
  expect(exchange(a, b)).toBeLessThanOrEqual(mtu);
  expect(b.takeEvents()[0]).toEqual({ kind: "request", id, interaction, payload: request });
  if (interaction === "fnf") return;
  b.send(id, answer, last);
  expect(exchange(a, b)).toBeLessThanOrEqual(mtu);
  const events: Event[] = [{ kind: "payload", id, payload: answer }];
  if (last || interaction === "response") events.push({ kind: "complete", id });
  expect(a.takeEvents()).toEqual(events);
}));

test("no frame breaks an endpoint, and one that closes says so once, last", () => cases(choose => {
  const [a, b] = pair(), victim = choose.below(2) ? a : b;
  a.request("channel", 2, payload("a"));
  b.request("channel", 2, payload("b"));
  exchange(a, b);
  for (let n = choose.below(30); n > 0; n--) victim.receive(Uint8Array.from([0, 0, 0, choose.below(6), choose.below(64), choose.below(256), ...choose.some(choose.below(40))]));
  const events = victim.takeEvents(), ends = events.flatMap(({ kind }, i) => kind === "closed" ? [i] : []);
  expect(ends).toEqual(victim.phase === "closed" ? [events.length - 1] : []);
}));

test("setups are refused with the documented codes", () => {
  const setup: SetupFrame = { kind: "setup", version: [1, 0], keepalive: 1, lifetime: 1, lease: false, resume: null, metadataMime: "a/b", dataMime: "a/b", content: EMPTY };
  const { INVALID_SETUP, REJECTED_SETUP, REJECTED_RESUME } = CODE;
  for (const [first, code] of [
    [frame(0, { ...setup, version: [2, 0] }), INVALID_SETUP], [frame(0, { ...setup, lease: true }), INVALID_SETUP],
    [frame(0, { ...setup, keepalive: 0 }), INVALID_SETUP], [frame(0, { ...setup, lifetime: 0 }), INVALID_SETUP],
    [frame(0, { ...setup, resume: bytes(1) }), REJECTED_SETUP], [frame(0, { kind: "other", type: TYPE.RESUME, ignore: false }), REJECTED_RESUME],
    [frame(1, { kind: "cancel" }), INVALID_SETUP], [bytes(1), INVALID_SETUP],
  ] as const) {
    const server = Connection.server();
    server.receive(first);
    expect([refusal(server), server.phase]).toEqual([[0, code], "closed"]);
  }
});

test("unknown and malformed frames close, unless they may be ignored", () => {
  // A type without a meaning, and a REQUEST_N without its n.
  for (const type of [0x30, TYPE.REQUEST_N]) for (const ignore of [true, false]) {
    const [a] = pair();
    a.receive(Uint8Array.from([0, 0, 0, 1, type << 2 | (ignore ? 2 : 0), 0]));
    expect(a.phase === "closed").toBe(!ignore);
  }
});

test("a responder that wants no more of a channel still answers on it", () => {
  const [a, b] = pair(), id = a.request("channel", 2, payload("ask"));
  exchange(a, b);
  b.cancel(id);
  exchange(a, b);
  a.takeEvents();
  b.send(id, payload("answer"), true);
  exchange(a, b);
  expect(a.takeEvents().map(({ kind }) => kind)).toEqual(["payload", "complete"]);
});

test("the largest n grants without limit", () => {
  const [a, b] = pair(), id = a.request("stream", MAX_N, EMPTY);
  exchange(a, b);
  a.grant(id, 5);
  expect(a.pollFrame()).toBeUndefined();
  expect(b.takeEvents()).toContainEqual({ kind: "credit", id, n: Infinity });
});

test("payloads beyond the limit end only their stream", () => {
  // In fragments, and whole in one frame.
  for (const mtu of [MIN_MTU, MAX_FRAME]) {
    const big = payload(bytes(SMALL.maxPayload), bytes(1)), [a, b] = pair({ ...SMALL, mtu }, { ...SMALL, mtu });
    const kept = a.request("stream", 1, EMPTY), request = a.request("response", 0, big);
    exchange(a, b);
    expect(a.takeEvents()).toMatchObject([{ kind: "error", id: request, error: { kind: "peer", code: CODE.CANCELED } }]);
    b.takeEvents();
    b.send(kept, big);
    exchange(a, b);
    expect(a.takeEvents()).toMatchObject([{ kind: "error", id: kept, error: { kind: "overrun" } }]);
    expect(b.takeEvents()).toEqual([{ kind: "cancel", id: kept }]);
    expect([a.phase, b.phase]).toEqual(["open", "open"]);
  }
});

test("stream ids are not reused", () => {
  const [a] = pair();
  (a as unknown as { nextId: number }).nextId = MAX_N;
  expect(a.request("response", 0, EMPTY)).toBe(MAX_N);
  expect(() => a.request("response", 0, EMPTY)).toThrow("exhausted");
});

test("a peer must read the replies it provokes", () => {
  const [a, b] = pair(LIMITS, LIMITS), ping = frame(0, { kind: "keepalive", respond: true, position: 0n, data: bytes(1 << 20) });
  // What the application sends is its own to bound.
  for (let i = 0; i < 2; i++) b.metadataPush(bytes(MAX_FRAME - 100));
  for (let i = 0; i < 100; i++) { b.receive(ping); exchange(b, a); }
  expect(b.phase).toBe("open");
  let unread = 0;
  while (b.receive(ping), b.phase === "open") unread++;
  expect(unread).toBeWithin(16, 64);
});

test("a peer can hold only so much open", () => {
  const open = (b: Connection) => [...b.streams.keys()].sort((x, y) => x - y);
  let [, b] = pair(SMALL, { ...SMALL, maxStreams: 2 });
  // Its own streams do not count against the peer's.
  b.request("response", 0, payload("b"));
  b.pollFrame();
  for (const id of [1, 3, 5]) b.receive(frame(id, ask(payload("?"))));
  expect(refusal(b)).toEqual([5, CODE.REJECTED]);
  b.receive(frame(1, { kind: "cancel" }));
  b.receive(frame(7, ask(payload("?"))));
  expect([open(b), b.pollFrame()]).toEqual([[2, 3, 7], undefined]);

  [, b] = pair(SMALL, { ...SMALL, maxUnfinished: 1000 });
  for (const id of [1, 3]) b.receive(frame(id, ask(payload(bytes(600)), true)));
  expect(refusal(b)).toEqual([3, CODE.REJECTED]);
  // Finishing the first makes room, also for its payloads.
  b.receive(frame(1, part(payload("!"))));
  b.receive(frame(5, ask(payload(bytes(1000)), true)));
  expect([open(b), b.pollFrame()]).toEqual([[1, 5], undefined]);
  b.grant(1, 2);
  b.pollFrame();
  b.receive(frame(1, part(payload("?"), true)));
  expect(refusal(b)).toEqual([1, CODE.CANCELED]);
  expect(open(b)).toEqual([5]);
});

test("empty fragments take no memory", () => {
  const [a, b] = pair(), id = a.request("stream", 1, EMPTY), empty = frame(id, part(EMPTY, true));
  exchange(a, b);
  a.receive(frame(id, part(payload("so"), true)));
  const objects = () => { Bun.gc(true); return heapStats().objectCount; }, before = objects();
  for (let n = 0; n < 100_000; n++) a.receive(empty.slice());
  expect(objects() - before).toBeLessThan(10_000);
  a.receive(frame(id, part(payload(" far"))));
  expect(a.takeEvents()).toEqual([{ kind: "payload", id, payload: payload("so far") }]);
});
