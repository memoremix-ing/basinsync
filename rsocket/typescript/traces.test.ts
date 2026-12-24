// Replays traces of specs/rsocket.qnt against two connections, comparing both and every frame
// in flight after each step, as rsocket/src/connection/mbt.rs does.
//
// Payloads hold their number, and split ones are sized to need two fragments.
// BASINSYNC_MBT_TRACES (default 40) deepens a run; QUINT_SEED reproduces one.
import { expect, test } from "bun:test";
import { mkdtempSync, readFileSync, readdirSync, rmSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { Connection, EMPTY, SETUP, type Event } from "./connection";
import { CODE, MIN_MTU, decode, encode, type Body, type Interaction, type Payload } from "./frame";

const LIMITS = { mtu: MIN_MTU, maxPayload: 1 << 10, maxStreams: 1024, maxUnfinished: 1 << 20 };
const IDS = [1, 2, 3], ENDS = ["client", "server"] as const;
type Side = typeof ENDS[number];
type Seen = { kind: string; text: string; n: number; part: number; value: boolean; last: boolean };
type At = [Side, number];

/** A value of the trace format: records and strings as they are, sets and tuples as arrays, and
 * maps as objects. */
function plain(value: any): any {
  if (Array.isArray(value)) return value.map(plain);
  if (value === null || typeof value !== "object") return value;
  if ("#bigint" in value) return Number(value["#bigint"]);
  if ("#tup" in value) return value["#tup"].map(plain);
  if ("#set" in value) return value["#set"].map(plain);
  if ("#map" in value) return Object.fromEntries(value["#map"].map(plain));
  return Object.fromEntries(Object.entries(value).map(([key, field]) => [key, plain(field)]));
}

const codeName = (code: number) => Object.entries(CODE).find(([, value]) => value === code)?.[0] ?? "?";
const bytes = (...data: number[]) => new Uint8Array(data);
const payload = (n: number, split: boolean): Payload => ({ metadata: null, data: new Uint8Array(split ? MIN_MTU + 6 : 1).fill(n) });
function number(data: Uint8Array): number {
  expect(data.every(byte => byte === data[0])).toBe(true);
  return data[0] ?? 0;
}

/** A frame as the spec writes it; `rest` when it continues a fragment. */
function describe(frame: Uint8Array, rest: boolean): Seen {
  const seen = (kind: string, fields: Partial<Seen> = {}): Seen => ({ kind, text: "", n: 0, part: 0, value: false, last: false, ...fields });
  const part = (follows: boolean) => follows ? 1 : rest ? 2 : 0, { body } = decode(frame);
  switch (body.kind) {
    case "setup": return seen("SETUP", { text: body.version[0] !== 1 ? "version" : body.resume ? "resume" : body.lease ? "lease" : "valid" });
    case "keepalive": return seen(body.respond ? "PING" : "PONG", { n: number(body.data), text: body.data.length ? "" : "missing" });
    case "request": return seen("REQUEST", { text: body.interaction, n: body.n, part: part(body.follows), value: true, last: body.complete });
    case "payload": return seen("PAYLOAD", { n: number(body.content.data), part: part(body.follows), value: body.next, last: body.complete });
    case "requestN": return seen("REQUEST_N", { n: body.n });
    case "cancel": return seen("CANCEL");
    case "error": return seen("ERROR", { text: codeName(body.code) });
    default: throw new Error(`sent ${body.kind}`);
  }
}
/** A frame that a misbehaving peer sends. */
function stray(stream: number, { kind, text, n }: Seen): Uint8Array {
  const content = { metadata: null, data: bytes(n) }, flags = { follows: false, complete: false };
  const bodies: Record<string, () => Body> = {
    REQUEST: () => ({ kind: "request", interaction: text as Interaction, n, ...flags, content }),
    PAYLOAD: () => ({ kind: "payload", next: true, ...flags, content }),
    REQUEST_N: () => ({ kind: "requestN", n }),
    CANCEL: () => ({ kind: "cancel" }),
    ERROR: () => ({ kind: "error", code: CODE[text as keyof typeof CODE], data: bytes() }),
  };
  return kind === "SETUP" ? firstFrame("valid") : encode({ stream, body: bodies[kind]!() });
}
/** The client's first frame. */
function firstFrame(setup: string): Uint8Array {
  const { body } = decode(Connection.client(SETUP, LIMITS).pollFrame()!);
  if (body.kind !== "setup") throw new Error("a client begins with SETUP");
  const variants: Record<string, Body> = {
    valid: body, version: { ...body, version: [2, 0] }, resume: { ...body, resume: bytes(1) }, lease: { ...body, lease: true },
    missing: { kind: "keepalive", respond: true, position: 0n, data: bytes() },
  };
  return encode({ stream: 0, body: variants[setup]! });
}

class Peer {
  pings = 0;
  readonly pongs: number[] = [];
  /** Frames sent and not yet delivered, by stream, and as the spec writes them. */
  wire: Record<number, { frame: Uint8Array; seen: Seen }[]> = { 0: [], 1: [], 2: [], 3: [] };
  readonly seen: Record<number, { kind: string; n: number; text: string }[]> = { 1: [], 2: [], 3: [] };
  readonly sent: Record<number, number> = { 1: 0, 2: 0, 3: 0 };
  constructor(readonly connection: Connection) {}

  post(frame: Uint8Array): void {
    const queue = this.wire[decode(frame).stream]!;
    // Only whole payloads are sent, so a fragment follows its first part.
    queue.push({ frame, seen: describe(frame, queue.at(-1)?.seen.part === 1) });
  }
  signal(id: number, kind: string, n = 0, text = ""): void { this.seen[id]!.push({ kind, n, text }); }
  /** Take a step, then collect what it produced. */
  step(act: (connection: Connection) => void): void {
    act(this.connection);
    for (let frame; (frame = this.connection.pollFrame());) this.post(frame);
    for (const event of this.connection.takeEvents()) this.hear(event);
  }
  private hear(event: Event): void {
    if (event.kind === "request") this.signal(event.id, "request", event.payload.data[0], event.interaction);
    else if (event.kind === "payload") this.signal(event.id, "payload", event.payload.data[0]);
    else if (event.kind === "complete" || event.kind === "cancel") this.signal(event.id, event.kind);
    else if (event.kind === "error") this.signal(event.id, "error", 0, event.error.kind === "peer" ? codeName(event.error.code!) : event.error.kind.toUpperCase());
    else if (event.kind === "metadataPush") throw new Error("no metadata was pushed");
  }

  /** What the spec's variables say of this side. */
  end() {
    const { phase, accepted, streams } = this.connection;
    const half = (id: number) => {
      const s = streams.get(id);
      return s ? { kind: s.interaction, inOpen: s.inOpen, credit: s.credit, outOpen: s.outOpen, demand: s.demand, part: s.partial !== null, asked: s.asked, first: s.first }
        : { kind: "none", inOpen: false, credit: 0, outOpen: false, demand: 0, part: false, asked: false, first: false };
    };
    const ids = ((this.connection as unknown as { nextId: number }).nextId - 1) >> 1;
    return { phase, accepted, ids, streams: Object.fromEntries(IDS.map(id => [id, half(id)])), pings: this.pings, pongs: this.pongs };
  }
}

class Pair {
  peers!: Record<Side, Peer>;
  connect(setup: string): void {
    const client = Connection.client(SETUP, LIMITS);
    client.pollFrame();
    this.peers = { client: new Peer(client), server: new Peer(Connection.server(LIMITS)) };
    this.peers.client.post(firstFrame(setup));
  }
  deliver([e, id]: At): void {
    const { frame } = this.peers[e === "client" ? "server" : "client"].wire[id]!.shift()!, { body } = decode(frame), peer = this.peers[e];
    if (body.kind === "keepalive" && !body.respond) peer.pongs.push(body.data[0] ?? 0);
    peer.step(c => c.receive(frame));
  }
  /** The steps of the trace, by the action's name and its picks. */
  readonly actions: Record<string, (picks: any) => void> = {
    init: ({ setup }) => this.connect(setup),
    start_valid: () => this.connect("valid"),
    // Reached by the steps that lead there.
    start_channel: () => {
      this.connect("valid");
      this.deliver(["server", 0]);
      this.actions.answer!({ accept: 1 });
      this.actions.request!({ e: "client", kind: "channel", n: 1, split: false, last: false });
      this.deliver(["server", 1]);
      this.actions.grant!({ x: ["server", 1], n: 2 });
      this.deliver(["client", 1]);
    },
    deliver: ({ x }) => this.deliver(x),
    answer: ({ accept }) => this.peers.server.step(c => accept > 0 ? c.accept() : c.reject("no")),
    request: ({ e, kind, n, split, last }) => this.on([e, 0]).step(c => c.request(kind, n, payload(0, split), last)),
    send: ({ x, split, last }) => this.on(x).step(c => c.send(x[1], payload(++this.on(x).sent[x[1]]!, split), last)),
    complete: ({ x }) => this.on(x).step(c => c.complete(x[1])),
    abort: ({ x }) => this.stop(x, c => c.abort(x[1], CODE.APPLICATION_ERROR, "no")),
    cancel: ({ x }) => this.stop(x, c => c.cancel(x[1])),
    grant: ({ x, n }) => this.on(x).step(c => c.grant(x[1], n)),
    ping: ({ e }) => this.on([e, 0]).step(c => c.keepalive(bytes(++this.on([e, 0]).pings))),
    drain: ({ e }) => this.on([e, 0]).step(c => c.drain()),
    eof: ({ e }) => this.on([e, 0]).step(c => c.disconnect("transport")),
    hangup: () => {
      for (const e of ENDS) this.actions.eof!({ e });
      for (const e of ENDS) this.peers[e].wire = { 0: [], 1: [], 2: [], 3: [] };
    },
    stray: ({ e, f }) => this.on([e, 0]).step(c => c.receive(stray(f[0], f[1]))),
    overrun: ({ x }) => this.on(x).step(c => c.receive(encode({ stream: x[1], body: { kind: "payload", follows: false, complete: false, next: true, content: { ...EMPTY, data: bytes(4) } } }))),
  };
  private on([e]: At): Peer { return this.peers[e]; }
  private stop(x: At, act: (connection: Connection) => void): void {
    this.on(x).signal(x[1], "stop");
    this.on(x).step(act);
  }
  state() {
    const each = <T>(of: (peer: Peer) => T) => ({ client: of(this.peers.client), server: of(this.peers.server) });
    const wire = (peer: Peer) => Object.fromEntries(Object.entries(peer.wire).map(([id, queue]) => [id, queue.map(({ seen }) => seen)]));
    return { wire: each(wire), ends: each(peer => peer.end()), seen: each(peer => peer.seen) };
  }
}

/** Three starting points: any SETUP, a valid one, and an open channel. */
for (const init of ["init", "start_valid", "start_channel"]) test.concurrent(`traces from ${init}`, async () => {
  const traces = Bun.env.BASINSYNC_MBT_TRACES ?? "40", seed = Bun.env.QUINT_SEED ?? `0x${crypto.getRandomValues(new Uint32Array(1))[0]!.toString(16)}`;
  const directory = mkdtempSync(join(tmpdir(), "rsocket-traces-"));
  try {
    const spec = join(import.meta.dir, "../../specs/rsocket.qnt");
    const quint = Bun.spawn(["quint", "run", spec, "--main", "rsocket", "--init", init, "--seed", seed, "--max-samples", traces, "--n-traces", traces,
      "--max-steps", "60", "--mbt", "--verbosity", "0", "--out-itf", join(directory, "{seq}.itf.json")], { stdout: "pipe", stderr: "pipe" });
    const [errors, code] = await Promise.all([new Response(quint.stderr).text(), quint.exited]);
    expect(code, errors).toBe(0);
    const files = readdirSync(directory), pair = new Pair();
    expect(files.length).toBeGreaterThan(0);
    for (const file of files) {
      const { states } = JSON.parse(readFileSync(join(directory, file), "utf8"));
      for (const [index, raw] of states.entries()) {
        const { wire, ends, seen, "mbt::actionTaken": action, "mbt::nondetPicks": options } = plain(raw);
        const picks = Object.fromEntries(Object.entries<any>(options).filter(([, pick]) => pick.tag === "Some").map(([name, pick]) => [name, pick.value]));
        const where = `QUINT_SEED=${seed} ${file} step ${index}: ${action} ${JSON.stringify(picks)}`;
        try {
          pair.actions[action]!(picks);
          expect(pair.state()).toEqual({ wire, ends, seen });
        } catch (error) { throw new Error(where, { cause: error }); }
      }
    }
  } finally { rmSync(directory, { recursive: true }); }
}, 120_000);
