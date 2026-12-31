// One endpoint of an RSocket connection, without I/O.
//
// Feed it frames with `receive` and the application's wishes with its other methods; it
// answers with `frames` to send and `events` to act on. Names and transitions follow
// specs/rsocket.qnt; change the spec first.
import {
  CODE, HEADER, MAX_FRAME, MAX_N, MIN_MTU, Malformed, TYPE, TooLong, credited, decode, encode, fragments,
  requestHeader, size, text, utf8, type Body, type Interaction, type Payload, type SetupFrame,
} from "./frame";

export const EMPTY: Payload = { metadata: null, data: new Uint8Array() };

/**
 * Why a stream or connection ended, or a call failed:
 * - "peer": the peer said so in an ERROR, with its `code`;
 * - "closed": the connection ended first;
 * - "canceled": the peer wants no more payloads;
 * - "overrun": the peer sent more payloads than it was granted, or too large a one;
 * - "invalid": the call does not fit the stream's state.
 */
export class RSocketError extends Error {
  constructor(readonly kind: "peer" | "closed" | "canceled" | "overrun" | "invalid", message: string, readonly code?: number) {
    super(message);
    this.name = "RSocketError";
  }
}
const closed = (why: string) => new RSocketError("closed", why);
const invalid = (why: string) => new RSocketError("invalid", why);
const overran = () => new RSocketError("overrun", "the peer exceeded its credit or the payload limit");
const fromPeer = (code: number, data: Uint8Array) => new RSocketError("peer", text(data), code);

/** What a client tells the server about its connection. */
export type Setup = {
  /** Milliseconds between the client's keepalives. */
  keepalive: number;
  /** Milliseconds of silence after which the peer is dead. */
  lifetime: number;
  metadataMime: string;
  dataMime: string;
  payload: Payload;
};
export const SETUP: Setup = {
  keepalive: 20_000, lifetime: 90_000,
  metadataMime: "application/octet-stream", dataMime: "application/octet-stream", payload: EMPTY,
};

export type Limits = {
  /** The longest frame to send, 64 to 16,777,215 bytes; longer payloads are fragmented. */
  mtu: number;
  /** The largest payload to accept, metadata included. */
  maxPayload: number;
  /** Streams the peer may have open at once. */
  maxStreams: number;
  /** Bytes to hold of all the peer's payloads whose fragments are still arriving. */
  maxUnfinished: number;
};
export const LIMITS: Limits = { mtu: MAX_FRAME, maxPayload: 64 << 20, maxStreams: 1024, maxUnfinished: 64 << 20 };

/**
 * - "opening": a client that has seen no sign of acceptance yet; it may already ask.
 * - "awaiting": a server that has received no SETUP.
 * - "deciding": a server whose application has the SETUP. Feed it nothing more until
 *   `accept` or `reject`.
 * - "draining": finishing the live streams, then closing.
 * - "closed": send the remaining frames, then close the transport.
 */
export type Phase = "opening" | "awaiting" | "deciding" | "open" | "draining" | "closed";

export type Event =
  | { kind: "setup"; setup: Setup }
  /** The peer asks. A channel's receiving half has no credit yet. */
  | { kind: "request"; id: number; interaction: Interaction; payload: Payload }
  | { kind: "payload"; id: number; payload: Payload }
  /** The peer sends no more payloads. */
  | { kind: "complete"; id: number }
  /** The stream ended abnormally. */
  | { kind: "error"; id: number; error: RSocketError }
  /** The peer wants no more payloads. This ends the stream unless this endpoint requested a
   * channel it is still receiving from. */
  | { kind: "cancel"; id: number }
  /** The peer accepts `n` more payloads. */
  | { kind: "credit"; id: number; n: number }
  | { kind: "metadataPush"; metadata: Uint8Array }
  /** The connection ended, with an error unless it was drained. */
  | { kind: "closed"; error: RSocketError | null };

/** A payload whose fragments are still arriving. */
class Partial {
  private metadata: Growing | null = null;
  private readonly data = new Growing();
  size = 0;
  push(content: Payload): void {
    if (content.metadata) (this.metadata ??= new Growing()).push(content.metadata);
    this.data.push(content.data);
    this.size += size(content);
  }
  finish(): Payload { return { metadata: this.metadata?.whole() ?? null, data: this.data.whole() }; }
}
/** Bytes that arrive in chunks. It keeps none of those, as a peer may send any number of empty
 * ones. */
class Growing {
  private bytes = new Uint8Array(0);
  private length = 0;
  push(chunk: Uint8Array): void {
    const length = this.length + chunk.length;
    if (length > this.bytes.length) {
      const larger = new Uint8Array(Math.max(length, 2 * this.length));
      larger.set(this.whole());
      this.bytes = larger;
    }
    this.bytes.set(chunk, this.length);
    this.length = length;
  }
  whole(): Uint8Array { return this.bytes.subarray(0, this.length); }
}

export type Stream = {
  interaction: Interaction;
  /** The peer may still send payloads, `credit` more of them. */
  inOpen: boolean;
  credit: number;
  /** This endpoint may still send payloads, `demand` more of them. */
  outOpen: boolean;
  demand: number;
  partial: Partial | null;
  /** The request is whole, so the application knows the stream. */
  asked: boolean;
  /** The responder of a channel has granted nothing yet: its first grant counts the
   * request's own payload. */
  first: boolean;
};

const isSetupCode = (code: number) => code >= CODE.INVALID_SETUP && code <= CODE.REJECTED_RESUME;
/** Credit after `n` more, which never runs out once it was `MAX_N`. */
const add = (credit: number, n: number) => n === MAX_N ? Infinity : credit + n;
const checkN = (n: number) => { if (!Number.isInteger(n) || n < 1 || n > MAX_N) throw invalid("n must be 1 to 2147483647"); };

/** Replies a peer may leave unread, enough for two of the longest echoes. */
const MAX_UNREAD = 2 * MAX_FRAME;
/** What keeping one frame costs beside its bytes, about. */
const FRAME_COST = 64;

export class Connection {
  phase: Phase;
  accepted = false;
  readonly streams = new Map<number, Stream>();
  private nextId: number;
  /** Each with what it adds to `unread`. */
  private readonly waiting: [frame: Uint8Array, unread: number][] = [];
  private raised: Event[] = [];
  private receiving = false;
  /** The size of the waiting frames that only answer the peer's. */
  private unread = 0;

  private constructor(readonly role: "client" | "server", private readonly limits: Limits) {
    if (!Number.isInteger(limits.mtu) || limits.mtu < MIN_MTU || limits.mtu > MAX_FRAME) throw invalid("mtu must be 64 to 16777215");
    this.phase = role === "client" ? "opening" : "awaiting";
    this.nextId = role === "client" ? 1 : 2;
  }

  /** A client, which sends its SETUP at once. */
  static client(setup: Setup = SETUP, limits: Limits = LIMITS): Connection {
    const client = new Connection("client", limits);
    if (!(setup.keepalive > 0 && setup.lifetime > 0)) throw invalid("keepalive and lifetime must be positive");
    const { keepalive, lifetime, metadataMime, dataMime, payload: content } = setup;
    client.pushChecked(0, { kind: "setup", version: [1, 0], keepalive, lifetime, lease: false, resume: null, metadataMime, dataMime, content }, "SETUP");
    return client;
  }
  static server(limits: Limits = LIMITS): Connection { return new Connection("server", limits); }

  /** Whether the stream exists: either side may still send on it. */
  isLive(id: number): boolean { return this.streams.has(id); }
  /** The next frame to send. */
  pollFrame(): Uint8Array | undefined {
    const next = this.waiting.shift();
    if (next) this.unread -= next[1];
    return next?.[0];
  }
  /** What happened since the last call. */
  takeEvents(): Event[] {
    const raised = this.raised;
    this.raised = [];
    return raised;
  }

  private mine(id: number): boolean { return (id % 2 === 1) === (this.role === "client"); }
  private running(): boolean { return this.phase === "opening" || this.phase === "open" || this.phase === "draining"; }

  private push(stream: number, body: Body): void {
    const frame = encode({ stream, body }), unread = this.receiving ? frame.length + FRAME_COST : 0;
    this.unread += unread;
    this.waiting.push([frame, unread]);
  }
  private pushChecked(stream: number, body: Body, what: string): void {
    try { this.push(stream, body); } catch (error) {
      throw error instanceof TooLong ? invalid(`${what} does not fit a frame`) : error;
    }
  }
  /** An ERROR frame, its message cut to fit one frame. */
  private pushError(stream: number, code: number, message: string): void {
    const data = utf8(message);
    let end = Math.min(data.length, this.limits.mtu - HEADER - 4);
    // Not within a character.
    while (end < data.length && (data[end]! & 0xc0) === 0x80) end--;
    this.push(stream, { kind: "error", code, data: data.subarray(0, end) });
  }

  /** Forget streams on which neither side may send, and finish draining. */
  private settle(id: number): void {
    const s = this.streams.get(id);
    if (s && !s.inOpen && !s.outOpen && !s.partial) this.streams.delete(id);
    if (this.phase === "draining" && this.streams.size === 0) this.close(null);
  }
  /** End every stream and the connection. */
  private close(error: RSocketError | null): void {
    if (this.phase === "closed") return;
    this.phase = "closed";
    const why = error?.message ?? "drained", streams = [...this.streams];
    this.streams.clear();
    for (const [id, stream] of streams) this.signalEnd(id, stream, closed(why));
    this.raised.push({ kind: "closed", error });
  }
  private fatal(code: number, message: string): void {
    this.pushError(0, code, message);
    this.close(closed(message));
  }
  /** Tell the application that a whole stream ended. */
  private signalEnd(id: number, stream: Stream, error: RSocketError): void {
    if (stream.asked) this.raised.push(stream.inOpen ? { kind: "error", id, error } : { kind: "cancel", id });
  }

  // ------------------------------------------------------------------ receiving

  /** Handle one frame from the peer. One that provokes replies without reading them loses the
   * connection. */
  receive(bytes: Uint8Array): void {
    this.receiving = true;
    try { this.receiveFrame(bytes); } finally { this.receiving = false; }
    if (this.unread > MAX_UNREAD && this.phase !== "closed") this.fatal(CODE.CONNECTION_ERROR, "too many replies are unread");
  }
  private receiveFrame(bytes: Uint8Array): void {
    if (this.phase === "closed") return;
    if (this.phase === "awaiting") return this.receiveSetup(bytes);
    if (this.phase === "deciding") throw invalid("receive before the SETUP was answered");
    let id: number, body: Body;
    try { ({ stream: id, body } = decode(bytes)); } catch (error) {
      if (!(error instanceof Malformed)) throw error;
      return error.ignore ? undefined : this.fatal(CODE.CONNECTION_ERROR, "malformed frame");
    }
    // Everything but a refusal tells a client that it was accepted.
    if (this.role === "client" && !(id === 0 && body.kind === "error" && isSetupCode(body.code))) {
      this.accepted = true;
      if (this.phase === "opening") this.phase = "open";
    }
    if (body.kind === "other") {
      if (body.ignore) return;
      if (body.type === TYPE.RESUME && this.role === "server") return this.fatal(CODE.CONNECTION_ERROR, "RESUME after SETUP");
      if (![TYPE.LEASE, TYPE.RESUME, TYPE.RESUME_OK].some(type => type === body.type)) this.fatal(CODE.CONNECTION_ERROR, "unknown frame type");
    } else if (id === 0) this.receiveConnection(body);
    else this.receiveStream(id, body);
  }
  private receiveSetup(bytes: Uint8Array): void {
    let refusal: [code: number, why: string] = [CODE.INVALID_SETUP, "the first frame must be SETUP"];
    try {
      const { stream, body } = decode(bytes);
      if (stream === 0 && body.kind === "setup") {
        const refused = this.refuse(body);
        if (!refused) {
          const { keepalive, lifetime, metadataMime, dataMime, content: payload } = body;
          this.phase = "deciding";
          this.raised.push({ kind: "setup", setup: { keepalive, lifetime, metadataMime, dataMime, payload } });
          return;
        }
        refusal = refused;
      } else if (stream === 0 && body.kind === "other" && body.type === TYPE.RESUME) refusal = [CODE.REJECTED_RESUME, "resume is not supported"];
    } catch (error) { if (!(error instanceof Malformed)) throw error; }
    this.fatal(...refusal);
  }
  private refuse(setup: SetupFrame): [code: number, why: string] | null {
    if (setup.version[0] !== 1 || setup.version[1] !== 0) return [CODE.INVALID_SETUP, "unsupported version"];
    if (setup.resume) return [CODE.REJECTED_SETUP, "resume is not supported"];
    if (setup.lease) return [CODE.INVALID_SETUP, "lease is not supported"];
    if (setup.keepalive === 0 || setup.lifetime === 0) return [CODE.INVALID_SETUP, "keepalive and lifetime must be positive"];
    return null;
  }
  private receiveConnection(body: Body): void {
    if (body.kind === "keepalive" && body.respond) this.push(0, { kind: "keepalive", respond: false, position: 0n, data: body.data });
    else if (body.kind === "metadataPush") this.raised.push(body);
    else if (body.kind === "error") {
      if (isSetupCode(body.code) && this.accepted) return;
      if (body.code === CODE.CONNECTION_CLOSE) {
        this.phase = "draining";
        this.settle(0);
      } else this.close(fromPeer(body.code, body.data));
    }
  }
  private receiveStream(id: number, body: Body): void {
    const s = this.streams.get(id);
    if (body.kind === "request") this.receiveRequest(id, body);
    else if (s) switch (body.kind) {
      case "payload": this.receivePayload(id, s, body); break;
      case "requestN":
        if (s.outOpen && s.interaction !== "response") {
          const before = s.demand;
          s.demand = add(before, body.n);
          if (s.demand > before && s.asked) this.raised.push({ kind: "credit", id, n: s.demand === Infinity ? Infinity : body.n });
        }
        break;
      case "error":
        this.streams.delete(id);
        this.signalEnd(id, s, fromPeer(body.code, body.data));
        break;
      case "cancel":
        // A responder stops only a channel's payloads to it.
        if (this.mine(id)) {
          if (!s.outOpen) break;
          s.outOpen = false;
        } else this.streams.delete(id);
        if (s.asked) this.raised.push({ kind: "cancel", id });
        break;
    }
    this.settle(id);
  }
  private receiveRequest(id: number, { interaction, n, follows, complete, content }: Body & { kind: "request" }): void {
    if (this.mine(id) || this.isLive(id)) return;
    const answered = interaction !== "fnf", refuse = (why: string) => { if (answered) this.pushError(id, CODE.REJECTED, why); };
    if (this.phase === "draining") return refuse("the connection is closing");
    let theirs = 0;
    for (const id of this.streams.keys()) if (!this.mine(id)) theirs++;
    if (theirs >= this.limits.maxStreams) return refuse("too many open streams");
    if (credited(interaction) && n === 0) return this.pushError(id, CODE.INVALID, "the initial request n must be positive");
    const channel = interaction === "channel";
    const s: Stream = {
      interaction, credit: 0, partial: null, asked: false, first: channel,
      // A request that is both fragmented and complete has no payload but its own.
      inOpen: channel && !(follows && complete),
      outOpen: answered, demand: credited(interaction) ? add(0, n) : Number(answered),
    };
    this.streams.set(id, s);
    if (follows) {
      s.partial = new Partial();
      this.reassemble(id, s, content, null);
    } else if (size(content) > this.limits.maxPayload) this.overrun(id, s);
    else this.ask(id, s, content, complete);
  }
  /** The request is whole: tell the application. */
  private ask(id: number, s: Stream, payload: Payload, last: boolean): void {
    s.asked = true;
    s.inOpen &&= !last;
    this.raised.push({ kind: "request", id, interaction: s.interaction, payload });
    if (s.interaction !== "fnf") this.raised.push({ kind: "credit", id, n: s.demand });
    if (s.interaction === "channel" && !s.inOpen) this.raised.push({ kind: "complete", id });
  }
  private receivePayload(id: number, s: Stream, { follows, complete, next, content }: Body & { kind: "payload" }): void {
    // COMPLETE overrides FOLLOWS, and a response is always the last.
    const last = complete || !follows ? complete || s.interaction === "response" : null;
    if (!s.asked) return this.reassemble(id, s, content, last);
    if (!s.inOpen) return;
    // COMPLETE alone, even amid fragments.
    if (!next && last) {
      s.inOpen = false;
      s.partial = null;
      this.raised.push({ kind: "complete", id });
      return;
    }
    if (!s.partial) {
      if (!next && !follows) return; // neither NEXT nor COMPLETE
      if (s.credit === 0) return this.overrun(id, s);
      s.credit--;
      if (last !== null) return size(content) > this.limits.maxPayload ? this.overrun(id, s) : this.deliver(id, s, content, last);
      s.partial = new Partial();
    }
    this.reassemble(id, s, content, last);
  }
  /** Add a fragment. `last` is null unless it is the final one, and then says whether it also
   * completes the peer's side. */
  private reassemble(id: number, s: Stream, content: Payload, last: boolean | null): void {
    const partial = s.partial!;
    partial.push(content);
    if (partial.size > this.limits.maxPayload) return this.overrun(id, s);
    let unfinished = 0;
    for (const { partial } of this.streams.values()) unfinished += partial?.size ?? 0;
    if (unfinished > this.limits.maxUnfinished) {
      if (s.asked) return this.overrun(id, s);
      this.streams.delete(id);
      if (s.interaction !== "fnf") this.pushError(id, CODE.REJECTED, "too many unfinished requests");
    } else if (last !== null) {
      s.partial = null;
      if (s.asked) this.deliver(id, s, partial.finish(), last);
      else this.ask(id, s, partial.finish(), last);
    }
  }
  private deliver(id: number, s: Stream, payload: Payload, last: boolean): void {
    this.raised.push({ kind: "payload", id, payload });
    if (last) {
      s.inOpen = false;
      this.raised.push({ kind: "complete", id });
    }
  }
  /** The peer sent more than it may, which ends the stream. */
  private overrun(id: number, s: Stream): void {
    const error = overran();
    this.streams.delete(id);
    if (this.mine(id)) this.push(id, { kind: "cancel" });
    else if (s.interaction !== "fnf") this.pushError(id, CODE.CANCELED, error.message);
    if (s.asked) this.raised.push({ kind: "error", id, error });
  }

  // ---------------------------------------------------------------- application

  /** Accept the client's SETUP. */
  accept(): void {
    if (this.phase !== "deciding") throw invalid("no SETUP to accept");
    this.phase = "open";
    this.accepted = true;
  }
  /** Refuse the client's SETUP and close. Once it was accepted, only close. */
  reject(message: string): void {
    if (this.phase !== "closed") this.fatal(this.phase === "deciding" ? CODE.REJECTED_SETUP : CODE.CONNECTION_ERROR, message);
  }

  /** Ask the peer, and return the stream's id. `n` is the initial credit of a stream or
   * channel; `last` opens a channel without further payloads. */
  request(interaction: Interaction, n: number, payload: Payload, last = false): number {
    if (this.phase !== "opening" && this.phase !== "open") throw closed("the connection is closing");
    if (credited(interaction)) checkN(n);
    if (last && interaction !== "channel") throw invalid("only a channel's request can be the last");
    const id = this.nextId;
    // Reuse is only recommended with resumption.
    if (id > MAX_N) throw invalid("stream ids are exhausted; open a new connection");
    this.nextId += 2;
    n = credited(interaction) ? n : 0;
    let first = true;
    for (const [content, follows] of fragments(payload, this.limits.mtu, requestHeader(interaction))) {
      const complete = last && !follows;
      this.push(id, first ? { kind: "request", interaction, n, follows, complete, content } : { kind: "payload", follows, complete, next: true, content });
      first = false;
    }
    this.streams.set(id, {
      interaction, inOpen: interaction !== "fnf", credit: add(0, Math.max(n, 1)),
      outOpen: interaction === "channel" && !last, demand: 0, partial: null, asked: true, first: false,
    });
    this.settle(id);
    return id;
  }

  private known(id: number): Stream {
    if (!this.running()) throw closed("the connection is closed");
    const s = this.streams.get(id);
    if (!s?.asked) throw invalid("the stream has ended");
    return s;
  }
  private sending(id: number): Stream {
    const s = this.known(id);
    if (!s.outOpen) throw invalid("this side of the stream has ended");
    return s;
  }
  /** Send a payload for one credit. `last` completes this side with it, as a response always
   * does. */
  send(id: number, payload: Payload, last = false): void {
    const s = this.sending(id);
    if (s.demand === 0) throw invalid("no credit");
    s.demand--;
    last ||= s.interaction === "response";
    s.outOpen = !last;
    for (const [content, follows] of fragments(payload, this.limits.mtu, HEADER))
      this.push(id, { kind: "payload", follows, complete: last && !follows, next: true, content });
    this.settle(id);
  }
  /** Send no more payloads. */
  complete(id: number): void {
    this.sending(id).outOpen = false;
    this.push(id, { kind: "payload", follows: false, complete: true, next: false, content: EMPTY });
    this.settle(id);
  }
  /** Fail this side, which ends the stream. */
  abort(id: number, code: number, message: string): void {
    this.sending(id);
    this.streams.delete(id);
    this.pushError(id, code, message);
    this.settle(id);
  }
  /** Accept no more payloads. A requester ends the stream; a channel's responder can go on
   * sending. */
  cancel(id: number): void {
    const s = this.known(id);
    if (!s.inOpen) throw invalid("the peer has completed");
    if (this.mine(id)) this.streams.delete(id);
    else {
      s.inOpen = false;
      s.partial = null;
    }
    this.push(id, { kind: "cancel" });
    this.settle(id);
  }
  /** Accept `n` more payloads. A channel's responder first grants for the payload the request
   * carried. */
  grant(id: number, n: number): void {
    checkN(n);
    const s = this.known(id);
    if (!s.inOpen || s.interaction === "response") throw invalid("the peer has no more payloads to grant");
    if (s.first && n < MAX_N) n--;
    s.first = false;
    // Unlimited credit needs no further grants.
    if (n === 0 || s.credit === Infinity) return;
    s.credit = add(s.credit, n);
    this.push(id, { kind: "requestN", n });
  }
  metadataPush(metadata: Uint8Array): void {
    if (!this.running()) throw closed("the connection is closed");
    this.pushChecked(0, { kind: "metadataPush", metadata }, "metadata");
  }
  /** Ask the peer to prove it is alive by echoing `data`. */
  keepalive(data: Uint8Array = EMPTY.data): void {
    if (this.running()) this.push(0, { kind: "keepalive", respond: true, position: 0n, data });
  }
  /** Refuse new requests, finish the live streams, then close. */
  drain(): void {
    if (this.phase !== "opening" && this.phase !== "open") return;
    this.pushError(0, CODE.CONNECTION_CLOSE, "closing");
    this.phase = "draining";
    this.settle(0);
  }
  /** The peer stopped responding. */
  expire(): void {
    if (this.phase !== "closed") this.fatal(CODE.CONNECTION_ERROR, "no keepalive within the lifetime");
  }
  /** The transport ended. */
  disconnect(why: string): void { this.close(closed(why)); }
}
