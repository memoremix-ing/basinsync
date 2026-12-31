// An RSocket client over the WebSocket that browsers and other runtimes have.
//
// Payloads are read as async iterators, which keep the peer's credit at a window and cancel
// when left early, and are sent from async iterables, for as much credit as the peer gives.
import { Connection, LIMITS, RSocketError, SETUP, type Event, type Limits, type Setup } from "./connection";
import { CODE, type Interaction, type Payload } from "./frame";

export { RSocketError, type Limits, type Payload, type Setup };

/** Bytes that wait in the WebSocket before payloads are held back, and how often to look:
 * nothing tells when they are gone. */
const BUFFERED = 256 << 10, LOOK = 5;
/** Payloads to have granted at once, unless a request says otherwise. */
const WINDOW = 16;

/** Answers the peer's requests; those it has no method for are rejected. What a method throws
 * fails its stream, with an `RSocketError`'s own code. */
export type Responder = {
  fireAndForget?(request: Payload): unknown;
  requestResponse?(request: Payload): Promise<Payload | null>;
  requestStream?(request: Payload): AsyncIterable<Payload>;
  /** `input` starts with the request's own payload. */
  requestChannel?(input: Receiver): AsyncIterable<Payload>;
  metadataPush?(metadata: Uint8Array): void;
};
export type Options = { setup?: Partial<Setup>; limits?: Partial<Limits>; responder?: Responder };

/** What the driver does for one end of a stream, unless the stream has ended. */
type Act = (act: (connection: Connection, id: number) => void) => void;
type Result = IteratorResult<Payload, undefined>;

/** The peer's payloads. Leaving a `for await` early cancels them. */
export class Receiver implements AsyncIterableIterator<Payload, undefined> {
  private readonly items: Payload[] = [];
  private readonly waiting: PromiseWithResolvers<Result>[] = [];
  /** Set once there are no more to come: null when the peer completed. */
  private end?: RSocketError | null;
  /** Payloads taken since the last grant. */
  private taken = 0;
  /** `granted` is false for a channel's responder, which has yet to grant any. */
  constructor(private readonly act: Act, private readonly window: number, private granted = true) {}

  [Symbol.asyncIterator](): this { return this; }
  next(): Promise<Result> {
    if (!this.granted) {
      this.granted = true;
      this.act((connection, id) => connection.grant(id, this.window));
    }
    const wait = Promise.withResolvers<Result>();
    this.waiting.push(wait);
    this.settle();
    return wait.promise;
  }
  /** Give readers what there is, in order. */
  private settle(): void {
    while (this.waiting.length > 0 && (this.items.length > 0 || this.end !== undefined)) {
      const { resolve, reject } = this.waiting.shift()!, item = this.items.shift();
      if (item) {
        resolve({ done: false, value: item });
        if (this.end === undefined && ++this.taken >= Math.ceil(this.window / 2)) {
          const n = this.taken;
          this.taken = 0;
          this.act((connection, id) => connection.grant(id, n));
        }
      } else if (this.end) {
        reject(this.end);
        // Once; after that it is only done.
        this.end = null;
      } else resolve({ done: true, value: undefined });
    }
  }
  /** Want no more. */
  cancel(): void {
    const wanted = this.end === undefined;
    this.items.length = 0;
    this.finish(null);
    if (wanted) this.act((connection, id) => connection.cancel(id));
  }
  async return(): Promise<Result> {
    this.cancel();
    return { done: true, value: undefined };
  }

  /** @internal */
  give(payload: Payload): void {
    if (this.end !== undefined) return;
    this.items.push(payload);
    this.settle();
  }
  /** @internal */
  finish(end: RSocketError | null): void {
    if (this.end !== undefined) return;
    this.end = end;
    this.settle();
  }
}

/** The peer's wish for this end's payloads. */
class Demand {
  isStopped = false;
  private credit = 0;
  private wake = () => {};
  add(n: number): void { this.credit += n; this.wake(); }
  /** The peer wants no more. */
  stop(): void { this.isStopped = true; this.wake(); }
  /** Wait to send one, or until the peer wants none. */
  async take(): Promise<void> {
    while (this.credit === 0 && !this.isStopped) await new Promise<void>(resolve => { this.wake = resolve; });
    this.credit--;
  }
  /** What `other` comes to, or undefined if the peer wants no more before. */
  before<T>(other: Promise<T>): Promise<T | undefined> {
    return new Promise((resolve, reject) => {
      this.wake = () => { if (this.isStopped) resolve(undefined); };
      this.wake();
      other.then(resolve, reject);
    });
  }
}

type Entry = { receiver?: Receiver; demand?: Demand };

export class RSocket {
  /** Resolves when the connection ends, to the reason unless it was drained. */
  readonly closed: Promise<RSocketError | null>;
  private readonly ended = Promise.withResolvers<RSocketError | null>();
  private readonly entries = new Map<number, Entry>();
  private readonly timers: ReturnType<typeof setInterval>[] = [];
  private heard = Date.now();
  private stepping = false;
  /** Streams that the current step may have ended. */
  private readonly touched = new Set<number>();

  private constructor(private readonly socket: WebSocket, private readonly connection: Connection, private readonly setup: Setup, private readonly responder: Responder) {
    this.closed = this.ended.promise;
  }

  /** Open a connection. Its SETUP is sent at once, and requests need not wait for its
   * acceptance: a refusal fails them and ends the connection. */
  static connect(url: string | URL, options: Options = {}): Promise<RSocket> {
    const setup = { ...SETUP, ...options.setup }, connection = Connection.client(setup, { ...LIMITS, ...options.limits });
    const { promise, resolve, reject } = Promise.withResolvers<RSocket>(), socket = new WebSocket(url);
    const client = new RSocket(socket, connection, setup, options.responder ?? {});
    socket.binaryType = "arraybuffer";
    socket.onopen = () => { client.start(); resolve(client); };
    socket.onmessage = ({ data }) => client.receive(data);
    socket.onclose = socket.onerror = () => {
      reject(new RSocketError("closed", `unable to connect to ${url}`));
      client.step(() => connection.disconnect("the transport ended"));
    };
    return promise;
  }

  /** Send a request and expect no answer, not even that it arrived. */
  fireAndForget(request: Payload): void { this.request("fnf", 0, request, {}); }
  /** The answer, or null if it has no payload. Aborting `signal` cancels the request. */
  async requestResponse(request: Payload, signal?: AbortSignal): Promise<Payload | null> {
    signal?.throwIfAborted();
    const answer = this.ask("response", request, Infinity), abort = () => answer.cancel();
    signal?.addEventListener("abort", abort);
    try {
      const { value } = await answer.next();
      signal?.throwIfAborted();
      return value ?? null;
    } finally { signal?.removeEventListener("abort", abort); }
  }
  /** Payloads, of which at most `window` are on their way or unread. */
  requestStream(request: Payload, window = WINDOW): Receiver { return this.ask("stream", request, window); }
  /** As `requestStream`, and send those of `output` after the request. One of them is taken
   * ahead of the peer's credit, to tell whether it was the last. */
  requestChannel(request: Payload, output: AsyncIterable<Payload>, window = WINDOW): Receiver {
    const demand = new Demand();
    return this.ask("channel", request, window, { demand }, id => void this.send(id, output, demand));
  }
  metadataPush(metadata: Uint8Array): void { this.step(() => this.connection.metadataPush(metadata)); }
  /** Refuse new requests, finish the live streams, then close. A peer may end its streams at
   * once instead, as rsocket-java does. */
  drain(): void { this.step(() => this.connection.drain()); }
  /** End everything now. */
  close(): void { this.step(() => this.connection.disconnect("closed here")); }

  private request(interaction: Interaction, n: number, payload: Payload, entry: Entry): number {
    let id = 0;
    this.step(() => {
      id = this.connection.request(interaction, n, payload);
      if (this.connection.isLive(id)) this.entries.set(id, entry);
    });
    return id;
  }
  private ask(interaction: Interaction, request: Payload, window: number, entry: Entry = {}, begun?: (id: number) => void): Receiver {
    let id = 0;
    entry.receiver = new Receiver(act => this.act(id, act), window);
    id = this.request(interaction, window, request, entry);
    begun?.(id);
    return entry.receiver;
  }

  // --------------------------------------------------------------------- driving

  private start(): void {
    const { keepalive, lifetime } = this.setup;
    this.heard = Date.now();
    this.timers.push(
      setInterval(() => this.step(() => this.connection.keepalive()), keepalive),
      setInterval(() => { if (Date.now() - this.heard > lifetime) this.step(() => this.connection.expire()); }, Math.min(1000, lifetime / 4)),
    );
    this.step(() => {});
  }
  private receive(data: unknown): void {
    this.heard = Date.now();
    this.step(() => data instanceof ArrayBuffer ? this.connection.receive(new Uint8Array(data)) : this.connection.reject("text messages are not supported"));
  }
  /** Do something for a stream, which may have ended meanwhile. */
  private act(id: number, act: (connection: Connection, id: number) => void): void {
    try {
      this.step(() => {
        this.touched.add(id);
        act(this.connection, id);
      });
    } catch (error) {
      if (!(error instanceof RSocketError)) throw error;
    }
  }
  /** Change the connection, then send its frames and act on its events. What those change is
   * part of the same step, so that a stream's events stay in order. */
  private step(change: () => void): void {
    if (this.stepping) return change();
    this.stepping = true;
    try { change(); } finally {
      try {
        let events: Event[];
        do {
          this.write();
          events = this.connection.takeEvents();
          for (const event of events) this.hear(event);
        } while (events.length > 0);
        this.write();
        this.forget();
      } finally { this.stepping = false; }
    }
  }
  private write(): void {
    if (this.socket.readyState !== WebSocket.OPEN) return;
    for (let frame; (frame = this.connection.pollFrame());) this.socket.send(frame as Uint8Array<ArrayBuffer>);
  }
  private hear(event: Event): void {
    if (event.kind === "closed") {
      for (const timer of this.timers) clearInterval(timer);
      this.socket.close();
      this.ended.resolve(event.error);
    } else if (event.kind === "metadataPush") {
      const { responder } = this;
      // Nobody hears of its failure.
      void (async () => responder.metadataPush?.(event.metadata))().catch(() => {});
    }
    else if (event.kind === "request") this.respond(event.id, event.interaction, event.payload);
    else if (event.kind !== "setup") {
      const { receiver, demand } = this.entries.get(event.id) ?? {};
      switch (event.kind) {
        case "payload": receiver?.give(event.payload); break;
        case "complete": receiver?.finish(null); break;
        case "error": receiver?.finish(event.error); demand?.stop(); break;
        case "credit": demand?.add(event.n); break;
        case "cancel": demand?.stop(); break;
      }
      this.touched.add(event.id);
    }
  }

  /** Drop what belonged to streams that have ended. */
  private forget(): void {
    for (const id of this.touched) if (!this.connection.isLive(id)) {
      const { receiver, demand } = this.entries.get(id) ?? {};
      demand?.stop();
      // What the peer canceled is not complete.
      receiver?.finish(new RSocketError("canceled", "the peer canceled the request"));
      this.entries.delete(id);
    }
    this.touched.clear();
  }

  private respond(id: number, interaction: Interaction, request: Payload): void {
    const { responder } = this;
    if (interaction === "fnf") {
      // Nobody hears of its failure.
      void (async () => responder.fireAndForget?.(request))().catch(() => {});
      return;
    }
    const demand = new Demand(), receiver = new Receiver(act => this.act(id, act), WINDOW, false);
    this.entries.set(id, interaction === "channel" ? { demand, receiver } : { demand });
    receiver.give(request);
    const rejected = () => { throw new RSocketError("peer", `request-${interaction} is not implemented`, CODE.REJECTED); };
    void this.send(id, (async function* () {
      if (interaction === "response") {
        const answer = await (responder.requestResponse ?? rejected).call(responder, request);
        if (answer) yield answer;
      } else if (interaction === "stream") yield* (responder.requestStream ?? rejected).call(responder, request);
      else try { yield* (responder.requestChannel ?? rejected).call(responder, receiver); } finally { receiver.cancel(); }
    })(), demand);
  }
  /** Send a stream's payloads as the peer and the transport take them, then complete it. */
  private async send(id: number, output: AsyncIterable<Payload>, demand: Demand): Promise<void> {
    const source = output[Symbol.asyncIterator]();
    try {
      while (!demand.isStopped) {
        const next = await demand.before(source.next());
        if (!next) break;
        // Even after a response's payload, which completed it.
        if (next.done) return this.act(id, connection => connection.complete(id));
        await demand.take();
        while (this.socket.bufferedAmount > BUFFERED && !demand.isStopped) await new Promise(resolve => setTimeout(resolve, LOOK));
        this.act(id, connection => connection.send(id, next.value));
      }
    } catch (error) {
      const { code, message } = error instanceof RSocketError ? error : { code: undefined, message: String(error) };
      this.act(id, connection => connection.abort(id, code ?? CODE.APPLICATION_ERROR, message));
    }
    // It may be waiting for something else, so do not wait for it.
    void Promise.resolve(source.return?.()).catch(() => {});
  }
}
