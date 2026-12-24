// The RSocket frame codec: docs/rsocket.md lists what it accepts. Decoded bytes are views
// of their frame.

/** The longest frame, header included. */
export const MAX_FRAME = 0xff_ffff;
/** The largest credit a frame carries, which grants without limit. */
export const MAX_N = 0x7fff_ffff;
/** The smallest `mtu`: rsocket-java refuses shorter fragments. */
export const MIN_MTU = 64;
export const HEADER = 6;

const IGNORE = 0x200, METADATA = 0x100, FOLLOWS = 0x80, COMPLETE = 0x40, NEXT = 0x20;
const RESPOND = 0x80, RESUME_TOKEN = 0x80, LEASE = 0x40;

/** Frame types, as numbered on the wire. */
export const TYPE = {
  SETUP: 0x01, LEASE: 0x02, KEEPALIVE: 0x03, REQUEST_RESPONSE: 0x04, REQUEST_FNF: 0x05, REQUEST_STREAM: 0x06,
  REQUEST_CHANNEL: 0x07, REQUEST_N: 0x08, CANCEL: 0x09, PAYLOAD: 0x0a, ERROR: 0x0b, METADATA_PUSH: 0x0c,
  RESUME: 0x0d, RESUME_OK: 0x0e,
} as const;

/** Error codes; applications may use others above 0x300. */
export const CODE = {
  INVALID_SETUP: 0x001, UNSUPPORTED_SETUP: 0x002, REJECTED_SETUP: 0x003, REJECTED_RESUME: 0x004,
  CONNECTION_ERROR: 0x101, CONNECTION_CLOSE: 0x102, APPLICATION_ERROR: 0x201, REJECTED: 0x202,
  CANCELED: 0x203, INVALID: 0x204,
} as const;

export type Interaction = "fnf" | "response" | "stream" | "channel";
const REQUESTS: Record<Interaction, number> = {
  fnf: TYPE.REQUEST_FNF, response: TYPE.REQUEST_RESPONSE, stream: TYPE.REQUEST_STREAM, channel: TYPE.REQUEST_CHANNEL,
};
/** Whether requests carry an initial credit. */
export const credited = (interaction: Interaction): boolean => interaction === "stream" || interaction === "channel";
/** The header of a request frame, up to its metadata length. */
export const requestHeader = (interaction: Interaction): number => HEADER + (credited(interaction) ? 4 : 0);

/** Metadata and data. Absent and empty metadata differ. */
export type Payload = { metadata: Uint8Array | null; data: Uint8Array };
export const size = (payload: Payload): number => (payload.metadata?.length ?? 0) + payload.data.length;

export type SetupFrame = {
  kind: "setup"; version: [major: number, minor: number];
  /** Milliseconds between the client's keepalives, and after which a silent peer is dead. */
  keepalive: number; lifetime: number;
  lease: boolean; resume: Uint8Array | null; metadataMime: string; dataMime: string; content: Payload;
};
export type Body =
  | SetupFrame
  | { kind: "keepalive"; respond: boolean; position: bigint; data: Uint8Array }
  /** `n` is 0 without credit; only a channel's request can be `complete`. */
  | { kind: "request"; interaction: Interaction; n: number; follows: boolean; complete: boolean; content: Payload }
  | { kind: "payload"; follows: boolean; complete: boolean; next: boolean; content: Payload }
  | { kind: "requestN"; n: number }
  | { kind: "cancel" }
  | { kind: "error"; code: number; data: Uint8Array }
  | { kind: "metadataPush"; metadata: Uint8Array }
  /** A type that is not implemented, with its ignore flag. */
  | { kind: "other"; type: number; ignore: boolean };
export type Frame = { stream: number; body: Body };

/** A frame whose lengths contradict its size. `ignore` is its ignore flag. */
export class Malformed extends Error {
  constructor(readonly ignore: boolean) { super("malformed frame"); }
}
/** A field too large for its place in the frame. */
export class TooLong extends Error {
  constructor() { super("it does not fit a frame"); }
}

const encoder = new TextEncoder(), decoder = new TextDecoder();
export const utf8 = (text: string): Uint8Array => encoder.encode(text);
export const text = (bytes: Uint8Array): string => decoder.decode(bytes);

class Reader {
  private at = 0;
  private readonly view: DataView;
  ignore = false;
  constructor(private readonly bytes: Uint8Array) {
    this.view = new DataView(bytes.buffer, bytes.byteOffset, bytes.length);
  }
  private skip(n: number): number {
    const at = this.at;
    if (at + n > this.bytes.length) throw new Malformed(this.ignore);
    this.at += n;
    return at;
  }
  take(n: number): Uint8Array { const at = this.skip(n); return this.bytes.subarray(at, at + n); }
  rest(): Uint8Array { return this.take(this.bytes.length - this.at); }
  u8(): number { return this.view.getUint8(this.skip(1)); }
  u16(): number { return this.view.getUint16(this.skip(2)); }
  u24(): number { return this.u8() << 16 | this.u16(); }
  u32(): number { return this.view.getUint32(this.skip(4)); }
  /** A 31-bit integer; its reserved high bit is ignored. */
  u31(): number { return this.u32() & MAX_N; }
  content(metadata: boolean): Payload { return { metadata: metadata ? this.take(this.u24()) : null, data: this.rest() }; }
}

/** Decode one frame, or throw `Malformed`. Flags its type does not define are ignored. */
export function decode(bytes: Uint8Array): Frame {
  const r = new Reader(bytes), stream = r.u31(), word = r.u16(), type = word >> 10;
  const is = (flag: number) => (word & flag) !== 0;
  r.ignore = is(IGNORE);
  const request = (interaction: Interaction): Body => ({
    kind: "request", interaction, n: credited(interaction) ? r.u31() : 0, follows: is(FOLLOWS),
    complete: interaction === "channel" && is(COMPLETE), content: r.content(is(METADATA)),
  });
  const body = (): Body => {
    switch (type) {
      case TYPE.SETUP: {
        const version: [number, number] = [r.u16(), r.u16()], keepalive = r.u31(), lifetime = r.u31();
        const resume = is(RESUME_TOKEN) ? r.take(r.u16()) : null;
        const metadataMime = text(r.take(r.u8())), dataMime = text(r.take(r.u8()));
        return { kind: "setup", version, keepalive, lifetime, lease: is(LEASE), resume, metadataMime, dataMime, content: r.content(is(METADATA)) };
      }
      case TYPE.KEEPALIVE: {
        const position = BigInt(r.u31()) << 32n | BigInt(r.u32());
        return { kind: "keepalive", respond: is(RESPOND), position, data: r.rest() };
      }
      case TYPE.REQUEST_FNF: return request("fnf");
      case TYPE.REQUEST_RESPONSE: return request("response");
      case TYPE.REQUEST_STREAM: return request("stream");
      case TYPE.REQUEST_CHANNEL: return request("channel");
      case TYPE.REQUEST_N: return { kind: "requestN", n: r.u31() };
      case TYPE.CANCEL: return { kind: "cancel" };
      case TYPE.PAYLOAD: return { kind: "payload", follows: is(FOLLOWS), complete: is(COMPLETE), next: is(NEXT), content: r.content(is(METADATA)) };
      case TYPE.ERROR: return { kind: "error", code: r.u32(), data: r.rest() };
      case TYPE.METADATA_PUSH: return { kind: "metadataPush", metadata: r.rest() };
      default: return { kind: "other", type, ignore: is(IGNORE) };
    }
  };
  return { stream, body: body() };
}

class Writer {
  private readonly chunks: Uint8Array[] = [];
  length = 0;
  put(bytes: Uint8Array): this { this.chunks.push(bytes); this.length += bytes.length; return this; }
  /** An unsigned integer of `width` bytes, at most `most`. */
  int(value: number, width: number, most = 2 ** (8 * width) - 1): this {
    if (!Number.isInteger(value) || value < 0 || value > most) throw new TooLong();
    const bytes = new Uint8Array(width);
    for (let i = width - 1; i >= 0; i--) { bytes[i] = value % 256; value = Math.floor(value / 256); }
    return this.put(bytes);
  }
  content({ metadata, data }: Payload): this {
    if (metadata) this.int(metadata.length, 3).put(metadata);
    return this.put(data);
  }
  finish(): Uint8Array {
    if (this.length > MAX_FRAME) throw new TooLong();
    const bytes = new Uint8Array(this.length);
    let at = 0;
    for (const chunk of this.chunks) { bytes.set(chunk, at); at += chunk.length; }
    return bytes;
  }
}

/** Encode one frame, or throw `TooLong`. */
export function encode({ stream, body }: Frame): Uint8Array {
  const w = new Writer().int(stream, 4, MAX_N);
  const start = (type: number, ...flags: (number | false)[]) =>
    w.int(type << 10 | flags.reduce<number>((all, flag) => all | (flag || 0), 0), 2);
  const described = (content: Payload) => content.metadata !== null && METADATA;
  switch (body.kind) {
    case "setup":
      start(TYPE.SETUP, body.resume !== null && RESUME_TOKEN, body.lease && LEASE, described(body.content));
      w.int(body.version[0], 2).int(body.version[1], 2).int(body.keepalive, 4, MAX_N).int(body.lifetime, 4, MAX_N);
      if (body.resume) w.int(body.resume.length, 2).put(body.resume);
      for (const mime of [body.metadataMime, body.dataMime].map(utf8)) w.int(mime.length, 1).put(mime);
      w.content(body.content);
      break;
    case "keepalive":
      start(TYPE.KEEPALIVE, body.respond && RESPOND);
      w.int(Number(body.position >> 32n), 4, MAX_N).int(Number(body.position & 0xffff_ffffn), 4).put(body.data);
      break;
    case "request":
      start(REQUESTS[body.interaction], body.follows && FOLLOWS, body.complete && COMPLETE, described(body.content));
      if (credited(body.interaction)) w.int(body.n, 4, MAX_N);
      w.content(body.content);
      break;
    case "payload":
      start(TYPE.PAYLOAD, body.follows && FOLLOWS, body.complete && COMPLETE, body.next && NEXT, described(body.content));
      w.content(body.content);
      break;
    case "requestN": start(TYPE.REQUEST_N).int(body.n, 4, MAX_N); break;
    case "cancel": start(TYPE.CANCEL); break;
    case "error": start(TYPE.ERROR).int(body.code, 4).put(body.data); break;
    case "metadataPush": start(TYPE.METADATA_PUSH, METADATA).put(body.metadata); break;
    case "other": start(body.type, body.ignore && IGNORE); break;
  }
  return w.finish();
}

/**
 * Cut a payload into frames of at most `mtu` bytes, metadata first, and say whether more
 * follow each. `header` is the first frame's length without content; the rest are PAYLOADs.
 */
export function* fragments(payload: Payload, mtu: number, header: number): Generator<[content: Payload, follows: boolean]> {
  let { metadata, data } = payload, follows: boolean;
  do {
    let room = mtu - header, now: Uint8Array | null = null;
    header = HEADER;
    if (metadata) {
      room -= 3;
      now = metadata.subarray(0, room);
      metadata = metadata.length > room ? metadata.subarray(room) : null;
      room -= now.length;
    }
    const content = { metadata: now, data: data.subarray(0, room) };
    data = data.subarray(room);
    follows = metadata !== null || data.length > 0;
    yield [content, follows];
  } while (follows);
}
