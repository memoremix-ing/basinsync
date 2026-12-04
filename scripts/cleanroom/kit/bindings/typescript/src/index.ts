// Bun binding for the basinsync binding kit's C ABI
// (../../include/basinsync_native.h): the Kani-checked codec kit.
//
// Build the library first: cargo build --release --manifest-path ../../native/Cargo.toml.
// Set BASINSYNC_NATIVE_LIB to load it from elsewhere than ../../target/release.
import { dlopen, FFIType, suffix, toArrayBuffer, type Pointer } from "bun:ffi";

const { ptr: P, u64, i32, u32, u8, bool, void: V } = FFIType;

const path =
  process.env.BASINSYNC_NATIVE_LIB ??
  `${import.meta.dir}/../../target/release/libbasinsync_native.${suffix}`;

const lib = dlopen(path, {
  bsn_free: { args: [P, u64], returns: V },
  bsn_version: { args: [P], returns: i32 },
  bsn_call: { args: [P, u64, P], returns: i32 },
  bsn_lexidecimal_encode: { args: [P, u64, P], returns: i32 },
  bsn_lexidecimal_decode: { args: [P, u64, P], returns: i32 },
  bsn_lexidecimal_size_prefix: { args: [u64, bool, P], returns: i32 },
  bsn_diffuse16_encode: { args: [P, u64, P], returns: i32 },
  bsn_diffuse16_decode: { args: [P, u64, P], returns: i32 },
  bsn_timeline_key: { args: [P, u64, P], returns: i32 },
  bsn_timeline_milestone: { args: [P, u64, P], returns: i32 },
  bsn_flow_normalize: { args: [P, u64, P], returns: i32 },
  bsn_envbuf_encode: { args: [u8, u8, P, u64, P], returns: i32 },
  bsn_envbuf_envelope_len: { args: [u64, u8, P, P], returns: i32 },
  bsn_envbuf_parse_at: { args: [P, u64, u64, P, P], returns: i32 },
  bsn_envbuf_parse_ending_at: { args: [P, u64, u64, P, P], returns: i32 },
  bsn_envbuf_decode_one: { args: [P, u64, P, P], returns: i32 },
  bsn_envbuf_validate_feed: { args: [P, u64, P, P], returns: i32 },
  bsn_envbuf_margin_free_len: { args: [P, u64, P, P], returns: i32 },
  bsn_envbuf_counter_margin: { args: [u64, P], returns: V },
  bsn_envbuf_standalone_margin: { args: [u8, P, P], returns: i32 },
  bsn_envbuf_counter_margin_value: { args: [P, u64, P, P], returns: i32 },
  bsn_envbuf_standalone_margin_value: { args: [P, u64, P, P], returns: i32 },
  bsn_envbuf_bump_counter_margin: { args: [P, u64, P, P], returns: i32 },
  bsn_flexbuffers_check_layout: { args: [P, u64, P], returns: i32 },
  bsn_flexbuffers_encode_extension: { args: [u8, P, u64, P], returns: i32 },
  bsn_flexbuffers_decode_extension: { args: [P, u64, P, P], returns: i32 },
  bsn_json0_encode: { args: [u8, P, u64, P], returns: i32 },
  bsn_json0_decode: { args: [P, u64, P, P], returns: i32 },
  bsn_crc32c_append: { args: [u32, P, u64], returns: u32 },
  bsn_sha384: { args: [P, u64, P], returns: V },
});
const f = lib.symbols;

/** Kinds of FlexBuffers extensions and JSON0 values. */
export const Kind = { text: 0, bigint: 1, bytes: 2, wellKnownSymbol: 3, globalSymbol: 4 } as const;
export type KindName = keyof typeof Kind;
export const MARGIN_LEN = 24;

/** An error the native library reported. */
export class NativeError extends Error {}

/** One EnvBuf envelope located in a feed (offsets are numbers; feeds stay under 2^53 bytes). */
export interface Envelope {
  offset: number;
  len: number;
  messageOffset: number;
  messageLen: number;
  format: number;
  alignmentPower: number;
}

const encoder = new TextEncoder();
const decoder = new TextDecoder("utf-8", { fatal: true });
// bun:ffi rejects empty typed arrays as pointers; pass a one-byte buffer with length 0.
const EMPTY = new Uint8Array(1);
const arg = (b: Uint8Array) => (b.length === 0 ? EMPTY : b);
const utf8 = (s: string) => arg(encoder.encode(s));

/** A bsn_buf out-parameter: { ptr, len } as two u64s. */
function outBuf() {
  return new BigUint64Array(2);
}

function take(buf: BigUint64Array): Uint8Array {
  const p = Number(buf[0]);
  const n = Number(buf[1]);
  if (p === 0) return new Uint8Array(0);
  const bytes = new Uint8Array(toArrayBuffer(p as Pointer, 0, n)).slice();
  f.bsn_free(p as Pointer, n);
  return bytes;
}

function result(status: number, buf: BigUint64Array): Uint8Array {
  const bytes = take(buf);
  if (status !== 0) throw new NativeError(decoder.decode(bytes));
  return bytes;
}

type TextFn = (p: Uint8Array, n: number, out: BigUint64Array) => number;
function textCall(fn: TextFn, input: string): string {
  const b = utf8(input);
  const out = outBuf();
  return decoder.decode(result(fn(b, b === EMPTY ? 0 : b.length, out), out));
}
const len = (b: Uint8Array) => (b === EMPTY ? 0 : b.length);

/** {"kit": ..., "turso": ...} */
export function version(): { kit: string; turso: string | null } {
  const out = outBuf();
  return JSON.parse(decoder.decode(result(f.bsn_version(out), out)));
}

/** One JSON request (ORACLE-INTERFACE.md operations and keys.*) → its JSON response. */
export function call(request: string): string {
  const b = utf8(request);
  const out = outBuf();
  f.bsn_call(b, len(b), out);
  return decoder.decode(take(out));
}

export const lexidecimalEncode = (decimal: string | bigint) => textCall(f.bsn_lexidecimal_encode, String(decimal));
export const lexidecimalDecode = (text: string) => textCall(f.bsn_lexidecimal_decode, text);
export const diffuse16Encode = (decimal: string | bigint) => textCall(f.bsn_diffuse16_encode, String(decimal));
export const diffuse16Decode = (text: string) => textCall(f.bsn_diffuse16_decode, text);
export const timelineKey = (milestone: string | bigint) => textCall(f.bsn_timeline_key, String(milestone));
export const timelineMilestone = (key: string) => textCall(f.bsn_timeline_milestone, key);
export const flowNormalize = (id: string) => textCall(f.bsn_flow_normalize, id);

export function lexidecimalSizePrefix(size: number | bigint, negative: boolean): string {
  const out = outBuf();
  return decoder.decode(result(f.bsn_lexidecimal_size_prefix(BigInt(size), negative, out), out));
}

export function envbufEncode(format: number, alignmentPower: number, message: Uint8Array): Uint8Array {
  const m = arg(message);
  const out = outBuf();
  return result(f.bsn_envbuf_encode(format, alignmentPower, m, len(m), out), out);
}

function u64Out(status: number, value: BigUint64Array, err: BigUint64Array): number {
  result(status, err);
  return Number(value[0]);
}

export function envbufEnvelopeLen(messageLen: number, alignmentPower: number): number {
  const v = new BigUint64Array(1);
  const err = outBuf();
  return u64Out(f.bsn_envbuf_envelope_len(BigInt(messageLen), alignmentPower, v, err), v, err);
}

// bsn_envelope: four u64s, then format and alignment_power bytes, padded to 40 bytes.
function envelope(status: number, raw: BigUint64Array, err: BigUint64Array): Envelope {
  result(status, err);
  const bytes = new Uint8Array(raw.buffer);
  return {
    offset: Number(raw[0]),
    len: Number(raw[1]),
    messageOffset: Number(raw[2]),
    messageLen: Number(raw[3]),
    format: bytes[32]!,
    alignmentPower: bytes[33]!,
  };
}

export function envbufParseAt(feed: Uint8Array, offset: number): Envelope {
  const b = arg(feed);
  const raw = new BigUint64Array(5);
  const err = outBuf();
  return envelope(f.bsn_envbuf_parse_at(b, len(b), BigInt(offset), raw, err), raw, err);
}

export function envbufParseEndingAt(feed: Uint8Array, end: number): Envelope {
  const b = arg(feed);
  const raw = new BigUint64Array(5);
  const err = outBuf();
  return envelope(f.bsn_envbuf_parse_ending_at(b, len(b), BigInt(end), raw, err), raw, err);
}

/** Exactly one envelope filling `wire`, nested feeds validated. */
export function envbufDecodeOne(wire: Uint8Array): Envelope {
  const b = arg(wire);
  const raw = new BigUint64Array(5);
  const err = outBuf();
  return envelope(f.bsn_envbuf_decode_one(b, len(b), raw, err), raw, err);
}

export const envelopeMessage = (feed: Uint8Array, e: Envelope) =>
  feed.subarray(e.messageOffset, e.messageOffset + e.messageLen);

/** Validate a whole feed; returns its top-level envelope count. */
export function envbufValidateFeed(feed: Uint8Array): number {
  const b = arg(feed);
  const v = new BigUint64Array(1);
  const err = outBuf();
  return u64Out(f.bsn_envbuf_validate_feed(b, len(b), v, err), v, err);
}

/** The feed's length without trailing margins. */
export function envbufMarginFreeLen(feed: Uint8Array): number {
  const b = arg(feed);
  const v = new BigUint64Array(1);
  const err = outBuf();
  return u64Out(f.bsn_envbuf_margin_free_len(b, len(b), v, err), v, err);
}

export function envbufCounterMargin(counter: bigint | number): Uint8Array {
  const out = new Uint8Array(MARGIN_LEN);
  f.bsn_envbuf_counter_margin(BigInt(counter), out);
  return out;
}

export function envbufStandaloneMargin(counter: number): Uint8Array {
  const out = new Uint8Array(MARGIN_LEN);
  const err = outBuf();
  result(f.bsn_envbuf_standalone_margin(counter, out, err), err);
  return out;
}

export function envbufCounterMarginValue(wire: Uint8Array): bigint {
  const b = arg(wire);
  const v = new BigUint64Array(1);
  const err = outBuf();
  result(f.bsn_envbuf_counter_margin_value(b, len(b), v, err), err);
  return v[0]!;
}

export function envbufStandaloneMarginValue(wire: Uint8Array): number {
  const b = arg(wire);
  const v = new Uint8Array(1);
  const err = outBuf();
  result(f.bsn_envbuf_standalone_margin_value(b, len(b), v, err), err);
  return v[0]!;
}

/** Increment `feed`'s trailing counter margin in place; returns the new counter. */
export function envbufBumpCounterMargin(feed: Uint8Array): bigint {
  const v = new BigUint64Array(1);
  const err = outBuf();
  result(f.bsn_envbuf_bump_counter_margin(arg(feed), feed.length, v, err), err);
  return v[0]!;
}

/** Check a whole FlexBuffers document's layout rule; parse it with a FlexBuffers library afterwards. */
export function flexbuffersCheckLayout(doc: Uint8Array): void {
  const b = arg(doc);
  const err = outBuf();
  result(f.bsn_flexbuffers_check_layout(b, len(b), err), err);
}

export function flexbuffersEncodeExtension(kind: "bigint" | "wellKnownSymbol" | "globalSymbol", value: string | bigint): Uint8Array {
  const b = utf8(String(value));
  const out = outBuf();
  return result(f.bsn_flexbuffers_encode_extension(Kind[kind], b, len(b), out), out);
}

const kindName = (k: number) => (Object.keys(Kind) as KindName[]).find((n) => Kind[n] === k)!;

export function flexbuffersDecodeExtension(wire: Uint8Array): { kind: KindName; value: string } {
  const b = arg(wire);
  const k = new Uint8Array(1);
  const out = outBuf();
  const value = decoder.decode(result(f.bsn_flexbuffers_decode_extension(b, len(b), k, out), out));
  return { kind: kindName(k[0]!), value };
}

/** The JSON0 spelling (a JSON string's contents) of a value. */
export function json0Encode(kind: KindName, value: string | bigint | Uint8Array): string {
  const b = value instanceof Uint8Array ? arg(value) : utf8(String(value));
  const out = outBuf();
  return decoder.decode(result(f.bsn_json0_encode(Kind[kind], b, len(b), out), out));
}

/** Interpret a JSON string's contents as JSON0. Bytes come back as a Uint8Array, everything else as text. */
export function json0Decode(wire: string): { kind: KindName; value: string | Uint8Array } {
  const b = utf8(wire);
  const k = new Uint8Array(1);
  const out = outBuf();
  const bytes = result(f.bsn_json0_decode(b, len(b), k, out), out);
  const kind = kindName(k[0]!);
  return { kind, value: kind === "bytes" ? bytes : decoder.decode(bytes) };
}

/** Extend a CRC32C (start from 0). */
export function crc32cAppend(crc: number, data: Uint8Array): number {
  const b = arg(data);
  return f.bsn_crc32c_append(crc >>> 0, b, len(b)) >>> 0;
}

export function sha384(data: Uint8Array): Uint8Array {
  const b = arg(data);
  const out = new Uint8Array(48);
  f.bsn_sha384(b, len(b), out);
  return out;
}
