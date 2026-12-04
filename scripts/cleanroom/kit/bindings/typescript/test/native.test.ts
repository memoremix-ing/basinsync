import { expect, test } from "bun:test";
import * as n from "../src/index";

const hex = (b: Uint8Array) => Buffer.from(b).toString("hex");

test("margins, feeds, and envelopes", () => {
  const msg = n.envbufEncode(5, 3, Uint8Array.of(7));
  const feed = new Uint8Array([...msg, ...n.envbufCounterMargin(41n)]);
  expect(n.envbufValidateFeed(feed)).toBe(2);
  expect(n.envbufMarginFreeLen(feed)).toBe(msg.length);
  expect(n.envbufBumpCounterMargin(feed)).toBe(42n);
  expect(n.envbufCounterMarginValue(feed.subarray(msg.length))).toBe(42n);
  const last = n.envbufParseEndingAt(feed, feed.length);
  expect([last.offset, last.format, last.messageLen]).toEqual([msg.length, 6, 8]);
  const first = n.envbufParseAt(feed, 0);
  expect([...n.envelopeMessage(feed, first)]).toEqual([7]);
  expect(n.envbufStandaloneMarginValue(n.envbufStandaloneMargin(3))).toBe(3);
  expect(() => n.envbufStandaloneMargin(8)).toThrow(n.NativeError);
  expect(() => n.envbufValidateFeed(Uint8Array.of(1, 2, 3))).toThrow(n.NativeError);
  expect(n.envbufValidateFeed(new Uint8Array(0))).toBe(0);
});

test("checksums", () => {
  expect(n.crc32cAppend(0, new TextEncoder().encode("123456789"))).toBe(0xe3069283);
  expect(n.crc32cAppend(n.crc32cAppend(0, Uint8Array.of(1)), Uint8Array.of(2))).toBe(n.crc32cAppend(0, Uint8Array.of(1, 2)));
  expect(hex(n.sha384(new TextEncoder().encode("abc")))).toStartWith("cb00753f45a35e8b");
});

test("FlexBuffers layout and extensions", () => {
  const big = n.flexbuffersEncodeExtension("bigint", -1n);
  expect(n.flexbuffersDecodeExtension(big)).toEqual({ kind: "bigint", value: "-1" });
  n.flexbuffersCheckLayout(big);
  expect(() => n.flexbuffersCheckLayout(Uint8Array.of(9))).toThrow(n.NativeError);
});

test("JSON0 and keys", () => {
  expect(n.json0Encode("text", "0x")).toBe("00x");
  expect(n.json0Decode("00x")).toEqual({ kind: "text", value: "0x" });
  expect(JSON.parse(n.call(`{"op":"keys.marginProbe","counter":3}`))).toEqual({ ok: "kernelspace/sentinel/margin/3" });
  expect(JSON.parse(n.call(`{"op":"keys.basinCommitMarker","viewpoint":"1"}`)).ok).toStartWith("kernelspace/basin/epilogue/");
  expect(n.version().kit).toBe("0.1.0");
});
