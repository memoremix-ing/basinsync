// basinsync-oracle over the typed Bun API: answers ORACLE-INTERFACE.md requests
// so the vectors oracle checks the binding itself, not just bsn_call.
import * as n from "./index";

const MAX_ENVELOPE = 1 << 24;
type Req = Record<string, unknown>;

class Bad extends Error {}
const need = (r: Req, k: string) => {
  if (!(k in r)) throw new Bad(`missing field \`${k}\``);
  return r[k];
};
const str = (r: Req, k: string) => {
  const v = need(r, k);
  if (typeof v !== "string") throw new Bad(`\`${k}\` must be a string`);
  return v;
};
const integer = (r: Req, k: string) => {
  const v = need(r, k);
  if (typeof v === "string") return v;
  if (typeof v === "number" && Number.isSafeInteger(v)) return String(v);
  throw new Bad(`\`${k}\` must be a decimal string`);
};
const small = (r: Req, k: string) => {
  const d = integer(r, k);
  if (!/^(0|[1-9][0-9]*)$/.test(d) || BigInt(d) > 0xffffffffffffffffn) throw new Bad(`\`${k}\` out of range`);
  return BigInt(d);
};
const bytes = (r: Req, k: string) => {
  const v = need(r, k);
  if (!Array.isArray(v)) throw new Bad(`\`${k}\` must be a byte array`);
  if (!v.every((x) => Number.isInteger(x) && x >= 0 && x <= 255)) throw new Bad(`\`${k}\` must contain integers 0-255`);
  return Uint8Array.from(v as number[]);
};
const exactlyOne = <K extends string>(r: Req, names: K[]): K => {
  const present = names.filter((k) => k in r);
  if (present.length !== 1) throw new Bad(`exactly one of ${names.join(", ")} is required`);
  return present[0]!;
};

function handle(r: Req): unknown {
  const op = str(r, "op");
  switch (op) {
    case "lexidecimal.encode": return n.lexidecimalEncode(integer(r, "value"));
    case "lexidecimal.decode": return n.lexidecimalDecode(str(r, "text"));
    case "lexidecimal.sizePrefix": {
      const size = small(r, "size");
      const neg = need(r, "negative");
      if (typeof neg !== "boolean") throw new Bad("`negative` must be a boolean");
      return n.lexidecimalSizePrefix(size, neg);
    }
    case "diffuse16.encode": return n.diffuse16Encode(integer(r, "value"));
    case "diffuse16.decode": return n.diffuse16Decode(str(r, "text"));
    case "timeline.key": return n.timelineKey(integer(r, "milestone"));
    case "timeline.milestone": return n.timelineMilestone(str(r, "key"));
    case "flow.normalize": return n.flowNormalize(str(r, "id"));
    case "envbuf.encode": {
      const format = small(r, "format");
      const power = small(r, "alignmentPower");
      if (format > 7n || power > 31n) throw new Bad("format or alignmentPower out of range");
      const content = bytes(r, "content");
      if (n.envbufEnvelopeLen(content.length, Number(power)) > MAX_ENVELOPE) throw new Bad("envelope too large for the oracle");
      return [...n.envbufEncode(Number(format), Number(power), content)];
    }
    case "envbuf.decode": {
      const wire = bytes(r, "wire");
      const e = n.envbufDecodeOne(wire);
      return { format: e.format, content: [...n.envelopeMessage(wire, e)] };
    }
    case "flexbuffers.encodeExtension": {
      const k = exactlyOne(r, ["bigint", "wellKnownSymbol", "globalSymbol"]);
      return [...n.flexbuffersEncodeExtension(k, k === "bigint" ? integer(r, k) : str(r, k))];
    }
    case "flexbuffers.decodeExtension": {
      const { kind, value } = n.flexbuffersDecodeExtension(bytes(r, "wire"));
      return { [kind]: value };
    }
    case "json0.encode": {
      const k = exactlyOne(r, ["text", "bigint", "bytes", "wellKnownSymbol", "globalSymbol"]);
      return n.json0Encode(k, k === "bytes" ? bytes(r, k) : k === "bigint" ? integer(r, k) : str(r, k));
    }
    case "json0.decode": {
      const { kind, value } = n.json0Decode(str(r, "wire"));
      return { [kind]: value instanceof Uint8Array ? [...value] : value };
    }
  }
  return undefined;
}

function respond(line: string): string {
  let req: unknown;
  try {
    req = JSON.parse(line);
  } catch {
    return n.call(line);
  }
  if (typeof req !== "object" || req === null || Array.isArray(req)) return n.call(line);
  try {
    const ok = handle(req as Req);
    return ok === undefined ? n.call(line) : JSON.stringify({ ok });
  } catch (e) {
    if (e instanceof Bad || e instanceof n.NativeError) return JSON.stringify({ error: e.message });
    throw e;
  }
}

const out: string[] = [];
let pending = "";
const decoder = new TextDecoder();
for await (const chunk of Bun.stdin.stream()) {
  pending += decoder.decode(chunk, { stream: true });
  let i;
  while ((i = pending.indexOf("\n")) >= 0) {
    out.push(respond(pending.slice(0, i).replace(/\r$/, "")));
    pending = pending.slice(i + 1);
    if (out.length >= 256) { await Bun.write(Bun.stdout, out.join("\n") + "\n"); out.length = 0; }
  }
}
if (pending.length) out.push(respond(pending.replace(/\r$/, "")));
if (out.length) await Bun.write(Bun.stdout, out.join("\n") + "\n");
