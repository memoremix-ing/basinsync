// The TypeScript client's side of the interop matrix; `run.py` says what each case does.
//
// `peer.ts run URL MTU CASE...` prints a line for each case. It serves nothing.
import { RSocket, RSocketError, type Payload, type Receiver, type Responder } from "../../typescript/socket";
import { text, utf8 } from "../../typescript/frame";

const payload = (data: string | Uint8Array, metadata: Uint8Array | null = null): Payload => ({ metadata, data: typeof data === "string" ? utf8(data) : data });
const number = (i: number) => payload(String(i).padStart(100, "0"));
async function* numbers(count: number) { for (let i = 0; i < count; i++) yield number(i); }
const read = (answer: Payload | null) => answer ? text(answer.data) : "empty";
const responder: Responder = { requestResponse: async request => request };

function shown(error: unknown): string {
  if (error instanceof RSocketError && error.kind === "peer") return `error 0x${error.code!.toString(16)} ${error.message}`;
  return `broken: ${error}`;
}
/** Receive to the end, counting payloads and adding up their data. */
async function total(input: Receiver): Promise<string> {
  let count = 0, bytes = 0, end = "complete";
  try { for await (const { data } of input) { count++; bytes += data.length; } } catch (error) { end = shown(error); }
  return `${count} payloads ${bytes} bytes ${end}`;
}
async function echo(socket: RSocket, request: Payload): Promise<string> {
  return Bun.deepEquals(await socket.requestResponse(request), request) ? "same" : "different";
}
/** Asked until it is as expected, since nothing says when these arrive. */
async function counts(socket: RSocket, expected: string): Promise<string> {
  while (read(await socket.requestResponse(payload("counts"))) !== expected) await Bun.sleep(20);
  return expected;
}

const CASES: Record<string, (socket: RSocket) => Promise<string>> = {
  "echo": socket => echo(socket, payload("small")),
  "echo-large": socket => echo(socket, payload(new Uint8Array(5000).fill(0x64), new Uint8Array(300).fill(0x6d))),
  "echo-many": async socket => {
    const same = await Promise.all(Array.from({ length: 500 }, (_, i) => echo(socket, number(i))));
    return `${same.filter(outcome => outcome === "same").length} same`;
  },
  "response-empty": async socket => read(await socket.requestResponse(payload("empty"))),
  "response-error": async socket => read(await socket.requestResponse(payload("fail"))),
  "stream": socket => total(socket.requestStream(payload("50"), 3)),
  "stream-error": socket => total(socket.requestStream(payload("fail"), 3)),
  "stream-cancel": async socket => {
    let count = 0;
    for await (const _ of socket.requestStream(payload("forever"), 3)) if (++count === 5) break;
    return counts(socket, "forgotten 0 pushed 0 canceled 1");
  },
  "channel": socket => total(socket.requestChannel(payload("echo"), numbers(30), 3)),
  "channel-request-only": socket => total(socket.requestChannel(payload("echo"), numbers(0), 3)),
  "channel-error": socket => total(socket.requestChannel(payload("fail"), numbers(0), 3)),
  "channel-halt": socket => total(socket.requestChannel(payload("halt"), numbers(30), 3)),
  "channel-cancel": async socket => {
    let count = 0;
    for await (const _ of socket.requestChannel(payload("echo"), numbers(30), 3)) if (++count === 3) break;
    return echo(socket, payload("small"));
  },
  "one-way": async socket => {
    for (let i = 0; i < 3; i++) socket.fireAndForget(payload("forget"));
    for (let i = 0; i < 2; i++) socket.metadataPush(utf8("m"));
    return counts(socket, "forgotten 3 pushed 2 canceled 0");
  },
  "callback": async socket => read(await socket.requestResponse(payload("callback"))),
};

const [command, url, mtu, ...names] = process.argv.slice(2);
if (command !== "run" || !url || names.length === 0) throw new Error("usage: peer.ts run URL MTU CASE...");
for (const name of names) {
  // A case that breaks its connection must not fail the others.
  const socket = await RSocket.connect(url, { limits: { mtu: Number(mtu) }, responder });
  const outcome = CASES[name]?.(socket) ?? Promise.resolve("unknown case");
  console.log(`${name}: ${await Promise.race([outcome.catch(shown), Bun.sleep(5000).then(() => "timeout")])}`);
  socket.close();
}
process.exit();
