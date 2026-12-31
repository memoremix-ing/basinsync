// The client over real WebSockets, against a server that a test drives by hand. How it does
// with others' servers is in ../interop.
import { afterEach, expect, test } from "bun:test";
import { Connection, EMPTY, LIMITS, type Event } from "./connection";
import { CODE, utf8, type Payload } from "./frame";
import { RSocket, type Options } from "./socket";

const payload = (n: number): Payload => ({ metadata: null, data: utf8(String(n)) });
const closing: (() => unknown)[] = [];
afterEach(() => { for (const close of closing.splice(0)) close(); });

/** A server for one client. */
async function serve(options: Options = {}, accepts = true) {
  const connection = Connection.server(LIMITS), heard: Event[] = [];
  let socket!: Bun.ServerWebSocket, changed = Promise.withResolvers<void>();
  const step = (act: () => void) => {
    act();
    for (let frame; (frame = connection.pollFrame());) socket.send(frame);
    for (const event of connection.takeEvents()) if (event.kind === "setup") step(() => accepts ? connection.accept() : connection.reject("not today")); else heard.push(event);
    changed.resolve();
    changed = Promise.withResolvers();
  };
  const server = Bun.serve({
    port: 0, hostname: "127.0.0.1", fetch: (request, server) => server.upgrade(request) ? undefined : new Response(null, { status: 400 }),
    websocket: { open(opened) { socket = opened; }, message: (_, data) => step(() => connection.receive(new Uint8Array(data as Buffer))), close: () => step(() => connection.disconnect("left")) },
  });
  const client = await RSocket.connect(`ws://127.0.0.1:${server.port}`, options);
  closing.push(() => client.close(), () => server.stop(true));
  /** Wait for the events of one kind to number `count`, and return them. */
  const events = async <K extends Event["kind"]>(kind: K, count = 1): Promise<Extract<Event, { kind: K }>[]> => {
    for (;;) {
      const found = heard.filter(event => event.kind === kind) as Extract<Event, { kind: K }>[];
      if (found.length >= count) return found;
      await changed.promise;
    }
  };
  return { client, connection, step, events, raw: (data: string) => socket.send(data) };
}

test("a reader grants as it reads, and cancels when it leaves", async () => {
  const { client, connection, step, events } = await serve(), stream = client.requestStream(payload(0), 4);
  const { id } = (await events("request"))[0]!;
  const demand = () => connection.streams.get(id)!.demand;
  for (let n = 1; n <= 4; n++) step(() => connection.send(id, payload(n)));
  await client.requestResponse(payload(0), AbortSignal.timeout(50)).catch(() => {});
  expect(demand()).toBe(0);
  for (let n = 1; n <= 3; n++) expect(await stream.next()).toEqual({ done: false, value: payload(n) });
  await events("credit", 3);
  expect(demand()).toBe(2);
  // One that arrives before its reader asks, and one after.
  step(() => connection.send(id, payload(5)));
  for await (const next of stream) if (next.data[0] === utf8("5")[0]) break;
  expect((await events("cancel", 2)).some(event => event.id === id)).toBe(true);
  expect(await stream.next()).toEqual({ done: true, value: undefined });
});

test("a sender sends for credit, and stops when it is told", async () => {
  let made = 0, stopped = false;
  async function* numbers() { try { for (;;) yield payload(++made); } finally { stopped = true; } }
  const { client, connection, step, events } = await serve();
  const answers = client.requestChannel(payload(0), numbers());
  const { id } = (await events("request"))[0]!;
  // The first grant counts the request itself.
  step(() => connection.grant(id, 3));
  await events("payload", 2);
  await client.requestResponse(payload(0), AbortSignal.timeout(50)).catch(() => {});
  expect((await events("payload")).map(event => event.payload)).toEqual([payload(1), payload(2)]);
  expect(made).toBeLessThanOrEqual(3);
  step(() => connection.cancel(id));
  while (!stopped) await Bun.sleep(1);
  // The other direction goes on.
  step(() => { connection.send(id, payload(9)); connection.complete(id); });
  expect(await Array.fromAsync(answers)).toEqual([payload(9)]);
});

test("a stream's payloads and its end stay in order, however they come together", async () => {
  const { client, connection, step, events } = await serve(), read = Array.fromAsync(client.requestStream(payload(0), 2));
  const { id } = (await events("request"))[0]!;
  step(() => { connection.send(id, payload(1)); connection.send(id, payload(2), true); });
  expect(await read).toEqual([payload(1), payload(2)]);
});

test("the client answers what its responder can, and rejects the rest", async () => {
  const { client, connection, step, events } = await serve({ responder: {
    requestResponse: async request => request,
    async *requestChannel(input) { for await (const { data } of input) { yield { metadata: null, data }; if (data[0] === utf8("2")[0]) throw new Error("no more"); } },
  } });
  // The server may ask once it has the SETUP.
  client.fireAndForget(payload(0));
  await events("request");
  let echo = 0, stream = 0, channel = 0;
  step(() => {
    echo = connection.request("response", 0, payload(7));
    stream = connection.request("stream", 1, payload(7));
    channel = connection.request("channel", 9, payload(1));
  });
  await events("credit");
  step(() => connection.send(channel, payload(2)));
  const errors = await events("error", 2);
  expect(errors.map(({ id, error }) => [id, error.code])).toEqual([[stream, CODE.REJECTED], [channel, CODE.APPLICATION_ERROR]]);
  expect((await events("payload")).map(({ id, payload }) => [id, payload])).toEqual([[echo, payload(7)], [channel, payload(1)], [channel, payload(2)]]);
});

test("a canceled channel's handler hears of it as it waits, and not as the end", async () => {
  const left = Promise.withResolvers<unknown>();
  const { client, connection, step, events } = await serve({ responder: {
    async *requestChannel(input) {
      try { for await (const next of input) yield next; left.resolve("complete"); } catch (error) { left.resolve(error); throw error; }
    },
  } });
  client.fireAndForget(payload(0));
  await events("request");
  let id = 0;
  step(() => { id = connection.request("channel", 9, payload(1)); });
  await events("payload");
  step(() => connection.cancel(id));
  expect(await left.promise).toMatchObject({ kind: "canceled" });
});

test("a connection's end reaches its requests, and says why", async () => {
  const refused = await serve({}, false);
  await expect(refused.client.requestResponse(payload(0))).rejects.toMatchObject({ kind: "closed" });
  expect(await refused.client.closed).toMatchObject({ kind: "peer", code: CODE.REJECTED_SETUP, message: "not today" });
  expect(() => refused.client.requestStream(payload(0))).toThrow("closing");

  const text = await serve();
  text.raw("text");
  expect((await text.client.closed)?.message).toContain("text messages");
  expect((await text.events("closed"))[0]!.error).toMatchObject({ code: CODE.CONNECTION_ERROR });

  const drained = await serve(), last = drained.client.requestStream(payload(0));
  const { id } = (await drained.events("request"))[0]!;
  drained.client.drain();
  drained.step(() => drained.connection.send(id, payload(1), true));
  expect(await Array.fromAsync(last)).toEqual([payload(1)]);
  expect(await drained.client.closed).toBeNull();
  await expect(RSocket.connect("ws://127.0.0.1:1")).rejects.toMatchObject({ kind: "closed" });
});

test("silence ends a connection, and keepalives prevent it", async () => {
  const setup = { keepalive: 50, lifetime: 400, payload: EMPTY }, kept = await serve({ setup }), silent = await serve({ setup });
  silent.connection.receive = () => {};
  expect((await silent.client.closed)?.message).toContain("no keepalive");
  await Bun.sleep(400);
  expect(await Promise.race([kept.client.closed, "open"])).toBe("open");
});

test("a responder that fails to take pushed metadata changes nothing else", async () => {
  const taken: number[] = [];
  const { client, connection, step, events } = await serve({ responder: { metadataPush(metadata) { taken.push(metadata[0]!); throw new Error("no"); } } });
  const answer = client.requestResponse(payload(0)), { id } = (await events("request"))[0]!;
  for (const n of [1, 2]) step(() => connection.metadataPush(new Uint8Array([n])));
  step(() => connection.send(id, payload(1), true));
  expect(await answer).toEqual(payload(1));
  expect(taken).toEqual([1, 2]);
  client.requestResponse(payload(2)).catch(() => {});
  await events("request", 2);
});
