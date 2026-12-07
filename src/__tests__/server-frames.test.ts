import { afterEach, describe, expect, it } from "vitest";
import WebSocket from "ws";
import { defineSocket, type SocketOptions } from "../index.js";
import { PhoenixTestSocket, type Frame } from "../testing.js";
import { startPhoenix, type RunningPhoenix } from "./support/own-server.js";

/*
 * Frames that need no topic, and the closes the server makes by itself (rules F, T1, T7, T8,
 * C1 to C3 and W1 of the plan), through real sockets.
 */

const sleep = (ms: number): Promise<void> => new Promise((resolve) => setTimeout(resolve, ms));

async function until(condition: () => boolean, ms: number): Promise<void> {
  const deadline = Date.now() + ms;
  while (!condition() && Date.now() < deadline) await sleep(5);
}

let running: RunningPhoenix | undefined;
const sockets: PhoenixTestSocket[] = [];
const wsClients: WebSocket[] = [];

afterEach(async () => {
  for (const socket of sockets.splice(0)) socket.close();
  for (const client of wsClients.splice(0)) client.terminate();
  await running?.stop();
  running = undefined;
});

type PathOptions = Partial<SocketOptions<null>> & { readonly path: string };

/** Socket paths that accept every request and match no topic. */
async function serve(...paths: PathOptions[]): Promise<RunningPhoenix> {
  running = await startPhoenix(
    paths.map((options) =>
      defineSocket<null>({
        maxFrameBytes: 65_536,
        connect: () => ({ accept: true, assigns: null }),
        topics: [],
        ...options,
      }),
    ),
  );
  return running;
}

async function open(origin: string, path = "/socket"): Promise<PhoenixTestSocket> {
  const socket = new PhoenixTestSocket(`${origin}${path}/websocket`, {}, undefined, {
    openTimeoutMs: 3000,
    replyTimeoutMs: 2000,
  });
  sockets.push(socket);
  expect(await socket.opened()).toBe(true);
  return socket;
}

/** The client of the `ws` module, open, with every message it receives and whether it was binary. */
async function openWs(
  origin: string,
  path = "/socket",
): Promise<{ client: WebSocket; messages: { text: string; isBinary: boolean }[] }> {
  const client = new WebSocket(`${origin}${path}/websocket?vsn=2.0.0`);
  wsClients.push(client);
  const messages: { text: string; isBinary: boolean }[] = [];
  client.on("message", (data, isBinary) => messages.push({ text: String(data), isBinary }));
  await new Promise<void>((resolve, reject) => {
    client.once("open", () => resolve());
    client.once("error", reject);
  });
  return { client, messages };
}

function closeOf(client: WebSocket): Promise<number> {
  return new Promise((resolve) => client.once("close", (code) => resolve(code)));
}

const ok = (ref: string | null, topic: string, joinRef: string | null = null): Frame => [
  joinRef,
  ref,
  topic,
  "phx_reply",
  { status: "ok", response: {} },
];
const unmatched = (ref: string, topic: string): Frame => [
  null,
  ref,
  topic,
  "phx_reply",
  { status: "error", response: { reason: "unmatched topic" } },
];

/** A heartbeat of exactly `bytes` bytes. */
function paddedHeartbeat(ref: string, bytes: number): string {
  const empty = JSON.stringify([null, ref, "phoenix", "heartbeat", { pad: "" }]);
  const text = JSON.stringify([
    null,
    ref,
    "phoenix",
    "heartbeat",
    { pad: "x".repeat(bytes - Buffer.byteLength(empty)) },
  ]);
  expect(Buffer.byteLength(text)).toBe(bytes);
  return text;
}

describe("the heartbeat (F4)", () => {
  it("is answered with a null join reference and an empty response, whatever came", async () => {
    const { origin } = await serve({ path: "/socket" });
    const socket = await open(origin);
    socket.sendFrame(["5", "1", "phoenix", "heartbeat", { a: 1 }]);
    await until(() => socket.frames().length > 0, 2000);
    expect(socket.frames()).toEqual([ok("1", "phoenix")]);
  });
});

describe("frames on a topic that is not joined, on a server with no topics", () => {
  it("answers a join with unmatched topic and a null join reference (T1)", async () => {
    const { origin } = await serve({ path: "/socket" });
    const socket = await open(origin);
    socket.sendFrame(["1", "1", "room:1", "phx_join", {}]);
    socket.sendFrame([null, "2", "phoenix", "heartbeat", {}]);
    await until(() => socket.frames().length > 1, 2000);
    expect(socket.frames()).toEqual([unmatched("1", "room:1"), ok("2", "phoenix")]);
  });

  it("answers a leave ok with the join reference echoed, and no phx_close (T7)", async () => {
    const { origin } = await serve({ path: "/socket" });
    const socket = await open(origin);
    socket.sendFrame(["7", "8", "room:1", "phx_leave", {}]);
    socket.sendFrame([null, "9", "phoenix", "heartbeat", {}]);
    await until(() => socket.frames().length > 1, 2000);
    expect(socket.frames()).toEqual([ok("8", "room:1", "7"), ok("9", "phoenix")]);
  });

  it("answers any other event with unmatched topic (T8)", async () => {
    const { origin } = await serve({ path: "/socket" });
    const socket = await open(origin);
    socket.sendFrame([null, "9", "room:1", "anything", {}]);
    await until(() => socket.frames().length > 0, 2000);
    expect(socket.frames()).toEqual([unmatched("9", "room:1")]);
  });
});

describe("a message that is not a frame (F3, C1)", () => {
  it.each([
    ["the text `not json`", "not json"],
    ["the text [1,2,3]", "[1,2,3]"],
    ["a frame of six members", '[null,"1","phoenix","heartbeat",{},{}]'],
    ["a frame whose payload is an array", '[null,"1","phoenix","heartbeat",[]]'],
  ])("closes the socket with 1011 for %s, and writes no frame", async (_name, text) => {
    const { origin, server } = await serve({ path: "/socket" });
    const socket = await open(origin);
    socket.sendText(text);
    const closed = await socket.closed();
    expect(closed).toMatchObject({ by: "server", code: 1011 });
    expect(socket.frames()).toEqual([]);
    await until(() => server.socketCount() === 0, 200);
    expect(server.socketCount()).toBe(0);
  });

  it("closes the socket with 1011 for a binary message", async () => {
    const { origin, server } = await serve({ path: "/socket" });
    const { client, messages } = await openWs(origin);
    const closed = closeOf(client);
    client.send(Buffer.from([1, 2, 3, 4]));
    expect(await closed).toBe(1011);
    expect(messages).toEqual([]);
    await until(() => server.socketCount() === 0, 200);
    expect(server.socketCount()).toBe(0);
  });
});

describe("the parse hook of a socket path", () => {
  const renaming = (text: string): unknown => JSON.parse(text.replace("ping", "heartbeat"));

  it("reads each frame: a ping is answered as a heartbeat on the path that has the hook", async () => {
    const { origin } = await serve({ path: "/hooked", parse: renaming }, { path: "/plain" });
    const hooked = await open(origin, "/hooked");
    const plain = await open(origin, "/plain");
    hooked.sendFrame([null, "1", "phoenix", "ping", {}]);
    plain.sendFrame([null, "1", "phoenix", "ping", {}]);
    await until(() => hooked.frames().length > 0 && plain.frames().length > 0, 2000);
    expect(hooked.frames()).toEqual([ok("1", "phoenix")]);
    expect(plain.frames()).toEqual([unmatched("1", "phoenix")]);
  });

  it("closes with 1011 when it throws", async () => {
    const { origin } = await serve({
      path: "/socket",
      parse: () => {
        throw new Error("cannot read");
      },
    });
    const socket = await open(origin);
    socket.sendFrame([null, "1", "phoenix", "heartbeat", {}]);
    expect(await socket.closed()).toMatchObject({ by: "server", code: 1011 });
    expect(socket.frames()).toEqual([]);
  });
});

describe("the frame limit (F1, C2)", () => {
  it("answers a frame of exactly the limit, and closes with 1009 for one byte more", async () => {
    const { origin, server } = await serve({ path: "/socket", maxFrameBytes: 512 });
    const socket = await open(origin);
    socket.sendText(paddedHeartbeat("1", 512));
    await until(() => socket.frames().length > 0, 2000);
    expect(socket.frames()).toEqual([ok("1", "phoenix")]);
    socket.sendText(paddedHeartbeat("2", 513));
    expect(await socket.closed()).toMatchObject({ by: "server", code: 1009 });
    expect(socket.frames()).toEqual([ok("1", "phoenix")]);
    await until(() => server.socketCount() === 0, 200);
    expect(server.socketCount()).toBe(0);
  });

  it("keeps each path's own limit", async () => {
    const { origin } = await serve(
      { path: "/small", maxFrameBytes: 512 },
      { path: "/large", maxFrameBytes: 1024 },
    );
    const small = await open(origin, "/small");
    const large = await open(origin, "/large");
    small.sendText(paddedHeartbeat("1", 600));
    large.sendText(paddedHeartbeat("1", 600));
    expect(await small.closed()).toMatchObject({ by: "server", code: 1009 });
    await until(() => large.frames().length > 0, 2000);
    expect(large.frames()).toEqual([ok("1", "phoenix")]);
    expect(large.ended()).toBeUndefined();
  });
});

describe("the idle limit (C3)", () => {
  it("closes a socket that sends nothing with 1002, inside the bound", async () => {
    const { origin, server } = await serve({ path: "/socket", idleTimeoutMs: 300 });
    const openedAt = Date.now();
    const socket = await open(origin);
    const closed = await socket.closed();
    const after = Date.now() - openedAt;
    expect(closed).toMatchObject({ by: "server", code: 1002 });
    expect(after).toBeGreaterThanOrEqual(150);
    expect(after).toBeLessThanOrEqual(1300);
    await until(() => server.socketCount() === 0, 200);
    expect(server.socketCount()).toBe(0);
  });

  it("keeps a socket that sends a heartbeat every 75 ms open", async () => {
    const { origin } = await serve({ path: "/socket", idleTimeoutMs: 300 });
    const socket = await open(origin);
    for (let ref = 1; ref <= 12; ref += 1) {
      socket.sendFrame([null, String(ref), "phoenix", "heartbeat", {}]);
      await sleep(75);
    }
    expect(socket.ended()).toBeUndefined();
  });

  it("keeps a socket that only sends pings open", async () => {
    const { origin } = await serve({ path: "/socket", idleTimeoutMs: 300 });
    const { client } = await openWs(origin);
    for (let n = 0; n < 12; n += 1) {
      client.ping();
      await sleep(75);
    }
    expect(client.readyState).toBe(WebSocket.OPEN);
  });

  it("does not count what the server sends: a socket that was answered and then sends nothing is closed", async () => {
    const { origin } = await serve({ path: "/socket", idleTimeoutMs: 300 });
    const socket = await open(origin);
    socket.sendFrame([null, "1", "phoenix", "heartbeat", {}]);
    expect(await socket.closed()).toMatchObject({ by: "server", code: 1002 });
    expect(socket.frames()).toEqual([ok("1", "phoenix")]);
  });
});

describe("what the server writes (W1)", () => {
  it("is text, every message", async () => {
    const { origin } = await serve({ path: "/socket" });
    const { client, messages } = await openWs(origin);
    client.send(JSON.stringify([null, "1", "phoenix", "heartbeat", {}]));
    client.send(JSON.stringify(["1", "2", "room:1", "phx_join", {}]));
    client.send(JSON.stringify(["1", "3", "room:1", "phx_leave", {}]));
    await until(() => messages.length > 2, 2000);
    expect(messages).toEqual([
      { text: JSON.stringify(ok("1", "phoenix")), isBinary: false },
      { text: JSON.stringify(unmatched("2", "room:1")), isBinary: false },
      { text: JSON.stringify(ok("3", "room:1", "1")), isBinary: false },
    ]);
  });
});
