import { afterEach, describe, expect, it } from "vitest";
import {
  defineSocket,
  type ConnectDecision,
  type JoinDecision,
  type TopicCallbacks,
  type TopicEnd,
  type TopicRoute,
} from "../index.js";
import { PhoenixTestSocket, type Frame } from "../testing.js";
import { startPhoenix, type RunningPhoenix } from "./support/own-server.js";
import { openStubbornClient, type StubbornClient } from "./support/stubborn-client.js";

/*
 * Closing every socket inside a bound (section 2.6 of the plan), one test for each point,
 * through real sockets on two socket paths.
 */

const sleep = (ms: number): Promise<void> => new Promise((resolve) => setTimeout(resolve, ms));

async function until(condition: () => boolean, ms: number): Promise<void> {
  const deadline = Date.now() + ms;
  while (!condition() && Date.now() < deadline) await sleep(5);
}

let running: RunningPhoenix | undefined;
const sockets: PhoenixTestSocket[] = [];
const stubborn: StubbornClient[] = [];

afterEach(async () => {
  for (const socket of sockets.splice(0)) socket.close();
  for (const client of stubborn.splice(0)) client.destroy();
  await running?.stop();
  running = undefined;
});

interface Serving {
  readonly topics?: TopicRoute<null>[];
  readonly connect?: () => ConnectDecision<null> | Promise<ConnectDecision<null>>;
}

/** Two socket paths, `/a` and `/b`, with the same routes. */
async function serve({ topics = [], connect }: Serving = {}): Promise<RunningPhoenix> {
  const path = (name: string) =>
    defineSocket<null>({
      path: name,
      maxFrameBytes: 65_536,
      connect: connect ?? (() => ({ accept: true, assigns: null })),
      topics,
    });
  running = await startPhoenix([path("/a"), path("/b")]);
  return running;
}

function socketAt(origin: string, path = "/a"): PhoenixTestSocket {
  const socket = new PhoenixTestSocket(`${origin}${path}/websocket`, {}, undefined, {
    openTimeoutMs: 3000,
    replyTimeoutMs: 2000,
  });
  sockets.push(socket);
  return socket;
}

async function open(origin: string, path = "/a"): Promise<PhoenixTestSocket> {
  const socket = socketAt(origin, path);
  expect(await socket.opened()).toBe(true);
  return socket;
}

async function framesOf(socket: PhoenixTestSocket, count: number): Promise<readonly Frame[]> {
  await until(() => socket.frames().length >= count, 2000);
  return socket.frames();
}

const reply = (
  joinRef: string | null,
  ref: string | null,
  topic: string,
  status: "ok" | "error",
  response: Record<string, unknown> = {},
): Frame => [joinRef, ref, topic, "phx_reply", { status, response }];

/** `room:*` accepts with these callbacks; `closed:*` refuses. */
function rooms(callbacks: () => TopicCallbacks = () => ({})): TopicRoute<null>[] {
  return [
    { pattern: "room:*", join: () => ({ ok: true, callbacks: callbacks() }) },
    { pattern: "closed:*", join: () => ({ ok: false, response: { reason: "closed" } }) },
  ];
}

/** A handler that takes `ms` and replies with the event, and a count of the calls. */
function slowHandler(ms: number): {
  readonly calls: string[];
  readonly finished: string[];
  callbacks: () => TopicCallbacks;
} {
  const calls: string[] = [];
  const finished: string[] = [];
  return {
    calls,
    finished,
    callbacks: () => ({
      handleIn: async (message) => {
        calls.push(message.event);
        await sleep(ms);
        finished.push(message.event);
        return { status: "ok", response: { event: message.event } };
      },
    }),
  };
}

/** Three sockets: one holds a joined topic, one joined nothing, one whose join was refused. */
async function threeSockets(origin: string): Promise<PhoenixTestSocket[]> {
  const withTopic = await open(origin, "/a");
  const without = await open(origin, "/b");
  const refused = await open(origin, "/b");
  withTopic.sendFrame(["1", "1", "room:1", "phx_join", {}]);
  refused.sendFrame(["1", "1", "closed:1", "phx_join", {}]);
  await framesOf(withTopic, 1);
  await framesOf(refused, 1);
  return [withTopic, without, refused];
}

describe("closeAll: points 2 and 4", () => {
  it("closes every socket with the code in the same turn, writes nothing of its own, and resolves", async () => {
    const ends: TopicEnd[] = [];
    const { origin, server } = await serve({
      topics: rooms(() => ({
        terminate: (end) => {
          ends.push(end);
        },
      })),
    });
    const [withTopic, without, refused] = await threeSockets(origin);
    const started = Date.now();
    const result = await server.closeAll({ code: 1012 });
    expect(Date.now() - started).toBeLessThan(500);
    expect(result).toEqual({ sockets: 3, forced: 0 });
    for (const socket of [withTopic, without, refused])
      expect((await socket.closed()).code).toBe(1012);
    expect(withTopic.frames()).toEqual([reply("1", "1", "room:1", "ok")]);
    expect(without.frames()).toEqual([]);
    expect(refused.frames()).toEqual([reply("1", "1", "closed:1", "error", { reason: "closed" })]);
    expect(ends).toEqual([{ why: "socket", code: 1012, local: true }]);
    expect(server.socketCount()).toBe(0);
  });

  it("closes nothing before it is called: the same three sockets held 400 ms stay open", async () => {
    const { origin } = await serve({ topics: rooms() });
    const held = await threeSockets(origin);
    await sleep(400);
    for (const socket of held) expect(socket.ended()).toBeUndefined();
  });
});

describe("closeAll: point 1", () => {
  it("drops a frame that arrives after the call, a heartbeat too", async () => {
    const slow = slowHandler(200);
    const { origin, server } = await serve({ topics: rooms(slow.callbacks) });
    const socket = await open(origin);
    socket.sendFrame(["1", "1", "room:1", "phx_join", {}]);
    await framesOf(socket, 1);
    socket.sendFrame(["1", "2", "room:1", "work", {}]);
    await until(() => slow.calls.length === 1, 1000);
    const closing = server.closeAll({ code: 1012, drainMs: 1000 });
    socket.sendFrame([null, "3", "phoenix", "heartbeat", {}]);
    await closing;
    expect(socket.frames()).toEqual([
      reply("1", "1", "room:1", "ok"),
      reply("1", "2", "room:1", "ok", { event: "work" }),
    ]);
    expect((await socket.closed()).code).toBe(1012);
  });
});

describe("closeAll: points 2 and 3, the drain", () => {
  it("answers what was running and waiting before the close, inside drainMs", async () => {
    const slow = slowHandler(200);
    const { origin, server } = await serve({ topics: rooms(slow.callbacks) });
    const socket = await open(origin);
    socket.sendFrame(["1", "1", "room:1", "phx_join", {}]);
    await framesOf(socket, 1);
    socket.sendFrame(["1", "2", "room:1", "first", {}]);
    socket.sendFrame(["1", "3", "room:1", "second", {}]);
    await until(() => slow.calls.length === 1, 1000);
    const started = Date.now();
    await server.closeAll({ code: 1012, drainMs: 1000 });
    const took = Date.now() - started;
    expect(socket.frames()).toEqual([
      reply("1", "1", "room:1", "ok"),
      reply("1", "2", "room:1", "ok", { event: "first" }),
      reply("1", "3", "room:1", "ok", { event: "second" }),
    ]);
    expect((await socket.closed()).code).toBe(1012);
    expect(took).toBeGreaterThanOrEqual(250);
    expect(took).toBeLessThan(1000);
  });

  it("closes at drainMs whatever is held: the running reply is not written, the waiting one never runs", async () => {
    const slow = slowHandler(200);
    const { origin, server } = await serve({ topics: rooms(slow.callbacks) });
    const socket = await open(origin);
    socket.sendFrame(["1", "1", "room:1", "phx_join", {}]);
    await framesOf(socket, 1);
    socket.sendFrame(["1", "2", "room:1", "first", {}]);
    socket.sendFrame(["1", "3", "room:1", "second", {}]);
    await until(() => slow.calls.length === 1, 1000);
    const started = Date.now();
    const closing = server.closeAll({ code: 1012, drainMs: 100 });
    const closed = await socket.closed();
    const closedAfter = Date.now() - started;
    expect(closed.code).toBe(1012);
    expect(closedAfter).toBeGreaterThanOrEqual(80);
    expect(closedAfter).toBeLessThan(190);
    await closing;
    await server.settled();
    const settledAfter = Date.now() - started;
    expect(settledAfter).toBeGreaterThanOrEqual(150);
    expect(socket.frames()).toEqual([reply("1", "1", "room:1", "ok")]);
    expect(slow.calls).toEqual(["first"]);
  });

  it("writes the reply of a join that is being decided at the call, then closes", async () => {
    const { origin, server } = await serve({
      topics: [
        {
          pattern: "room:*",
          join: async (): Promise<JoinDecision> => {
            await sleep(200);
            return { ok: true };
          },
        },
      ],
    });
    const socket = await open(origin);
    socket.sendFrame(["1", "1", "room:1", "phx_join", {}]);
    await sleep(30);
    await server.closeAll({ code: 1012, drainMs: 1000 });
    expect(socket.frames()).toEqual([reply("1", "1", "room:1", "ok")]);
    expect((await socket.closed()).code).toBe(1012);
  });
});

describe("closeAll: point 5 and the bound", () => {
  it("destroys a connection the client does not end, after forceAfterMs, and counts it", async () => {
    const { origin, server } = await serve();
    const client = await openStubbornClient(`${origin}/a/websocket`);
    stubborn.push(client);
    await until(() => server.socketCount() === 1, 1000);
    const started = Date.now();
    const result = await server.closeAll({ code: 1012, forceAfterMs: 200 });
    const took = Date.now() - started;
    expect(result).toEqual({ sockets: 1, forced: 1 });
    expect(took).toBeGreaterThanOrEqual(150);
    expect(took).toBeLessThan(700);
    await client.ended();
  });

  it("with forceAfterMs 0 resolves within 200 ms", async () => {
    const { origin, server } = await serve();
    stubborn.push(await openStubbornClient(`${origin}/a/websocket`));
    await until(() => server.socketCount() === 1, 1000);
    const started = Date.now();
    await server.closeAll({ code: 1012, forceAfterMs: 0 });
    expect(Date.now() - started).toBeLessThan(200);
  });
});

describe("closeAll: point 6, on the HTTP server", () => {
  async function httpCloses(within: number, closeFirst: boolean): Promise<boolean> {
    const { origin, server, http } = await serve();
    await open(origin, "/a");
    await open(origin, "/b");
    if (closeFirst) await server.closeAll({ code: 1012 });
    const closed = new Promise<boolean>((resolve) => http.close(() => resolve(true)));
    http.closeAllConnections();
    return Promise.race([closed, sleep(within).then(() => false)]);
  }

  it("after closeAll has resolved, the HTTP server closes within 200 ms", async () => {
    expect(await httpCloses(200, true)).toBe(true);
  });

  it("without closeAll it does not close within 500 ms (the twin)", async () => {
    expect(await httpCloses(500, false)).toBe(false);
  });
});

describe("closeAll: point 7", () => {
  it("closes at once, and counts, a socket whose upgrade completes while it is pending", async () => {
    let calls = 0;
    const slow = slowHandler(400);
    const { origin, server } = await serve({
      topics: rooms(slow.callbacks),
      connect: async () => {
        calls += 1;
        if (calls === 2) await sleep(150);
        return { accept: true, assigns: null };
      },
    });
    const busy = await open(origin, "/a");
    busy.sendFrame(["1", "1", "room:1", "phx_join", {}]);
    await framesOf(busy, 1);
    busy.sendFrame(["1", "2", "room:1", "work", {}]);
    await until(() => slow.calls.length === 1, 1000);
    const late = socketAt(origin, "/b");
    await sleep(30);
    const result = await server.closeAll({ code: 1012, drainMs: 500 });
    expect(await late.opened()).toBe(true);
    expect(await late.closed()).toMatchObject({ by: "server", code: 1012 });
    expect(late.frames()).toEqual([]);
    expect(result).toEqual({ sockets: 2, forced: 0 });
  });
});

describe("closeAll: point 8", () => {
  it("returns the same promise to two calls, and the server works as before afterwards", async () => {
    const { origin, server } = await serve();
    await open(origin);
    const first = server.closeAll({ code: 1012 });
    const second = server.closeAll({ code: 1012 });
    expect(second).toBe(first);
    expect(await first).toEqual({ sockets: 1, forced: 0 });
    const again = await open(origin);
    again.sendFrame([null, "1", "phoenix", "heartbeat", {}]);
    expect(await framesOf(again, 1)).toEqual([reply(null, "1", "phoenix", "ok")]);
    expect(await server.closeAll({ code: 1001 })).toEqual({ sockets: 1, forced: 0 });
    expect((await again.closed()).code).toBe(1001);
  });
});

describe("settled: point 9", () => {
  it("resolves at once on an idle server", async () => {
    const { server } = await serve();
    let done = false;
    void server.settled().then(() => {
      done = true;
    });
    await sleep(0);
    expect(done).toBe(true);
  });

  it("resolves after a 100 ms handler has ended on a busy one", async () => {
    const slow = slowHandler(100);
    const { origin, server } = await serve({ topics: rooms(slow.callbacks) });
    const socket = await open(origin);
    socket.sendFrame(["1", "1", "room:1", "phx_join", {}]);
    await framesOf(socket, 1);
    socket.sendFrame(["1", "2", "room:1", "work", {}]);
    await until(() => slow.calls.length === 1, 1000);
    const started = Date.now();
    await server.settled();
    expect(Date.now() - started).toBeGreaterThanOrEqual(70);
    expect(slow.finished).toEqual(["work"]);
  });
});

describe("closeAll never rejects", () => {
  it("tells onError of a terminate that throws, and resolves with the same result", async () => {
    const { origin, server, errors } = await serve({
      topics: rooms(() => ({
        terminate: () => {
          throw new Error("bad end");
        },
      })),
    });
    const socket = await open(origin);
    socket.sendFrame(["1", "1", "room:1", "phx_join", {}]);
    await framesOf(socket, 1);
    expect(await server.closeAll({ code: 1012 })).toEqual({ sockets: 1, forced: 0 });
    expect(errors.map((entry) => entry.where)).toEqual([
      { during: "terminate", path: "/a", topic: "room:1" },
    ]);
  });
});

describe("connect: accept, then close at once (closeWith)", () => {
  const closing = (code: number, reason?: string): ConnectDecision<null> => ({
    accept: true,
    assigns: null,
    closeWith: reason === undefined ? { code } : { code, reason },
  });

  it("completes the upgrade, then closes with the code and reason, and writes nothing", async () => {
    const { origin, server } = await serve({ connect: () => closing(1012, "service restart") });
    const socket = socketAt(origin);
    expect(await socket.opened()).toBe(true);
    socket.sendFrame([null, "1", "phoenix", "heartbeat", {}]);
    expect(await socket.closed()).toEqual({ by: "server", code: 1012, reason: "service restart" });
    expect(socket.frames()).toEqual([]);
    await until(() => server.socketCount() === 0, 1000);
    expect(server.socketCount()).toBe(0);
  });

  it("closes with an empty reason when none is given", async () => {
    const { origin } = await serve({ connect: () => closing(4000) });
    const socket = socketAt(origin);
    expect(await socket.opened()).toBe(true);
    expect(await socket.closed()).toEqual({ by: "server", code: 4000, reason: "" });
  });

  it("the twin: an acceptance without it leaves the socket open", async () => {
    const { origin, server } = await serve();
    const socket = await open(origin);
    await sleep(300);
    expect(socket.ended()).toBeUndefined();
    expect(server.socketCount()).toBe(1);
  });

  it("counts the socket until its connection ends: a client that does not answer is destroyed", async () => {
    const { origin, server } = await serve({ connect: () => closing(1012, "service restart") });
    const client = await openStubbornClient(`${origin}/a/websocket`);
    stubborn.push(client);
    await until(() => server.socketCount() === 1, 1000);
    expect(server.socketCount()).toBe(1);
    const started = Date.now();
    await until(() => server.socketCount() === 0, 2000);
    expect(server.socketCount()).toBe(0);
    expect(Date.now() - started).toBeGreaterThanOrEqual(700);
    await client.ended();
    expect(await server.closeAll({ code: 1012 })).toEqual({ sockets: 0, forced: 0 });
  });

  it("with a closeAll pending, closes with its own code and is counted by the stop", async () => {
    let calls = 0;
    const slow = slowHandler(400);
    const { origin, server } = await serve({
      topics: rooms(slow.callbacks),
      connect: async () => {
        calls += 1;
        if (calls === 1) return { accept: true, assigns: null };
        await sleep(150);
        return closing(4001, "go away");
      },
    });
    const busy = await open(origin, "/a");
    busy.sendFrame(["1", "1", "room:1", "phx_join", {}]);
    await framesOf(busy, 1);
    busy.sendFrame(["1", "2", "room:1", "work", {}]);
    await until(() => slow.calls.length === 1, 1000);
    const late = socketAt(origin, "/b");
    await sleep(30);
    const result = await server.closeAll({ code: 1012, drainMs: 500 });
    expect(await late.opened()).toBe(true);
    expect(await late.closed()).toEqual({ by: "server", code: 4001, reason: "go away" });
    expect((await busy.closed()).code).toBe(1012);
    expect(result).toEqual({ sockets: 2, forced: 0 });
  });

  it.each([
    ["a code that cannot be sent", 1006, "x"],
    ["a reason over 123 bytes", 1012, "é".repeat(62)],
  ])("answers 500 to %s, and tells onError", async (_name, code, reason) => {
    const { origin, server, errors } = await serve({ connect: () => closing(code, reason) });
    const handshake = await socketAt(origin).handshake();
    expect(handshake).toMatchObject({ accepted: false, status: 500 });
    expect(errors.map((entry) => entry.where)).toEqual([{ during: "connect", path: "/a" }]);
    expect(server.socketCount()).toBe(0);
  });
});
