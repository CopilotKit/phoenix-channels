import { afterEach, describe, expect, it } from "vitest";
import {
  defineSocket,
  type JoinedTopic,
  type JoinRequest,
  type TopicCallbacks,
  type TopicEnd,
  type TopicRoute,
} from "../index.js";
import { PhoenixTestSocket, type Frame } from "../testing.js";
import { startPhoenix, type RunningPhoenix } from "./support/own-server.js";
import { openStubbornClient, type StubbornClient } from "./support/stubborn-client.js";

/*
 * Push, broadcast, subscribers, and a socket's own state, through real sockets.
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

/** Two socket paths, `/a` and `/b`, each with the same routes. */
async function serve(...topics: TopicRoute<null>[]): Promise<RunningPhoenix> {
  const path = (name: string) =>
    defineSocket<null>({
      path: name,
      maxFrameBytes: 65_536,
      connect: () => ({ accept: true, assigns: null }),
      topics,
    });
  running = await startPhoenix([path("/a"), path("/b")]);
  return running;
}

async function open(origin: string, path = "/a"): Promise<PhoenixTestSocket> {
  const socket = new PhoenixTestSocket(`${origin}${path}/websocket`, {}, undefined, {
    openTimeoutMs: 3000,
    replyTimeoutMs: 2000,
  });
  sockets.push(socket);
  expect(await socket.opened()).toBe(true);
  return socket;
}

async function framesOf(socket: PhoenixTestSocket, count: number): Promise<readonly Frame[]> {
  await until(() => socket.frames().length >= count, 2000);
  await sleep(30);
  return socket.frames();
}

const reply = (
  joinRef: string | null,
  ref: string | null,
  topic: string,
  status: "ok" | "error",
  response: Record<string, unknown> = {},
): Frame => [joinRef, ref, topic, "phx_reply", { status, response }];

/** A route that accepts every join, keeps each join request, and uses these callbacks. */
function route(
  pattern: string,
  joins: JoinRequest<null>[],
  callbacks: (joined: JoinedTopic<null>) => TopicCallbacks = () => ({}),
): TopicRoute<null> {
  return {
    pattern,
    join: (request) => {
      joins.push(request);
      return { ok: true, callbacks: callbacks(request.joined) };
    },
  };
}

describe("push", () => {
  it("writes [joinRef, null, topic, event, payload], and {} for no payload", async () => {
    const joins: JoinRequest<null>[] = [];
    const { origin } = await serve(
      route("room:*", joins, (joined) => ({
        handleIn: () => {
          joined.push("with", { n: 1 });
          joined.push("without");
          return undefined;
        },
      })),
    );
    const socket = await open(origin);
    socket.sendFrame(["4", "1", "room:1", "phx_join", {}]);
    await framesOf(socket, 1);
    socket.sendFrame(["4", "2", "room:1", "go", {}]);
    expect(await framesOf(socket, 3)).toEqual([
      reply("4", "1", "room:1", "ok"),
      ["4", null, "room:1", "with", { n: 1 }],
      ["4", null, "room:1", "without", {}],
    ]);
  });
});

describe("broadcast", () => {
  it("reaches every socket that joined the topic, on both paths, and no other", async () => {
    const joins: JoinRequest<null>[] = [];
    const { origin, server } = await serve(route("room:*", joins));
    const one = await open(origin, "/a");
    const two = await open(origin, "/a");
    const three = await open(origin, "/b");
    const other = await open(origin, "/b");
    for (const socket of [one, two, three]) socket.sendFrame(["1", "1", "room:1", "phx_join", {}]);
    other.sendFrame(["1", "1", "room:2", "phx_join", {}]);
    for (const socket of [one, two, three, other]) await framesOf(socket, 1);
    expect(server.broadcast("room:1", "news", { n: 1 })).toBe(3);
    const news: Frame = [null, null, "room:1", "news", { n: 1 }];
    for (const socket of [one, two, three])
      expect(await framesOf(socket, 2)).toEqual([reply("1", "1", "room:1", "ok"), news]);
    await sleep(50);
    expect(other.frames()).toEqual([reply("1", "1", "room:2", "ok")]);
  });

  it("to a topic nobody joined returns 0", async () => {
    const { server } = await serve(route("room:*", []));
    expect(server.broadcast("room:9", "news", {})).toBe(0);
  });

  it("from inside a handleIn reaches the sender before the reply to its message", async () => {
    const holder: { server?: RunningPhoenix["server"] } = {};
    const { origin, server } = await serve(
      route("room:*", [], (joined) => ({
        handleIn: () => {
          holder.server?.broadcast(joined.topic, "news", { n: 2 });
          return { status: "ok", response: {} };
        },
      })),
    );
    holder.server = server;
    const socket = await open(origin);
    socket.sendFrame(["1", "1", "room:1", "phx_join", {}]);
    await framesOf(socket, 1);
    socket.sendFrame(["1", "2", "room:1", "go", {}]);
    expect(await framesOf(socket, 3)).toEqual([
      reply("1", "1", "room:1", "ok"),
      [null, null, "room:1", "news", { n: 2 }],
      reply("1", "2", "room:1", "ok"),
    ]);
  });
});

describe("subscribers", () => {
  it("are the handles the joins were handed, one for each socket, and each pushes with its own join reference", async () => {
    const joins: JoinRequest<null>[] = [];
    const { origin, server } = await serve(route("room:*", joins));
    const one = await open(origin, "/a");
    const two = await open(origin, "/b");
    one.sendFrame(["3", "3", "room:1", "phx_join", {}]);
    await framesOf(one, 1);
    two.sendFrame(["8", "8", "room:1", "phx_join", {}]);
    await framesOf(two, 1);
    const handles = server.subscribers("room:1");
    expect(handles).toHaveLength(2);
    expect(handles[0]).toBe(joins[0].joined);
    expect(handles[1]).toBe(joins[1].joined);
    expect(server.subscribers("room:9")).toEqual([]);
    for (const handle of handles) handle.push("note", { n: 5 });
    expect((await framesOf(one, 2))[1]).toEqual(["3", null, "room:1", "note", { n: 5 }]);
    expect((await framesOf(two, 2))[1]).toEqual(["8", null, "room:1", "note", { n: 5 }]);
  });

  it("do not hold a topic that ended", async () => {
    const joins: JoinRequest<null>[] = [];
    const { origin, server } = await serve(route("room:*", joins));
    const socket = await open(origin);
    socket.sendFrame(["1", "1", "room:1", "phx_join", {}]);
    await framesOf(socket, 1);
    expect(server.subscribers("room:1")).toEqual([joins[0].joined]);
    socket.sendFrame(["1", "2", "room:1", "phx_leave", {}]);
    await framesOf(socket, 3);
    expect(server.subscribers("room:1")).toEqual([]);
  });
});

describe("a socket's own state", () => {
  it("bufferedBytes is 0 on a quiet socket, and above 0 after 16 pushes of 1 MiB to a client that does not read", async () => {
    const joins: JoinRequest<null>[] = [];
    const { origin } = await serve(route("room:*", joins));
    const quiet = await open(origin);
    quiet.sendFrame(["1", "1", "room:1", "phx_join", {}]);
    await framesOf(quiet, 1);
    expect(joins[0].socket.bufferedBytes).toBe(0);
    const client = await openStubbornClient(`${origin}/a/websocket`, undefined, [
      JSON.stringify(["1", "1", "room:2", "phx_join", {}]),
    ]);
    stubborn.push(client);
    await until(() => joins.length === 2, 2000);
    const big = "x".repeat(1024 * 1024);
    for (let n = 0; n < 16; n += 1) joins[1].joined.push("big", { big });
    expect(joins[1].socket.bufferedBytes).toBeGreaterThan(0);
  });

  it("close(4000, bye) closes with 4000, ends the topics locally, and writes no frame before", async () => {
    const joins: JoinRequest<null>[] = [];
    const ends: TopicEnd[] = [];
    const { origin } = await serve(
      route("room:*", joins, () => ({
        terminate: (end) => {
          ends.push(end);
        },
      })),
    );
    const socket = await open(origin);
    socket.sendFrame(["1", "1", "room:1", "phx_join", {}]);
    await framesOf(socket, 1);
    joins[0].socket.close(4000, "bye");
    expect(await socket.closed()).toEqual({ by: "server", code: 4000, reason: "bye" });
    expect(socket.frames()).toEqual([reply("1", "1", "room:1", "ok")]);
    expect(ends).toEqual([{ why: "socket", code: 4000, local: true }]);
  });

  it("socketCount follows opens and closes", async () => {
    const { origin, server } = await serve();
    expect(server.socketCount()).toBe(0);
    const one = await open(origin, "/a");
    const two = await open(origin, "/b");
    expect(server.socketCount()).toBe(2);
    one.close();
    await until(() => server.socketCount() === 1, 1000);
    expect(server.socketCount()).toBe(1);
    two.close();
    await until(() => server.socketCount() === 0, 1000);
    expect(server.socketCount()).toBe(0);
  });
});
