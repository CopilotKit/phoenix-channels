import { afterEach, describe, expect, it } from "vitest";
import {
  defineSocket,
  type InboundMessage,
  type JoinDecision,
  type JoinedTopic,
  type JoinRequest,
  type Reply,
  type TopicCallbacks,
  type TopicEnd,
  type TopicRoute,
} from "../index.js";
import { PhoenixTestSocket, type Frame } from "../testing.js";
import { startPhoenix, type RunningPhoenix } from "./support/own-server.js";
import { withAndWithout } from "./support/with-and-without.js";

/*
 * Topics (rules T2 to T9 and Q1 to Q4 of the plan), with routes the tests write themselves,
 * through real sockets.
 */

const sleep = (ms: number): Promise<void> => new Promise((resolve) => setTimeout(resolve, ms));

async function until(condition: () => boolean, ms: number): Promise<void> {
  const deadline = Date.now() + ms;
  while (!condition() && Date.now() < deadline) await sleep(5);
}

type Assigns = { readonly user: string };

let running: RunningPhoenix | undefined;
const sockets: PhoenixTestSocket[] = [];

afterEach(async () => {
  for (const socket of sockets.splice(0)) socket.close();
  await running?.stop();
  running = undefined;
});

async function serve(...topics: TopicRoute<Assigns>[]): Promise<RunningPhoenix> {
  running = await startPhoenix([
    defineSocket<Assigns>({
      path: "/socket",
      maxFrameBytes: 65_536,
      connect: (request) => ({
        accept: true,
        assigns: { user: request.params.get("user") ?? "nobody" },
      }),
      topics,
    }),
  ]);
  return running;
}

async function open(origin: string, user = "u1"): Promise<PhoenixTestSocket> {
  const socket = new PhoenixTestSocket(`${origin}/socket/websocket`, { user }, undefined, {
    openTimeoutMs: 3000,
    replyTimeoutMs: 2000,
  });
  sockets.push(socket);
  expect(await socket.opened()).toBe(true);
  return socket;
}

/** Waits until the socket holds `count` frames, then a little longer, and returns them. */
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
const unmatched = (ref: string, topic: string): Frame =>
  reply(null, ref, topic, "error", { reason: "unmatched topic" });
const heartbeatOk = (ref: string): Frame => reply(null, ref, "phoenix", "ok");

/** A route that accepts every join with these callbacks, and records what it was handed. */
function route(
  pattern: string,
  callbacks: (request: JoinRequest<Assigns>) => TopicCallbacks = () => ({}),
  joins: JoinRequest<Assigns>[] = [],
): TopicRoute<Assigns> {
  return {
    pattern,
    join: (request) => {
      joins.push(request);
      return { ok: true, callbacks: callbacks(request) };
    },
  };
}

/** A route that accepts every join and names its own pattern in the reply. */
function named(pattern: string): TopicRoute<Assigns> {
  return { pattern, join: () => ({ ok: true, response: { pattern } }) };
}

/** Callbacks that answer `echo` and record how the topic ended. */
function echoing(ends: TopicEnd[]): TopicCallbacks {
  return {
    handleIn: (message) => ({ status: "ok", response: message.payload }),
    terminate: (end) => {
      ends.push(end);
    },
  };
}

describe("topic patterns", () => {
  it("are tested in order, and the first that matches takes the join", async () => {
    const { origin } = await serve(named("room:lobby:*"), named("room:*"), named("exact"));
    const socket = await open(origin);
    socket.sendFrame(["1", "1", "room:lobby:1", "phx_join", {}]);
    socket.sendFrame(["2", "2", "room:2", "phx_join", {}]);
    socket.sendFrame(["3", "3", "exact", "phx_join", {}]);
    socket.sendFrame(["4", "4", "exactly", "phx_join", {}]);
    socket.sendFrame(["5", "5", "other", "phx_join", {}]);
    expect(await framesOf(socket, 5)).toEqual([
      reply("1", "1", "room:lobby:1", "ok", { pattern: "room:lobby:*" }),
      reply("2", "2", "room:2", "ok", { pattern: "room:*" }),
      reply("3", "3", "exact", "ok", { pattern: "exact" }),
      unmatched("4", "exactly"),
      unmatched("5", "other"),
    ]);
  });

  it("decide by their order: room:* first takes room:lobby:1", async () => {
    const { origin } = await serve(named("room:*"), named("room:lobby:*"));
    const socket = await open(origin);
    socket.sendFrame(["1", "1", "room:lobby:1", "phx_join", {}]);
    expect(await framesOf(socket, 1)).toEqual([
      reply("1", "1", "room:lobby:1", "ok", { pattern: "room:*" }),
    ]);
  });
});

describe("a join that is being decided (T2)", () => {
  const slowJoin = (accept: boolean): TopicRoute<Assigns> => ({
    pattern: "room:*",
    join: async (): Promise<JoinDecision> => {
      await sleep(150);
      return accept
        ? { ok: true, callbacks: { handleIn: (m) => ({ status: "ok", response: m.payload }) } }
        : { ok: false, response: { reason: "no" } };
    },
  });

  it("holds the socket's next frame: the join's reply comes before the heartbeat's", async () => {
    const { origin } = await serve(slowJoin(true));
    const socket = await open(origin);
    socket.sendFrame(["1", "1", "room:1", "phx_join", {}]);
    socket.sendFrame([null, "2", "phoenix", "heartbeat", {}]);
    expect(await framesOf(socket, 2)).toEqual([reply("1", "1", "room:1", "ok"), heartbeatOk("2")]);
  });

  withAndWithout("a message sent during an accepted join is handled after it", {
    with: [reply("1", "1", "room:1", "ok"), reply("1", "2", "room:1", "ok", { n: 1 })],
    without: [reply("1", "1", "room:1", "error", { reason: "no" }), unmatched("2", "room:1")],
    see: async (accepted) => {
      const { origin } = await serve(slowJoin(accepted));
      const socket = await open(origin);
      socket.sendFrame(["1", "1", "room:1", "phx_join", {}]);
      socket.sendFrame(["1", "2", "room:1", "echo", { n: 1 }]);
      return framesOf(socket, 2);
    },
  });
});

describe("the answers to a join (T3, T4, T5)", () => {
  it("refused: the error reply with the join reference echoed, and the topic is not joined", async () => {
    const { origin } = await serve({
      pattern: "room:*",
      join: () => ({ ok: false, response: { reason: "closed" } }),
    });
    const socket = await open(origin);
    socket.sendFrame(["4", "1", "room:1", "phx_join", {}]);
    socket.sendFrame(["4", "2", "room:1", "anything", {}]);
    expect(await framesOf(socket, 2)).toEqual([
      reply("4", "1", "room:1", "error", { reason: "closed" }),
      unmatched("2", "room:1"),
    ]);
  });

  it("accepted: the ok reply with the host's response", async () => {
    const { origin } = await serve({
      pattern: "room:*",
      join: () => ({ ok: true, response: { welcome: true } }),
    });
    const socket = await open(origin);
    socket.sendFrame(["4", "1", "room:1", "phx_join", {}]);
    expect(await framesOf(socket, 1)).toEqual([reply("4", "1", "room:1", "ok", { welcome: true })]);
  });

  it.each<[string, () => JoinDecision | Promise<JoinDecision>]>([
    [
      "throws",
      () => {
        throw new Error("join threw");
      },
    ],
    ["rejects", () => Promise.reject(new Error("join rejected"))],
    ["returns neither form", () => ({ ok: "maybe" }) as unknown as JoinDecision],
  ])("crashed: join crashed when the join %s, and onError is told", async (_name, join) => {
    const { origin, errors } = await serve({ pattern: "room:*", join });
    const socket = await open(origin);
    socket.sendFrame(["4", "1", "room:1", "phx_join", {}]);
    expect(await framesOf(socket, 1)).toEqual([
      reply("4", "1", "room:1", "error", { reason: "join crashed" }),
    ]);
    expect(errors.map((entry) => entry.where)).toEqual([
      { during: "join", path: "/socket", topic: "room:1" },
    ]);
  });

  it("a push inside join writes nothing; a task enqueued inside join runs after the ok reply", async () => {
    const pushed: boolean[] = [];
    const { origin } = await serve({
      pattern: "room:*",
      join: ({ joined }) => {
        pushed.push(joined.push("early", {}));
        joined.enqueue(() => {
          joined.push("later", { n: 2 });
        });
        return { ok: true };
      },
    });
    const socket = await open(origin);
    socket.sendFrame(["1", "1", "room:1", "phx_join", {}]);
    expect(await framesOf(socket, 2)).toEqual([
      reply("1", "1", "room:1", "ok"),
      ["1", null, "room:1", "later", { n: 2 }],
    ]);
    expect(pushed).toEqual([false]);
  });
});

describe("what a join is handed", () => {
  it("the socket's assigns, path and id; two sockets have two ids", async () => {
    const joins: JoinRequest<Assigns>[] = [];
    const { origin } = await serve(route("room:*", () => ({}), joins));
    const first = await open(origin, "ada");
    const second = await open(origin, "bob");
    first.sendFrame(["1", "1", "room:1", "phx_join", { a: 1 }]);
    await framesOf(first, 1);
    second.sendFrame(["1", "1", "room:1", "phx_join", {}]);
    await framesOf(second, 1);
    expect(joins.map((join) => join.socket.assigns)).toEqual([{ user: "ada" }, { user: "bob" }]);
    expect(joins.map((join) => join.socket.path)).toEqual(["/socket", "/socket"]);
    expect(joins[0].payload).toEqual({ a: 1 });
    expect(joins[0].topic).toBe("room:1");
    expect(joins[0].socket.id).not.toBe(joins[1].socket.id);
    expect(joins[0].joined.topic).toBe("room:1");
    expect(joins[0].joined.joinRef).toBe("1");
  });
});

describe("a second join of a joined topic (T6)", () => {
  withAndWithout("closes the old join after the reply to the new one, accepted or refused", {
    with: {
      frames: [
        reply("1", "1", "room:1", "ok"),
        reply("5", "6", "room:1", "ok"),
        ["1", "1", "room:1", "phx_close", {}],
      ],
    },
    without: {
      frames: [
        reply("1", "1", "room:1", "ok"),
        reply("5", "6", "room:1", "error", { reason: "no" }),
        ["1", "1", "room:1", "phx_close", {}],
      ],
    },
    see: async (accepted) => {
      const ends: TopicEnd[] = [];
      let joins = 0;
      const { origin } = await serve({
        pattern: "room:*",
        join: () => {
          joins += 1;
          return joins === 1 || accepted
            ? { ok: true, callbacks: echoing(ends) }
            : { ok: false, response: { reason: "no" } };
        },
      });
      const socket = await open(origin);
      socket.sendFrame(["1", "1", "room:1", "phx_join", {}]);
      await framesOf(socket, 1);
      socket.sendFrame(["5", "6", "room:1", "phx_join", {}]);
      const frames = await framesOf(socket, 3);
      expect(ends[0]).toEqual({ why: "replaced" });
      return { frames };
    },
  });

  it("does not write the reply the old join's running handler returns afterwards", async () => {
    const ends: TopicEnd[] = [];
    let joins = 0;
    const { origin } = await serve({
      pattern: "room:*",
      join: () => {
        joins += 1;
        const first = joins === 1;
        return {
          ok: true,
          callbacks: {
            handleIn: async (): Promise<Reply> => {
              if (first) await sleep(150);
              return { status: "ok", response: { first } };
            },
            terminate: (end) => {
              ends.push(end);
            },
          },
        };
      },
    });
    const socket = await open(origin);
    socket.sendFrame(["1", "1", "room:1", "phx_join", {}]);
    await framesOf(socket, 1);
    socket.sendFrame(["1", "2", "room:1", "slow", {}]);
    await sleep(20);
    socket.sendFrame(["5", "6", "room:1", "phx_join", {}]);
    await sleep(250);
    expect(socket.frames()).toEqual([
      reply("1", "1", "room:1", "ok"),
      reply("5", "6", "room:1", "ok"),
      ["1", "1", "room:1", "phx_close", {}],
    ]);
    expect(ends).toEqual([{ why: "replaced" }]);
  });
});

describe("the join reference of a message (T9)", () => {
  withAndWithout(
    "a message with a null join reference is handled only on a topic joined with null",
    {
      with: [reply(null, "1", "room:1", "ok"), reply(null, "2", "room:1", "ok", { n: 1 })],
      without: [reply("3", "1", "room:1", "ok")],
      see: async (joinedWithNull) => {
        const { origin } = await serve(route("room:*", () => echoing([])));
        const socket = await open(origin);
        socket.sendFrame([joinedWithNull ? null : "3", "1", "room:1", "phx_join", {}]);
        await framesOf(socket, 1);
        socket.sendFrame([null, "2", "room:1", "echo", { n: 1 }]);
        return framesOf(socket, 2);
      },
    },
  );

  it("a leave with another join reference is dropped, and the topic is still joined", async () => {
    const { origin } = await serve(route("room:*", () => echoing([])));
    const socket = await open(origin);
    socket.sendFrame(["3", "1", "room:1", "phx_join", {}]);
    await framesOf(socket, 1);
    socket.sendFrame(["2", "2", "room:1", "phx_leave", {}]);
    socket.sendFrame(["3", "3", "room:1", "echo", { n: 3 }]);
    expect(await framesOf(socket, 2)).toEqual([
      reply("3", "1", "room:1", "ok"),
      reply("3", "3", "room:1", "ok", { n: 3 }),
    ]);
  });
});

describe("the queue of a joined topic (Q1, Q2)", () => {
  it("takes one input at a time, in order, and two topics do not wait for each other", async () => {
    const { origin } = await serve(
      route("slow:*", () => ({
        handleIn: async (message) => {
          await sleep(150);
          return { status: "ok", response: message.payload };
        },
      })),
      route("free:*", () => echoing([])),
    );
    const socket = await open(origin);
    socket.sendFrame(["1", "1", "slow:1", "phx_join", {}]);
    socket.sendFrame(["2", "2", "free:1", "phx_join", {}]);
    await framesOf(socket, 2);
    socket.sendFrame(["1", "3", "slow:1", "a", { n: 1 }]);
    socket.sendFrame(["1", "4", "slow:1", "b", { n: 2 }]);
    socket.sendFrame(["2", "5", "free:1", "c", { n: 3 }]);
    const frames = await framesOf(socket, 5);
    expect(frames.slice(2)).toEqual([
      reply("2", "5", "free:1", "ok", { n: 3 }),
      reply("1", "3", "slow:1", "ok", { n: 1 }),
      reply("1", "4", "slow:1", "ok", { n: 2 }),
    ]);
  });

  it("writes nothing for undefined; a later reply carries the join reference, and the queue went on", async () => {
    const { origin } = await serve(
      route("room:*", ({ joined }) => ({
        handleIn: (message: InboundMessage): Reply | undefined => {
          if (message.event !== "later") return { status: "ok", response: { now: true } };
          setTimeout(() => joined.reply(message.ref, "ok", { n: 1 }), 50);
          return undefined;
        },
      })),
    );
    const socket = await open(origin);
    socket.sendFrame(["7", "1", "room:1", "phx_join", {}]);
    await framesOf(socket, 1);
    socket.sendFrame(["7", "2", "room:1", "later", {}]);
    socket.sendFrame(["7", "3", "room:1", "now", {}]);
    expect(await framesOf(socket, 3)).toEqual([
      reply("7", "1", "room:1", "ok"),
      reply("7", "3", "room:1", "ok", { now: true }),
      reply("7", "2", "room:1", "ok", { n: 1 }),
    ]);
  });

  it("hands the message its event, payload, reference and size in bytes", async () => {
    const messages: InboundMessage[] = [];
    const { origin } = await serve(
      route("room:*", () => ({
        handleIn: (message) => {
          messages.push(message);
          return undefined;
        },
      })),
    );
    const socket = await open(origin);
    socket.sendFrame(["1", "1", "room:1", "phx_join", {}]);
    await framesOf(socket, 1);
    const text = JSON.stringify(["1", "2", "room:1", "note", { é: 1 }]);
    socket.sendText(text);
    await until(() => messages.length > 0, 2000);
    expect(messages).toEqual([
      { event: "note", payload: { é: 1 }, ref: "2", bytes: Buffer.byteLength(text) },
    ]);
  });
});

describe("a callback that fails (Q3)", () => {
  type Failing = (joined: JoinedTopic<Assigns>) => TopicCallbacks;
  it.each<[string, Failing, "message" | "task"]>([
    [
      "a handleIn that throws",
      () => ({
        handleIn: () => {
          throw new Error("boom");
        },
      }),
      "message",
    ],
    [
      "a handleIn that rejects",
      () => ({ handleIn: () => Promise.reject(new Error("boom")) }),
      "message",
    ],
    ["a topic with no handleIn", () => ({}), "message"],
    [
      "a task that throws",
      (joined) => ({
        handleIn: () => {
          joined.enqueue(() => {
            throw new Error("boom");
          });
          return undefined;
        },
      }),
      "task",
    ],
  ])(
    "%s: phx_error with the join reference twice, no reply, and the socket stays open",
    async (_name, make, during) => {
      const ends: TopicEnd[] = [];
      const { origin, errors } = await serve({
        pattern: "room:*",
        join: ({ joined }) => ({
          ok: true,
          callbacks: {
            ...make(joined),
            terminate: (end) => {
              ends.push(end);
            },
          },
        }),
      });
      const socket = await open(origin);
      socket.sendFrame(["1", "1", "room:1", "phx_join", {}]);
      await framesOf(socket, 1);
      socket.sendFrame(["1", "2", "room:1", "go", {}]);
      await framesOf(socket, 2);
      socket.sendFrame([null, "3", "phoenix", "heartbeat", {}]);
      expect(await framesOf(socket, 3)).toEqual([
        reply("1", "1", "room:1", "ok"),
        ["1", "1", "room:1", "phx_error", { reason: "channel_crash" }],
        heartbeatOk("3"),
      ]);
      expect(ends).toHaveLength(1);
      expect(ends[0]).toMatchObject({ why: "failed" });
      expect(ends[0].why === "failed" && ends[0].error).toBeInstanceOf(Error);
      expect(errors).toHaveLength(1);
      expect(errors[0].where).toMatchObject({ during, path: "/socket", topic: "room:1" });
    },
  );
});

describe("a leave, and the end of a topic (Q4)", () => {
  it("ends the topic: terminate says left, the signal aborts, and push, reply and enqueue say false", async () => {
    const ends: TopicEnd[] = [];
    const handles: JoinedTopic<Assigns>[] = [];
    const { origin } = await serve(
      route("room:*", ({ joined }) => {
        handles.push(joined);
        return echoing(ends);
      }),
    );
    const socket = await open(origin);
    socket.sendFrame(["1", "1", "room:1", "phx_join", {}]);
    await framesOf(socket, 1);
    socket.sendFrame(["1", "2", "room:1", "phx_leave", {}]);
    expect(await framesOf(socket, 3)).toEqual([
      reply("1", "1", "room:1", "ok"),
      reply("1", "2", "room:1", "ok"),
      ["1", "1", "room:1", "phx_close", {}],
    ]);
    expect(ends).toEqual([{ why: "left" }]);
    const [joined] = handles;
    expect(joined.signal.aborted).toBe(true);
    expect(joined.push("x", {})).toBe(false);
    expect(joined.reply("2", "ok", {})).toBe(false);
    expect(joined.enqueue(() => undefined)).toBe(false);
  });

  it("waits its turn: two messages before it are answered first, and phx_close is the last frame", async () => {
    const { origin } = await serve(
      route("room:*", () => ({
        handleIn: async (message) => {
          if (message.event === "slow") await sleep(100);
          return { status: "ok", response: { event: message.event } };
        },
      })),
    );
    const socket = await open(origin);
    socket.sendFrame(["1", "1", "room:1", "phx_join", {}]);
    await framesOf(socket, 1);
    socket.sendFrame(["1", "2", "room:1", "slow", {}]);
    socket.sendFrame(["1", "3", "room:1", "fast", {}]);
    socket.sendFrame(["1", "4", "room:1", "phx_leave", {}]);
    expect(await framesOf(socket, 5)).toEqual([
      reply("1", "1", "room:1", "ok"),
      reply("1", "2", "room:1", "ok", { event: "slow" }),
      reply("1", "3", "room:1", "ok", { event: "fast" }),
      reply("1", "4", "room:1", "ok"),
      ["1", "1", "room:1", "phx_close", {}],
    ]);
  });
});

describe("a topic the host closes", () => {
  it.each<["close" | "error", string, object, TopicEnd["why"]]>([
    ["close", "phx_close", {}, "closed"],
    ["error", "phx_error", { reason: "channel_crash" }, "failed"],
  ])(
    "close(%j) writes %s and ends the topic, and a reply returned after it is not written",
    async (how, event, payload, why) => {
      const ends: TopicEnd[] = [];
      const { origin } = await serve(
        route("room:*", ({ joined }) => ({
          handleIn: () => {
            joined.close(how);
            return { status: "ok", response: { late: true } };
          },
          terminate: (end) => {
            ends.push(end);
          },
        })),
      );
      const socket = await open(origin);
      socket.sendFrame(["1", "1", "room:1", "phx_join", {}]);
      await framesOf(socket, 1);
      socket.sendFrame(["1", "2", "room:1", "go", {}]);
      expect(await framesOf(socket, 2)).toEqual([
        reply("1", "1", "room:1", "ok"),
        ["1", "1", "room:1", event, payload],
      ]);
      expect(ends.map((end) => end.why)).toEqual([why]);
    },
  );
});

describe("the end of the connection (C5)", () => {
  it("ends every topic with why socket, and writes nothing for them", async () => {
    const ends: TopicEnd[] = [];
    const { origin } = await serve(route("room:*", () => echoing(ends)));
    const socket = await open(origin);
    socket.sendFrame(["1", "1", "room:1", "phx_join", {}]);
    socket.sendFrame(["2", "2", "room:2", "phx_join", {}]);
    await framesOf(socket, 2);
    socket.close();
    await until(() => ends.length === 2, 2000);
    expect(ends).toEqual([
      expect.objectContaining({ why: "socket", local: false }),
      expect.objectContaining({ why: "socket", local: false }),
    ]);
    expect(socket.frames()).toHaveLength(2);
  });

  it("ends the topics with the code 1006 when the connection is cut", async () => {
    const ends: TopicEnd[] = [];
    const { origin } = await serve(route("room:*", () => echoing(ends)));
    const socket = await open(origin);
    socket.sendFrame(["1", "1", "room:1", "phx_join", {}]);
    await framesOf(socket, 1);
    socket.cut();
    await until(() => ends.length === 1, 2000);
    expect(ends).toEqual([{ why: "socket", code: 1006, local: false }]);
  });

  it("calls terminate at once for a join that returns ok after the client went away", async () => {
    const ends: TopicEnd[] = [];
    let decided = false;
    const { origin } = await serve({
      pattern: "room:*",
      join: async () => {
        await sleep(150);
        decided = true;
        return { ok: true, callbacks: echoing(ends) };
      },
    });
    const socket = await open(origin);
    socket.sendFrame(["1", "1", "room:1", "phx_join", {}]);
    await sleep(30);
    socket.cut();
    await until(() => decided, 2000);
    expect(ends).toEqual([{ why: "socket", code: 1006, local: false }]);
  });

  it("tells onError of a terminate that rejects, and nothing else happens", async () => {
    const { origin, errors, server } = await serve(
      route("room:*", () => ({ terminate: () => Promise.reject(new Error("bad end")) })),
    );
    const socket = await open(origin);
    socket.sendFrame(["1", "1", "room:1", "phx_join", {}]);
    socket.sendFrame(["1", "2", "room:1", "phx_leave", {}]);
    await framesOf(socket, 3);
    await until(() => errors.length > 0, 2000);
    expect(errors.map((entry) => entry.where)).toEqual([
      { during: "terminate", path: "/socket", topic: "room:1" },
    ]);
    socket.sendFrame([null, "3", "phoenix", "heartbeat", {}]);
    expect((await framesOf(socket, 4))[3]).toEqual(heartbeatOk("3"));
    expect(server.socketCount()).toBe(1);
  });
});
