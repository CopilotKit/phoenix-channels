import { afterEach, describe, expect, it, vi } from "vitest";
import WebSocket from "ws";
import {
  createPhoenixServer,
  defineSocket,
  type ConnectDecision,
  type ConnectRequest,
  type SocketOptions,
} from "../index.js";
import { PhoenixTestSocket } from "../testing.js";
import { startPhoenix, type RunningPhoenix } from "./support/own-server.js";

/*
 * The upgrade request (rules U1 to U7 of the plan), through real sockets: a `node:http`
 * server on 127.0.0.1 with a server of the package attached, and the raw test client or the
 * client of the `ws` module.
 */

const sleep = (ms: number): Promise<void> => new Promise((resolve) => setTimeout(resolve, ms));

let running: RunningPhoenix | undefined;
const sockets: PhoenixTestSocket[] = [];
const wsClients: WebSocket[] = [];

afterEach(async () => {
  for (const socket of sockets.splice(0)) socket.close();
  for (const client of wsClients.splice(0)) client.terminate();
  await running?.stop();
  running = undefined;
});

type Accepting = Omit<SocketOptions<{ n: number }>, "path" | "maxFrameBytes" | "topics"> &
  Partial<Pick<SocketOptions<{ n: number }>, "path" | "maxFrameBytes">>;

/** One socket path, `/socket` unless named, that accepts every request unless told otherwise. */
async function serve(options: Partial<Accepting> = {}): Promise<RunningPhoenix> {
  running = await startPhoenix([
    defineSocket<{ n: number }>({
      path: "/socket",
      maxFrameBytes: 1024,
      connect: () => ({ accept: true, assigns: { n: 1 } }),
      topics: [],
      ...options,
    }),
  ]);
  return running;
}

function open(
  origin: string,
  path: string,
  query: Record<string, string> = {},
  protocols?: string[],
  vsn?: string | null,
): PhoenixTestSocket {
  const socket = new PhoenixTestSocket(`${origin}${path}`, query, protocols, {
    vsn,
    openTimeoutMs: 3000,
    replyTimeoutMs: 2000,
  });
  sockets.push(socket);
  return socket;
}

describe("the path (U1)", () => {
  it.each(["/header", "/header/websocket/x", "/other/websocket"])(
    "answers 404 with an empty body to %s, and does not call connect",
    async (path) => {
      const connect = vi.fn((): ConnectDecision<{ n: number }> => ({
        accept: true,
        assigns: { n: 1 },
      }));
      const { origin } = await serve({ path: "/header", connect });
      const handshake = await open(origin, path).handshake();
      expect(handshake).toMatchObject({ accepted: false, status: 404, body: "" });
      expect(connect).not.toHaveBeenCalled();
    },
  );

  it("opens a socket at the socket path with /websocket after it", async () => {
    const { origin } = await serve();
    expect(await open(origin, "/socket/websocket").opened()).toBe(true);
  });
});

describe("the wire version (U2)", () => {
  it.each<[string, string | null]>([
    ["1.0.0", "1.0.0"],
    ["2.1.0", "2.1.0"],
    ["no version", null],
  ])("answers %s with 403 and an empty body, and does not call connect", async (_name, vsn) => {
    const connect = vi.fn((): ConnectDecision<{ n: number }> => ({
      accept: true,
      assigns: { n: 1 },
    }));
    const { origin } = await serve({ connect });
    const handshake = await open(origin, "/socket/websocket", {}, undefined, vsn).handshake();
    expect(handshake).toMatchObject({ accepted: false, status: 403, body: "" });
    expect(connect).not.toHaveBeenCalled();
  });

  it("opens with vsn=2.0.3", async () => {
    const { origin } = await serve();
    expect(await open(origin, "/socket/websocket", {}, undefined, "2.0.3").opened()).toBe(true);
  });
});

describe("the token of the subprotocol header (U3, U4)", () => {
  it.each([
    ["YWI/", "ab?"],
    ["YWI_", "ab?"],
    ["YWI+", "ab>"],
    ["YWI-", "ab>"],
  ])("opens with the token %s and hands connect %j", async (encoded, decoded) => {
    const seen: (string | undefined)[] = [];
    const { origin } = await serve({
      connect: (request) => {
        seen.push(request.authToken);
        return { accept: true, assigns: { n: 1 } };
      },
    });
    const socket = open(origin, "/socket/websocket", {}, [
      "phoenix",
      `base64url.bearer.phx.${encoded}`,
    ]);
    expect(await socket.opened()).toBe(true);
    expect(seen).toEqual([decoded]);
  });
});

describe("what connect is handed", () => {
  it("is the path without /websocket, the query parameters, the headers and an address", async () => {
    const requests: ConnectRequest[] = [];
    const { origin } = await serve({
      connect: (request) => {
        requests.push(request);
        return { accept: true, assigns: { n: 1 } };
      },
    });
    expect(await open(origin, "/socket/websocket", { token: "t1" }).opened()).toBe(true);
    expect(requests).toHaveLength(1);
    const [request] = requests;
    expect(request.path).toBe("/socket");
    expect(request.params.get("token")).toBe("t1");
    expect(request.params.get("vsn")).toBe("2.0.0");
    expect(request.headers.upgrade).toBe("websocket");
    expect(request.remoteAddress).toMatch(/127\.0\.0\.1/);
    expect(request.authToken).toBeUndefined();
  });
});

describe("a connect that fails (U5)", () => {
  it.each<[string, () => ConnectDecision<{ n: number }> | Promise<ConnectDecision<{ n: number }>>]>(
    [
      [
        "throws",
        () => {
          throw new Error("connect threw");
        },
      ],
      ["rejects", () => Promise.reject(new Error("connect rejected"))],
      ["refuses with the status 200", () => ({ accept: false, status: 200 })],
    ],
  )("is answered 500 with an empty body when it %s, and onError is told once", async (_n, fn) => {
    const { origin } = await serve({ connect: fn });
    const handshake = await open(origin, "/socket/websocket").handshake();
    expect(handshake).toMatchObject({ accepted: false, status: 500, body: "" });
    expect(running?.errors.map((entry) => entry.where)).toEqual([
      { during: "connect", path: "/socket" },
    ]);
  });
});

describe("a refusal (U6)", () => {
  it("with nothing in it is 403 with an empty body", async () => {
    const { origin } = await serve({ connect: () => ({ accept: false }) });
    const handshake = await open(origin, "/socket/websocket").handshake();
    expect(handshake).toMatchObject({ accepted: false, status: 403, body: "" });
    expect(handshake.headers.connection).toBe("close");
    expect(handshake.headers["content-length"]).toBe("0");
  });

  it("carries the host's status, two headers and a body", async () => {
    const { origin } = await serve({
      connect: () => ({
        accept: false,
        status: 429,
        headers: { "retry-after": "7", "x-why": "too many" },
        body: "slow down",
      }),
    });
    const handshake = await open(origin, "/socket/websocket").handshake();
    expect(handshake).toMatchObject({ accepted: false, status: 429, body: "slow down" });
    expect(handshake.headers["retry-after"]).toBe("7");
    expect(handshake.headers["x-why"]).toBe("too many");
    expect(handshake.headers.connection).toBe("close");
  });
});

describe("the answer to an accepted request (U7)", () => {
  it("chooses phoenix when the request offers it", async () => {
    const { origin } = await serve();
    const handshake = await open(origin, "/socket/websocket", {}, ["phoenix"]).handshake();
    expect(handshake.accepted).toBe(true);
    expect(handshake.headers["sec-websocket-protocol"]).toBe("phoenix");
  });

  it("chooses no subprotocol when the request offers none", async () => {
    const { origin } = await serve();
    const handshake = await open(origin, "/socket/websocket").handshake();
    expect(handshake.accepted).toBe(true);
    expect(handshake.headers["sec-websocket-protocol"]).toBeUndefined();
  });

  it("accepts no extension, although the client offers compression", async () => {
    const { origin } = await serve();
    const client = new WebSocket(`${origin}/socket/websocket?vsn=2.0.0`, {
      perMessageDeflate: true,
    });
    wsClients.push(client);
    await new Promise<void>((resolve, reject) => {
      client.once("open", () => resolve());
      client.once("error", reject);
    });
    expect(client.extensions).toBe("");
  });
});

describe("a connect that takes its time", () => {
  it("opens the socket when it resolves after 100 ms", async () => {
    const { origin } = await serve({
      connect: async () => {
        await sleep(100);
        return { accept: true, assigns: { n: 1 } };
      },
    });
    expect(await open(origin, "/socket/websocket").opened()).toBe(true);
    expect(running?.server.socketCount()).toBe(1);
  });

  it("opens nothing for a client that went away after 20 ms", async () => {
    const { origin, server } = await serve({
      connect: async () => {
        await sleep(100);
        return { accept: true, assigns: { n: 1 } };
      },
    });
    const socket = open(origin, "/socket/websocket");
    await sleep(20);
    socket.close();
    await sleep(250);
    expect(server.socketCount()).toBe(0);
  });
});

describe("the count of sockets", () => {
  it("is 1 after the open and 0 after the client closed", async () => {
    const { origin, server } = await serve();
    const socket = open(origin, "/socket/websocket");
    expect(await socket.opened()).toBe(true);
    expect(server.socketCount()).toBe(1);
    socket.close();
    const deadline = Date.now() + 1000;
    while (server.socketCount() !== 0 && Date.now() < deadline) await sleep(10);
    expect(server.socketCount()).toBe(0);
  });
});

describe("a definition that cannot be used is refused at once", () => {
  const base = {
    maxFrameBytes: 1024,
    connect: (): ConnectDecision<null> => ({ accept: true, assigns: null }),
    topics: [],
  };
  const join = () => ({ ok: true as const });

  it.each(["socket", "/socket/", "/so?cket", "/so*cket"])("a path %j", (path) => {
    expect(() => defineSocket({ ...base, path })).toThrow(TypeError);
    expect(() => defineSocket({ ...base, path })).toThrow(JSON.stringify(path));
  });

  it("two definitions with one path", () => {
    const sockets = [defineSocket({ ...base, path: "/a" }), defineSocket({ ...base, path: "/a" })];
    expect(() => createPhoenixServer({ sockets })).toThrow(TypeError);
    expect(() => createPhoenixServer({ sockets })).toThrow('"/a"');
  });

  it.each([0, -1, 1.5, Number.NaN])("a maxFrameBytes of %s", (maxFrameBytes) => {
    expect(() => defineSocket({ ...base, path: "/a", maxFrameBytes })).toThrow(TypeError);
    expect(() => defineSocket({ ...base, path: "/a", maxFrameBytes })).toThrow(
      String(maxFrameBytes),
    );
  });

  it.each([0, -5, 2.5])("an idleTimeoutMs of %s", (idleTimeoutMs) => {
    expect(() => defineSocket({ ...base, path: "/a", idleTimeoutMs })).toThrow(TypeError);
    expect(() => defineSocket({ ...base, path: "/a", idleTimeoutMs })).toThrow(
      String(idleTimeoutMs),
    );
  });

  it.each(["", "ro*om", "*room"])("a pattern %j", (pattern) => {
    const topics = [{ pattern, join }];
    expect(() => defineSocket({ ...base, path: "/a", topics })).toThrow(TypeError);
    expect(() => defineSocket({ ...base, path: "/a", topics })).toThrow(JSON.stringify(pattern));
  });

  it("a socket that defineSocket did not make", () => {
    expect(() => createPhoenixServer({ sockets: [{ path: "/a" }] })).toThrow(TypeError);
  });
});
