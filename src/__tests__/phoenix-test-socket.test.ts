import { createServer, type Socket } from "node:net";
import { afterEach, describe, expect, it, vi } from "vitest";
import {
  PhoenixTestSocket,
  type Frame,
  type SocketClose,
  type UnreadableMessage,
} from "../testing.js";
import {
  startTestServer,
  type TestConnection,
  type TestServer,
  type TestServerBehaviour,
} from "./support/test-server.js";
import {
  startRawServer,
  type RawConnection,
  type RawServer,
  type RawServerOptions,
} from "./support/raw-server.js";
import { withAndWithout } from "./support/with-and-without.js";

type WireFrame = [string | null, string | null, string, string, Record<string, unknown>];

let server: TestServer | undefined;
const opened: PhoenixTestSocket[] = [];

const stoppers: (() => Promise<void>)[] = [];

afterEach(async () => {
  for (const socket of opened.splice(0)) socket.close();
  await server?.stop();
  server = undefined;
  for (const stop of stoppers.splice(0)) await stop();
});

const sleep = (ms: number): Promise<void> => new Promise((resolve) => setTimeout(resolve, ms));

/** Starts a websocket server written by hand, for what no library will send. */
async function startRaw(options?: RawServerOptions): Promise<RawServer> {
  const raw = await startRawServer(options);
  stoppers.push(() => raw.stop());
  return raw;
}

/** Opens a raw client on a server written by hand. */
function connectRaw(
  raw: { readonly url: string },
  options?: ConstructorParameters<typeof PhoenixTestSocket>[3],
): PhoenixTestSocket {
  const socket = new PhoenixTestSocket(`${raw.url}/socket/websocket`, {}, undefined, options);
  opened.push(socket);
  return socket;
}

async function start(behaviour?: TestServerBehaviour): Promise<TestServer> {
  server = await startTestServer(behaviour);
  return server;
}

/** Opens a raw client on the running server's socket path. */
function connect(query: Record<string, string> = {}, protocols?: string[]): PhoenixTestSocket {
  if (!server) throw new Error("No server is running.");
  const socket = new PhoenixTestSocket(`${server.url}/socket/websocket`, query, protocols);
  opened.push(socket);
  return socket;
}

function parse(text: string): WireFrame {
  const frame: unknown = JSON.parse(text);
  if (!Array.isArray(frame) || frame.length !== 5) throw new Error(`Not a frame: ${text}`);
  return [frame[0], frame[1], frame[2], frame[3], frame[4]];
}

function reply(
  connection: TestConnection,
  [joinRef, ref, topic]: WireFrame,
  status: string,
  response: Record<string, unknown>,
): void {
  connection.send(JSON.stringify([joinRef, ref, topic, "phx_reply", { status, response }]));
}

/** A server that records every frame and answers each one ok, with the frame's payload. */
function echoing(seen: WireFrame[]): TestServerBehaviour {
  return {
    onText: (connection, text) => {
      const frame = parse(text);
      seen.push(frame);
      reply(connection, frame, "ok", frame[4]);
    },
  };
}

describe("the raw socket test client: the upgrade", () => {
  it("is opened after an accepted upgrade", async () => {
    await start();
    expect(await connect().opened()).toBe(true);
  });

  it("is not opened after a refused upgrade, and says so when it is used", async () => {
    await start({ onUpgrade: () => ({ accept: false, status: 403 }) });
    const socket = connect();
    expect(await socket.opened()).toBe(false);
    await expect(socket.join("room:1", {})).rejects.toThrow("Gateway socket refused: HTTP 403.");
  });

  it("is not opened when nothing listens", async () => {
    const running = await start();
    const url = running.url;
    await running.stop();
    const socket = new PhoenixTestSocket(`${url}/socket/websocket`, {});
    expect(await socket.opened()).toBe(false);
    await expect(socket.push("room:1", "x", {})).rejects.toThrow("Gateway socket failed.");
  });

  it("sends the wire version, the query parameters and the subprotocols", async () => {
    const running = await start();
    const socket = connect({ token: "abc", room: "1" }, ["phoenix", "extra"]);
    expect(await socket.opened()).toBe(true);
    const request = running.requests[0];
    expect(request.url).toBe("/socket/websocket?vsn=2.0.0&token=abc&room=1");
    expect(request.headers["sec-websocket-protocol"]).toBe("phoenix, extra");
    expect(request.headers["sec-websocket-version"]).toBe("13");
  });

  it("sends no subprotocol header when it is given none", async () => {
    const running = await start();
    expect(await connect().opened()).toBe(true);
    expect(running.requests[0].headers["sec-websocket-protocol"]).toBeUndefined();
  });
});

describe("the raw socket test client: joins and messages", () => {
  it("joins with a join reference and resolves with the reply's response", async () => {
    const seen: WireFrame[] = [];
    await start({
      onText: (connection, text) => {
        const frame = parse(text);
        seen.push(frame);
        reply(connection, frame, "ok", { hello: "world" });
      },
    });
    const response = await connect().join("room:1", { a: 1 });
    expect(seen).toEqual([["1", "2", "room:1", "phx_join", { a: 1 }]]);
    expect(response).toEqual({ hello: "world" });
  });

  it("resolves a refused join with the response of the error reply", async () => {
    await start({
      onText: (connection, text) => reply(connection, parse(text), "error", { reason: "no" }),
    });
    const socket = connect();
    expect(await socket.join("room:1", {})).toEqual({ reason: "no" });
    // The reply it resolved on is the refusal: an ok reply resolves the same way.
    expect(socket.frames()).toEqual([
      ["1", "2", "room:1", "phx_reply", { status: "error", response: { reason: "no" } }],
    ]);
  });

  it("resolves a join whose response is not an object with an empty object", async () => {
    await start({
      onText: (connection, text) => {
        const [joinRef, ref, topic] = parse(text);
        connection.send(
          JSON.stringify([joinRef, ref, topic, "phx_reply", { status: "ok", response: "text" }]),
        );
      },
    });
    expect(await connect().join("room:1", {})).toEqual({});
  });

  it("pushes with the topic's join reference and resolves with the whole reply", async () => {
    const seen: WireFrame[] = [];
    await start(echoing(seen));
    const socket = connect();
    await socket.join("room:1", {});
    const answer = await socket.push("room:1", "shout", { x: 1 });
    expect(seen[1]).toEqual(["1", "3", "room:1", "shout", { x: 1 }]);
    expect(answer).toEqual({ status: "ok", response: { x: 1 } });
  });

  it("pushes with a null join reference on a topic it did not join", async () => {
    const seen: WireFrame[] = [];
    await start(echoing(seen));
    await connect().push("room:2", "shout", {});
    expect(seen).toEqual([[null, "1", "room:2", "shout", {}]]);
  });

  it("gives a second join of a topic a new join reference", async () => {
    const seen: WireFrame[] = [];
    await start(echoing(seen));
    const socket = connect();
    await socket.join("room:1", {});
    await socket.join("room:1", {});
    await socket.push("room:1", "shout", {});
    expect(seen.map(([joinRef, ref]) => [joinRef, ref])).toEqual([
      ["1", "2"],
      ["3", "4"],
      ["3", "5"],
    ]);
  });
});

describe("the raw socket test client: frames the server sends", () => {
  /** A server that sends three frames when it gets `go` messages, one for each. */
  function pushing(): TestServerBehaviour {
    let count = 0;
    return {
      onText: (connection, text) => {
        const frame = parse(text);
        count += 1;
        connection.send(JSON.stringify([null, null, "room:1", "note", { n: count }]));
        connection.send(JSON.stringify([null, null, "room:2", "note", { n: count * 10 }]));
        reply(connection, frame, "ok", {});
      },
    };
  }

  it("hands a handler the frames that came before it and the frames that come after", async () => {
    await start(pushing());
    const socket = connect();
    await socket.push("room:1", "go", {});
    const got: unknown[] = [];
    socket.on("room:1", "note", (payload) => got.push(payload));
    expect(got).toEqual([{ n: 1 }]);
    await socket.push("room:1", "go", {});
    expect(got).toEqual([{ n: 1 }, { n: 2 }]);
  });

  it("waits for a frame that already came", async () => {
    await start(pushing());
    const socket = connect();
    await socket.push("room:1", "go", {});
    expect(await socket.waitFor("room:2", "note", () => true, 1_000)).toEqual({ n: 10 });
  });

  it("waits for a frame that comes later and matches the predicate", async () => {
    await start(pushing());
    const socket = connect();
    await socket.push("room:1", "go", {});
    const later = socket.waitFor("room:1", "note", (payload) => payload.n === 2, 1_000);
    await socket.push("room:1", "go", {});
    expect(await later).toEqual({ n: 2 });
  });

  it("stops waiting at its deadline and names the topic and the event", async () => {
    await start();
    const socket = connect();
    await socket.opened();
    await expect(socket.waitFor("room:1", "note", () => true, 50)).rejects.toThrow(
      "Gateway frame timed out: room:1 note",
    );
  });

  it("lists the payloads received for one topic and one event", async () => {
    await start(pushing());
    const socket = connect();
    await socket.push("room:1", "go", {});
    await socket.push("room:1", "go", {});
    expect(socket.received("room:1", "note")).toEqual([{ n: 1 }, { n: 2 }]);
    expect(socket.received("room:2", "note")).toEqual([{ n: 10 }, { n: 20 }]);
    expect(socket.received("room:3", "note")).toEqual([]);
    expect(socket.received("room:1", "phx_reply")).toHaveLength(2);
  });

  it.each([
    ["three members", '["a","b","c"]'],
    ["an object", '{"topic":"room:1"}'],
    ["text that is not JSON", "not json"],
    ["a payload that is a list", '[null,null,"room:1","note",[1]]'],
    ["a payload that is null", '[null,null,"room:1","note",null]'],
    ["a topic that is a number", '[null,null,1,"note",{}]'],
    ["a reference that is a number", '[null,1,"room:1","note",{}]'],
  ])("fails on a frame that is not five well-typed members: %s", async (_name, text) => {
    await start({ onText: (connection) => connection.send(text) });
    const socket = connect();
    await expect(socket.push("room:1", "go", {})).rejects.toThrow(
      "Gateway sent a malformed Phoenix frame.",
    );
  });

  it("resolves every wait that one frame answers", async () => {
    await start({
      onText: (connection) =>
        connection.send(JSON.stringify([null, null, "room:1", "news", { n: 7 }])),
    });
    const socket = connect();
    await socket.opened();
    const waits = [
      socket.waitFor("room:1", "news", () => true, 500),
      socket.waitFor("room:1", "news", () => true, 500),
      socket.waitFor("room:1", "news", (payload) => payload.n === 7, 500),
    ];
    // Code that runs on a resolved wait already sees the frame in the record.
    const seenAtFirst = waits[0].then(() => socket.frames().length);
    socket.sendText("go");
    const outcomes = await Promise.all(
      waits.map((wait) => wait.catch((error: unknown) => (error as Error).message)),
    );
    expect(outcomes).toEqual([{ n: 7 }, { n: 7 }, { n: 7 }]);
    expect(await seenAtFirst).toBe(1);
  });
});

describe("the raw socket test client: the end of the connection", () => {
  it("rejects a pending reply when the server closes", async () => {
    await start({ onText: (connection) => connection.close(1000) });
    await expect(connect().push("room:1", "go", {})).rejects.toThrow("Gateway socket closed.");
  });

  it("rejects a pending wait when the server ends the connection with no close frame", async () => {
    await start({ onText: (connection) => connection.terminate() });
    const socket = connect();
    await socket.opened();
    const waiting = socket.waitFor("room:1", "note", () => true, 1_000);
    socket.sendText("go");
    await expect(waiting).rejects.toThrow("Gateway socket closed.");
    // No close frame came: after one, the socket says that the server ended it.
    expect(await socket.closed()).toEqual({ by: "network", code: null, reason: "" });
  });

  it("cuts the connection with no close frame", async () => {
    const codes: number[] = [];
    await start({ onClose: (_connection, code) => codes.push(code) });
    const socket = connect();
    await socket.opened();
    socket.cut();
    await vi.waitFor(() => expect(codes).toEqual([1006]));
    await expect(socket.waitFor("room:1", "note", () => true, 1_000)).rejects.toThrow(
      "Gateway socket cut.",
    );
    await expect(socket.push("room:1", "go", {})).rejects.toThrow("Gateway socket is not open.");
  });

  it("closes the connection with a close frame", async () => {
    const codes: number[] = [];
    await start({ onClose: (_connection, code) => codes.push(code) });
    const socket = connect();
    await socket.opened();
    socket.close();
    await vi.waitFor(() => expect(codes).toEqual([1005]));
    await expect(socket.waitFor("room:1", "note", () => true, 1_000)).rejects.toThrow(
      "Test socket stopped.",
    );
    await expect(socket.push("room:1", "go", {})).rejects.toThrow("Gateway socket is not open.");
  });
});

describe("the raw socket test client: frame sizes and control frames", () => {
  it.each([200, 70_000])("sends and receives a payload of %i bytes whole", async (size) => {
    const seen: WireFrame[] = [];
    await start(echoing(seen));
    const text = "é".repeat(size / 2);
    const answer = await connect().push("room:1", "shout", { text });
    expect(seen[0][4]).toEqual({ text });
    expect(answer).toEqual({ status: "ok", response: { text } });
  });

  // On the server written by hand: the two frames are the bytes the test gives it. The twin
  // leaves out the continuation frame, and then there is no message to put together.
  withAndWithout("puts together a message that came in continuation frames", {
    with: [[null, null, "room:1", "note", { text: "split over two frames" }]],
    without: [],
    see: async (stimulus) => {
      const whole = Buffer.from(
        JSON.stringify([null, null, "room:1", "note", { text: "split over two frames" }]),
      );
      const raw = await startRaw({
        onOpen: (connection) => {
          connection.frame(0x01, whole.subarray(0, 20));
          if (stimulus) connection.frame(0x80, whole.subarray(20));
        },
      });
      const socket = connectRaw(raw);
      await socket.opened();
      await sleep(100);
      return socket.frames();
    },
  });

  it("answers a ping with a pong", async () => {
    let ponged = false;
    await start({
      onText: (connection, text) => {
        void connection.ping().then(() => {
          ponged = true;
          reply(connection, parse(text), "ok", {});
        });
      },
    });
    await connect().push("room:1", "go", {});
    expect(ponged).toBe(true);
  });
});

describe("the raw socket test client: how the upgrade was answered", () => {
  it("reports an accepted upgrade with its status and headers", async () => {
    await start({ onUpgrade: () => ({ accept: true, protocol: "phoenix" }) });
    const handshake = await connect({}, ["phoenix"]).handshake();
    expect(handshake.accepted).toBe(true);
    expect(handshake.status).toBe(101);
    expect(handshake.headers["sec-websocket-protocol"]).toBe("phoenix");
  });

  it("reports a refused upgrade with its status, headers and body", async () => {
    await start({
      onUpgrade: () => ({
        accept: false,
        status: 503,
        headers: { "Retry-After": "1" },
        body: '{"error":"busy"}',
      }),
    });
    const handshake = await connect().handshake();
    expect(handshake).toMatchObject({ accepted: false, status: 503, body: '{"error":"busy"}' });
    expect(handshake.headers["retry-after"]).toBe("1");
  });

  it("reports an empty body as an empty text", async () => {
    await start({ onUpgrade: () => ({ accept: false, status: 403 }) });
    expect(await connect().handshake()).toMatchObject({ accepted: false, status: 403, body: "" });
  });

  it("reports a null status when nothing listens", async () => {
    const running = await start();
    const url = running.url;
    await running.stop();
    const socket = new PhoenixTestSocket(`${url}/socket/websocket`, {});
    expect(await socket.handshake()).toEqual({
      accepted: false,
      status: null,
      headers: {},
      body: "",
    });
  });
});

describe("the raw socket test client: how the socket ended", () => {
  it("reports a close frame from the server with its code and reason", async () => {
    await start({ onText: (connection) => connection.close(1012, "restart") });
    const socket = connect();
    await socket.opened();
    socket.sendText("x");
    expect(await socket.closed()).toEqual({ by: "server", code: 1012, reason: "restart" });
  });

  it("reports a close frame that carries no code", async () => {
    await start({ onText: (connection) => connection.close() });
    const socket = connect();
    await socket.opened();
    socket.sendText("x");
    expect(await socket.closed()).toEqual({ by: "server", code: null, reason: "" });
  });

  it("reports a connection that the server ended with no close frame", async () => {
    await start({ onText: (connection) => connection.terminate() });
    const socket = connect();
    await socket.opened();
    socket.sendText("x");
    expect(await socket.closed()).toEqual({ by: "network", code: null, reason: "" });
  });

  it("reports its own close and its own cut", async () => {
    await start();
    const closing = connect();
    await closing.opened();
    closing.close();
    expect(await closing.closed()).toEqual({ by: "test", code: null, reason: "" });
    const cutting = connect();
    await cutting.opened();
    cutting.cut();
    expect(await cutting.closed()).toEqual({ by: "test", code: null, reason: "" });
  });

  it("reports a refused upgrade as ended by the network", async () => {
    await start({ onUpgrade: () => ({ accept: false, status: 403 }) });
    expect(await connect().closed()).toEqual({ by: "network", code: null, reason: "" });
  });

  it("says how it ended, and says nothing while it is open", async () => {
    await start({ onText: (connection) => connection.close(1012, "restart") });
    const byServer = connect();
    await byServer.opened();
    expect(byServer.ended()).toBeUndefined();
    byServer.sendText("x");
    expect(byServer.ended()).toBeUndefined();
    expect(byServer.ended()).toBeUndefined();
    const closed = await byServer.closed();
    expect(byServer.ended()).toEqual(closed);
    expect(closed.by).toBe("server");

    const closing = connect();
    await closing.opened();
    closing.close();
    expect(closing.ended()).toEqual({ by: "test", code: null, reason: "" });
    const cutting = connect();
    await cutting.opened();
    cutting.cut();
    expect(cutting.ended()).toEqual({ by: "test", code: null, reason: "" });
  });
});

describe("the raw socket test client: frames with the caller's own references", () => {
  it("sends exactly the frame it is given", async () => {
    const seen: WireFrame[] = [];
    await start(echoing(seen));
    const socket = connect();
    await socket.opened();
    socket.sendFrame(["7", "8", "room:1", "phx_leave", {}]);
    socket.sendFrame([null, "9", "room:1", "anything", { a: [1, "é", null] }]);
    await vi.waitFor(() => expect(socket.frames()).toHaveLength(2));
    expect(seen).toEqual([
      ["7", "8", "room:1", "phx_leave", {}],
      [null, "9", "room:1", "anything", { a: [1, "é", null] }],
    ]);
  });

  it("sends a text as one text frame, whatever it is", async () => {
    const texts: string[] = [];
    await start({
      onText: (connection, text) => {
        texts.push(text);
        connection.close(1000);
      },
    });
    const socket = connect();
    await socket.opened();
    socket.sendText("not json");
    await socket.closed();
    expect(texts).toEqual(["not json"]);
  });

  it("does not send on a socket that is not open", async () => {
    await start({ onUpgrade: () => ({ accept: false, status: 403 }) });
    const socket = connect();
    await socket.opened();
    expect(() => socket.sendText("x")).toThrow("Gateway socket is not open.");
    expect(() => socket.sendFrame([null, "1", "phoenix", "heartbeat", {}])).toThrow(
      "Gateway socket is not open.",
    );
  });

  it("lists every frame received, in order", async () => {
    const seen: WireFrame[] = [];
    await start(echoing(seen));
    const socket = connect();
    expect(socket.frames()).toEqual([]);
    await socket.join("room:1", { a: 1 });
    await socket.push("room:1", "shout", { b: 2 });
    expect(socket.frames()).toEqual([
      ["1", "2", "room:1", "phx_reply", { status: "ok", response: { a: 1 } }],
      ["1", "3", "room:1", "phx_reply", { status: "ok", response: { b: 2 } }],
    ]);
  });
});

describe("the raw socket test client: its options", () => {
  function connectWith(options: ConstructorParameters<typeof PhoenixTestSocket>[3]) {
    if (!server) throw new Error("No server is running.");
    const socket = new PhoenixTestSocket(`${server.url}/socket/websocket`, {}, undefined, options);
    opened.push(socket);
    return socket;
  }

  it("parses every incoming frame with the parse function it is given", async () => {
    const seen: WireFrame[] = [];
    await start(echoing(seen));
    const parsed: string[] = [];
    const socket = connectWith({
      parse: (text) => {
        parsed.push(text);
        const frame: unknown = JSON.parse(text);
        if (Array.isArray(frame)) frame[4] = { marked: true };
        return frame;
      },
    });
    expect(await socket.push("room:1", "shout", { n: 1 })).toEqual({ marked: true });
    expect(parsed).toHaveLength(1);
  });

  it("reports a parse function that throws as a malformed frame", async () => {
    const seen: WireFrame[] = [];
    await start(echoing(seen));
    const socket = connectWith({
      parse: () => {
        throw new Error("no");
      },
    });
    await expect(socket.push("room:1", "shout", {})).rejects.toThrow(
      "Gateway sent a malformed Phoenix frame.",
    );
  });

  it("sends the wire version it is given", async () => {
    const running = await start();
    await connectWith({ vsn: "9.0.0" }).opened();
    expect(running.requests[0].url).toBe("/socket/websocket?vsn=9.0.0");
  });

  it("sends no wire version when it is given null", async () => {
    const running = await start();
    await connectWith({ vsn: null }).opened();
    expect(running.requests[0].url).toBe("/socket/websocket");
  });

  it("waits for a reply only as long as it is told", async () => {
    await start();
    const socket = connectWith({ replyTimeoutMs: 50 });
    const started = Date.now();
    await expect(socket.push("room:1", "shout", {})).rejects.toThrow("Gateway reply timed out: 1");
    expect(Date.now() - started).toBeLessThan(2_000);
  });
});

describe("the raw socket test client: an upgrade request that is not answered", () => {
  const notAccepted = { accepted: false, status: null, headers: {}, body: "" };

  it.each(["close", "cut"] as const)(
    "ends the request when %s is called before the answer",
    async (method) => {
      const raw = await startRaw({ answerAfterMs: 300 });
      const socket = connectRaw(raw);
      await sleep(50);
      socket[method]();
      expect(await socket.closed()).toEqual({ by: "test", code: null, reason: "" });
      expect(await socket.opened()).toBe(false);
      expect(await socket.handshake()).toEqual(notAccepted);
      await sleep(600);
      expect(raw.open()).toBe(0);
    },
  );

  it("gives up on a server that never answers, and leaves no connection open", async () => {
    const held = new Set<Socket>();
    const mute = createServer((socket) => {
      held.add(socket);
      socket.on("error", () => undefined);
      socket.on("close", () => held.delete(socket));
      // The socket must be read, or this server never sees the client go.
      socket.resume();
    });
    await new Promise<void>((resolve) => mute.listen(0, "127.0.0.1", () => resolve()));
    stoppers.push(async () => {
      for (const socket of held) socket.destroy();
      await new Promise<void>((resolve) => mute.close(() => resolve()));
    });
    const address = mute.address();
    if (address === null || typeof address === "string") throw new Error("No port.");
    const socket = connectRaw(
      { url: `ws://127.0.0.1:${address.port}` },
      { openTimeoutMs: 200, replyTimeoutMs: 100 },
    );
    // Each promise races a sleep, so that a hang fails an assertion and not the runner's limit.
    const settled = <T>(promise: Promise<T>): Promise<T | string> =>
      Promise.race([
        promise.catch((error: unknown) => (error instanceof Error ? error.message : "?")),
        sleep(1_000).then(() => "still pending after one second"),
      ]);
    const [opens, handshake, join, push] = await Promise.all([
      settled(socket.opened()),
      settled(socket.handshake()),
      settled(socket.join("room:1", {})),
      settled(socket.push("room:1", "x", {})),
    ]);
    expect(opens).toBe(false);
    expect(handshake).toEqual(notAccepted);
    expect(join).toBe("Gateway socket did not open within 200 ms.");
    expect(push).toBe("Gateway socket did not open within 200 ms.");
    await vi.waitFor(() => expect(held.size).toBe(0));
  });

  it("does nothing to a socket that opened", async () => {
    const raw = await startRaw();
    const socket = connectRaw(raw, { openTimeoutMs: 100 });
    expect(await socket.opened()).toBe(true);
    await sleep(300);
    expect(raw.open()).toBe(1);
    socket.sendFrame([null, "1", "phoenix", "heartbeat", {}]);
    await vi.waitFor(() => expect(raw.connections[0].seen).toHaveLength(1));
  });
});

const goodFrame: WireFrame = [null, null, "room:1", "note", { n: 1 }];

describe("the raw socket test client: what is not a frame", () => {
  it("keeps a text that is not a frame, and the frame after it", async () => {
    await start({
      onText: (connection) => {
        connection.send("not a frame");
        connection.send(JSON.stringify(goodFrame));
      },
    });
    const socket = connect();
    await socket.opened();
    socket.sendText("go");
    await vi.waitFor(() => expect(socket.frames()).toEqual([goodFrame]));
    expect(socket.unreadable()).toEqual([{ kind: "text", detail: "not a frame", after: 0 }]);
  });

  it("keeps a binary frame, and fails the waits", async () => {
    await start({
      onText: (connection) => {
        connection.sendBinary(new Uint8Array([0, 1, 2, 3]));
        connection.send(JSON.stringify(goodFrame));
      },
    });
    const socket = connect();
    await socket.opened();
    const waiting = socket.waitFor("room:1", "another", () => true, 1_000);
    socket.sendText("go");
    await expect(waiting).rejects.toThrow("Gateway sent a binary frame.");
    await vi.waitFor(() => expect(socket.frames()).toEqual([goodFrame]));
    expect(socket.unreadable()).toEqual([{ kind: "binary", detail: "4 bytes", after: 0 }]);
  });

  it("keeps the first 200 characters of a long text, and counts the frames before it", async () => {
    const long = "x".repeat(300);
    await start({
      onText: (connection) => {
        connection.send(JSON.stringify(goodFrame));
        connection.send(long);
      },
    });
    const socket = connect();
    await socket.opened();
    socket.sendText("go");
    await vi.waitFor(() => expect(socket.unreadable()).toHaveLength(1));
    expect(socket.unreadable()).toEqual([{ kind: "text", detail: "x".repeat(200), after: 1 }]);
  });

  it("takes a binary message in two fragments as one binary message", async () => {
    const raw = await startRaw({
      onOpen: (connection) => {
        connection.frame(0x02, Buffer.from([1, 2]));
        connection.frame(0x80, Buffer.from([3, 4, 5]));
      },
    });
    const socket = connectRaw(raw);
    await vi.waitFor(() =>
      expect(socket.unreadable()).toEqual([{ kind: "binary", detail: "5 bytes", after: 0 }]),
    );
    await sleep(100);
    expect(socket.frames()).toEqual([]);
    expect(raw.open()).toBe(1);
  });
});

describe("the raw socket test client: the websocket rules", () => {
  const breaches: [string, string, (connection: RawConnection) => void][] = [
    ["a masked frame", "a masked frame", (c) => c.frame(0x81, Buffer.from("x"), true)],
    [
      "a reserved bit",
      "a frame with a reserved bit set",
      (c) => c.frame(0xc1, Buffer.from(JSON.stringify(goodFrame))),
    ],
    [
      "an unknown opcode",
      "a frame with the unknown opcode 3",
      (c) => c.frame(0x83, Buffer.from("x")),
    ],
    [
      "a continuation with no start",
      "a continuation frame with no message to continue",
      (c) => c.frame(0x80, Buffer.from("x")),
    ],
    [
      "a text frame inside a fragmented message",
      "a new message inside a fragmented one",
      (c) => {
        c.frame(0x01, Buffer.from("[null,null,"));
        c.frame(0x81, Buffer.from(JSON.stringify(goodFrame)));
      },
    ],
    [
      "a ping of 126 bytes",
      "a control frame that is fragmented or longer than 125 bytes",
      (c) => c.frame(0x89, Buffer.alloc(126)),
    ],
    [
      "a ping that is not final",
      "a control frame that is fragmented or longer than 125 bytes",
      (c) => c.frame(0x09, Buffer.alloc(0)),
    ],
    [
      "a close frame with one byte",
      "a close frame with a body of one byte",
      (c) => c.frame(0x88, Buffer.from([3])),
    ],
  ];

  it.each(breaches)("fails the connection on %s", async (_name, detail, send) => {
    const raw = await startRaw({ onOpen: send });
    const socket = connectRaw(raw);
    expect(await socket.closed()).toEqual({ by: "test", code: null, reason: "" });
    expect(socket.unreadable()).toEqual([{ kind: "protocol", detail, after: 0 }]);
    await expect(socket.waitFor("room:1", "note", () => true, 500)).rejects.toThrow(
      `Gateway broke the websocket protocol: ${detail}.`,
    );
    // The client says why it goes: a close frame with the code 1002.
    await vi.waitFor(() =>
      expect(
        raw.connections[0].seen.map(({ opcode, data }) => [opcode, data.toString("hex")]),
      ).toEqual([[8, "03ea"]]),
    );
    await vi.waitFor(() => expect(raw.open()).toBe(0));
  });

  it("takes a pong that nobody asked for, and goes on", async () => {
    const raw = await startRaw({
      onOpen: (connection) => {
        connection.frame(0x8a, Buffer.alloc(0));
        connection.text(JSON.stringify(goodFrame));
      },
    });
    const socket = connectRaw(raw);
    await vi.waitFor(() => expect(socket.frames()).toEqual([goodFrame]));
    await sleep(100);
    expect(socket.unreadable()).toEqual([]);
    expect(raw.open()).toBe(1);
  });

  it.each([
    ["the same code", Buffer.from([0x03, 0xf4]), "03f4", 1012],
    ["no code when none came", Buffer.alloc(0), "", null],
  ])("answers the server's close frame with %s", async (_name, body, answer, code) => {
    const raw = await startRaw({ onOpen: (connection) => connection.frame(0x88, body) });
    const socket = connectRaw(raw);
    expect(await socket.closed()).toEqual({ by: "server", code, reason: "" });
    await vi.waitFor(() =>
      expect(
        raw.connections[0].seen.map(({ opcode, data }) => [opcode, data.toString("hex")]),
      ).toEqual([[8, answer]]),
    );
    await vi.waitFor(() => expect(raw.connections[0].clientEnded).toBe(true));
    await vi.waitFor(() => expect(raw.open()).toBe(0));
  });

  describe("what follows a close frame", () => {
    // A close frame with the code 1011, and one well-formed text frame, as bytes.
    const closeFrame = Buffer.from([0x88, 0x02, 0x03, 0xf3]);
    const textFrame = (() => {
      const body = Buffer.from(JSON.stringify(goodFrame), "utf8");
      return Buffer.concat([Buffer.from([0x81, body.length]), body]);
    })();
    const kept: readonly UnreadableMessage[] = [
      { kind: "protocol", detail: "bytes after the close frame", after: 0 },
    ];
    const byServer: SocketClose = { by: "server", code: 1011, reason: "" };

    /** What the client saw: how it ended, what it kept as unreadable, and its frames. */
    interface AfterClose {
      readonly ended: SocketClose;
      readonly unreadable: readonly UnreadableMessage[];
      readonly frames: readonly Frame[];
    }
    /**
     * One row of the hand-written server, which answers nothing by itself: it writes the close
     * frame and, with the stimulus, the text frame. What the client saw, 100 ms after the
     * server's last write.
     */
    const afterCloseFrame =
      (write: (connection: RawConnection, stimulus: boolean) => void, lastWriteMs: number) =>
      async (stimulus: boolean): Promise<AfterClose> => {
        const raw = await startRaw({
          holdsAfterClientEnd: true,
          onOpen: (connection) => write(connection, stimulus),
        });
        const socket = connectRaw(raw);
        const ended = await socket.closed();
        await sleep(lastWriteMs + 100);
        return { ended, unreadable: socket.unreadable(), frames: socket.frames() };
      };

    withAndWithout<AfterClose>("keeps a frame that comes in the same write as the close frame", {
      with: { ended: byServer, unreadable: kept, frames: [] },
      without: { ended: byServer, unreadable: [], frames: [] },
      see: afterCloseFrame(
        (connection, stimulus) =>
          connection.write(stimulus ? Buffer.concat([closeFrame, textFrame]) : closeFrame),
        0,
      ),
    });

    withAndWithout<AfterClose>("keeps a frame that comes 20 ms after the close frame", {
      with: { ended: byServer, unreadable: kept, frames: [] },
      without: { ended: byServer, unreadable: [], frames: [] },
      see: afterCloseFrame((connection, stimulus) => {
        connection.write(closeFrame);
        if (stimulus) setTimeout(() => connection.write(textFrame), 20);
      }, 20),
    });

    // On the server built on `ws`: `ws` does not know of a close frame written as bytes, so it
    // answers the client's close frame with one of its own. These two test those bytes.
    it("keeps the bytes that ws sends back after a close frame written with a frame in the same write", async () => {
      await start({
        onOpen: (connection) => connection.writeRaw(Buffer.concat([closeFrame, textFrame])),
      });
      const socket = connect();
      expect(await socket.closed()).toEqual(byServer);
      await vi.waitFor(() => expect(socket.unreadable()).toEqual(kept));
      expect(socket.frames()).toEqual([]);
    });

    it("keeps the bytes that ws sends back after a close frame written alone, with a frame 20 ms later", async () => {
      await start({
        onOpen: (connection) => {
          connection.writeRaw(closeFrame);
          setTimeout(() => connection.writeRaw(textFrame), 20);
        },
      });
      const socket = connect();
      expect(await socket.closed()).toEqual(byServer);
      await vi.waitFor(() => expect(socket.unreadable()).toEqual(kept));
      expect(socket.frames()).toEqual([]);
    });

    it("keeps nothing when the close frame is the last thing the server sends", async () => {
      await start({ onOpen: (connection) => connection.close(1011) });
      const socket = connect();
      expect(await socket.closed()).toEqual(byServer);
      await sleep(100);
      expect(socket.unreadable()).toEqual([]);
      expect(socket.frames()).toEqual([]);
    });
  });
});
