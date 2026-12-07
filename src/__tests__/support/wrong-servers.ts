import type { ConformanceTarget } from "../../conformance/target.js";
import {
  startTestServer,
  type TestConnection,
  type TestServer,
  type TestServerBehaviour,
} from "./test-server.js";

/** A server that is wrong on purpose, and the target description it gives of itself. */
export interface WrongServer {
  /** Everything the suite knows how to ask for, so that every case runs. */
  readonly target: ConformanceTarget;
  /** Stops the server. */
  stop(): Promise<void>;
}

/** The names of the wrong servers. */
export type WrongServerName =
  | "silent"
  | "refuse-all"
  | "yes"
  | "yes-noise"
  | "yes-low-limit"
  | "yes-hangs-up"
  | "yes-three-at-a-time"
  | "yes-says-goodbye";

/** The frame limit every wrong server declares. */
const declaredFrameBytes = 1024;
/** The limit that `yes-low-limit` really has. */
const realLowLimitBytes = 200;

/** Accepts an upgrade, and answers with the subprotocol `phoenix` when one was asked for. */
const acceptAll: NonNullable<TestServerBehaviour["onUpgrade"]> = (request) =>
  request.headers["sec-websocket-protocol"] === undefined
    ? { accept: true }
    : { accept: true, protocol: "phoenix" };

/**
 * Describes a wrong server with every profile the suite knows: two sockets, a
 * topic, the echo topic, a custom refusal, an idle timeout, a frame limit and
 * a planned stop. The server keeps none of these promises unless it says so.
 */
function describe(
  name: WrongServerName,
  server: TestServer,
  plannedStop: () => void,
): ConformanceTarget {
  let topics = 0;
  return {
    name,
    sockets: [
      {
        label: "header",
        url: `${server.url}/header`,
        credential: async () => ({ authToken: "a good token" }),
        badCredential: async () => ({ authToken: "a bad token" }),
        customRefusal: {
          credential: async () => ({ authToken: "a token for a busy server" }),
          status: 503,
          headers: { "retry-after": "1" },
          body: '{"error":"busy"}',
        },
        unmatchedTopic: "none:1",
        topic: {
          fresh: async () => {
            topics += 1;
            return {
              topic: `room:${topics}`,
              payload: {},
              okResponse: {},
              okPush: { event: "echo", payload: {}, response: {} },
              errorPush: {
                event: "fail",
                payload: { reason: "no" },
                response: { reason: "no" },
              },
              crashPush: { event: "crash", payload: {} },
            };
          },
          refused: async () => ({
            topic: "room:refused",
            payload: { refuse: "nope" },
            response: { reason: "nope" },
          }),
        },
        echo: { topic: (test) => `echo:${test}`, maxFrameBytes: declaredFrameBytes },
      },
      {
        label: "query",
        url: `${server.url}/query`,
        credential: async () => ({ params: { token: "good" } }),
        badCredential: async () => ({ params: { token: "bad" } }),
        unmatchedTopic: "none:1",
        idleTimeoutMs: 300,
      },
    ],
    plannedStop: {
      run: async () => plannedStop(),
      withinMs: 300,
    },
  };
}

/** Reads a text frame as `[joinRef, ref, topic]`, or as nothing when it is not a frame. */
function wellFormed(text: string): [string | null, string | null, string] | undefined {
  let frame: unknown;
  try {
    frame = JSON.parse(text);
  } catch {
    return undefined;
  }
  if (!Array.isArray(frame) || frame.length !== 5) return undefined;
  const [joinRef, ref, topic]: unknown[] = frame;
  if (joinRef !== null && typeof joinRef !== "string") return undefined;
  if (ref !== null && typeof ref !== "string") return undefined;
  if (typeof topic !== "string") return undefined;
  return [joinRef, ref, topic];
}

/** The answer of `yes` to a well-formed frame: "ok, empty", with the frame's own references. */
function okEmpty(text: string): string | undefined {
  const frame = wellFormed(text);
  return frame && JSON.stringify([...frame, "phx_reply", { status: "ok", response: {} }]);
}

/** Four messages that are not frames of wire format version 2. */
function noise(connection: TestConnection): void {
  connection.send("this is not a frame");
  connection.send(JSON.stringify({ topic: "phoenix", event: "phx_reply", ref: "1", payload: {} }));
  connection.send(JSON.stringify([null, "1", "phoenix", "phx_reply", []]));
  connection.sendBinary(new Uint8Array([0, 1, 2, 3]));
}

const behaviours: Record<
  WrongServerName,
  (server: () => TestServer) => { behaviour: TestServerBehaviour; plannedStop: () => void }
> = {
  // Accepts every upgrade, with any credential. Never sends a frame. Never closes.
  silent: () => ({ behaviour: { onUpgrade: acceptAll }, plannedStop: () => undefined }),
  // Answers 403 with an empty body to every upgrade.
  "refuse-all": () => ({
    behaviour: { onUpgrade: () => ({ accept: false, status: 403 }) },
    plannedStop: () => undefined,
  }),
  // Accepts every upgrade and answers every well-formed frame "ok, empty".
  yes: (server) => ({
    behaviour: {
      onUpgrade: acceptAll,
      onText: (connection, text) => {
        const answer = okEmpty(text);
        if (answer !== undefined) connection.send(answer);
      },
    },
    // Its planned stop closes every socket, but with the code of a normal close.
    plannedStop: () => server().closeAll(1000),
  }),
  // `yes`, and after every answer four messages that are not frames.
  "yes-noise": (server) => ({
    behaviour: {
      onUpgrade: acceptAll,
      onText: (connection, text) => {
        const answer = okEmpty(text);
        if (answer === undefined) return;
        connection.send(answer);
        noise(connection);
      },
    },
    plannedStop: () => server().closeAll(1000),
  }),
  // `yes`, but its real frame limit is far below the one its description declares.
  "yes-low-limit": (server) => ({
    behaviour: {
      onUpgrade: acceptAll,
      onText: (connection, text) => {
        if (Buffer.byteLength(text) > realLowLimitBytes) return connection.close(1009);
        const answer = okEmpty(text);
        if (answer !== undefined) connection.send(answer);
      },
    },
    plannedStop: () => server().closeAll(1000),
  }),
  // `yes`, but it closes the socket right after each answer.
  "yes-hangs-up": (server) => ({
    behaviour: {
      onUpgrade: acceptAll,
      onText: (connection, text) => {
        const answer = okEmpty(text);
        if (answer === undefined) return;
        connection.send(answer);
        connection.close(1000);
      },
    },
    plannedStop: () => server().closeAll(1000),
  }),
  // `yes`, but it holds three sockets at most: when a fourth opens it closes them all with
  // 1012, by itself. Its planned stop does nothing. Why four: no case that passes on `yes`
  // holds more than two sockets at a time, and the scene of the planned stop holds four.
  // The close waits one turn of the event loop, so that the fourth socket is among them.
  "yes-three-at-a-time": (server) => {
    let open = 0;
    return {
      behaviour: {
        onUpgrade: (request) => {
          open += 1;
          if (open >= 4) setImmediate(() => server().closeAll(1012));
          return acceptAll(request);
        },
        onClose: () => {
          open -= 1;
        },
        onText: (connection, text) => {
          const answer = okEmpty(text);
          if (answer !== undefined) connection.send(answer);
        },
      },
      plannedStop: () => undefined,
    };
  },
  // `yes`, and its planned stop closes every socket with 1012, which is the right code. But
  // first it sends `phx_close` on every topic that was joined.
  "yes-says-goodbye": (server) => {
    const joins: { connection: TestConnection; joinRef: string | null; topic: string }[] = [];
    return {
      behaviour: {
        onUpgrade: acceptAll,
        onText: (connection, text) => {
          const answer = okEmpty(text);
          if (answer === undefined) return;
          const [joinRef, , topic, event] = JSON.parse(text) as [
            string | null,
            unknown,
            string,
            unknown,
          ];
          if (event === "phx_join") joins.push({ connection, joinRef, topic });
          connection.send(answer);
        },
      },
      plannedStop: () => {
        for (const { connection, joinRef, topic } of joins.splice(0))
          connection.send(JSON.stringify([joinRef, joinRef, topic, "phx_close", {}]));
        server().closeAll(1012);
      },
    };
  },
};

/**
 * Starts one of the three servers that are wrong on purpose.
 *
 * @param name - `silent`, `refuse-all` or `yes`.
 * @returns The server's own description and a way to stop it.
 */
export async function startWrongServer(name: WrongServerName): Promise<WrongServer> {
  const started: { server?: TestServer } = {};
  const { behaviour, plannedStop } = behaviours[name](() => {
    if (!started.server) throw new Error("The server is not running.");
    return started.server;
  });
  const server = await startTestServer(behaviour);
  started.server = server;
  return { target: describe(name, server, plannedStop), stop: () => server.stop() };
}
