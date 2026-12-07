import { createServer, type Server } from "node:http";
import type { AddressInfo } from "node:net";
import type { ConformanceTarget } from "../../conformance/target.js";
import {
  createPhoenixServer,
  defineSocket,
  type ErrorContext,
  type PhoenixServer,
  type SocketDefinition,
} from "../../index.js";
import { echoRoute } from "../../testing.js";

/** One failure a host callback reported. */
export interface ReportedError {
  readonly error: unknown;
  readonly where: ErrorContext;
}

/** A server of the package, attached to a real `node:http` server on 127.0.0.1. */
export interface RunningPhoenix {
  readonly server: PhoenixServer;
  readonly http: Server;
  /** `ws://127.0.0.1:<port>`: a socket path and `/websocket` come after it. */
  readonly origin: string;
  /** What `onError` was told, in order. */
  readonly errors: ReportedError[];
  /** Closes every socket, then the HTTP server. */
  stop(): Promise<void>;
}

/**
 * Starts a server of the package with these socket paths on a port the system picks, and
 * attaches it to a new `node:http` server that answers 404 to every plain request.
 */
export async function startPhoenix(
  sockets: readonly SocketDefinition[],
  onError?: (error: unknown, where: ErrorContext) => void,
): Promise<RunningPhoenix> {
  const errors: ReportedError[] = [];
  const server = createPhoenixServer({
    sockets,
    onError: (error, where) => {
      errors.push({ error, where });
      onError?.(error, where);
    },
  });
  const http = createServer((_request, response) => {
    response.statusCode = 404;
    response.end();
  });
  server.attach(http);
  await new Promise<void>((resolve) => http.listen(0, "127.0.0.1", resolve));
  const { port } = http.address() as AddressInfo;
  let stopped = false;
  return {
    server,
    http,
    origin: `ws://127.0.0.1:${port}`,
    errors,
    stop: async () => {
      if (stopped) return;
      stopped = true;
      await server.closeAll({ code: 1000, forceAfterMs: 0 });
      http.closeAllConnections();
      await new Promise<void>((resolve) => http.close(() => resolve()));
    },
  };
}

/** The values of the target of the package's own server (plan section 2.9). */
const goodHeaderToken = "a good token";
const busyHeaderToken = "a token for a busy server";
const goodQueryToken = "good";
const headerFrameLimitBytes = 1024;
const queryIdleTimeoutMs = 1500;

/** The package's own server, with the target the conformance suite runs against. */
export interface OwnServer {
  readonly target: ConformanceTarget;
  readonly server: PhoenixServer;
  readonly errors: ReportedError[];
  stop(): Promise<void>;
}

/** Starts the package's own server with the target of section 2.9 of the plan. */
export async function startOwnServer(): Promise<OwnServer> {
  // The echo topic reaches the other subscribers through the server, made below.
  const late: { server?: PhoenixServer } = {};
  const header = defineSocket({
    path: "/header",
    maxFrameBytes: headerFrameLimitBytes,
    connect: (request) => {
      // A header token is accepted every time: the official client sends the same one again.
      if (request.authToken === goodHeaderToken)
        return { accept: true, assigns: { via: "header" } };
      if (request.authToken === busyHeaderToken)
        return {
          accept: false,
          status: 503,
          headers: { "retry-after": "1" },
          body: '{"error":"busy"}',
        };
      return { accept: false };
    },
    topics: [
      echoRoute(
        "echo:*",
        (topic, event, payload) => late.server?.broadcast(topic, event, payload) ?? 0,
      ),
    ],
  });
  const query = defineSocket({
    path: "/query",
    maxFrameBytes: 65_536,
    idleTimeoutMs: queryIdleTimeoutMs,
    connect: (request) =>
      request.params.get("token") === goodQueryToken
        ? { accept: true, assigns: { via: "query" } }
        : { accept: false },
    topics: [],
  });
  const running = await startPhoenix([header, query]);
  late.server = running.server;
  let topics = 0;
  const target: ConformanceTarget = {
    name: "the package's own server",
    sockets: [
      {
        label: "header",
        url: `${running.origin}/header`,
        credential: async () => ({ authToken: goodHeaderToken }),
        badCredential: async () => ({ authToken: "a bad token" }),
        customRefusal: {
          credential: async () => ({ authToken: busyHeaderToken }),
          status: 503,
          headers: { "retry-after": "1" },
          body: '{"error":"busy"}',
        },
        unmatchedTopic: "conformance:none",
        topic: {
          fresh: async () => {
            topics += 1;
            return {
              topic: `echo:fresh-${topics}`,
              payload: {},
              okResponse: {},
              okPush: { event: "echo", payload: { n: 1 }, response: { n: 1 } },
              errorPush: { event: "fail", payload: { reason: "no" }, response: { reason: "no" } },
              crashPush: { event: "crash", payload: {} },
            };
          },
          refused: async () => ({
            topic: "echo:refused",
            payload: { refuse: "nope" },
            response: { reason: "nope" },
          }),
        },
        echo: { topic: (name) => `echo:${name}`, maxFrameBytes: headerFrameLimitBytes },
      },
      {
        label: "query",
        url: `${running.origin}/query`,
        credential: async () => ({ params: { token: goodQueryToken } }),
        badCredential: async () => ({ params: { token: "bad" } }),
        unmatchedTopic: "conformance:none",
        idleTimeoutMs: queryIdleTimeoutMs,
      },
    ],
    plannedStop: {
      // Asks for the stop and returns at once: the suite judges from the moment run() resolves,
      // and the official client connects again 100 ms after its close. closeAll never rejects.
      run: async () => {
        void running.server.closeAll({ code: 1012 });
      },
      withinMs: 1000,
    },
  };
  return { target, server: running.server, errors: running.errors, stop: running.stop };
}
