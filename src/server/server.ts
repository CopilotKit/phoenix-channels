import type { IncomingMessage } from "node:http";
import type { Duplex } from "node:stream";
import { WebSocketServer } from "ws";
import {
  closeWaitMs,
  Connection,
  isSendableCloseCode,
  type ConnectionHost,
  type StopOrder,
} from "./connection.js";
import { readSubprotocolHeader, refusalResponse, servesWireVersion } from "./handshake.js";
import type { Topic } from "./topic.js";
import type {
  CloseAllOptions,
  CloseAllResult,
  ConnectDecision,
  ErrorContext,
  JsonObject,
  JoinedTopic,
  PhoenixServer,
  PhoenixServerOptions,
  SocketDefinition,
  SocketOptions,
  UpgradeSource,
} from "./types.js";

/*
 * The server: the socket paths, the upgrade requests, and the list of connections. The only
 * module of the server that imports `ws`.
 */

const suffix = "/websocket";

/** A planned stop that is pending: its order, the sockets it closes, and its promise. */
interface Stop {
  readonly order: StopOrder;
  readonly members: Set<Connection>;
  readonly promise: Promise<CloseAllResult>;
  readonly settle: (result: CloseAllResult) => void;
  timer: NodeJS.Timeout | undefined;
}

/** The options of each definition `defineSocket` made, by the definition it returned. */
const definitions = new WeakMap<SocketDefinition, SocketOptions<unknown>>();

function isPositiveSafeInteger(value: unknown): boolean {
  return typeof value === "number" && Number.isSafeInteger(value) && value > 0;
}

/**
 * Makes one socket path ready for a server, and fixes the type of the value `connect` keeps
 * for each of its connections.
 *
 * @throws TypeError - for a path that does not start with `/`, ends with `/`, or holds `?` or
 *   `*`; a `maxFrameBytes` that is not a positive safe integer; an `idleTimeoutMs` that is
 *   given and is not one; a topic pattern that is empty or has a `*` before its end.
 */
export function defineSocket<A>(options: SocketOptions<A>): SocketDefinition {
  const { path, maxFrameBytes, idleTimeoutMs, topics } = options;
  if (
    typeof path !== "string" ||
    !path.startsWith("/") ||
    path.endsWith("/") ||
    path.includes("?") ||
    path.includes("*")
  )
    throw new TypeError(
      `The socket path ${JSON.stringify(path)} must start with "/", must not end with "/", and must hold no "?" or "*".`,
    );
  if (!isPositiveSafeInteger(maxFrameBytes))
    throw new TypeError(
      `The maxFrameBytes ${String(maxFrameBytes)} of ${path} is not a positive safe integer.`,
    );
  if (idleTimeoutMs !== undefined && !isPositiveSafeInteger(idleTimeoutMs))
    throw new TypeError(
      `The idleTimeoutMs ${String(idleTimeoutMs)} of ${path} is not a positive safe integer.`,
    );
  for (const { pattern } of topics) {
    if (typeof pattern !== "string" || pattern.length === 0 || pattern.slice(0, -1).includes("*"))
      throw new TypeError(
        `The topic pattern ${JSON.stringify(pattern)} of ${path} is empty or has a "*" before its end.`,
      );
  }
  const erased: SocketOptions<unknown> = options;
  const definition: SocketDefinition = Object.freeze({ path });
  definitions.set(definition, erased);
  return definition;
}

function defaultOnError(error: unknown, where: ErrorContext): void {
  const message = error instanceof Error ? error.message : String(error);
  const topic = where.topic === undefined ? "" : ` (topic ${where.topic})`;
  console.error(
    `phoenix-channels: a ${where.during} callback failed on ${where.path}${topic}: ${message}`,
  );
}

/** Answers an upgrade request with a refusal, and ends the connection. */
function answer(socket: Duplex, response: string): void {
  if (socket.destroyed || !socket.writable) {
    socket.destroy();
    return;
  }
  socket.once("finish", () => socket.destroy());
  socket.end(response);
}

/** The peer address of the connection under an upgrade request, when it reports one. */
function addressOf(socket: Duplex): string | undefined {
  const address: unknown = Reflect.get(socket, "remoteAddress");
  return typeof address === "string" ? address : undefined;
}

const empty = (status: number): string => refusalResponse(status, {}, "");

/** What `connect` decided, checked. */
type Checked =
  | {
      readonly accept: true;
      readonly assigns: unknown;
      readonly closeWith?: { readonly code: number; readonly reason: string };
    }
  | { readonly accept: false; readonly response: string };

/** The longest reason a close frame carries: 125 bytes of body, less the code's two. */
const maxReasonBytes = 123;

function check(decision: ConnectDecision<unknown>): Checked {
  if (typeof decision !== "object" || decision === null)
    throw new TypeError("connect returned neither an acceptance nor a refusal.");
  if (decision.accept === true) {
    const { closeWith } = decision;
    if (closeWith === undefined) return { accept: true, assigns: decision.assigns };
    if (!isSendableCloseCode(closeWith.code))
      throw new TypeError(
        `connect accepted to close with ${String(closeWith.code)}, which cannot be sent.`,
      );
    const reason = closeWith.reason ?? "";
    if (typeof reason !== "string" || Buffer.byteLength(reason, "utf8") > maxReasonBytes)
      throw new TypeError(`connect accepted to close with a reason over ${maxReasonBytes} bytes.`);
    return { accept: true, assigns: decision.assigns, closeWith: { code: closeWith.code, reason } };
  }
  if (decision.accept !== false)
    throw new TypeError("connect returned neither an acceptance nor a refusal.");
  const status = decision.status ?? 403;
  if (!Number.isInteger(status) || status < 400 || status > 599)
    throw new TypeError(`connect refused with the status ${String(status)}, outside 400 to 599.`);
  return {
    accept: false,
    response: refusalResponse(status, decision.headers ?? {}, decision.body ?? ""),
  };
}

/** Makes a server for these socket paths. */
export function createPhoenixServer(options: PhoenixServerOptions): PhoenixServer {
  const paths = new Map<string, { options: SocketOptions<unknown>; wss: WebSocketServer }>();
  for (const definition of options.sockets) {
    const socketOptions = definitions.get(definition);
    if (!socketOptions)
      throw new TypeError(
        `The socket ${JSON.stringify(definition.path)} was not made by defineSocket.`,
      );
    if (paths.has(socketOptions.path))
      throw new TypeError(`Two sockets have the path ${JSON.stringify(socketOptions.path)}.`);
    const wss = new WebSocketServer({
      noServer: true,
      maxPayload: socketOptions.maxFrameBytes,
      perMessageDeflate: false,
      clientTracking: false,
      handleProtocols: (protocols) => (protocols.has("phoenix") ? "phoenix" : false),
    });
    paths.set(socketOptions.path, { options: socketOptions, wss });
  }
  const onError = options.onError ?? defaultOnError;
  const connections = new Set<Connection>();
  /** The planned stop that is pending; `undefined` while there is none. */
  let stop: Stop | undefined;

  /** A socket joins the pending stop: it takes no more frames and closes when drained. */
  function enlist(current: Stop, connection: Connection): void {
    current.members.add(connection);
    connection.beginStop(current.order);
  }

  /** Resolves the stop when the connection of every socket it closed has ended. */
  function finishIfDone(current: Stop): void {
    if (stop !== current) return;
    for (const connection of current.members) if (!connection.isFinished) return;
    stop = undefined;
    clearTimeout(current.timer);
    let forced = 0;
    for (const connection of current.members) if (connection.forced) forced += 1;
    current.settle({ sockets: current.members.size, forced });
  }
  /** The joined topics, by name, in the order their joins were accepted. */
  const subscribed = new Map<string, Set<Topic>>();
  /** How many callbacks of the host are running, and who waits for none to be. */
  let running = 0;
  const waiting: (() => void)[] = [];

  const host: ConnectionHost = {
    report: (error, where) => {
      try {
        onError(error, where);
      } catch {
        // A failing error handler must not take the server down.
      }
    },
    forget: (connection) => {
      connections.delete(connection);
      if (stop?.members.has(connection)) finishIfDone(stop);
    },
    callbackStarted: () => {
      running += 1;
    },
    callbackEnded: () => {
      running -= 1;
      if (running === 0) for (const settle of waiting.splice(0)) settle();
    },
    subscribe: (topic) => {
      const joined = subscribed.get(topic.topic) ?? new Set<Topic>();
      joined.add(topic);
      subscribed.set(topic.topic, joined);
    },
    unsubscribe: (topic) => {
      const joined = subscribed.get(topic.topic);
      if (!joined?.delete(topic)) return;
      if (joined.size === 0) subscribed.delete(topic.topic);
    },
  };

  async function upgrade(request: IncomingMessage, socket: Duplex, head: Buffer): Promise<void> {
    const deciding = (): void => undefined;
    socket.on("error", deciding);
    let url: URL;
    try {
      url = new URL(request.url ?? "/", "http://localhost");
    } catch {
      // A request target that is not a URL, such as an absolute one with an unclosed `[`.
      return answer(socket, empty(400));
    }
    const path = url.pathname.endsWith(suffix) ? url.pathname.slice(0, -suffix.length) : undefined;
    const served = path === undefined ? undefined : paths.get(path);
    if (!served) return answer(socket, empty(404));
    if (!servesWireVersion(url.searchParams.get("vsn"))) return answer(socket, empty(403));
    const header = readSubprotocolHeader(request.headers["sec-websocket-protocol"]);
    let checked: Checked;
    try {
      checked = check(
        await served.options.connect({
          path: served.options.path,
          authToken: header.authToken,
          params: url.searchParams,
          headers: request.headers,
          remoteAddress: addressOf(socket),
        }),
      );
    } catch (error) {
      host.report(error, { during: "connect", path: served.options.path });
      return answer(socket, empty(500));
    }
    if (!checked.accept) return answer(socket, checked.response);
    if (socket.destroyed) return;
    // `ws` refuses a header with a "/" in it, and the standard alphabet has "/": the token
    // leaves the header before `ws` reads it.
    if (header.remaining === undefined) delete request.headers["sec-websocket-protocol"];
    else request.headers["sec-websocket-protocol"] = header.remaining;
    served.wss.handleUpgrade(request, socket, head, (ws) => {
      socket.removeListener("error", deciding);
      const connection = new Connection(ws, served.options, checked.assigns, host);
      connections.add(connection);
      // An acceptance with `closeWith` is closed at once, with its own code.
      if (checked.closeWith) connection.close(checked.closeWith.code, checked.closeWith.reason);
      // An upgrade that completes while a stop is pending is closed with its code at once. One
      // closed by `closeWith` keeps that code, and the stop still waits for its end.
      if (stop) enlist(stop, connection);
    });
  }

  return {
    attach(source: UpgradeSource): void {
      source.on("upgrade", (request, socket, head) => {
        // A request must never end the process: what nothing above handled ends its connection.
        upgrade(request, socket, head).catch((error: unknown) => {
          host.report(error, { during: "connect", path: "" });
          socket.destroy();
        });
      });
    },
    broadcast(topic: string, event: string, payload: JsonObject = {}): number {
      let reached = 0;
      for (const joined of [...(subscribed.get(topic) ?? [])])
        if (joined.writeOnSocket([null, null, topic, event, payload])) reached += 1;
      return reached;
    },
    subscribers(topic: string): readonly JoinedTopic<unknown>[] {
      return [...(subscribed.get(topic) ?? [])];
    },
    socketCount(): number {
      return connections.size;
    },
    closeAll(closeOptions: CloseAllOptions): Promise<CloseAllResult> {
      if (stop) return stop.promise;
      if (!isSendableCloseCode(closeOptions.code))
        throw new TypeError(`The close code ${String(closeOptions.code)} cannot be sent.`);
      let settle: (result: CloseAllResult) => void = () => undefined;
      const promise = new Promise<CloseAllResult>((resolve) => {
        settle = resolve;
      });
      const current: Stop = {
        order: {
          code: closeOptions.code,
          reason: closeOptions.reason ?? "",
          forceAfterMs: closeOptions.forceAfterMs ?? closeWaitMs,
        },
        members: new Set(),
        promise,
        settle,
        timer: undefined,
      };
      stop = current;
      // The server finds the sockets in its own list of connections, never through its topics.
      for (const connection of [...connections]) enlist(current, connection);
      const drainMs = closeOptions.drainMs ?? 0;
      if (drainMs > 0)
        current.timer = setTimeout(() => {
          for (const connection of [...current.members]) connection.closeForStop();
        }, drainMs);
      else for (const connection of [...current.members]) connection.closeForStop();
      finishIfDone(current);
      return promise;
    },
    settled(): Promise<void> {
      if (running === 0) return Promise.resolve();
      return new Promise((resolve) => waiting.push(resolve));
    },
  };
}
