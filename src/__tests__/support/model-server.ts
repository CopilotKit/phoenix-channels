import type { IncomingMessage } from "node:http";
import type { ConformanceTarget } from "../../conformance/target.js";
import { startTestServer, type TestConnection } from "./test-server.js";

/*
 * The model: a server that answers every case of the suite rightly, for the suite's own
 * tests. It is not the package's server. It exists so that the suite can be shown to pass
 * on a right server, and so that wrong servers can be generated from it: the model with one
 * thing changed, at one place.
 */

/** One thing the model does wrong, at one place of one connection. */
export type Mutation =
  /** Before event `at` (or after the last, when `at` is one more than their number): one frame nobody asked for. */
  | { readonly connection: number; readonly at: number; readonly kind: "extra" }
  /** Event `at` does not happen: a frame is not sent, a close is not made, an upgrade is not answered. */
  | { readonly connection: number; readonly at: number; readonly kind: "drop" }
  /** In place of event `at`: a close that is wrong there (a close for a frame; another code for a close). */
  | { readonly connection: number; readonly at: number; readonly kind: "wrong-close" }
  /** Frame `at` goes out changed: a reply with the other status, another frame with another event. */
  | { readonly connection: number; readonly at: number; readonly kind: "altered" }
  /** In place of the close that is event `at`: the connection ends with no close frame. */
  | { readonly connection: number; readonly at: number; readonly kind: "cut" }
  /** The upgrade (event 0): accepted where it is refused, or refused where it is accepted. */
  | { readonly connection: number; readonly at: 0; readonly kind: "flip" }
  /** The acceptance (event 0) of a client that offered subprotocols: none is chosen. */
  | { readonly connection: number; readonly at: 0; readonly kind: "protocol" }
  /** The refusal (event 0): another status, or another body. */
  | { readonly connection: number; readonly at: 0; readonly kind: "status" | "body" };

/** A limit the model keeps wrongly, for a whole run. */
export type WrongLimit =
  /** Closes with 1009 a frame of exactly the limit. */
  | "frame-limit-off-by-one"
  /** Closes an idle socket after a sixth of its limit. */
  | "idle-limit-too-short"
  /** Closes a socket at its idle limit although it sends heartbeats. */
  | "idle-limit-for-all"
  /**
   * At the planned stop: closes the raw client's sockets late but in time (0.8 of the stop's
   * time), and the official client's connections too late (1.6 of it).
   */
  | "stop-too-late-for-one-client";

/**
 * The shape of the model's planned stop: what a right server may do there, by the target's
 * contract. Left out: the stop resolves at once and the model goes on listening.
 */
export interface StopShape {
  /** The stop resolves this long after it has closed every socket. */
  readonly resolvesAfterMs?: number;
  /** At the stop the model stops listening: an attempt to connect again is refused. */
  readonly stopsListening?: boolean;
}

/** What the model sent on one connection, in order. Event 0 is the answer to the upgrade. */
export interface ConnectionLog {
  /** `official` for Node's own websocket, which offers an extension; `raw` for the raw client. */
  readonly client: "raw" | "official";
  /** True when the upgrade request came after the planned stop was asked for. */
  readonly afterStop: boolean;
  readonly events: (
    | {
        readonly kind: "upgrade";
        readonly accepted: boolean;
        readonly status?: number;
        /** True when the acceptance chose a subprotocol. */
        readonly protocol?: boolean;
      }
    | { readonly kind: "frame"; readonly text: string }
    | { readonly kind: "close"; readonly code: number }
  )[];
}

/** A running model, its description of itself, and what it sent. */
export interface Model {
  readonly target: ConformanceTarget;
  /** One entry for each upgrade request, in the order they came. */
  readonly log: readonly ConnectionLog[];
  stop(): Promise<void>;
}

const frameLimitBytes = 1024;
const idleLimitMs = 300;
const stopWithinMs = 300;
const unmatched = { reason: "unmatched topic" };

type Wire = [string | null, string | null, string, string, Record<string, unknown>];

function asWire(text: string): Wire | undefined {
  let value: unknown;
  try {
    value = JSON.parse(text);
  } catch {
    return undefined;
  }
  if (!Array.isArray(value) || value.length !== 5) return undefined;
  const [joinRef, ref, topic, event, payload]: unknown[] = value;
  if (joinRef !== null && typeof joinRef !== "string") return undefined;
  if (ref !== null && typeof ref !== "string") return undefined;
  if (typeof topic !== "string" || typeof event !== "string") return undefined;
  if (typeof payload !== "object" || payload === null || Array.isArray(payload)) return undefined;
  return [joinRef, ref, topic, event, payload as Record<string, unknown>];
}

const reply = (
  joinRef: string | null,
  ref: string | null,
  topic: string,
  status: "ok" | "error",
  response: unknown,
): string => JSON.stringify([joinRef, ref, topic, "phx_reply", { status, response }]);

/** One unmasked text frame, as bytes, for what a library will not send: a frame after a close. */
function textFrame(text: string): Buffer {
  const data = Buffer.from(text, "utf8");
  return Buffer.concat([Buffer.from([0x81, data.length]), data]);
}

const extraFrame = JSON.stringify([null, null, "phoenix", "nobody_asked", {}]);

/** The same frame with one thing changed: a reply gets the other status, another frame another event. */
function altered(text: string): string {
  const [joinRef, ref, topic, event, payload] = JSON.parse(text) as Wire;
  if (event !== "phx_reply")
    return JSON.stringify([joinRef, ref, topic, `${event}_altered`, payload]);
  const status = payload.status === "ok" ? "error" : "ok";
  return JSON.stringify([joinRef, ref, topic, event, { ...payload, status }]);
}

interface Held {
  readonly ordinal: number;
  readonly connection: TestConnection;
  readonly path: "header" | "query";
  /** The topics joined on this connection: the join reference, and the queue of the topic. */
  readonly topics: Map<string, { joinRef: string | null; queue: Promise<void> }>;
  idle?: NodeJS.Timeout;
  closed: boolean;
  sentEvents: number;
}

/**
 * Starts the model.
 *
 * @param wrong - One mutation, or one limit kept wrongly. Left out: the model is right.
 * @param stop - The shape of its planned stop. Left out: the stop resolves at once, and the
 *   model goes on listening.
 */
export async function startModel(
  wrong?: Mutation | WrongLimit,
  stop: StopShape = {},
): Promise<Model> {
  const mutation = typeof wrong === "object" ? wrong : undefined;
  const limit = typeof wrong === "string" ? wrong : undefined;
  const log: ConnectionLog[] = [];
  const held = new Map<TestConnection, Held>();
  const ordinals = new WeakMap<IncomingMessage, number>();
  let stopAsked = false;

  const mutated = (connection: number, at: number): Mutation["kind"] | undefined =>
    mutation && mutation.connection === connection && mutation.at === at
      ? mutation.kind
      : undefined;

  /** Everything the model sends on an open connection goes through here, so that it can be changed. */
  function emit(
    to: Held,
    event: { kind: "frame"; text: string } | { kind: "close"; code: number },
  ): void {
    if (to.closed) return;
    to.sentEvents += 1;
    const at = to.sentEvents;
    log[to.ordinal].events.push(event);
    const kind = mutated(to.ordinal, at);
    const act = (): void => {
      if (event.kind === "frame") to.connection.send(event.text);
      else {
        to.closed = true;
        clearTimeout(to.idle);
        to.connection.close(event.code);
      }
    };
    if (kind === "drop") return;
    if (kind === "wrong-close") {
      to.closed = true;
      clearTimeout(to.idle);
      to.connection.close(event.kind === "close" && event.code !== 1000 ? 1000 : 1001);
      return;
    }
    if (kind === "cut") {
      to.closed = true;
      clearTimeout(to.idle);
      to.connection.terminate();
      return;
    }
    if (kind === "extra") to.connection.send(extraFrame);
    if (kind === "altered" && event.kind === "frame") to.connection.send(altered(event.text));
    else act();
    // One more frame after the last event: after a close frame it goes out as bytes.
    if (mutated(to.ordinal, at + 1) === "extra") {
      if (event.kind === "close") to.connection.writeRaw(textFrame(extraFrame));
      else to.connection.send(extraFrame);
    }
  }

  const frame = (to: Held, text: string): void => emit(to, { kind: "frame", text });
  const close = (to: Held, code: number): void => emit(to, { kind: "close", code });

  function armIdle(to: Held, reset: boolean): void {
    if (to.path !== "query") return;
    if (reset && limit === "idle-limit-for-all") return;
    clearTimeout(to.idle);
    const after = limit === "idle-limit-too-short" ? idleLimitMs / 6 : idleLimitMs;
    to.idle = setTimeout(() => close(to, 1002), after);
  }

  /** One input of a joined topic. Inputs of one topic run one at a time, in order. */
  async function handle(to: Held, [joinRef, ref, topic, event, payload]: Wire): Promise<void> {
    const joined = to.topics.get(topic);
    if (!joined || joined.joinRef !== joinRef) return;
    const J = joined.joinRef;
    const end = (how: "phx_close" | "phx_error"): void => {
      to.topics.delete(topic);
      frame(
        to,
        JSON.stringify([J, J, topic, how, how === "phx_error" ? { reason: "channel_crash" } : {}]),
      );
    };
    if (event === "phx_leave") {
      frame(to, reply(J, ref, topic, "ok", {}));
      end("phx_close");
    } else if (event === "echo") frame(to, reply(J, ref, topic, "ok", payload));
    else if (event === "fail") frame(to, reply(J, ref, topic, "error", payload));
    else if (event === "push_back") {
      frame(to, JSON.stringify([J, null, topic, payload.event, payload.payload]));
      frame(to, reply(J, ref, topic, "ok", {}));
    } else if (event === "broadcast") {
      for (const other of held.values())
        if (other.topics.has(topic))
          frame(other, JSON.stringify([null, null, topic, payload.event, payload.payload]));
      frame(to, reply(J, ref, topic, "ok", {}));
    } else if (event === "no_reply") return;
    else if (event === "slow") {
      await new Promise((resolve) => setTimeout(resolve, Number(payload.ms)));
      frame(to, reply(J, ref, topic, "ok", {}));
    } else if (event === "close_topic") end("phx_close");
    // `crash`, and every event the topic does not know: its handler fails.
    else end("phx_error");
  }

  function onText(to: Held, text: string): void {
    armIdle(to, true);
    const over =
      limit === "frame-limit-off-by-one"
        ? Buffer.byteLength(text) >= frameLimitBytes
        : Buffer.byteLength(text) > frameLimitBytes;
    if (to.path === "header" && over) return close(to, 1009);
    const wire = asWire(text);
    if (!wire) return close(to, 1011);
    const [joinRef, ref, topic, event, payload] = wire;
    if (topic === "phoenix" && event === "heartbeat")
      return frame(to, reply(null, ref, "phoenix", "ok", {}));
    const matches = to.path === "header" && topic.startsWith("echo:");
    const joined = to.topics.get(topic);
    if (event === "phx_join") {
      if (!matches) return frame(to, reply(null, ref, topic, "error", unmatched));
      const old = joined?.joinRef;
      if (joined) to.topics.delete(topic);
      if (typeof payload.refuse === "string")
        frame(to, reply(joinRef, ref, topic, "error", { reason: payload.refuse }));
      else if (payload.crash === true)
        frame(to, reply(joinRef, ref, topic, "error", { reason: "join crashed" }));
      else {
        to.topics.set(topic, { joinRef, queue: Promise.resolve() });
        frame(to, reply(joinRef, ref, topic, "ok", {}));
      }
      // The close of the old join comes after the reply to the new one.
      if (joined) frame(to, JSON.stringify([old, old, topic, "phx_close", {}]));
      return;
    }
    if (!joined) {
      if (event === "phx_leave") return frame(to, reply(joinRef, ref, topic, "ok", {}));
      return frame(to, reply(null, ref, topic, "error", unmatched));
    }
    joined.queue = joined.queue.then(() => handle(to, wire));
  }

  const server = await startTestServer({
    onUpgrade: (request) => {
      const ordinal = log.length;
      ordinals.set(request, ordinal);
      const url = new URL(request.url ?? "/", "http://localhost");
      const path = url.pathname.startsWith("/header") ? "header" : "query";
      const offered = String(request.headers["sec-websocket-protocol"] ?? "")
        .split(",")
        .map((part) => part.trim())
        .find((part) => part.startsWith("base64url.bearer.phx."));
      const token =
        path === "header"
          ? offered && Buffer.from(offered.slice(21), "base64").toString("utf8")
          : url.searchParams.get("token");
      let answer:
        | { accept: true; protocol?: string }
        | { accept: false; status: number; headers?: Record<string, string>; body?: string };
      if (url.searchParams.get("vsn") !== "2.0.0") answer = { accept: false, status: 403 };
      else if (path === "header" && token === "a good token")
        answer = { accept: true, protocol: "phoenix" };
      else if (path === "header" && token === "a token for a busy server")
        answer = {
          accept: false,
          status: 503,
          headers: { "retry-after": "1" },
          body: '{"error":"busy"}',
        };
      else if (path === "query" && token === "good") answer = { accept: true };
      else answer = { accept: false, status: 403 };
      log.push({
        client: request.headers["sec-websocket-extensions"] === undefined ? "raw" : "official",
        afterStop: stopAsked,
        events: [
          answer.accept
            ? { kind: "upgrade", accepted: true, protocol: answer.protocol !== undefined }
            : { kind: "upgrade", accepted: false, status: answer.status },
        ],
      });
      const kind = mutated(ordinal, 0);
      if (kind === "drop") return { accept: "never" };
      if (kind === "flip")
        return answer.accept
          ? { accept: false, status: 403 }
          : path === "header"
            ? { accept: true, protocol: "phoenix" }
            : { accept: true };
      if (kind === "protocol" && answer.accept) return { accept: true };
      if (kind === "status" && !answer.accept)
        return { ...answer, status: answer.status === 403 ? 401 : 500 };
      if (kind === "body" && !answer.accept) return { ...answer, body: `${answer.body ?? ""}no` };
      return answer;
    },
    onOpen: (connection) => {
      const ordinal = ordinals.get(connection.request) ?? -1;
      const url = new URL(connection.request.url ?? "/", "http://localhost");
      const to: Held = {
        ordinal,
        connection,
        path: url.pathname.startsWith("/header") ? "header" : "query",
        topics: new Map(),
        closed: false,
        sentEvents: 0,
      };
      held.set(connection, to);
      armIdle(to, false);
      // One frame nobody asked for, on a connection that the model sends nothing on.
      if (mutated(ordinal, 1) === "extra" && log[ordinal].events.length === 1)
        setTimeout(() => {
          if (to.sentEvents === 0 && !to.closed) connection.send(extraFrame);
        }, 20);
    },
    onText: (connection, text) => {
      const to = held.get(connection);
      if (to && !to.closed) onText(to, text);
    },
    onClose: (connection) => {
      const to = held.get(connection);
      if (to) {
        to.closed = true;
        clearTimeout(to.idle);
        held.delete(connection);
      }
    },
  });

  let topics = 0;
  const running = server;
  const target: ConformanceTarget = {
    name: wrong === undefined ? "model" : `model, wrong: ${JSON.stringify(wrong)}`,
    sockets: [
      {
        label: "header",
        url: `${running.url}/header`,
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
        echo: { topic: (test) => `echo:${test}`, maxFrameBytes: frameLimitBytes },
      },
      {
        label: "query",
        url: `${running.url}/query`,
        credential: async () => ({ params: { token: "good" } }),
        badCredential: async () => ({ params: { token: "bad" } }),
        unmatchedTopic: "none:1",
        idleTimeoutMs: idleLimitMs,
      },
    ],
    plannedStop: {
      run: async () => {
        stopAsked = true;
        for (const to of [...held.values()]) {
          if (limit !== "stop-too-late-for-one-client") close(to, 1012);
          else
            setTimeout(
              () => close(to, 1012),
              stopWithinMs * (log[to.ordinal].client === "official" ? 1.6 : 0.8),
            );
        }
        if (stop.stopsListening) running.stopListening();
        if (stop.resolvesAfterMs !== undefined)
          await new Promise((resolve) => setTimeout(resolve, stop.resolvesAfterMs));
      },
      withinMs: stopWithinMs,
    },
  };
  return { target, log, stop: () => running.stop() };
}
