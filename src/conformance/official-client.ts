import { Socket } from "phoenix";
import {
  asFrame,
  type Frame,
  type SocketClose,
  type UnreadableMessage,
} from "../testing/phoenix-test-socket.js";
import type { Credential } from "./target.js";

/** A message the official client sent and is waiting on. */
export interface OfficialPush {
  /** Calls `callback` when the reply has this status, or when no reply came in time. */
  receive(status: "ok" | "error" | "timeout", callback: (response: unknown) => void): OfficialPush;
}

/** A channel of the official client, as far as the cases use it. */
export interface OfficialChannel {
  /** `closed`, `errored`, `joined`, `joining` or `leaving`. */
  readonly state: string;
  /** Sends the join. A channel is joined once; the client joins it again by itself. */
  join(timeout?: number): OfficialPush;
  /** Sends the leave. */
  leave(timeout?: number): OfficialPush;
  /** Sends a message on the topic. */
  push(event: string, payload: object, timeout?: number): OfficialPush;
  /** Calls `callback` for every `event` the server sends on the topic. */
  on(event: string, callback: (payload: unknown) => void): unknown;
  /** Calls `callback` when the channel is closed. */
  onClose(callback: () => void): unknown;
  /** Calls `callback` when the channel fails. */
  onError(callback: () => void): unknown;
}

/** How the official client is opened. */
export interface OfficialClientOptions {
  /** The socket path's address, without `/websocket`. */
  readonly url: string;
  /** The credential of the connection. */
  readonly credential: Credential;
  /** Default 15000, as the released clients set it. */
  readonly heartbeatIntervalMs?: number;
  /** Default: the released clients' backoff. */
  readonly reconnectAfterMs?: (tries: number) => number;
  /** Default: the released clients' backoff. */
  readonly rejoinAfterMs?: (tries: number) => number;
}

/** The official client, with a record of what went over its socket. */
export interface OfficialClient {
  /** The address the client dials. */
  url(): string;
  /** Opens the connection. */
  connect(): void;
  /** Whether the connection is open now. */
  isConnected(): boolean;
  /** A new channel on `topic`, not yet joined. */
  channel(topic: string, payload: Record<string, unknown>): OfficialChannel;
  /**
   * Disconnects and, when that is done, connects again: the sequence a
   * released client runs when it thinks its connection is dead. The query-string
   * parameters of `next` replace those of the new connection. A header credential is
   * not replaced: the official client keeps the token it was made with and sends it
   * again every time it connects, so nothing here could hand it another.
   */
  reconnect(next?: Credential): void;
  /** How many times the connection opened. */
  opens(): number;
  /**
   * One entry for each upgrade request the client made, in order: whether it was accepted,
   * and whether it failed. Counted where the request is made, so it is the same on every
   * Node, whatever events that Node's websocket reports for a refusal.
   */
  attempts(): readonly { readonly opened: boolean; readonly failed: boolean }[];
  /** Every close event, in order, with its code. */
  closes(): readonly { readonly code: number | null }[];
  /** How many error events the connection had. */
  errors(): number;
  /** Every frame received so far, in order. */
  frames(): readonly Frame[];
  /**
   * The frames that came after the server ended a connection, on the connections the client
   * then made by itself. No case compares them: after a planned stop the server may be gone.
   */
  framesAfterEnd(): readonly Frame[];
  /**
   * Everything the server sent that is not a frame of wire format version 2, in order: a
   * text message that is not a frame, or a binary message. The official client is never
   * handed these messages. A breach of the websocket framing is not in this record: Node's
   * own websocket fails the connection first, and the case then sees a close or an error.
   */
  unreadable(): readonly UnreadableMessage[];
  /**
   * How the connection ended, when this side did not ask for it: the first such close, with
   * its code. `undefined` while that has not happened. A close that `reconnect` or `stop`
   * asked for does not count.
   */
  ended(): SocketClose | undefined;
  /** Every frame sent so far, in order. */
  sent(): readonly Frame[];
  /** Disconnects for good and stops every timer of the client that can be stopped. */
  stop(): void;
}

/** The delay before reconnect attempt `tries`, as the released clients set it. */
export function releasedReconnectAfterMs(tries: number): number {
  return Math.min(100 * 2 ** (tries - 1), 10_000);
}

/** The delay before rejoin attempt `tries`, as the released clients set it. */
export function releasedRejoinAfterMs(tries: number): number {
  return Math.min(1_000 * 2 ** (tries - 1), 30_000);
}

function isRecord(value: unknown): value is Record<string, unknown> {
  return typeof value === "object" && value !== null && !Array.isArray(value);
}

/**
 * Reads what the client decoded as one frame. A payload that is not an object
 * is kept under one member, so that it still shows in a transcript.
 */
function decodedFrame(message: unknown): Frame {
  const fields = isRecord(message) ? message : {};
  const payload = isRecord(fields.payload) ? fields.payload : { notAnObject: fields.payload };
  return asFrame([
    fields.join_ref ?? null,
    fields.ref ?? null,
    fields.topic,
    fields.event,
    payload,
  ]);
}

/**
 * Opens the official client on Node's built-in `WebSocket`, with the options
 * the released clients hand it, and records every frame in both directions.
 * The connection is not opened until `connect()` is called.
 *
 * @param options - The address, the credential and the timings.
 * @returns The client and its record.
 * @throws When this Node has no built-in `WebSocket`.
 */
export function openOfficialClient(options: OfficialClientOptions): OfficialClient {
  const BuiltIn = globalThis.WebSocket;
  if (typeof BuiltIn !== "function")
    throw new Error(
      "Node 22 or newer is needed: the official client runs on the built-in WebSocket.",
    );

  const sent: Frame[] = [];
  const received: Frame[] = [];
  const later: Frame[] = [];
  const attempts: { opened: boolean; failed: boolean }[] = [];
  const closes: { code: number | null }[] = [];
  const unread: UnreadableMessage[] = [];
  /** The codes of the closes this side did not ask for. */
  const notAsked: (number | null)[] = [];
  /** True from a `disconnect()` of this side until that disconnect is done. */
  let asking = false;
  const channels: OfficialChannel[] = [];
  let opens = 0;
  let errors = 0;
  let params: Readonly<Record<string, string>> = options.credential.params ?? {};

  /**
   * The built-in transport, with a record of the text it sends, and with a first look at
   * what it receives: a message that is not a frame of wire format version 2 is kept here
   * and never reaches the official client, whose decoder would throw on it.
   */
  class Observed extends BuiltIn {
    constructor(...args: ConstructorParameters<typeof WebSocket>) {
      super(...args);
      // One entry for each upgrade request the client makes, with how it was answered.
      const attempt = { opened: false, failed: false };
      attempts.push(attempt);
      this.addEventListener("open", () => {
        attempt.opened = true;
      });
      this.addEventListener("error", () => {
        attempt.failed = true;
      });
      // Added before the official client sets its own handler, so it runs first.
      this.addEventListener("message", (event) => {
        const data: unknown = event.data;
        let message: Omit<UnreadableMessage, "after"> | undefined;
        if (typeof data !== "string") {
          // The official client asks for binary messages as an `ArrayBuffer`.
          const size = data instanceof ArrayBuffer ? `${data.byteLength} bytes` : "a blob";
          message = { kind: "binary", detail: size };
        } else {
          try {
            asFrame(JSON.parse(data));
          } catch {
            message = { kind: "text", detail: data.slice(0, 200) };
          }
        }
        if (!message) return;
        unread.push({ ...message, after: received.length });
        event.stopImmediatePropagation();
      });
    }

    override send(data: Parameters<WebSocket["send"]>[0]): void {
      if (typeof data === "string") {
        try {
          sent.push(asFrame(JSON.parse(data)));
        } catch {
          // Not a frame of wire format version 2: nothing to record.
        }
      }
      super.send(data);
    }
  }

  const socket = new Socket(options.url, {
    transport: Observed,
    heartbeatIntervalMs: options.heartbeatIntervalMs ?? 15_000,
    reconnectAfterMs: options.reconnectAfterMs ?? releasedReconnectAfterMs,
    rejoinAfterMs: options.rejoinAfterMs ?? releasedRejoinAfterMs,
    ...(options.credential.authToken !== undefined
      ? { authToken: options.credential.authToken }
      : { params: () => params }),
  });
  socket.onOpen(() => {
    opens += 1;
  });
  socket.onClose((event: { code?: unknown } | undefined) => {
    const code = typeof event?.code === "number" ? event.code : null;
    closes.push({ code });
    if (!asking) notAsked.push(code);
  });
  socket.onError(() => {
    errors += 1;
  });
  socket.onMessage((message) => {
    // A connection that the server ended has its whole transcript. What comes on a later
    // connection, which the client made by itself, is kept apart.
    (notAsked.length > 0 ? later : received).push(decodedFrame(message));
  });

  return {
    url: () => socket.endPointURL(),
    connect: () => socket.connect(),
    isConnected: () => socket.isConnected(),
    channel: (topic, payload) => {
      const channel: OfficialChannel = socket.channel(topic, payload);
      channels.push(channel);
      return channel;
    },
    reconnect: (next) => {
      if (next?.params) params = next.params;
      asking = true;
      socket.disconnect(() => {
        asking = false;
        socket.connect();
      });
    },
    opens: () => opens,
    attempts: () => attempts.map((attempt) => ({ ...attempt })),
    closes: () => [...closes],
    errors: () => errors,
    frames: () => [...received],
    framesAfterEnd: () => [...later],
    unreadable: () => [...unread],
    ended: () =>
      notAsked.length === 0
        ? undefined
        : { by: notAsked[0] === 1006 ? "network" : "server", code: notAsked[0], reason: "" },
    sent: () => [...sent],
    stop: () => {
      asking = true;
      socket.disconnect();
      // With the connection gone, a leave closes the channel on this side
      // only, and that stops the channel's own rejoin timer.
      for (const channel of channels) {
        try {
          if (channel.state !== "closed") channel.leave();
        } catch {
          // The channel was never joined: it has no timer to stop.
        }
      }
    },
  };
}
