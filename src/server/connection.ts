import type { Frame } from "../frame.js";
import { matchesPattern, Topic, type TopicHost } from "./topic.js";
import type {
  ErrorContext,
  JoinDecision,
  JsonObject,
  SocketHandle,
  SocketOptions,
  TopicCallbacks,
  TopicEnd,
} from "./types.js";
import { decodeFrame, encodeFrame } from "./wire.js";

/*
 * One connection: what it reads (rules F), the topics it has joined (rules T and Q), and the
 * closes it makes (rules C). It writes every frame as one text frame.
 */

/** What a connection reads, as the websocket module hands it over. */
type RawData = Buffer | ArrayBuffer | Buffer[];

/**
 * The part of a websocket of the `ws` module a connection uses. The server hands one in; this
 * module does not import `ws` (only `server.ts` does).
 */
export interface OpenSocket {
  /** 1 while the socket is open. */
  readonly readyState: number;
  /** The bytes handed to the socket and not yet written to the network. */
  readonly bufferedAmount: number;
  /** Adds a listener for a message, a ping, a pong, a read error, or the end of the connection. */
  on(event: "message", listener: (data: RawData, isBinary: boolean) => void): unknown;
  on(event: "ping" | "pong", listener: (data: Buffer) => void): unknown;
  on(event: "error", listener: (error: Error) => void): unknown;
  on(event: "close", listener: (code: number, reason: Buffer) => void): unknown;
  /** Sends one message; `callback` is called when it has been written to the network. */
  send(
    data: string,
    options: { binary: boolean; compress: boolean },
    callback?: (error?: Error) => void,
  ): void;
  /** Sends a close frame. */
  close(code: number, reason: string): void;
  /** Destroys the connection at once. */
  terminate(): void;
  /** Stops reading from the network. */
  pause(): void;
  /** Reads from the network again. */
  resume(): void;
}

/** The `readyState` of an open websocket. */
const open = 1;

/** How long after its own close frame a connection may stay before it is destroyed. */
export const closeWaitMs = 1_000;

/** A topic that holds this many inputs stops its socket reading until it holds none. */
export const maxQueuedInputs = 1024;

/**
 * A socket that holds this many bytes it has not yet written (or two of its largest frames,
 * when that is more) stops reading until it holds fewer.
 */
export const minBufferedBytesLimit = 1024 * 1024;

/** What a connection needs of its server. */
export interface ConnectionHost {
  /** Tells the host of a failure of one of its callbacks. Never throws. */
  report(error: unknown, where: ErrorContext): void;
  /** The connection has ended: the server forgets it. */
  forget(connection: Connection): void;
  /** A callback of the host starts, and ends: the server counts them. */
  callbackStarted(): void;
  callbackEnded(): void;
  /** A topic's join was accepted and its ok reply written, and the topic has ended. */
  subscribe(topic: Topic): void;
  unsubscribe(topic: Topic): void;
}

/** What a planned stop closes each socket with. */
export interface StopOrder {
  /** The close code. */
  readonly code: number;
  /** The reason text of the close frame. */
  readonly reason: string;
  /** How long after its close frame a connection may stay before it is destroyed. */
  readonly forceAfterMs: number;
}

/** The close codes a close frame may carry (RFC 6455, section 7.4). */
export function isSendableCloseCode(code: number): boolean {
  return (
    Number.isInteger(code) &&
    ((code >= 1000 && code <= 1014 && code !== 1004 && code !== 1005 && code !== 1006) ||
      (code >= 3000 && code <= 4999))
  );
}

/** The code `ws` closes with for an error of the frame it reads. */
function codeOfReadError(error: unknown): number {
  const code: unknown =
    typeof error === "object" && error !== null ? Reflect.get(error, "code") : undefined;
  if (code === "WS_ERR_UNSUPPORTED_MESSAGE_LENGTH") return 1009;
  if (code === "WS_ERR_INVALID_UTF8") return 1007;
  return 1002;
}

function asBuffer(data: RawData): Buffer {
  if (Buffer.isBuffer(data)) return data;
  if (Array.isArray(data)) return Buffer.concat(data);
  return Buffer.from(data);
}

function isThenable(value: unknown): value is PromiseLike<unknown> {
  return (
    (typeof value === "object" || typeof value === "function") &&
    value !== null &&
    typeof Reflect.get(value, "then") === "function"
  );
}

/** What a join decided, checked; `crashed` for a join that failed or returned neither form. */
type Decided =
  | { readonly ok: true; readonly response: JsonObject; readonly callbacks?: TopicCallbacks }
  | { readonly ok: false; readonly response: JsonObject }
  | { readonly crashed: unknown };

function isObject(value: unknown): value is JsonObject {
  return typeof value === "object" && value !== null && !Array.isArray(value);
}

function checkJoin(decision: JoinDecision): Decided {
  const value: unknown = decision;
  if (isObject(value)) {
    const response: unknown = value.response;
    if (value.ok === true && (response === undefined || isObject(response)))
      return {
        ok: true,
        response: response ?? {},
        callbacks: decision.ok ? decision.callbacks : undefined,
      };
    if (value.ok === false && isObject(response)) return { ok: false, response };
  }
  return { crashed: new TypeError("join returned neither an acceptance nor a refusal.") };
}

const unmatchedTopic = { reason: "unmatched topic" };

/** `[joinRef, ref, topic, "phx_reply", {status, response}]`. */
export function reply(
  joinRef: string | null,
  ref: string | null,
  topic: string,
  status: "ok" | "error",
  response: JsonObject,
): Frame {
  return [joinRef, ref, topic, "phx_reply", { status, response }];
}

let lastId = 0;

/** One open websocket of one socket path. */
export class Connection implements TopicHost {
  readonly id = String(++lastId);
  readonly path: string;
  readonly handle: SocketHandle<unknown>;
  /** Resolves when the network connection has ended. */
  readonly ended: Promise<void>;
  /** True when this side destroyed the connection because the client did not end it. */
  forced = false;

  private readonly inbox: { readonly data: Buffer; readonly isBinary: boolean }[] = [];
  /** The topics this socket has joined, by name. */
  private readonly topics = new Map<string, Topic>();
  /** The topic whose join is being decided; the socket takes no frame meanwhile (rule T2). */
  private joining: Topic | undefined;
  private closing = false;
  /** True while the socket does not read from the network. */
  private readPaused = false;
  private readonly bufferedBytesLimit: number;
  /** The planned stop this socket is part of; `undefined` while there is none. */
  private stopping: StopOrder | undefined;
  private finished = false;
  /** The code of the close frame this side sent; `undefined` while it sent none. */
  private localCode: number | undefined;
  private idle: NodeJS.Timeout | undefined;
  private force: NodeJS.Timeout | undefined;
  private settleEnded: () => void = () => undefined;

  constructor(
    private readonly ws: OpenSocket,
    private readonly options: SocketOptions<unknown>,
    assigns: unknown,
    private readonly host: ConnectionHost,
  ) {
    this.path = options.path;
    this.bufferedBytesLimit = Math.max(minBufferedBytesLimit, 2 * options.maxFrameBytes);
    this.ended = new Promise((resolve) => {
      this.settleEnded = resolve;
    });
    this.handle = {
      id: this.id,
      path: options.path,
      assigns,
      get bufferedBytes(): number {
        return ws.bufferedAmount;
      },
      close: (code: number, reason?: string): void => {
        if (!isSendableCloseCode(code))
          throw new TypeError(`The close code ${String(code)} cannot be sent.`);
        this.close(code, reason);
      },
    };
    ws.on("message", (data, isBinary) => this.received(asBuffer(data), isBinary));
    ws.on("ping", () => this.armIdle());
    ws.on("pong", () => this.armIdle());
    // `ws` reports a frame it cannot take (one over the limit, for example) here, and closes
    // the socket itself with the matching code. Without a listener the process would end.
    ws.on("error", (error) => this.closedByReader(codeOfReadError(error)));
    ws.on("close", (code) => this.finish(code));
    this.armIdle();
  }

  /** Writes one frame. `false` when the socket no longer takes frames. */
  write(frame: Frame): boolean {
    if (this.closing || this.ws.readyState !== open) return false;
    const [joinRef, ref, topic, event, payload] = frame;
    this.ws.send(
      encodeFrame({ joinRef, ref, topic, event, payload }),
      { binary: false, compress: false },
      () => {
        if (this.readPaused) this.updateReading();
      },
    );
    if (this.ws.bufferedAmount >= this.bufferedBytesLimit) this.updateReading();
    return true;
  }

  report(error: unknown, where: ErrorContext): void {
    this.host.report(error, where);
  }

  callbackStarted(): void {
    this.host.callbackStarted();
  }

  callbackEnded(): void {
    this.host.callbackEnded();
  }

  topicEnded(topic: Topic): void {
    if (this.topics.get(topic.topic) === topic) this.topics.delete(topic.topic);
    this.host.unsubscribe(topic);
  }

  topicIdle(): void {
    this.updateReading();
    this.closeIfDrained();
  }

  /** True once the network connection has ended. */
  get isFinished(): boolean {
    return this.finished;
  }

  /**
   * A planned stop begins (section 2.6, point 1): from now on a frame that arrives is dropped.
   * What was already received goes on, and the socket is closed with the stop's code when it
   * has nothing left to answer (point 2).
   */
  beginStop(order: StopOrder): void {
    if (this.closing || this.stopping) return;
    this.stopping = order;
    this.closeIfDrained();
  }

  /** The stop's drain time is over: the socket is closed whatever it still holds (point 3). */
  closeForStop(): void {
    if (this.stopping)
      this.close(this.stopping.code, this.stopping.reason, this.stopping.forceAfterMs);
  }

  /** During a stop: closes the socket once no join is decided, no input waits and none runs. */
  private closeIfDrained(): void {
    if (!this.stopping || this.closing || this.joining || this.inbox.length > 0) return;
    for (const topic of this.topics.values()) if (topic.busy) return;
    this.closeForStop();
  }

  /** Closes the socket with a close frame, and destroys it if the client has not ended it in time. */
  close(code: number, reason = "", forceAfterMs = closeWaitMs): void {
    if (this.closing) return;
    this.startClosing(code);
    try {
      this.ws.close(code, reason);
    } catch {
      this.ws.terminate();
    }
    this.force = setTimeout(() => {
      if (this.finished) return;
      this.forced = true;
      this.ws.terminate();
    }, forceAfterMs);
  }

  /** `ws` closed the socket because of a frame it could not take. */
  private closedByReader(code: number): void {
    if (this.closing) return;
    this.startClosing(code);
    this.force = setTimeout(() => {
      if (!this.finished) this.ws.terminate();
    }, closeWaitMs);
  }

  /** This side closes: nothing more is read or written, and every topic ends (rule C5). */
  private startClosing(code: number): void {
    this.closing = true;
    this.localCode = code;
    clearTimeout(this.idle);
    this.inbox.length = 0;
    this.endTopics({ why: "socket", code, local: true });
  }

  private finish(code: number): void {
    if (this.finished) return;
    this.finished = true;
    this.closing = true;
    clearTimeout(this.idle);
    clearTimeout(this.force);
    this.inbox.length = 0;
    this.endTopics({
      why: "socket",
      code: this.localCode ?? code,
      local: this.localCode !== undefined,
    });
    this.host.forget(this);
    this.settleEnded();
  }

  /** Ends every topic, the one being joined included, and writes nothing for them. */
  private endTopics(end: TopicEnd): void {
    this.joining?.end(end);
    for (const topic of [...this.topics.values()]) topic.end(end);
  }

  private armIdle(): void {
    const limit = this.options.idleTimeoutMs;
    if (limit === undefined || this.closing) return;
    clearTimeout(this.idle);
    this.idle = setTimeout(() => this.close(1002), limit);
  }

  private received(data: Buffer, isBinary: boolean): void {
    this.armIdle();
    if (this.closing || this.stopping) return;
    this.inbox.push({ data, isBinary });
    this.pump();
    this.updateReading();
  }

  /**
   * Reads from the network only while no join is decided, no topic holds too many inputs, and
   * the bytes not yet written are below the limit. So a client that sends faster than its
   * topics handle, or does not read what it is answered, makes the server hold a bounded
   * amount for it: the rest of what it sends waits in the network.
   */
  private updateReading(): void {
    if (this.closing) return;
    const pause = this.joining !== undefined || this.holdsTooMuch();
    if (pause === this.readPaused) return;
    this.readPaused = pause;
    if (pause) this.ws.pause();
    else this.ws.resume();
  }

  private holdsTooMuch(): boolean {
    if (this.ws.bufferedAmount >= this.bufferedBytesLimit) return true;
    for (const topic of this.topics.values()) if (topic.queued >= maxQueuedInputs) return true;
    return false;
  }

  /** Handles what was read, one message at a time, in arrival order; waits while a join is decided. */
  private pump(): void {
    while (!this.closing && !this.joining && this.inbox.length > 0) {
      const next = this.inbox.shift();
      if (next) this.handleMessage(next.data, next.isBinary);
    }
  }

  private handleMessage(data: Buffer, isBinary: boolean): void {
    if (isBinary) return this.close(1011);
    const frame = decodeFrame(data.toString("utf8"), this.options.parse);
    if (!frame) return this.close(1011);
    const [joinRef, ref, topic, event, payload] = frame;
    if (topic === "phoenix" && event === "heartbeat") {
      this.write(reply(null, ref, "phoenix", "ok", {}));
      return;
    }
    if (event === "phx_join") return this.join(frame);
    const joined = this.topics.get(topic);
    if (!joined) {
      if (event === "phx_leave") this.write(reply(joinRef, ref, topic, "ok", {}));
      else this.write(reply(null, ref, topic, "error", unmatchedTopic));
      return;
    }
    // A message for an older join of the topic is dropped with no answer (rule T9).
    if (joinRef !== joined.joinRef) return;
    if (event === "phx_leave") joined.input({ kind: "leave", ref });
    else
      joined.input({
        kind: "message",
        message: { event, payload, ref, bytes: data.length },
      });
  }

  /** A join (rules T1 to T6). The socket takes no other frame until it is decided. */
  private join([joinRef, ref, topic, , payload]: Frame): void {
    const route = this.options.topics.find((candidate) => matchesPattern(candidate.pattern, topic));
    if (!route) {
      this.write(reply(null, ref, topic, "error", unmatchedTopic));
      return;
    }
    const old = this.topics.get(topic);
    old?.end({ why: "replaced" });
    const joined = new Topic(topic, joinRef, this.handle, this);
    this.joining = joined;
    this.updateReading();
    this.callbackStarted();
    const decide = (decided: Decided): void => {
      this.callbackEnded();
      this.decided(joined, ref, old, decided);
    };
    let outcome: JoinDecision | Promise<JoinDecision>;
    try {
      outcome = route.join({ topic, payload, socket: this.handle, joined });
    } catch (error) {
      decide({ crashed: error });
      return;
    }
    if (!isThenable(outcome)) {
      decide(checkJoin(outcome));
      return;
    }
    Promise.resolve(outcome).then(
      (decision) => decide(checkJoin(decision)),
      (error: unknown) => decide({ crashed: error }),
    );
  }

  /** Writes the answer to a join, then the close of the join it replaced, and reads on. */
  private decided(
    joined: Topic,
    ref: string | null,
    old: Topic | undefined,
    decided: Decided,
  ): void {
    this.joining = undefined;
    const { topic, joinRef } = joined;
    if ("crashed" in decided) {
      this.report(decided.crashed, { during: "join", path: this.path, topic });
      this.write(reply(joinRef, ref, topic, "error", { reason: "join crashed" }));
    } else if (!decided.ok) {
      this.write(reply(joinRef, ref, topic, "error", decided.response));
    } else if (this.closing) {
      // The connection ended while the join was decided: nothing is written, and the topic's
      // terminate is called now.
      joined.accept(decided.callbacks);
    } else {
      this.topics.set(topic, joined);
      this.write(reply(joinRef, ref, topic, "ok", decided.response));
      if (old) this.write([old.joinRef, old.joinRef, topic, "phx_close", {}]);
      this.host.subscribe(joined);
      joined.accept(decided.callbacks);
      return this.readOn();
    }
    if (old) this.write([old.joinRef, old.joinRef, topic, "phx_close", {}]);
    this.readOn();
  }

  private readOn(): void {
    if (this.closing) return;
    this.updateReading();
    this.pump();
    this.closeIfDrained();
  }
}
