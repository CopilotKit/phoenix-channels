import type { Frame } from "../frame.js";
import type {
  ErrorContext,
  InboundMessage,
  JoinedTopic,
  JsonObject,
  SocketHandle,
  TopicCallbacks,
  TopicEnd,
} from "./types.js";

/*
 * Topic patterns, and one joined topic with its queue (rules Q1 to Q4 of the plan). A topic
 * takes one input at a time, in order: a message, a leave, or a task of the host. An input
 * that completes at once is handled at once; one that returns a promise holds the queue until
 * it settles.
 */

/** True when `topic` matches `pattern`: the same text, or the prefix before a final `*`. */
export function matchesPattern(pattern: string, topic: string): boolean {
  return pattern.endsWith("*") ? topic.startsWith(pattern.slice(0, -1)) : topic === pattern;
}

/** What a joined topic needs of its connection. */
export interface TopicHost {
  /** The socket path. */
  readonly path: string;
  /** Writes one frame on the connection. `false` when it no longer takes frames. */
  write(frame: Frame): boolean;
  /** Tells the host of the server of a failure of one of its callbacks. */
  report(error: unknown, where: ErrorContext): void;
  /** A callback of the host starts, and ends: the server counts them. */
  callbackStarted(): void;
  callbackEnded(): void;
  /** The topic has ended: the connection and the server forget it. */
  topicEnded(topic: Topic): void;
  /** The topic's queue is empty and nothing of it is running. */
  topicIdle(): void;
}

/** One input of a joined topic. */
export type TopicInput =
  | { readonly kind: "message"; readonly message: InboundMessage }
  | { readonly kind: "leave"; readonly ref: string | null }
  | { readonly kind: "task"; readonly task: () => void | Promise<void> };

function isThenable(value: unknown): value is PromiseLike<unknown> {
  return (
    (typeof value === "object" || typeof value === "function") &&
    value !== null &&
    typeof Reflect.get(value, "then") === "function"
  );
}

function isReply(value: unknown): value is { status: "ok" | "error"; response?: JsonObject } {
  if (typeof value !== "object" || value === null) return false;
  const status: unknown = Reflect.get(value, "status");
  const response: unknown = Reflect.get(value, "response");
  return (
    (status === "ok" || status === "error") &&
    (response === undefined ||
      (typeof response === "object" && response !== null && !Array.isArray(response)))
  );
}

/** A topic one socket has joined: the handle a join is handed, and the topic's queue. */
export class Topic implements JoinedTopic<unknown> {
  readonly signal: AbortSignal;
  private readonly controller = new AbortController();
  private callbacks: TopicCallbacks = {};
  private readonly queue: TopicInput[] = [];
  /** The ok reply has been written and the topic has not ended. */
  private live = false;
  private accepted = false;
  private ended = false;
  private running = false;
  /** How the topic ended before its join was decided. */
  private endedBeforeAccept: TopicEnd | undefined;

  constructor(
    readonly topic: string,
    readonly joinRef: string | null,
    readonly socket: SocketHandle<unknown>,
    private readonly host: TopicHost,
  ) {
    this.signal = this.controller.signal;
  }

  /** How many inputs wait in the queue. */
  get queued(): number {
    return this.queue.length;
  }

  /** True while an input waits or runs. */
  get busy(): boolean {
    return this.running || this.queue.length > 0;
  }

  push(event: string, payload: JsonObject = {}): boolean {
    if (!this.live) return false;
    return this.host.write([this.joinRef, null, this.topic, event, payload]);
  }

  reply(ref: string | null, status: "ok" | "error", response: JsonObject = {}): boolean {
    if (!this.live) return false;
    return this.host.write([this.joinRef, ref, this.topic, "phx_reply", { status, response }]);
  }

  /** Writes a frame as it is on this topic's socket, while the topic is live: a broadcast. */
  writeOnSocket(frame: Frame): boolean {
    if (!this.live) return false;
    return this.host.write(frame);
  }

  enqueue(task: () => void | Promise<void>): boolean {
    if (this.ended) return false;
    this.queue.push({ kind: "task", task });
    this.run();
    return true;
  }

  close(how: "close" | "error" = "close"): void {
    if (this.ended) return;
    if (this.live) this.writeEnd(how === "close" ? "phx_close" : "phx_error");
    this.end(
      how === "close"
        ? { why: "closed" }
        : { why: "failed", error: new Error("The host closed the topic with an error.") },
    );
  }

  /**
   * The join was accepted and its ok reply written: the topic is live, and what was enqueued
   * during the join runs. When the topic ended while its join was decided, its `terminate` is
   * called now, and `false` is returned.
   */
  accept(callbacks: TopicCallbacks | undefined): boolean {
    this.callbacks = callbacks ?? {};
    this.accepted = true;
    if (this.ended) {
      if (this.endedBeforeAccept) this.terminate(this.endedBeforeAccept);
      return false;
    }
    this.live = true;
    this.run();
    return true;
  }

  /** Puts a message or a leave of the client on the queue. */
  input(input: TopicInput): void {
    if (this.ended) return;
    this.queue.push(input);
    this.run();
  }

  /** Ends the topic: drops its queue, aborts its signal, and calls `terminate` once. */
  end(end: TopicEnd): void {
    if (this.ended) return;
    this.ended = true;
    this.live = false;
    this.queue.length = 0;
    this.controller.abort();
    this.host.topicEnded(this);
    if (this.accepted) this.terminate(end);
    else this.endedBeforeAccept = end;
  }

  /** `phx_error` has the payload of Phoenix 1.8.17 socket.ex, `encode_on_exit`. */
  private writeEnd(event: "phx_close" | "phx_error"): void {
    const payload = event === "phx_error" ? { reason: "channel_crash" } : {};
    this.host.write([this.joinRef, this.joinRef, this.topic, event, payload]);
  }

  /** Handles the inputs in order, while each completes at once; waits on one that does not. */
  private run(): void {
    if (this.running || !this.live) return;
    this.running = true;
    while (this.live && this.queue.length > 0) {
      const input = this.queue.shift();
      if (!input) break;
      const pending = this.handle(input);
      if (pending) {
        void pending.then(() => {
          this.running = false;
          this.run();
        });
        return;
      }
    }
    this.running = false;
    this.host.topicIdle();
  }

  /** Handles one input. Returns a promise, which never rejects, when it does not complete at once. */
  private handle(input: TopicInput): Promise<void> | undefined {
    if (input.kind === "leave") {
      this.host.write([
        this.joinRef,
        input.ref,
        this.topic,
        "phx_reply",
        { status: "ok", response: {} },
      ]);
      this.writeEnd("phx_close");
      this.end({ why: "left" });
      return undefined;
    }
    if (input.kind === "task")
      return this.call(
        "task",
        undefined,
        () => input.task(),
        () => undefined,
      );
    const { message } = input;
    const handleIn = this.callbacks.handleIn;
    if (!handleIn) {
      this.fail(
        new Error(`The topic has no handleIn for the event ${message.event}.`),
        "message",
        message.event,
      );
      return undefined;
    }
    return this.call(
      "message",
      message.event,
      () => handleIn.call(this.callbacks, message),
      (result) => this.answer(message, result),
    );
  }

  /** Calls one callback of the host, counted, and hands what it returned to `then`. */
  private call(
    during: "message" | "task",
    event: string | undefined,
    callback: () => unknown,
    then: (result: unknown) => void,
  ): Promise<void> | undefined {
    this.host.callbackStarted();
    let result: unknown;
    try {
      result = callback();
    } catch (error) {
      this.host.callbackEnded();
      this.fail(error, during, event);
      return undefined;
    }
    if (!isThenable(result)) {
      this.host.callbackEnded();
      then(result);
      return undefined;
    }
    return Promise.resolve(result).then(
      (value) => {
        this.host.callbackEnded();
        then(value);
      },
      (error: unknown) => {
        this.host.callbackEnded();
        this.fail(error, during, event);
      },
    );
  }

  /** Writes what `handleIn` returned, if the topic is still the joined one. */
  private answer(message: InboundMessage, result: unknown): void {
    if (result === undefined || !this.live) return;
    if (!isReply(result)) {
      this.fail(
        new TypeError("handleIn returned something that is not a reply."),
        "message",
        message.event,
      );
      return;
    }
    this.reply(message.ref, result.status, result.response ?? {});
  }

  /** A callback failed: `phx_error`, the topic ends, and the host is told. The socket stays open. */
  private fail(error: unknown, during: "message" | "task", event: string | undefined): void {
    this.host.report(error, {
      during,
      path: this.host.path,
      topic: this.topic,
      ...(event === undefined ? {} : { event }),
    });
    if (this.ended) return;
    if (this.live) this.writeEnd("phx_error");
    this.end({ why: "failed", error });
  }

  private terminate(end: TopicEnd): void {
    const terminate = this.callbacks.terminate;
    if (!terminate) return;
    const where: ErrorContext = { during: "terminate", path: this.host.path, topic: this.topic };
    this.host.callbackStarted();
    let result: unknown;
    try {
      result = terminate.call(this.callbacks, end);
    } catch (error) {
      this.host.callbackEnded();
      this.host.report(error, where);
      return;
    }
    if (!isThenable(result)) {
      this.host.callbackEnded();
      return;
    }
    Promise.resolve(result).then(
      () => this.host.callbackEnded(),
      (error: unknown) => {
        this.host.callbackEnded();
        this.host.report(error, where);
      },
    );
  }
}
