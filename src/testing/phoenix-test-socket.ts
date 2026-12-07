import { createHash, randomBytes } from "node:crypto";
import { request, type ClientRequest, type IncomingHttpHeaders } from "node:http";
import { request as secureRequest } from "node:https";
import type { Socket } from "node:net";
import { asFrame, type Frame } from "../frame.js";

export { asFrame, type Frame };

const websocketGuid = "258EAFA5-E914-47DA-95CA-C5AB0DC85B11";

/** A payload a test sends: any JSON object. */
export type SentPayload = Record<string, unknown>;

/** A payload a test receives: any JSON object. A caller narrows it with the class's type parameter. */
export type ReceivedPayload = Record<string, unknown>;

/** What a test may set when it opens a socket. */
export interface PhoenixTestSocketOptions {
  /** Parses the text of each incoming frame. Default: `JSON.parse`. */
  readonly parse?: (text: string) => unknown;
  /** The wire version sent in the query string. Default `"2.0.0"`. `null` sends none. */
  readonly vsn?: string | null;
  /** How long `join` and `push` wait for their reply. Default 15000, as before the move. */
  readonly replyTimeoutMs?: number;
  /**
   * How long the upgrade request may stay unanswered. After it the socket counts as not
   * opened: `opened()` resolves `false`, and `join` and `push` reject. Default 15000.
   */
  readonly openTimeoutMs?: number;
}

/** Something the server sent that is not a frame of wire format version 2. */
export interface UnreadableMessage {
  /**
   * `text`: a text message that is not a frame. `binary`: a binary message.
   * `protocol`: bytes that break the websocket protocol (RFC 6455).
   */
  readonly kind: "text" | "binary" | "protocol";
  /** The text (its first 200 characters), the size of the binary message, or what was wrong. */
  readonly detail: string;
  /** How many frames the socket had received before it. */
  readonly after: number;
}

/** How long this side waits for the server to end the connection after a close frame. */
const closeWaitMs = 1_000;

/** How the upgrade request was answered. */
export type Handshake =
  | { readonly accepted: true; readonly status: 101; readonly headers: IncomingHttpHeaders }
  | {
      readonly accepted: false;
      /** `null` when the connection failed before any answer. */
      readonly status: number | null;
      readonly headers: IncomingHttpHeaders;
      readonly body: string;
    };

/** How the socket ended. */
export interface SocketClose {
  /** `server`: a close frame came. `network`: the connection ended with none. `test`: this side ended it. */
  readonly by: "server" | "network" | "test";
  /** The code of the close frame; `null` when there was no frame or it carried no code. */
  readonly code: number | null;
  /** The reason of the close frame; empty when there was none. */
  readonly reason: string;
}

/** A promise with its resolver, for a result that arrives once. */
function once<T>(): { readonly result: Promise<T>; readonly settle: (value: T) => void } {
  let settle: (value: T) => void = () => undefined;
  const result = new Promise<T>((resolve) => {
    settle = resolve;
  });
  return { result, settle };
}

/** Reads one JSON object as the payload type the caller named. */
function asReceived<P extends ReceivedPayload>(payload: Record<string, unknown>): P {
  return payload as P;
}

/**
 * Retains real Phoenix frames from a real gateway socket, with no stand-in for
 * channel networking. The socket is a raw HTTP upgrade, so `cut()` can destroy
 * the TCP connection without a close frame.
 */
export class PhoenixTestSocket<P extends ReceivedPayload = ReceivedPayload> {
  private socket: Socket | undefined;
  private buffer: Buffer = Buffer.alloc(0);
  private fragments: Buffer[] = [];
  private readonly retained: Frame[] = [];
  private readonly handlers: {
    topic: string;
    event: string;
    handler: (payload: P) => void;
  }[] = [];
  private readonly waiters: {
    match: (frame: Frame) => boolean;
    resolve: (frame: Frame) => void;
    reject: (error: Error) => void;
  }[] = [];
  private readonly joinRefs = new Map<string, string>();
  private readonly openedResult: Promise<boolean>;
  private readonly handshakeResult = once<Handshake>();
  private readonly closedResult = once<SocketClose>();
  private readonly parse: (text: string) => unknown;
  private readonly replyTimeoutMs: number;
  private ref = 0;
  private failure: Error | undefined;
  private readonly upgrade: ClientRequest;
  private readonly openTimer: NodeJS.Timeout;
  private stopped = false;
  private sawBytesAfterClose = false;
  private finished: SocketClose | undefined;
  private readonly unread: UnreadableMessage[] = [];
  /** The opcode of the message whose fragments are arriving; `undefined` between messages. */
  private fragmentOf: number | undefined;

  /**
   * Opens the socket at `url` (the socket path with `/websocket` after it)
   * with `query` as its query parameters and the optional WebSocket
   * sub-protocols `protocols`.
   */
  constructor(
    url: string,
    query: Record<string, string>,
    protocols?: string[],
    options: PhoenixTestSocketOptions = {},
  ) {
    this.parse = options.parse ?? JSON.parse;
    this.replyTimeoutMs = options.replyTimeoutMs ?? 15_000;
    const vsn = options.vsn === undefined ? "2.0.0" : options.vsn;
    const target = new URL(url);
    // Node's http and https modules refuse the ws: and wss: schemes, so the
    // upgrade request goes out on the matching http: or https: scheme.
    if (target.protocol === "ws:") target.protocol = "http:";
    else if (target.protocol === "wss:") target.protocol = "https:";
    if (vsn !== null) target.searchParams.set("vsn", vsn);
    for (const [name, value] of Object.entries(query)) target.searchParams.set(name, value);
    const key = randomBytes(16).toString("base64");
    const send = target.protocol === "https:" ? secureRequest : request;
    const openTimeoutMs = options.openTimeoutMs ?? 15_000;
    const upgrade = send(target, {
      headers: {
        Connection: "Upgrade",
        Upgrade: "websocket",
        "Sec-WebSocket-Version": "13",
        "Sec-WebSocket-Key": key,
        ...(protocols && protocols.length > 0
          ? { "Sec-WebSocket-Protocol": protocols.join(", ") }
          : {}),
      },
    });
    this.upgrade = upgrade;
    // An upgrade request that is never answered must not keep `opened`, `join` and `push`
    // waiting for ever. Ending the request makes it report an error, and that settles them.
    this.openTimer = setTimeout(() => {
      this.fail(new Error(`Gateway socket did not open within ${openTimeoutMs} ms.`));
      upgrade.destroy();
    }, openTimeoutMs);
    this.openedResult = new Promise<boolean>((resolve) => {
      upgrade.on("upgrade", (response, socket, head) => {
        clearTimeout(this.openTimer);
        if (this.stopped) {
          // The test ended the socket before the answer came: nothing may stay open.
          socket.destroy();
          this.handshakeResult.settle({ accepted: false, status: null, headers: {}, body: "" });
          resolve(false);
          return;
        }
        const accept = createHash("sha1")
          .update(key + websocketGuid)
          .digest("base64");
        if (response.headers["sec-websocket-accept"] !== accept) {
          socket.destroy();
          this.fail(new Error("Gateway socket handshake was not accepted."));
          this.handshakeResult.settle({
            accepted: false,
            status: response.statusCode ?? null,
            headers: response.headers,
            body: "",
          });
          this.finish({ by: "network", code: null, reason: "" });
          resolve(false);
          return;
        }
        this.socket = socket;
        socket.on("data", (chunk: Buffer) => this.receive(chunk));
        socket.on("error", () => this.fail(new Error("Gateway socket failed.")));
        socket.on("close", () => {
          this.fail(new Error("Gateway socket closed."));
          this.finish({ by: "network", code: null, reason: "" });
        });
        this.handshakeResult.settle({ accepted: true, status: 101, headers: response.headers });
        resolve(true);
        if (head.length > 0) this.receive(head);
      });
      upgrade.on("response", (response) => {
        clearTimeout(this.openTimer);
        const chunks: Buffer[] = [];
        const answered = (): void => {
          this.handshakeResult.settle({
            accepted: false,
            status: response.statusCode ?? null,
            headers: response.headers,
            body: Buffer.concat(chunks).toString("utf8"),
          });
          this.finish({ by: "network", code: null, reason: "" });
        };
        response.on("data", (chunk: Buffer) => chunks.push(chunk));
        response.on("end", answered);
        response.on("close", answered);
        this.fail(new Error(`Gateway socket refused: HTTP ${response.statusCode}.`));
        resolve(false);
      });
      upgrade.on("error", () => {
        clearTimeout(this.openTimer);
        this.fail(new Error("Gateway socket failed."));
        this.handshakeResult.settle({ accepted: false, status: null, headers: {}, body: "" });
        this.finish({ by: "network", code: null, reason: "" });
        resolve(false);
      });
      upgrade.end();
    });
  }

  /**
   * Everything the server sent that is not a frame of wire format version 2, in order: a text
   * message that is not a frame, a binary message, bytes that break the websocket protocol.
   * None of them is in `frames()`.
   */
  unreadable(): readonly UnreadableMessage[] {
    return [...this.unread];
  }

  /** Resolves `true` when the socket opened and `false` when it was refused or closed before a frame. */
  async opened(): Promise<boolean> {
    return this.openedResult;
  }

  /** Resolves when the upgrade request has been answered, accepted or not. */
  handshake(): Promise<Handshake> {
    return this.handshakeResult.result;
  }

  /** How the socket ended, or `undefined` while it has not ended. */
  ended(): SocketClose | undefined {
    return this.finished;
  }

  /** Resolves when the socket has ended, and says how. */
  closed(): Promise<SocketClose> {
    return this.closedResult.result;
  }

  /** Sends exactly this frame, with the caller's own references. */
  sendFrame(frame: Frame): void {
    this.send(Buffer.from(JSON.stringify(frame)));
  }

  /** Sends this text as one text frame, whatever it is. */
  sendText(text: string): void {
    this.send(Buffer.from(text, "utf8"));
  }

  /** Every frame received so far, in order. */
  frames(): readonly Frame[] {
    return [...this.retained];
  }

  /**
   * Joins `topic` and resolves with the `response` object of the join reply,
   * whatever its status: the channel's answer on success, `{ reason }` on a
   * refusal. It does not resolve with the whole `{ status, response }` reply.
   */
  async join(topic: string, payload: SentPayload): Promise<P> {
    const joinRef = String(++this.ref);
    this.joinRefs.set(topic, joinRef);
    const reply = await this.exchange(joinRef, topic, "phx_join", payload);
    const response: unknown = reply.response;
    return asReceived<P>(
      typeof response === "object" && response !== null && !Array.isArray(response)
        ? (response as Record<string, unknown>)
        : {},
    );
  }

  /**
   * Pushes `event` on `topic` and resolves with the whole `phx_reply` payload,
   * `{ status, response }`.
   */
  async push(topic: string, event: string, payload: SentPayload): Promise<P> {
    return this.exchange(this.joinRefs.get(topic) ?? null, topic, event, payload);
  }

  /** Calls `handler` with the payload of every `event` frame on `topic`. */
  on(topic: string, event: string, handler: (payload: P) => void): void {
    this.handlers.push({ topic, event, handler });
    for (const frame of this.retained)
      if (frame[2] === topic && frame[3] === event) handler(asReceived<P>(frame[4]));
  }

  /** Waits for a matching frame, retained or new, within `timeoutMs`. */
  waitFor(
    topic: string,
    event: string,
    predicate: (payload: P) => boolean,
    timeoutMs: number,
  ): Promise<P> {
    const match = (frame: Frame): boolean =>
      frame[2] === topic && frame[3] === event && predicate(asReceived<P>(frame[4]));
    const found = this.retained.find(match);
    if (found) return Promise.resolve(asReceived<P>(found[4]));
    if (this.failure) return Promise.reject(this.failure);
    return new Promise((resolve, reject) => {
      const timer = setTimeout(() => {
        const index = this.waiters.indexOf(waiter);
        if (index >= 0) this.waiters.splice(index, 1);
        reject(new Error(`Gateway frame timed out: ${topic} ${event}`));
      }, timeoutMs);
      const waiter = {
        match,
        resolve: (frame: Frame): void => {
          clearTimeout(timer);
          resolve(asReceived<P>(frame[4]));
        },
        reject: (error: Error): void => {
          clearTimeout(timer);
          reject(error);
        },
      };
      this.waiters.push(waiter);
    });
  }

  /** Returns the payloads of every `event` frame received on `topic`. */
  received(topic: string, event: string): P[] {
    return this.retained
      .filter((frame) => frame[2] === topic && frame[3] === event)
      .map((frame) => asReceived<P>(frame[4]));
  }

  /** Destroys the TCP socket without a close frame. */
  cut(): void {
    this.fail(new Error("Gateway socket cut."));
    this.finish({ by: "test", code: null, reason: "" });
    this.stop();
    this.socket?.destroy();
  }

  /**
   * Closes the socket and releases pending deadline handles. It sends a close frame and ends
   * the connection at once: it does not wait for the server's close frame.
   */
  close(): void {
    this.fail(new Error("Test socket stopped."));
    this.finish({ by: "test", code: null, reason: "" });
    this.stop();
    this.socket?.end(this.encode(0x8, Buffer.alloc(0)));
    this.socket?.destroy();
  }

  /** Ends an upgrade request that is not answered yet, so that no connection is left open. */
  private stop(): void {
    this.stopped = true;
    clearTimeout(this.openTimer);
    if (!this.socket) this.upgrade.destroy();
  }

  /** Keeps how the socket ended, the first time, and settles `closed()`. */
  private finish(close: SocketClose): void {
    this.finished ??= close;
    this.closedResult.settle(close);
  }

  private async exchange(
    joinRef: string | null,
    topic: string,
    event: string,
    payload: SentPayload,
  ): Promise<P> {
    if (!(await this.openedResult)) throw this.failure ?? new Error("Gateway socket is not open.");
    const ref = String(++this.ref);
    const reply = this.waitForReply(ref);
    try {
      this.send(Buffer.from(JSON.stringify([joinRef, ref, topic, event, payload])));
    } catch (error) {
      reply.catch(() => undefined);
      throw error;
    }
    return reply;
  }

  private waitForReply(ref: string): Promise<P> {
    const match = (frame: Frame): boolean => frame[3] === "phx_reply" && frame[1] === ref;
    if (this.failure) return Promise.reject(this.failure);
    return new Promise((resolve, reject) => {
      const timer = setTimeout(() => {
        const index = this.waiters.indexOf(waiter);
        if (index >= 0) this.waiters.splice(index, 1);
        reject(new Error(`Gateway reply timed out: ${ref}`));
      }, this.replyTimeoutMs);
      const waiter = {
        match,
        resolve: (frame: Frame): void => {
          clearTimeout(timer);
          resolve(asReceived<P>(frame[4]));
        },
        reject: (error: Error): void => {
          clearTimeout(timer);
          reject(error);
        },
      };
      this.waiters.push(waiter);
    });
  }

  private send(text: Buffer): void {
    if (!this.socket || this.socket.destroyed) throw new Error("Gateway socket is not open.");
    this.socket.write(this.encode(0x1, text));
  }

  /** Encodes one masked client frame, as RFC 6455 requires. */
  private encode(opcode: number, data: Buffer): Buffer {
    const mask = randomBytes(4);
    let header: Buffer;
    if (data.length < 126) {
      header = Buffer.from([0x80 | opcode, 0x80 | data.length]);
    } else if (data.length < 65_536) {
      header = Buffer.alloc(4);
      header[0] = 0x80 | opcode;
      header[1] = 0x80 | 126;
      header.writeUInt16BE(data.length, 2);
    } else {
      header = Buffer.alloc(10);
      header[0] = 0x80 | opcode;
      header[1] = 0x80 | 127;
      header.writeBigUInt64BE(BigInt(data.length), 2);
    }
    const masked = Buffer.alloc(data.length);
    for (let index = 0; index < data.length; index += 1)
      masked[index] = data[index] ^ mask[index % 4];
    return Buffer.concat([header, mask, masked]);
  }

  /**
   * RFC 6455, section 5.5.1: nothing follows a close frame. Bytes that do are kept as one
   * breach, whether they came with the close frame or in a later read.
   */
  private afterClose(bytes: number): void {
    if (bytes === 0 || this.sawBytesAfterClose) return;
    this.sawBytesAfterClose = true;
    this.unread.push({
      kind: "protocol",
      detail: "bytes after the close frame",
      after: this.retained.length,
    });
  }

  private receive(chunk: Buffer): void {
    if (this.finished !== undefined) {
      if (this.finished.by === "server") this.afterClose(chunk.length);
      return;
    }
    this.buffer = Buffer.concat([this.buffer, chunk]);
    for (;;) {
      if (this.buffer.length < 2) return;
      const fin = (this.buffer[0] & 0x80) !== 0;
      const opcode = this.buffer[0] & 0x0f;
      let length = this.buffer[1] & 0x7f;
      // RFC 6455, section 5.2: no extension is negotiated, so the reserved bits are 0 and
      // the opcode is one of the six the protocol defines.
      if ((this.buffer[0] & 0x70) !== 0) return this.breach("a frame with a reserved bit set");
      if (![0x0, 0x1, 0x2, 0x8, 0x9, 0xa].includes(opcode))
        return this.breach(`a frame with the unknown opcode ${opcode}`);
      // Section 5.1: a server must not mask a frame, and a client must close when one is.
      if ((this.buffer[1] & 0x80) !== 0) return this.breach("a masked frame");
      // Section 5.5: a control frame is not fragmented and carries 125 bytes at most.
      if (opcode >= 0x8 && (!fin || length > 125))
        return this.breach("a control frame that is fragmented or longer than 125 bytes");
      let offset = 2;
      if (length === 126) {
        if (this.buffer.length < 4) return;
        length = this.buffer.readUInt16BE(2);
        offset = 4;
      } else if (length === 127) {
        if (this.buffer.length < 10) return;
        length = Number(this.buffer.readBigUInt64BE(2));
        offset = 10;
      }
      if (this.buffer.length < offset + length) return;
      const data = this.buffer.subarray(offset, offset + length);
      this.buffer = this.buffer.subarray(offset + length);
      if (opcode === 0x9) {
        this.socket?.write(this.encode(0xa, Buffer.from(data)));
      } else if (opcode === 0x8) {
        // Section 5.5.1: a close frame has no body, or a code of two bytes and then a reason.
        if (data.length === 1) return this.breach("a close frame with a body of one byte");
        this.fail(new Error("Gateway socket closed."));
        this.finish({
          by: "server",
          code: data.length >= 2 ? data.readUInt16BE(0) : null,
          reason: data.length > 2 ? data.subarray(2).toString("utf8") : "",
        });
        // Section 5.5.1: a close frame is answered with a close frame, with the same code.
        // Section 7.1.1: the server ends the connection first; this side waits a moment for it.
        const socket = this.socket;
        if (socket && !socket.destroyed) {
          socket.end(this.encode(0x8, Buffer.from(data.subarray(0, 2))));
          const timer = setTimeout(() => socket.destroy(), closeWaitMs);
          socket.once("close", () => clearTimeout(timer));
        }
        this.afterClose(this.buffer.length);
        this.buffer = Buffer.alloc(0);
        return;
      } else if (opcode === 0xa) {
        // Section 5.5.3: a pong that nobody asked for is allowed, and needs no answer.
      } else {
        // Section 5.4: one message is finished before the next one starts.
        if (opcode === 0x0 && this.fragmentOf === undefined)
          return this.breach("a continuation frame with no message to continue");
        if (opcode !== 0x0 && this.fragmentOf !== undefined)
          return this.breach("a new message inside a fragmented one");
        this.fragmentOf ??= opcode;
        this.fragments.push(Buffer.from(data));
        if (fin) {
          const message = Buffer.concat(this.fragments);
          const binary = this.fragmentOf === 0x2;
          this.fragments = [];
          this.fragmentOf = undefined;
          if (binary)
            this.reject("binary", `${message.length} bytes`, "Gateway sent a binary frame.");
          else this.accept(message.toString("utf8"));
        }
      }
    }
  }

  private accept(text: string): void {
    let frame: Frame;
    try {
      frame = asFrame(this.parse(text));
    } catch {
      this.reject("text", text.slice(0, 200), "Gateway sent a malformed Phoenix frame.");
      return;
    }
    for (const entry of this.handlers)
      if (entry.topic === frame[2] && entry.event === frame[3])
        entry.handler(asReceived<P>(frame[4]));
    // Every wait that this frame answers is resolved, not only the first. The frame is
    // kept first, so that code that runs on a resolved wait sees it in `frames()`.
    const answered = this.waiters.filter((waiter) => waiter.match(frame));
    for (const waiter of answered) this.waiters.splice(this.waiters.indexOf(waiter), 1);
    this.retained.push(frame);
    for (const waiter of answered) waiter.resolve(frame);
  }

  /** Keeps a message that is not a frame, and fails every wait: the server is wrong. */
  private reject(kind: UnreadableMessage["kind"], detail: string, error: string): void {
    this.unread.push({ kind, detail, after: this.retained.length });
    this.fail(new Error(error));
  }

  /**
   * The server broke the websocket protocol. RFC 6455, section 7.1.7: this side fails the
   * connection. It sends a close frame with 1002 and ends the connection, because the bytes
   * that follow cannot be read as frames.
   */
  private breach(what: string): void {
    this.reject("protocol", what, `Gateway broke the websocket protocol: ${what}.`);
    this.finish({ by: "test", code: null, reason: "" });
    this.buffer = Buffer.alloc(0);
    const code = Buffer.alloc(2);
    code.writeUInt16BE(1002);
    this.socket?.end(this.encode(0x8, code));
    this.socket?.destroy();
  }

  private fail(error: Error): void {
    this.failure ??= error;
    this.waiters.splice(0).forEach((waiter) => waiter.reject(error));
  }
}
