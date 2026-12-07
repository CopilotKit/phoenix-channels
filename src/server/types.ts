import type { IncomingHttpHeaders, IncomingMessage } from "node:http";
import type { Duplex } from "node:stream";

/** A JSON object: what a payload and a response are on the wire. */
export type JsonObject = Record<string, unknown>;

/** Anything that emits Node's `upgrade` event: a server of `node:http` or `node:https`. */
export interface UpgradeSource {
  /** Adds a listener for the upgrade requests the server receives. */
  on(
    event: "upgrade",
    listener: (request: IncomingMessage, socket: Duplex, head: Buffer) => void,
  ): unknown;
}

/** What the host is told of one upgrade request. */
export interface ConnectRequest {
  /** The socket path the request named, without `/websocket`. */
  readonly path: string;
  /** The token of the subprotocol header, decoded. `undefined` when there was none, or it could not be read. */
  readonly authToken: string | undefined;
  /** The parameters of the query string, `vsn` among them. */
  readonly params: URLSearchParams;
  /** The request's headers, as they came. */
  readonly headers: IncomingHttpHeaders;
  /** The peer's address, as the connection reports it. */
  readonly remoteAddress: string | undefined;
}

/** The answer to an upgrade request the host refuses. Left out: 403, no header, an empty body. */
export interface Refusal {
  /** 400 to 599. */
  readonly status?: number;
  /** Headers the answer carries, beside `Connection` and `Content-Length`. */
  readonly headers?: Readonly<Record<string, string>>;
  /** The body of the answer. */
  readonly body?: string;
}

/**
 * What `connect` decides. `assigns` is the value kept for the connection.
 *
 * `closeWith`: the upgrade completes, and the socket is closed at once with this code and
 * reason. It reads no frame and nothing is written before the close frame. It is counted by
 * `socketCount` until its connection ends; a client that does not end it is destroyed 1000 ms
 * after the close frame. A host that stops uses it to answer every request with a close, never
 * with a status. A code a close frame cannot carry, or a reason over 123 bytes of UTF-8, makes
 * the decision invalid: it is told to `onError` and answered 500.
 */
export type ConnectDecision<A> =
  | {
      readonly accept: true;
      readonly assigns: A;
      readonly closeWith?: { readonly code: number; readonly reason?: string };
    }
  | ({ readonly accept: false } & Refusal);

/** One socket path and everything the host decides for it. */
export interface SocketOptions<A> {
  /** For example `/socket`. The package serves `<path>/websocket`. */
  readonly path: string;
  /** The largest text frame this path takes, in bytes. A frame of exactly this size is taken. */
  readonly maxFrameBytes: number;
  /** A socket that sent nothing for this long is closed with 1002. Left out: never. */
  readonly idleTimeoutMs?: number;
  /** Parses the text of each incoming frame. Left out: `JSON.parse`. */
  readonly parse?: (text: string) => unknown;
  /** Decides every upgrade request of this path. It is always called, a planned stop included. */
  connect(request: ConnectRequest): ConnectDecision<A> | Promise<ConnectDecision<A>>;
  /** The topic patterns, tested in this order. The first that matches takes the join. */
  readonly topics: readonly TopicRoute<A>[];
}

/** One topic pattern: an exact topic, or a prefix that ends with `*`. */
export interface TopicRoute<A> {
  /** The exact topic, or a prefix followed by `*`. */
  readonly pattern: string;
  /** Decides a join. */
  join(request: JoinRequest<A>): JoinDecision | Promise<JoinDecision>;
}

/** What the host is told of one join. */
export interface JoinRequest<A> {
  /** The topic the client joins. */
  readonly topic: string;
  /** The payload of the join. */
  readonly payload: JsonObject;
  /** The connection the join came on. */
  readonly socket: SocketHandle<A>;
  /** The topic's handle. It is live once the join's ok reply is written (rule T4). */
  readonly joined: JoinedTopic<A>;
}

/** What `join` decides: accept, with an optional response and the topic's callbacks, or refuse. */
export type JoinDecision =
  | { readonly ok: true; readonly response?: JsonObject; readonly callbacks?: TopicCallbacks }
  | { readonly ok: false; readonly response: JsonObject };

/** What the host does for one joined topic. The host keeps the topic's state in its own closure. */
export interface TopicCallbacks {
  /** One message of the client. A returned reply is written; `undefined` writes nothing. */
  handleIn?(message: InboundMessage): Reply | undefined | Promise<Reply | undefined>;
  /** Called once when the topic has ended, whatever the reason. */
  terminate?(end: TopicEnd): void | Promise<void>;
}

/** One message of the client on a joined topic. */
export interface InboundMessage {
  /** The event of the message. */
  readonly event: string;
  /** The payload of the message. */
  readonly payload: JsonObject;
  /** The message's reference: what a later `reply` names. */
  readonly ref: string | null;
  /** The size of the text frame the message came in, in bytes. */
  readonly bytes: number;
}

/** A reply to one message. */
export interface Reply {
  /** The status of the reply. */
  readonly status: "ok" | "error";
  /** The response of the reply. Left out: `{}`. */
  readonly response?: JsonObject;
}

/** A topic that one socket has joined. */
export interface JoinedTopic<A> {
  /** The name of the topic. */
  readonly topic: string;
  /** The join reference the topic was joined with. */
  readonly joinRef: string | null;
  /** The connection that joined the topic. */
  readonly socket: SocketHandle<A>;
  /** Aborted when the topic ends, whatever the reason. */
  readonly signal: AbortSignal;
  /** Writes `[joinRef, null, topic, event, payload]`. `false`: the topic is not joined, so nothing was written. */
  push(event: string, payload?: JsonObject): boolean;
  /** Answers a message later: `[joinRef, ref, topic, "phx_reply", {status, response}]`. */
  reply(ref: string | null, status: "ok" | "error", response?: JsonObject): boolean;
  /** Puts work on this topic's queue, behind what is already there. `false`: the topic has ended. */
  enqueue(task: () => void | Promise<void>): boolean;
  /** Ends the topic from the server's side: `phx_close`, or `phx_error` so that the client joins again. */
  close(how?: "close" | "error"): void;
}

/** One connection. */
export interface SocketHandle<A> {
  /** Unique in the process. */
  readonly id: string;
  /** The socket path the connection came on. */
  readonly path: string;
  /** The value `connect` kept for the connection. */
  readonly assigns: A;
  /** The bytes handed to this socket and not yet written to the network. */
  readonly bufferedBytes: number;
  /** Closes this socket with a close frame. */
  close(code: number, reason?: string): void;
}

/** Why a topic ended. */
export type TopicEnd =
  /** The client left. */
  | { readonly why: "left" }
  /** The host called `close()`. */
  | { readonly why: "closed" }
  /** A callback failed, or the host called `close("error")`. */
  | { readonly why: "failed"; readonly error: unknown }
  /** The client joined the topic again. */
  | { readonly why: "replaced" }
  /** The connection ended. `local`: this server closed it. */
  | { readonly why: "socket"; readonly code: number; readonly local: boolean };

/** Where a host callback failed. */
export interface ErrorContext {
  /** The callback that failed. */
  readonly during: "connect" | "join" | "message" | "task" | "terminate";
  /** The socket path. */
  readonly path: string;
  /** The topic, when the callback belongs to one. */
  readonly topic?: string;
  /** The event of the message, when the callback handled one. */
  readonly event?: string;
}

/** A socket path, ready for a server. `defineSocket` makes it. */
export interface SocketDefinition {
  /** The socket path. */
  readonly path: string;
}

/** What a server is made from. */
export interface PhoenixServerOptions {
  /** The socket paths, each made by `defineSocket`. */
  readonly sockets: readonly SocketDefinition[];
  /** Told of every failure of a host callback. Left out: one line on `console.error`. */
  readonly onError?: (error: unknown, where: ErrorContext) => void;
}

/** How `closeAll` closes the sockets. */
export interface CloseAllOptions {
  /** The close code, for example 1012. */
  readonly code: number;
  /** The reason text of the close frame. */
  readonly reason?: string;
  /** How long a socket may go on answering what it had already received. Left out: 0. */
  readonly drainMs?: number;
  /** How long after its close frame a connection may stay before it is destroyed. Left out: 1000. */
  readonly forceAfterMs?: number;
}

/** What `closeAll` did. */
export interface CloseAllResult {
  /** How many sockets were closed. */
  readonly sockets: number;
  /** How many of them had to be destroyed because the client did not end the connection. */
  readonly forced: number;
}

/** A Phoenix Channels server. */
export interface PhoenixServer {
  /** Takes the upgrade requests of this server. Call it once for each server. */
  attach(source: UpgradeSource): void;
  /** Writes `[null, null, topic, event, payload]` to every socket that has joined `topic`. Returns how many. */
  broadcast(topic: string, event: string, payload?: JsonObject): number;
  /** The joined topics with this name, one for each socket that joined it. The same objects the joins were handed. */
  subscribers(topic: string): readonly JoinedTopic<unknown>[];
  /** How many sockets are open. */
  socketCount(): number;
  /** Closes every socket with one code, inside a bound. */
  closeAll(options: CloseAllOptions): Promise<CloseAllResult>;
  /** Resolves when no callback of the host is running: no join, no message, no task, no terminate. */
  settled(): Promise<void>;
}
