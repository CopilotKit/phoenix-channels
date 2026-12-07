import { createServer, STATUS_CODES, type IncomingMessage } from "node:http";
import type { AddressInfo } from "node:net";
import type { Duplex } from "node:stream";
import { WebSocketServer, type WebSocket as ServerSocket } from "ws";

/** One accepted connection, as a behaviour sees it. */
export interface TestConnection {
  /** The upgrade request that opened the connection. */
  readonly request: IncomingMessage;
  /** Sends one text frame. */
  send(text: string): void;
  /** Sends one binary frame. */
  sendBinary(bytes: Uint8Array): void;
  /** Sends one text message as several frames: a text frame, then continuation frames. */
  sendFragments(parts: readonly string[]): void;
  /** Sends a ping and resolves when its pong has come. */
  ping(): Promise<void>;
  /** Closes the connection with a close frame. With no code, the frame carries none. */
  close(code?: number, reason?: string): void;
  /** Ends the connection with no close frame. */
  terminate(): void;
  /** Writes these bytes on the connection as they are, also after a close frame. */
  writeRaw(bytes: Uint8Array): void;
}

/** What a test server does. Everything left out has a default. */
export interface TestServerBehaviour {
  /** Decides the answer to an upgrade request. Default: accept. */
  onUpgrade?(
    request: IncomingMessage,
  ):
    | { accept: true; protocol?: string }
    | { accept: "never" }
    | { accept: false; status: number; headers?: Record<string, string>; body?: string };
  /** Called when a connection has been accepted, before any frame of it. */
  onOpen?(connection: TestConnection): void;
  /** Called for every text frame of an accepted connection. */
  onText?(connection: TestConnection, text: string): void;
  /** Called when an accepted connection has ended, with the close code this side saw. */
  onClose?(connection: TestConnection, code: number): void;
}

/** A websocket server that a test scripts. */
export interface TestServer {
  /** `ws://127.0.0.1:<port>` */
  readonly url: string;
  /** Every upgrade request seen, accepted or not. */
  readonly requests: readonly IncomingMessage[];
  /** Sends one text frame to every open connection. */
  sendAll(text: string): void;
  /** Stops taking new connections, and leaves the open ones alone. */
  stopListening(): void;
  /** Closes every open connection with this code. */
  closeAll(code: number): void;
  /** Ends every connection and stops listening. */
  stop(): Promise<void>;
}

/**
 * Starts a websocket server for a test, on the loopback address at a port the
 * system picks.
 *
 * @param behaviour - How the server answers upgrades and text frames.
 * @returns The running server. The caller stops it.
 */
export async function startTestServer(behaviour: TestServerBehaviour = {}): Promise<TestServer> {
  const requests: IncomingMessage[] = [];
  const rawSockets = new Set<Duplex>();
  const chosenProtocol = new WeakMap<IncomingMessage, string>();
  const sockets = new WebSocketServer({
    noServer: true,
    handleProtocols: (_offered, request) => chosenProtocol.get(request) ?? false,
  });
  const http = createServer((_request, response) => {
    response.statusCode = 404;
    response.end();
  });

  http.on("upgrade", (request: IncomingMessage, rawSocket: Duplex, head: Buffer) => {
    requests.push(request);
    rawSockets.add(rawSocket);
    rawSocket.on("close", () => rawSockets.delete(rawSocket));
    const decision = behaviour.onUpgrade?.(request) ?? { accept: true };
    // A server that never answers: the request is held, and nothing is written.
    if (decision.accept === "never") return;
    if (!decision.accept) {
      const body = Buffer.from(decision.body ?? "", "utf8");
      const lines = [
        `HTTP/1.1 ${decision.status} ${STATUS_CODES[decision.status] ?? "Refused"}`,
        "Connection: close",
        `Content-Length: ${body.length}`,
        ...Object.entries(decision.headers ?? {}).map(([name, value]) => `${name}: ${value}`),
      ];
      rawSocket.end(Buffer.concat([Buffer.from(`${lines.join("\r\n")}\r\n\r\n`, "latin1"), body]));
      return;
    }
    if (decision.protocol !== undefined) chosenProtocol.set(request, decision.protocol);
    sockets.handleUpgrade(request, rawSocket, head, (socket: ServerSocket) => {
      const connection: TestConnection = {
        request,
        send: (text) => socket.send(text),
        sendBinary: (bytes) => socket.send(bytes, { binary: true }),
        sendFragments: (parts) => {
          parts.forEach((part, index) => socket.send(part, { fin: index === parts.length - 1 }));
        },
        ping: () =>
          new Promise<void>((resolve) => {
            socket.once("pong", () => resolve());
            socket.ping();
          }),
        close: (code, reason) => socket.close(code, reason),
        terminate: () => socket.terminate(),
        writeRaw: (bytes) => rawSocket.write(bytes),
      };
      behaviour.onOpen?.(connection);
      // A test may end a connection in any way; an error here is the test's own doing.
      socket.on("error", () => undefined);
      socket.on("close", (code) => behaviour.onClose?.(connection, code));
      socket.on("message", (data, isBinary) => {
        if (!isBinary) behaviour.onText?.(connection, data.toString());
      });
    });
  });

  await new Promise<void>((resolve, reject) => {
    http.once("error", reject);
    http.listen(0, "127.0.0.1", () => resolve());
  });
  const { port } = http.address() as AddressInfo;
  let stopping: Promise<void> | undefined;

  return {
    url: `ws://127.0.0.1:${port}`,
    requests,
    sendAll: (text) => {
      for (const socket of sockets.clients) socket.send(text);
    },
    stopListening: () => {
      http.close();
    },
    closeAll: (code) => {
      for (const socket of sockets.clients) socket.close(code);
    },
    stop: () => {
      stopping ??= new Promise<void>((resolve) => {
        for (const socket of sockets.clients) socket.terminate();
        for (const rawSocket of rawSockets) rawSocket.destroy();
        sockets.close();
        http.close(() => resolve());
        http.closeAllConnections();
      });
      return stopping;
    },
  };
}
