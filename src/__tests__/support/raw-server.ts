import { createHash } from "node:crypto";
import { createServer } from "node:http";
import type { AddressInfo } from "node:net";
import type { Duplex } from "node:stream";

/*
 * A websocket server written by hand, on Node's own modules, for tests that need what no
 * library will send: a masked frame, a reserved bit, an unknown opcode, a late answer to the
 * upgrade request. It checks nothing and answers nothing by itself.
 */

/** One connection of the raw server. */
export interface RawConnection {
  /** Every frame the client sent so far: its opcode and its unmasked payload. */
  readonly seen: { readonly opcode: number; readonly data: Buffer }[];
  /** Whether the client has ended its sending side of the connection. */
  clientEnded: boolean;
  /**
   * Writes one frame as it is given, right or wrong.
   *
   * @param first - The first header byte: the final bit, the reserved bits and the opcode.
   * @param data - The payload, 65535 bytes at most.
   * @param mask - Whether to mask the payload, which a server must never do.
   */
  frame(first: number, data: Buffer, mask?: boolean): void;
  /** Writes one final, unmasked text frame. */
  text(text: string): void;
  /** Writes these bytes as they are, in one write: two frames in one write, for example. */
  write(bytes: Buffer): void;
}

/** What a test asks of the raw server. */
export interface RawServerOptions {
  /** How long the server waits before it answers an upgrade request. Default 0. */
  readonly answerAfterMs?: number;
  /**
   * Keeps this side of a connection open when the client has ended its own, so that the
   * server can still write after the client's close frame. Default false.
   */
  readonly holdsAfterClientEnd?: boolean;
  /** Called when the server has answered an upgrade request. */
  onOpen?(connection: RawConnection): void;
  /** Called for every frame a client sent. */
  onFrame?(connection: RawConnection, opcode: number, data: Buffer): void;
}

/** A running raw server. */
export interface RawServer {
  /** `ws://127.0.0.1:<port>` */
  readonly url: string;
  /** Every connection that asked for an upgrade, in order, open or not. */
  readonly connections: readonly RawConnection[];
  /** How many connections are still open. */
  open(): number;
  /** Ends every connection and stops listening. */
  stop(): Promise<void>;
}

const websocketGuid = "258EAFA5-E914-47DA-95CA-C5AB0DC85B11";
const maskKey = Buffer.from([1, 2, 3, 4]);

function masked(data: Buffer, key: Buffer): Buffer {
  return Buffer.from(data.map((byte, index) => byte ^ key[index % 4]));
}

/**
 * Starts a raw websocket server on the loopback address at a port the system picks.
 *
 * @param options - The delay of its answer, and what it does with a connection and a frame.
 * @returns The running server. The caller stops it.
 */
export async function startRawServer(options: RawServerOptions = {}): Promise<RawServer> {
  const sockets = new Set<Duplex>();
  const connections: RawConnection[] = [];
  const http = createServer();

  http.on("upgrade", (request, socket: Duplex) => {
    sockets.add(socket);
    socket.on("error", () => undefined);
    const connection: RawConnection = {
      seen: [],
      clientEnded: false,
      frame: (first, data, mask = false) => {
        const bit = mask ? 0x80 : 0;
        const head =
          data.length < 126
            ? [first, bit | data.length]
            : [first, bit | 126, data.length >> 8, data.length & 0xff];
        socket.write(
          Buffer.concat([
            Buffer.from(head),
            mask ? maskKey : Buffer.alloc(0),
            mask ? masked(data, maskKey) : data,
          ]),
        );
      },
      text: (text) => connection.frame(0x81, Buffer.from(text, "utf8")),
      write: (bytes) => socket.write(bytes),
    };
    connections.push(connection);
    // A server socket of node:http stays half open: end this side when the client has ended
    // its own, or the count of open connections never goes down.
    socket.on("end", () => {
      connection.clientEnded = true;
      if (!options.holdsAfterClientEnd) socket.end();
    });
    socket.on("close", () => sockets.delete(socket));

    // The socket must be read, or the end of the client's side is never seen.
    let buffer: Buffer = Buffer.alloc(0);
    socket.on("data", (chunk: Buffer) => {
      buffer = Buffer.concat([buffer, chunk]);
      for (;;) {
        if (buffer.length < 6) return;
        const opcode = buffer[0] & 0x0f;
        let length = buffer[1] & 0x7f;
        let offset = 2;
        if (length === 126) {
          if (buffer.length < 8) return;
          length = buffer.readUInt16BE(2);
          offset = 4;
        }
        if (buffer.length < offset + 4 + length) return;
        const key = buffer.subarray(offset, offset + 4);
        const data = masked(buffer.subarray(offset + 4, offset + 4 + length), key);
        buffer = buffer.subarray(offset + 4 + length);
        connection.seen.push({ opcode, data });
        options.onFrame?.(connection, opcode, data);
      }
    });

    const accept = createHash("sha1")
      .update(`${request.headers["sec-websocket-key"]}${websocketGuid}`)
      .digest("base64");
    setTimeout(() => {
      if (socket.destroyed) return;
      socket.write(
        [
          "HTTP/1.1 101 Switching Protocols",
          "Upgrade: websocket",
          "Connection: Upgrade",
          `Sec-WebSocket-Accept: ${accept}`,
          "",
          "",
        ].join("\r\n"),
      );
      options.onOpen?.(connection);
    }, options.answerAfterMs ?? 0);
  });

  await new Promise<void>((resolve) => http.listen(0, "127.0.0.1", () => resolve()));
  const { port } = http.address() as AddressInfo;
  return {
    url: `ws://127.0.0.1:${port}`,
    connections,
    open: () => sockets.size,
    stop: async () => {
      for (const socket of sockets) socket.destroy();
      await new Promise<void>((resolve) => http.close(() => resolve()));
    },
  };
}
