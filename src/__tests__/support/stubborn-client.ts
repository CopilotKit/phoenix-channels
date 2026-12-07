import { randomBytes } from "node:crypto";
import { connect, type Socket } from "node:net";

/*
 * A client that completes the upgrade and then answers nothing, not even a close frame, and
 * reads nothing: its socket is paused. For the tests of what the server does with a peer
 * that does not read and does not end the connection.
 */

/** A stubborn client: open, reading nothing, answering nothing. */
export interface StubbornClient {
  /** Resolves when the connection has ended. It reads, and drops, what is left, to see the end. */
  ended(): Promise<void>;
  /** Destroys the connection from this side. */
  destroy(): void;
}

/** One masked text frame, as a client must send it (RFC 6455, section 5.3). */
function maskedText(text: string): Buffer {
  const data = Buffer.from(text, "utf8");
  if (data.length > 125) throw new Error("The stubborn client sends short frames only.");
  const mask = randomBytes(4);
  const masked = Buffer.from(data.map((byte, index) => byte ^ mask[index % 4]));
  return Buffer.concat([Buffer.from([0x81, 0x80 | data.length]), mask, masked]);
}

/**
 * Opens a stubborn client at `url` (`ws://127.0.0.1:<port>/<path>/websocket`, wire version 2.0.0),
 * with the subprotocols `protocols`. After the 101 it sends the frames `send`, if any, and
 * then reads and answers nothing.
 */
export function openStubbornClient(
  url: string,
  protocols?: readonly string[],
  send: readonly string[] = [],
): Promise<StubbornClient> {
  const target = new URL(url);
  target.searchParams.set("vsn", "2.0.0");
  return new Promise((resolve, reject) => {
    const socket: Socket = connect(Number(target.port), target.hostname);
    const closed = new Promise<void>((settle) => socket.once("close", () => settle()));
    let head = Buffer.alloc(0);
    const timer = setTimeout(() => {
      socket.destroy();
      reject(new Error("The upgrade was not answered within 3000 ms."));
    }, 3000);
    socket.once("error", (error) => {
      clearTimeout(timer);
      reject(error);
    });
    socket.on("connect", () => {
      const lines = [
        `GET ${target.pathname}${target.search} HTTP/1.1`,
        `Host: ${target.host}`,
        "Connection: Upgrade",
        "Upgrade: websocket",
        "Sec-WebSocket-Version: 13",
        `Sec-WebSocket-Key: ${randomBytes(16).toString("base64")}`,
        ...(protocols && protocols.length > 0
          ? [`Sec-WebSocket-Protocol: ${protocols.join(", ")}`]
          : []),
      ];
      socket.write(`${lines.join("\r\n")}\r\n\r\n`);
    });
    const onData = (chunk: Buffer): void => {
      head = Buffer.concat([head, chunk]);
      const end = head.indexOf("\r\n\r\n");
      if (end < 0) return;
      socket.removeListener("data", onData);
      socket.pause();
      clearTimeout(timer);
      const statusLine = head.subarray(0, head.indexOf("\r\n")).toString("latin1");
      if (!/^HTTP\/1\.1 101 /.test(statusLine)) {
        socket.destroy();
        reject(new Error(`The upgrade was answered: ${statusLine}`));
        return;
      }
      socket.on("error", () => undefined);
      for (const text of send) socket.write(maskedText(text));
      resolve({
        ended: () => {
          socket.on("data", () => undefined);
          socket.resume();
          return closed;
        },
        destroy: () => socket.destroy(),
      });
    };
    socket.on("data", onData);
  });
}
