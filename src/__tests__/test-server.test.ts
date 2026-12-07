import { request } from "node:http";
import { connect } from "node:net";
import { afterEach, describe, expect, it, vi } from "vitest";
import { startTestServer, type TestServer } from "./support/test-server.js";
import { withAndWithout } from "./support/with-and-without.js";

let server: TestServer | undefined;

afterEach(async () => {
  await server?.stop();
  server = undefined;
});

interface Ended {
  opened: boolean;
  code: number;
  protocol: string;
}

/** Opens a built-in WebSocket and resolves when it has closed. */
function untilClosed(url: string, protocols?: string[], onOpen?: (socket: WebSocket) => void) {
  return new Promise<Ended>((resolve) => {
    const socket = new WebSocket(url, protocols);
    let opened = false;
    let protocol = "";
    socket.addEventListener("open", () => {
      opened = true;
      protocol = socket.protocol;
      onOpen?.(socket);
    });
    socket.addEventListener("close", (event) => resolve({ opened, code: event.code, protocol }));
  });
}

/**
 * Opens a built-in WebSocket that the server must not let in, and says whether it opened.
 * A runtime reports a connection that is not made in its own way: Node 24 raises an error
 * and then a close; Node 22 raises the error alone, and its websocket stays "connecting".
 * So the first of the three events decides, and no test waits for one of them by name.
 */
function untilNotLetIn(url: string): Promise<{ opened: boolean }> {
  return new Promise((resolve) => {
    const socket = new WebSocket(url);
    socket.addEventListener("open", () => {
      resolve({ opened: true });
      socket.close();
    });
    socket.addEventListener("error", () => resolve({ opened: false }));
    socket.addEventListener("close", () => resolve({ opened: false }));
  });
}

/** Makes a TCP connection to the server's port, and says how the attempt ended. */
function tcpConnect(url: string): Promise<string> {
  return new Promise((resolve) => {
    const socket = connect(Number(new URL(url).port), "127.0.0.1");
    socket.on("connect", () => {
      resolve("connected");
      socket.destroy();
    });
    socket.on("error", (error: NodeJS.ErrnoException) => resolve(error.code ?? "failed"));
  });
}

/** Sends an upgrade request by hand, to read an answer that is not an upgrade. */
function refusal(url: string) {
  return new Promise<{ status: number; header: string | undefined; body: string }>(
    (resolve, reject) => {
      const target = new URL(url);
      target.protocol = "http:";
      const upgrade = request(target, {
        headers: {
          Connection: "Upgrade",
          Upgrade: "websocket",
          "Sec-WebSocket-Version": "13",
          "Sec-WebSocket-Key": "dGhlIHNhbXBsZSBub25jZQ==",
        },
      });
      upgrade.on("response", (response) => {
        const chunks: Buffer[] = [];
        response.on("data", (chunk: Buffer) => chunks.push(chunk));
        response.on("end", () =>
          resolve({
            status: response.statusCode ?? 0,
            header: response.headers["retry-after"],
            body: Buffer.concat(chunks).toString("utf8"),
          }),
        );
      });
      upgrade.on("upgrade", () => reject(new Error("The server accepted the upgrade.")));
      upgrade.on("error", reject);
      upgrade.end();
    },
  );
}

describe("the scriptable websocket server", () => {
  it("listens on the loopback address at a port the system picks", async () => {
    server = await startTestServer();
    expect(server.url).toMatch(/^ws:\/\/127\.0\.0\.1:[1-9][0-9]*$/);
  });

  it("accepts an upgrade by default and records the request", async () => {
    server = await startTestServer({ onText: (connection) => connection.close(1000) });
    const ended = await untilClosed(
      `${server.url}/socket/websocket?vsn=2.0.0`,
      undefined,
      (socket) => socket.send("bye"),
    );
    expect(ended.opened).toBe(true);
    expect(ended.code).toBe(1000);
    expect(server.requests).toHaveLength(1);
    expect(server.requests[0].url).toBe("/socket/websocket?vsn=2.0.0");
  });

  it("refuses an upgrade with a status, a header and a body", async () => {
    server = await startTestServer({
      onUpgrade: () => ({
        accept: false,
        status: 503,
        headers: { "Retry-After": "1" },
        body: '{"error":"busy"}',
      }),
    });
    // What the server sent is read from the answer itself, by a request made by hand.
    const busy = { status: 503, header: "1", body: '{"error":"busy"}' };
    expect(await refusal(`${server.url}/socket/websocket`)).toEqual(busy);
    // A websocket client is not let in, whichever event its runtime raises for that.
    expect(await untilNotLetIn(`${server.url}/socket/websocket`)).toEqual({ opened: false });
    // And the server refuses every time, not once.
    expect(await refusal(`${server.url}/socket/websocket`)).toEqual(busy);
    expect(server.requests).toHaveLength(3);
  });

  it("refuses with an empty body when none is given", async () => {
    server = await startTestServer({ onUpgrade: () => ({ accept: false, status: 403 }) });
    expect(await refusal(`${server.url}/x`)).toEqual({ status: 403, header: undefined, body: "" });
  });

  it("answers with the subprotocol the behaviour chooses", async () => {
    server = await startTestServer({
      onUpgrade: () => ({ accept: true, protocol: "phoenix" }),
      onText: (connection) => connection.close(1000),
    });
    const ended = await untilClosed(server.url, ["phoenix", "other"], (socket) => socket.send("x"));
    expect(ended.protocol).toBe("phoenix");
  });

  it("hands every text frame to the behaviour, with the request of its connection", async () => {
    const seen: string[] = [];
    server = await startTestServer({
      onText: (connection, text) => {
        seen.push(`${connection.request.url} ${text}`);
        connection.send(text.toUpperCase());
      },
    });
    const echoed = await new Promise<string>((resolve) => {
      const socket = new WebSocket(`${server?.url}/a`);
      socket.addEventListener("open", () => socket.send("hello"));
      socket.addEventListener("message", (event) => {
        resolve(String(event.data));
        socket.close();
      });
    });
    expect(echoed).toBe("HELLO");
    expect(seen).toEqual(["/a hello"]);
  });

  it("closes every connection with the code it is given", async () => {
    server = await startTestServer();
    const running = server;
    const ended = await untilClosed(running.url, undefined, () => running.closeAll(1012));
    expect(ended.code).toBe(1012);
  });

  it("ends a connection with no close frame", async () => {
    server = await startTestServer({ onText: (connection) => connection.terminate() });
    const ended = await untilClosed(server.url, undefined, (socket) => socket.send("x"));
    expect(ended.code).toBe(1006);
  });

  it("stops with a connection still open, and then accepts nothing", async () => {
    server = await startTestServer();
    const running = server;
    let stopped: Promise<void> | undefined;
    const ended = await untilClosed(running.url, undefined, () => {
      stopped = running.stop();
    });
    await stopped;
    expect(ended.opened).toBe(true);
    // After the stop nothing listens: a new TCP connection is refused, on every runtime.
    expect(await tcpConnect(running.url)).toBe("ECONNREFUSED");
    // And a websocket client is not let in, whichever event its runtime raises for that.
    expect(await untilNotLetIn(running.url)).toEqual({ opened: false });
    expect(running.requests).toHaveLength(1);
    await running.stop();
  });

  it("tells the behaviour how a connection ended", async () => {
    const codes: number[] = [];
    server = await startTestServer({ onClose: (_connection, code) => codes.push(code) });
    await untilClosed(server.url, undefined, (socket) => socket.close(1000));
    await vi.waitFor(() => expect(codes).toEqual([1000]));
  });

  it("closes with a frame that carries no code", async () => {
    server = await startTestServer({ onText: (connection) => connection.close() });
    const ended = await untilClosed(server.url, undefined, (socket) => socket.send("x"));
    expect(ended.code).toBe(1005);
  });

  // The frames are read as bytes, by a request made by hand: a websocket client puts a
  // message together, and so cannot tell several frames from one. The twin sends the same
  // text as one frame.
  withAndWithout("sends one message as several frames", {
    // A text frame that is not final, a continuation, and a final continuation.
    with: [
      [0x01, "one "],
      [0x00, "two "],
      [0x80, "three"],
    ],
    without: [[0x81, "one two three"]],
    see: async (stimulus) => {
      server = await startTestServer({
        onOpen: (connection) => {
          if (stimulus) connection.sendFragments(["one ", "two ", "three"]);
          else connection.send("one two three");
        },
      });
      const target = new URL(`${server.url}/a`);
      target.protocol = "http:";
      const bytes = await new Promise<Buffer>((resolve, reject) => {
        const upgrade = request(target, {
          headers: {
            Connection: "Upgrade",
            Upgrade: "websocket",
            "Sec-WebSocket-Version": "13",
            "Sec-WebSocket-Key": "dGhlIHNhbXBsZSBub25jZQ==",
          },
        });
        upgrade.on("upgrade", (_response, socket, head) => {
          // The bytes may come with the answer to the upgrade request, or after it.
          const chunks: Buffer[] = [head];
          socket.on("data", (chunk: Buffer) => chunks.push(chunk));
          setTimeout(() => {
            resolve(Buffer.concat(chunks));
            socket.destroy();
          }, 100);
        });
        upgrade.on("error", reject);
        upgrade.end();
      });
      // Each frame here is short: one byte of flags and opcode, one of length, the text.
      const frames: [number, string][] = [];
      for (let at = 0; at + 2 <= bytes.length; at += 2 + bytes[at + 1])
        frames.push([bytes[at], bytes.subarray(at + 2, at + 2 + bytes[at + 1]).toString("utf8")]);
      return frames;
    },
  });

  it("sends a ping and sees its pong", async () => {
    let ponged = false;
    server = await startTestServer({
      onText: (connection) => {
        void connection.ping().then(() => {
          ponged = true;
          connection.close(1000);
        });
      },
    });
    await untilClosed(server.url, undefined, (socket) => socket.send("x"));
    expect(ponged).toBe(true);
  });

  it("sends one binary frame", async () => {
    server = await startTestServer({
      onText: (connection) => connection.sendBinary(new Uint8Array([1, 2, 3, 254])),
    });
    const received = await new Promise<unknown>((resolve) => {
      const socket = new WebSocket(`${server?.url}/a`);
      socket.binaryType = "arraybuffer";
      socket.addEventListener("open", () => socket.send("go"));
      socket.addEventListener("message", (event) => {
        resolve(event.data);
        socket.close();
      });
    });
    expect(received).toBeInstanceOf(ArrayBuffer);
    expect([...new Uint8Array(received as ArrayBuffer)]).toEqual([1, 2, 3, 254]);
  });

  it("sends one text frame to every open connection", async () => {
    server = await startTestServer();
    const running = server;
    const listen = (): { opened: Promise<void>; text: Promise<string> } => {
      const socket = new WebSocket(`${running.url}/a`);
      return {
        opened: new Promise((resolve) => socket.addEventListener("open", () => resolve())),
        text: new Promise((resolve) =>
          socket.addEventListener("message", (event) => {
            resolve(String(event.data));
            socket.close();
          }),
        ),
      };
    };
    const first = listen();
    const second = listen();
    await Promise.all([first.opened, second.opened]);
    running.sendAll("to all");
    expect(await Promise.all([first.text, second.text])).toEqual(["to all", "to all"]);
  });

  it("tells the behaviour that a connection was accepted, before any frame of it", async () => {
    server = await startTestServer({ onOpen: (connection) => connection.send("hello") });
    const first = await new Promise<string>((resolve) => {
      const socket = new WebSocket(`${server?.url}/a`);
      socket.addEventListener("message", (event) => {
        resolve(String(event.data));
        socket.close();
      });
    });
    expect(first).toBe("hello");
  });

  it("holds an upgrade request that it is told never to answer", async () => {
    server = await startTestServer({ onUpgrade: () => ({ accept: "never" }) });
    const target = new URL(`${server.url}/a`);
    target.protocol = "http:";
    const answered = await new Promise<string>((resolve) => {
      const upgrade = request(target, {
        headers: {
          Connection: "Upgrade",
          Upgrade: "websocket",
          "Sec-WebSocket-Version": "13",
          "Sec-WebSocket-Key": "dGhlIHNhbXBsZSBub25jZQ==",
        },
      });
      upgrade.on("upgrade", () => resolve("accepted"));
      upgrade.on("response", () => resolve("refused"));
      upgrade.on("error", () => resolve("failed"));
      upgrade.end();
      setTimeout(() => {
        resolve("nothing in 200 ms");
        upgrade.destroy();
      }, 200);
    });
    expect(answered).toBe("nothing in 200 ms");
    expect(server.requests).toHaveLength(1);
  });

  it("writes bytes as they are, also after a close frame", async () => {
    // A close frame with 1000, then one text frame "late", written as bytes.
    const late = Buffer.from([0x81, 0x04, 0x6c, 0x61, 0x74, 0x65]);
    server = await startTestServer({
      onOpen: (connection) => {
        connection.close(1000);
        connection.writeRaw(late);
      },
    });
    const target = new URL(`${server.url}/a`);
    target.protocol = "http:";
    const received = await new Promise<string>((resolve, reject) => {
      const upgrade = request(target, {
        headers: {
          Connection: "Upgrade",
          Upgrade: "websocket",
          "Sec-WebSocket-Version": "13",
          "Sec-WebSocket-Key": "dGhlIHNhbXBsZSBub25jZQ==",
        },
      });
      upgrade.on("upgrade", (_response, socket, head) => {
        // The bytes may come with the answer to the upgrade request, or after it.
        const chunks: Buffer[] = [];
        const take = (chunk: Buffer): void => {
          chunks.push(chunk);
          if (Buffer.concat(chunks).length < 4 + late.length) return;
          resolve(Buffer.concat(chunks).toString("hex"));
          socket.destroy();
        };
        socket.on("data", take);
        socket.on("close", () => resolve(Buffer.concat(chunks).toString("hex")));
        take(head);
      });
      upgrade.on("error", reject);
      upgrade.end();
    });
    expect(received).toBe(`880203e8${late.toString("hex")}`);
  });
});
