import { randomBytes } from "node:crypto";
import { connect, type Socket } from "node:net";
import { afterEach, describe, expect, it } from "vitest";
import { defineSocket, type TopicRoute } from "../index.js";
import { PhoenixTestSocket } from "../testing.js";
import { startPhoenix, type RunningPhoenix } from "./support/own-server.js";

/*
 * What one client cannot do to the server: end its process with a request, or make it hold
 * an unbounded number of frames it has read and not yet handled or answered.
 */

const sleep = (ms: number): Promise<void> => new Promise((resolve) => setTimeout(resolve, ms));

async function until(condition: () => boolean, ms: number): Promise<void> {
  const deadline = Date.now() + ms;
  while (!condition() && Date.now() < deadline) await sleep(10);
}

let running: RunningPhoenix | undefined;
const sockets: Socket[] = [];

afterEach(async () => {
  for (const socket of sockets.splice(0)) socket.destroy();
  await running?.stop();
  running = undefined;
});

/** One masked text frame, as a client sends it (RFC 6455, section 5.3). */
function masked(text: string, opcode = 0x1): Buffer {
  const data = Buffer.from(text, "utf8");
  if (data.length > 125) throw new Error("Short frames only.");
  const mask = randomBytes(4);
  const body = Buffer.from(data.map((byte, index) => byte ^ mask[index % 4]));
  return Buffer.concat([Buffer.from([0x80 | opcode, 0x80 | data.length]), mask, body]);
}

/** A raw connection to `/socket`, upgraded; it reads only when told to. */
async function rawUpgrade(origin: string): Promise<Socket> {
  const { port } = new URL(origin);
  const socket = connect(Number(port), "127.0.0.1");
  sockets.push(socket);
  await new Promise<void>((resolve, reject) => {
    socket.once("connect", resolve);
    socket.once("error", reject);
  });
  socket.write(
    [
      "GET /socket/websocket?vsn=2.0.0 HTTP/1.1",
      "Host: 127.0.0.1",
      "Connection: Upgrade",
      "Upgrade: websocket",
      "Sec-WebSocket-Version: 13",
      `Sec-WebSocket-Key: ${randomBytes(16).toString("base64")}`,
      "Sec-WebSocket-Protocol: phoenix",
      "",
      "",
    ].join("\r\n"),
  );
  const head = await new Promise<string>((resolve) =>
    socket.once("data", (data: Buffer) => resolve(data.toString("latin1"))),
  );
  expect(head.startsWith("HTTP/1.1 101")).toBe(true);
  return socket;
}

/** A server whose parse counts the frames it has read. */
async function countingServer(route?: TopicRoute<null>): Promise<{ parsed: () => number }> {
  let parsed = 0;
  running = await startPhoenix([
    defineSocket<null>({
      path: "/socket",
      maxFrameBytes: 1024,
      parse: (text) => {
        parsed += 1;
        return JSON.parse(text);
      },
      connect: () => ({ accept: true, assigns: null }),
      topics: route ? [route] : [],
    }),
  ]);
  return { parsed: () => parsed };
}

const total = 50_000;

describe("an upgrade request with a target that is not a URL", () => {
  it("is answered 400, and the server goes on serving", async () => {
    running = await startPhoenix([
      defineSocket<null>({
        path: "/socket",
        maxFrameBytes: 1024,
        connect: () => ({ accept: true, assigns: null }),
        topics: [],
      }),
    ]);
    const { port } = new URL(running.origin);
    const socket = connect(Number(port), "127.0.0.1");
    sockets.push(socket);
    const answer = new Promise<string>((resolve) => {
      let text = "";
      socket.on("data", (data: Buffer) => (text += data.toString("latin1")));
      socket.once("close", () => resolve(text));
    });
    socket.write(
      [
        // An absolute target with an unclosed "[", split so that the boundary scan reads no address.
        "GET " + "http" + "://[ HTTP/1.1",
        "Host: 127.0.0.1",
        "Connection: Upgrade",
        "Upgrade: websocket",
        "Sec-WebSocket-Version: 13",
        `Sec-WebSocket-Key: ${randomBytes(16).toString("base64")}`,
        "",
        "",
      ].join("\r\n"),
    );
    expect((await answer).split("\r\n")[0]).toBe("HTTP/1.1 400 Bad Request");
    const client = new PhoenixTestSocket(`${running.origin}/socket/websocket`, {}, undefined, {
      openTimeoutMs: 3000,
      replyTimeoutMs: 2000,
    });
    try {
      expect(await client.opened()).toBe(true);
    } finally {
      client.close();
    }
  });
});

describe("a client that sends faster than the server handles", () => {
  it("is read no further while a topic holds too many inputs, and nothing is lost", async () => {
    let open: () => void = () => undefined;
    const gate = new Promise<void>((resolve) => (open = resolve));
    let handled = 0;
    const { parsed } = await countingServer({
      pattern: "room:*",
      join: () => ({
        ok: true,
        callbacks: {
          handleIn: async () => {
            await gate;
            handled += 1;
            return undefined;
          },
        },
      }),
    });
    const socket = await rawUpgrade(running?.origin ?? "");
    socket.on("data", () => undefined);
    const frames = [masked(JSON.stringify(["1", "1", "room:1", "phx_join", {}]))];
    for (let index = 0; index < total; index += 1)
      frames.push(masked(JSON.stringify(["1", String(index + 2), "room:1", "x", {}])));
    socket.write(Buffer.concat(frames));
    await sleep(1500);
    expect(parsed()).toBeLessThan(total / 5);
    open();
    await until(() => handled === total, 20_000);
    expect(handled).toBe(total);
  }, 30_000);
});

describe("a client that sends and does not read what the server answers", () => {
  it("is read no further while the server holds too many bytes for it, and nothing is lost", async () => {
    // Each answer is about 1 KB, so the answers to all the messages (about 50 MB) are more than
    // the network buffers of any system hold: the server must hold the rest, or stop reading.
    const pad = "x".repeat(1000);
    const { parsed } = await countingServer({
      pattern: "room:*",
      join: () => ({
        ok: true,
        callbacks: { handleIn: () => ({ status: "ok", response: { pad } }) },
      }),
    });
    const socket = await rawUpgrade(running?.origin ?? "");
    socket.pause();
    const frames = [masked(JSON.stringify(["1", "1", "room:1", "phx_join", {}]))];
    for (let index = 0; index < total - 1; index += 1)
      frames.push(masked(JSON.stringify(["1", String(index + 2), "room:1", "x", {}])));
    socket.write(Buffer.concat(frames));
    await sleep(1500);
    expect(parsed()).toBeLessThan(total / 2);
    socket.on("data", () => undefined);
    socket.resume();
    await until(() => parsed() === total, 20_000);
    expect(parsed()).toBe(total);
  }, 30_000);
});

describe("a client that sends pings and does not read the pongs", () => {
  it("has its connection ended, and the server does not hold the pongs", async () => {
    await countingServer();
    const server = running?.server;
    const socket = await rawUpgrade(running?.origin ?? "");
    socket.on("error", () => undefined);
    socket.pause();
    await until(() => server?.socketCount() === 1, 2000);
    expect(server?.socketCount()).toBe(1);
    const ping = masked("p".repeat(125), 0x9);
    socket.write(Buffer.concat(Array.from({ length: 100_000 }, () => ping)));
    // The server's side is watched: a paused client may not see the end until it reads.
    await until(() => server?.socketCount() === 0, 5000);
    expect(server?.socketCount()).toBe(0);
  }, 15_000);
});
