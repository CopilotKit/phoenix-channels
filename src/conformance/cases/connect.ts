import assert from "node:assert/strict";
import {
  heartbeat,
  reply,
  until,
  type CaseContext,
  type ConformanceCase,
  type RawOptions,
} from "../context.js";
import type { Frame } from "../../testing/phoenix-test-socket.js";
import type { ConformanceTarget, SocketProfile } from "../target.js";
import { answeredAndStopped } from "./close.js";

const anyTarget = (): boolean => true;

/**
 * The control of a refusal case: a valid upgrade request must open first.
 * Without it, a case that expects a refusal would pass on a server that
 * refuses everything.
 */
async function control(context: CaseContext, profile: SocketProfile): Promise<void> {
  try {
    // The control stays open to the end of the case: the runner compares it like any socket.
    await context.rawOpen(profile);
  } catch (error) {
    throw new Error(
      `The control failed: a valid upgrade request must open. ${error instanceof Error ? error.message : String(error)}`,
    );
  }
}

/** Sends an upgrade request that the server must refuse with 403 and an empty body. */
async function refusedWith403(
  context: CaseContext,
  profile: SocketProfile,
  options: RawOptions,
): Promise<void> {
  const socket = await context.raw(profile, options);
  await context.refuses(socket, { status: 403, body: "" });
}

const a01: ConformanceCase = {
  id: "A01",
  title: "a valid credential opens the socket, and a heartbeat is answered",
  needs: null,
  requiredBy:
    "Phoenix 1.8 transports/websocket.ex (the subprotocol answer); official client 1.8.17, transportConnect",
  offered: anyTarget,
  run: (context) =>
    context.eachSocket(context.target.sockets, async (profile) => {
      // The runner compares the answer to the upgrade request of every socket: accepted, and
      // with the subprotocol `phoenix` when the credential travelled as a subprotocol.
      const socket = await context.rawOpen(profile);
      socket.sendFrame(heartbeat("1"));
      await context.transcript(socket, [reply(null, "1", "phoenix", "ok", {})]);
    }),
};

const a02: ConformanceCase = {
  id: "A02",
  title: "an upgrade request with no credential is refused with 403 and an empty body",
  needs: null,
  requiredBy: "Phoenix 1.8 transports/websocket.ex (a refused connect is 403)",
  offered: anyTarget,
  run: (context) =>
    context.eachSocket(context.target.sockets, async (profile) => {
      await control(context, profile);
      await refusedWith403(context, profile, { credential: null });
    }),
};

const a03: ConformanceCase = {
  id: "A03",
  title: "a credential the server refuses is answered 403 with an empty body",
  needs: null,
  requiredBy: "Phoenix 1.8 transports/websocket.ex (a refused connect is 403)",
  offered: anyTarget,
  run: (context) =>
    context.eachSocket(context.target.sockets, async (profile) => {
      await control(context, profile);
      await refusedWith403(context, profile, { credential: await profile.badCredential() });
    }),
};

const a04: ConformanceCase = {
  id: "A04",
  title: "a wire version the server does not speak is refused with 403",
  needs: null,
  requiredBy: "Phoenix 1.8 socket.ex (the serializer is chosen by the vsn parameter)",
  offered: anyTarget,
  run: (context) =>
    context.eachSocket(context.target.sockets, async (profile) => {
      await control(context, profile);
      await refusedWith403(context, profile, { vsn: "9.0.0" });
    }),
};

const withCustomRefusal = (target: ConformanceTarget): SocketProfile[] =>
  target.sockets.filter((profile) => profile.customRefusal !== undefined);

const a05: ConformanceCase = {
  id: "A05",
  title: "a refusal carries the status, the headers and the body the host chose",
  needs: "a socket that refuses a credential with its own status, headers and body",
  requiredBy: "a host must be able to tell a client to come back later (503 with Retry-After)",
  offered: (target) => withCustomRefusal(target).length > 0,
  run: (context) =>
    context.eachSocket(withCustomRefusal(context.target), async (profile) => {
      const refusal = profile.customRefusal;
      if (!refusal) return;
      await control(context, profile);
      const socket = await context.raw(profile, { credential: await refusal.credential() });
      await context.refuses(socket, {
        status: refusal.status,
        headers: refusal.headers,
        body: refusal.body,
      });
    }),
};

const heartbeatEveryMs = 200;

const a06: ConformanceCase = {
  id: "A06",
  title: "the official client opens the socket and its heartbeats are answered",
  needs: null,
  requiredBy: "official client 1.8.17: endPointURL, sendHeartbeat; the released clients' options",
  offered: anyTarget,
  run: (context) =>
    context.eachSocket(context.target.sockets, async (profile) => {
      const client = await context.official(profile, { heartbeatIntervalMs: heartbeatEveryMs });
      const dialled = new URL(client.url());
      assert.ok(dialled.pathname.endsWith("/websocket"), `the path dialled: ${dialled.pathname}`);
      assert.equal(dialled.searchParams.get("vsn"), "2.0.0", "the wire version dialled");
      client.connect();
      assert.ok(
        await until(() => client.opens() > 0, context.timing.openMs),
        `The official client did not open within ${context.timing.openMs} ms.`,
      );
      await until(() => client.frames().length >= 3, 3 * heartbeatEveryMs + context.timing.replyMs);
      const frames = client.frames();
      const sent = client.sent();
      assert.ok(frames.length >= 3, `three heartbeat replies; ${frames.length} came`);
      assert.deepStrictEqual(
        sent,
        sent.map(([, ref]): Frame => [null, ref, "phoenix", "heartbeat", {}]),
      );
      assert.deepStrictEqual(
        frames,
        sent.slice(0, frames.length).map(([, ref]) => reply(null, ref, "phoenix", "ok", {})),
      );
      assert.deepStrictEqual(
        { opens: client.opens(), closes: client.closes(), errors: client.errors() },
        { opens: 1, closes: [], errors: 0 },
      );
      await answeredAndStopped(context, client);
    }),
};

const a07: ConformanceCase = {
  id: "A07",
  title:
    "the official client is refused with a bad credential, twice: the case makes the second attempt",
  needs: null,
  requiredBy:
    "a bad credential is refused every time it is presented; a released client's watchdog disconnects and connects again",
  offered: anyTarget,
  run: (context) =>
    context.eachSocket(context.target.sockets, async (profile) => {
      try {
        // The control is held for one quiet wait, and then let go: the rest of the case is
        // longer than an idle limit may be.
        const control = await context.officialOpen(profile);
        await context.quiet(control, []);
        control.stop();
      } catch (error) {
        throw new Error(
          `The control failed: a valid credential must open. ${error instanceof Error ? error.message : String(error)}`,
        );
      }
      const refused = await context.official(profile, {
        credential: await profile.badCredential(),
      });
      refused.connect();
      const answered = (count: number): boolean =>
        refused.attempts().filter((attempt) => attempt.failed || attempt.opened).length >= count;
      // The first refusal must have come before the case ends that attempt itself: an error
      // that the case's own disconnect causes is not a refusal.
      assert.ok(
        await until(() => answered(1), context.timing.openMs),
        `The upgrade request with a bad credential was not answered within ${context.timing.openMs} ms.`,
      );
      // The case makes the second attempt itself, with a disconnect and a connect, as a
      // released client's watchdog does. Whether the official client tries again by itself
      // depends on the Node it runs on (Node 22 reports a refused upgrade as an error with no
      // close, and the client then waits for ever), and this case is about the server: a bad
      // credential is refused every time it is presented.
      refused.reconnect();
      await until(() => answered(2), 3_000);
      assert.deepStrictEqual(
        { attempts: refused.attempts().slice(0, 2), connected: refused.isConnected() },
        {
          attempts: [
            { opened: false, failed: true },
            { opened: false, failed: true },
          ],
          connected: false,
        },
      );
      refused.stop();
      context.neverOpens(refused);
    }),
};

/** The cases about the upgrade request. */
export const connectCases: readonly ConformanceCase[] = [a01, a02, a03, a04, a05, a06, a07];
