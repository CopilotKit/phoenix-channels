import assert from "node:assert/strict";
import {
  reply,
  until,
  type AfterStop,
  type CaseContext,
  type ConformanceCase,
} from "../context.js";
import type { OfficialClient } from "../official-client.js";
import type { PhoenixTestSocket } from "../../testing/phoenix-test-socket.js";
import type { ConformanceTarget, SocketProfile, TopicProfile } from "../target.js";
import { officialJoin, rawJoin } from "./topic.js";

const withIdleTimeout = (target: ConformanceTarget): SocketProfile[] =>
  target.sockets.filter((profile) => profile.idleTimeoutMs !== undefined);

const a13: ConformanceCase = {
  id: "A13",
  title: "a text frame that is not a frame closes the socket with 1011",
  needs: null,
  requiredBy: "the reference server's websocket layer: a handler that fails closes with 1011",
  offered: () => true,
  run: async (context) => {
    const socket = await context.rawOpen(context.target.sockets[0]);
    // No frame is declared for this socket: none may come, before the close or after it.
    await context.closes(socket, { code: 1011, cause: () => socket.sendText("not json") });
  },
};

const a14: ConformanceCase = {
  id: "A14",
  title: "an idle socket is closed with 1002, and a socket that sends heartbeats is not",
  needs: "a socket with an idle timeout",
  requiredBy:
    "the reference server's websocket layer: an idle timeout closes with 1002; official client 1.8.17 reconnects after any code but 1000",
  offered: (target) => withIdleTimeout(target).length > 0,
  deadlineMs: (target) =>
    // For each socket: the limit, and a quarter of it more for the fifth heartbeat.
    withIdleTimeout(target).reduce(
      (total, profile) => total + 1.25 * (profile.idleTimeoutMs ?? 0),
      0,
    ) + 15_000,
  run: (context) =>
    context.eachSocket(withIdleTimeout(context.target), async (profile) => {
      const idleMs = profile.idleTimeoutMs ?? 0;
      const [earliestMs, latestMs] =
        idleMs < 2_000 ? [idleMs / 2, idleMs + 2_000] : [idleMs - 1_000, idleMs + 5_000];
      const busy = await context.officialOpen(profile, {
        heartbeatIntervalMs: Math.max(1, Math.floor(idleMs / 4)),
      });
      const idle = await context.rawOpen(profile);
      // The cause of this close is time alone: it must not come sooner than the limit allows.
      await context.closes(idle, {
        code: 1002,
        withinMs: latestMs,
        cause: { since: Date.now(), notBeforeMs: earliestMs },
      });
      const stillOpen = (): { connected: boolean; closes: number } => ({
        connected: busy.isConnected(),
        closes: busy.closes().length,
      });
      assert.deepStrictEqual(stillOpen(), { connected: true, closes: 0 });
      // The busy client outlives the limit by a count, not by a time: its fifth heartbeat is
      // sent a quarter of the limit after the limit, and must be answered. A count makes the
      // conversation the same in every run.
      await until(() => busy.frames().length >= 5, idleMs + context.timing.replyMs);
      assert.deepStrictEqual(stillOpen(), { connected: true, closes: 0 });
      await answeredAndStopped(context, busy);
      assert.equal(busy.sent().length, 5, "five heartbeats were sent");
    }),
};

/**
 * Ends an official client that sends heartbeats, so that its transcript is whole: it waits
 * until every heartbeat it sent is answered, stops the client in the same turn, and declares
 * one ok reply for each heartbeat. The client sent nothing else.
 */
export async function answeredAndStopped(
  context: CaseContext,
  client: OfficialClient,
): Promise<void> {
  await until(() => client.frames().length === client.sent().length, context.timing.replyMs);
  client.stop();
  await context.arrived(
    client,
    client.sent().map(([, ref]) => reply(null, ref, "phoenix", "ok", {})),
  );
}

/*
 * The planned stop. A server can be asked for it once in a run, and may be gone afterwards.
 * So the runner owns the structure: each of the two cases below opens its own sockets in its
 * own context (`beforeStop`), the runner holds them open for one quiet wait and asks for the
 * stop once, and each case is then judged on its own sockets alone.
 */

type WithTopic = SocketProfile & { readonly topic: TopicProfile };

const topicSocket = (target: ConformanceTarget): WithTopic | undefined =>
  target.sockets.find((profile): profile is WithTopic => profile.topic !== undefined);

const offersStopWithTopic = (target: ConformanceTarget): boolean =>
  target.plannedStop !== undefined && topicSocket(target) !== undefined;

const offersStopWithoutTopic = (target: ConformanceTarget): boolean =>
  target.plannedStop !== undefined && target.plannedStop.socketWithoutTopicCloses === undefined;

/**
 * What both cases check after the stop: the server closes the raw socket and the official
 * client's connection with 1012 and sends neither of them a frame first; the official client
 * has one close event; and it tries to connect again.
 */
function closedForRestart(
  context: CaseContext,
  raw: PhoenixTestSocket,
  official: OfficialClient,
): AfterStop {
  return async () => {
    const withinMs = context.target.plannedStop?.withinMs ?? 0;
    await context.closes(raw, { code: 1012, withinMs, cause: "the planned stop" });
    await context.closes(official, { code: 1012, withinMs, cause: "the planned stop" });
    const before = { opens: official.opens(), errors: official.errors() };
    assert.deepStrictEqual(
      official.closes(),
      [{ code: 1012 }],
      "the close events of the official client",
    );
    assert.ok(
      await until(
        () => official.opens() > before.opens || official.errors() > before.errors,
        3_000,
      ),
      "The official client did not try to connect again within 3000 ms.",
    );
  };
}

const stopDeadlineMs = (target: ConformanceTarget): number =>
  (target.plannedStop?.withinMs ?? 0) + 10_000;

const s01: ConformanceCase = {
  id: "S01",
  title:
    "a planned stop closes a socket that holds a topic with 1012, and the official client connects again",
  needs: "a planned stop, and a topic the server lets the caller join",
  requiredBy:
    "Phoenix 1.8 socket.ex (a drained socket closes with 1012); official client 1.8.17 reconnects; a released client reads the code 1012",
  offered: offersStopWithTopic,
  deadlineMs: stopDeadlineMs,
  beforeStop: async (context) => {
    const profile = topicSocket(context.target);
    if (!profile) throw new Error("The target has no topic.");
    const raw = await context.rawOpen(profile);
    // Each join declares its reply as the socket's whole transcript: the stop adds no frame.
    await rawJoin(context, raw, await profile.topic.fresh(), "1");
    const { client } = await officialJoin(context, profile, await profile.topic.fresh());
    return closedForRestart(context, raw, client);
  },
};

const s02: ConformanceCase = {
  id: "S02",
  title:
    "a planned stop closes a socket that holds no topic with 1012, and the official client connects again",
  needs: "a planned stop, on a server that declares no difference for a socket with no topic",
  requiredBy:
    "official client 1.8.17 does not reconnect after 1000, so a planned stop must send 1012 to every socket",
  offered: offersStopWithoutTopic,
  deadlineMs: stopDeadlineMs,
  beforeStop: async (context) => {
    const profile = context.target.sockets[0];
    const raw = await context.rawOpen(profile);
    const official = await context.officialOpen(profile);
    return closedForRestart(context, raw, official);
  },
};

/** The cases about how the server closes a socket. The planned stop is not among them. */
export const closeCases: readonly ConformanceCase[] = [a13, a14];

/** The two cases of the planned stop. They run last, because the server may be gone afterwards. */
export const plannedStopCases: readonly ConformanceCase[] = [s01, s02];
