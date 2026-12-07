import assert from "node:assert/strict";
import { heartbeat, reply, until, type ConformanceCase } from "../context.js";
import type { Frame } from "../../testing/phoenix-test-socket.js";

const anyTarget = (): boolean => true;
const unmatched = { reason: "unmatched topic" };
const rejoinEveryMs = 200;

const a09: ConformanceCase = {
  id: "A09",
  title: "a join of a topic no pattern matches is refused, and the socket stays open",
  needs: null,
  requiredBy: "Phoenix 1.8 socket.ex (a join with no matching channel: `unmatched topic`)",
  offered: anyTarget,
  run: (context) =>
    context.eachSocket(context.target.sockets, async (profile) => {
      const topic = profile.unmatchedTopic;
      const socket = await context.rawOpen(profile);
      // The join reference of this reply is null: no topic was joined.
      const refusal = reply(null, "1", topic, "error", unmatched);
      socket.sendFrame(["1", "1", topic, "phx_join", {}]);
      await context.arrived(socket, [refusal]);
      socket.sendFrame(heartbeat("2"));
      await context.transcript(socket, [refusal, reply(null, "2", "phoenix", "ok", {})]);
    }),
};

const a10: ConformanceCase = {
  id: "A10",
  title: "the official client sees the refused join as an error, and joins again",
  needs: null,
  requiredBy: "official client 1.8.17: a join error sets `errored` and starts the rejoin timer",
  offered: anyTarget,
  run: async (context) => {
    const profile = context.target.sockets[0];
    const topic = profile.unmatchedTopic;
    const client = await context.officialOpen(profile, { rejoinAfterMs: () => rejoinEveryMs });
    const channel = client.channel(topic, {});
    const errors: unknown[] = [];
    channel.join().receive("error", (response) => errors.push(response));
    await until(() => errors.length >= 2, rejoinEveryMs + 2 * context.timing.replyMs);
    assert.deepStrictEqual(errors.slice(0, 2), [unmatched, unmatched]);
    assert.equal(channel.state, "errored", "the state of the channel");
    // Stopped before its third join, so that the transcript is whole: two joins, two refusals.
    client.stop();
    const joins = client.sent().filter(([, , , event]) => event === "phx_join");
    assert.equal(joins.length, 2, "two joins were sent");
    assert.notEqual(joins[0][0], joins[1][0], "the second join has a new join reference");
    await context.transcript(
      client,
      joins.map(([, ref]): Frame => reply(null, ref, topic, "error", unmatched)),
    );
  },
};

const a11: ConformanceCase = {
  id: "A11",
  title: "a leave of a topic that was not joined is answered ok, with no close after it",
  needs: null,
  requiredBy: "Phoenix 1.8 socket.ex (a leave with no channel process is answered ok)",
  offered: anyTarget,
  run: (context) =>
    context.eachSocket(context.target.sockets, async (profile) => {
      const topic = profile.unmatchedTopic;
      const socket = await context.rawOpen(profile);
      socket.sendFrame(["7", "8", topic, "phx_leave", {}]);
      // The join reference is echoed, and no `phx_close` follows.
      await context.transcript(socket, [reply("7", "8", topic, "ok", {})]);
    }),
};

const a12: ConformanceCase = {
  id: "A12",
  title: "a message on a topic that was not joined is answered `unmatched topic`",
  needs: null,
  requiredBy: "Phoenix 1.8 socket.ex (a message with no channel process: `unmatched topic`)",
  offered: anyTarget,
  run: (context) =>
    context.eachSocket(context.target.sockets, async (profile) => {
      const topic = profile.unmatchedTopic;
      const socket = await context.rawOpen(profile);
      socket.sendFrame([null, "9", topic, "anything", {}]);
      await context.transcript(socket, [reply(null, "9", topic, "error", unmatched)]);
    }),
};

/** The cases that send frames on a topic that was never joined. */
export const noTopicCases: readonly ConformanceCase[] = [a09, a10, a11, a12];
