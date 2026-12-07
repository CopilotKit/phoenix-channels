import assert from "node:assert/strict";
import {
  heartbeat,
  reply,
  until,
  type CaseContext,
  type ConformanceCase,
  type FrameRecord,
} from "../context.js";
import type { OfficialChannel, OfficialClient } from "../official-client.js";
import type { Frame, PhoenixTestSocket } from "../../testing/phoenix-test-socket.js";
import type {
  ConformanceTarget,
  PushExpectation,
  SocketProfile,
  TopicInstance,
  TopicProfile,
} from "../target.js";

/*
 * The cases that need a topic the server lets the caller join. They run on
 * the first socket that has a topic profile, and each takes its own topic
 * instance.
 *
 * A case sends its next frame only after the frame that precedes it in the
 * expected transcript has arrived. A server may take a topic away, or send the
 * close of an old join, a moment after it has answered; until then it may
 * drop a frame for that topic with no answer. A frame sent at once would get
 * a transcript that depends on timing.
 */

const unmatched = { reason: "unmatched topic" };
/** The payload of `phx_error` since Phoenix 1.8.17 socket.ex, `encode_on_exit`. */
const channelCrash = { reason: "channel_crash" };
/** The delay before the official client joins a channel again, in the cases that wait for it. */
export const rejoinEveryMs = 200;

type WithTopic = SocketProfile & { readonly topic: TopicProfile };

function topicSocket(target: ConformanceTarget): WithTopic | undefined {
  return target.sockets.find((profile): profile is WithTopic => profile.topic !== undefined);
}

function needTopicSocket(context: CaseContext): WithTopic {
  const profile = topicSocket(context.target);
  if (!profile) throw new Error("The target has no topic.");
  return profile;
}

const hasTopic = (target: ConformanceTarget): boolean => topicSocket(target) !== undefined;
const needs = "a topic the server lets the caller join";

/** Checks that `frame` is the ok reply to the join `[joinRef, ref]` on `topic`, whatever its response. */
export function assertJoinOk(
  frame: Frame | undefined,
  joinRef: string | null,
  ref: string | null,
  topic: string,
): asserts frame is Frame {
  assert.ok(frame, "The join was not answered.");
  assert.deepStrictEqual(
    [frame[0], frame[1], frame[2], frame[3], frame[4].status],
    [joinRef, ref, topic, "phx_reply", "ok"],
  );
}

/**
 * Joins a topic on a raw socket and waits for the answer. Only the status of
 * the answer is checked here; the frame is returned, so that the case can
 * compare everything that follows it exactly.
 */
export async function rawJoin(
  context: CaseContext,
  socket: PhoenixTestSocket,
  instance: TopicInstance,
  joinRef: string,
  before: readonly Frame[] = [],
): Promise<Frame> {
  socket.sendFrame([joinRef, joinRef, instance.topic, "phx_join", instance.payload]);
  await until(() => socket.frames().length > before.length, context.timing.replyMs);
  const answer = socket.frames()[before.length];
  assertJoinOk(answer, joinRef, joinRef, instance.topic);
  // The reply that was just checked joins the socket's declared transcript.
  await context.arrived(socket, [...before, answer]);
  return answer;
}

/** An official client with one channel, and a count of how its joins were answered. */
export interface OfficialJoin {
  readonly client: OfficialClient;
  readonly channel: OfficialChannel;
  /** The response of each ok reply to a join, in order. */
  readonly joined: unknown[];
}

/** Opens the official client, joins `instance`, and waits for the ok reply. */
export async function officialJoin(
  context: CaseContext,
  profile: SocketProfile,
  instance: TopicInstance,
): Promise<OfficialJoin> {
  const client = await context.officialOpen(profile, { rejoinAfterMs: () => rejoinEveryMs });
  const channel = client.channel(instance.topic, instance.payload);
  const joined: unknown[] = [];
  const refused: unknown[] = [];
  channel
    .join()
    .receive("ok", (response) => joined.push(response))
    .receive("error", (response) => refused.push(response));
  await until(() => joined.length + refused.length > 0, context.timing.replyMs);
  assert.deepStrictEqual(refused, [], "the join is not refused");
  assert.equal(joined.length, 1, "the join is answered ok");
  assert.equal(channel.state, "joined", "the state of the channel");
  const [join] = sentOf(client, "phx_join");
  const [answer] = client.frames();
  assertJoinOk(answer, join[0], join[1], instance.topic);
  // The reply that was just checked is the client's declared transcript so far.
  await context.arrived(client, [answer]);
  return { client, channel, joined };
}

/** The frames the official client sent with this event, in order. */
export function sentOf(client: OfficialClient, event: string): Frame[] {
  return client.sent().filter((frame) => frame[3] === event);
}

/** One message and its reply, through both drivers, each on a topic instance of its own. */
async function pushThroughBothDrivers(
  context: CaseContext,
  status: "ok" | "error",
  pick: (instance: TopicInstance) => PushExpectation | undefined,
  twice: boolean,
): Promise<void> {
  const profile = needTopicSocket(context);

  const rawInstance = await profile.topic.fresh();
  const rawPush = pick(rawInstance);
  if (!rawPush) throw new Error("The topic has no such message.");
  const topic = rawInstance.topic;
  const socket = await context.rawOpen(profile);
  const expected: Frame[] = [await rawJoin(context, socket, rawInstance, "1")];
  socket.sendFrame(["1", "2", topic, rawPush.event, rawPush.payload]);
  expected.push(reply("1", "2", topic, status, rawPush.response));
  if (twice) {
    // The topic is still joined: a second copy is answered the same way.
    await context.arrived(socket, expected);
    socket.sendFrame(["1", "3", topic, rawPush.event, rawPush.payload]);
    expected.push(reply("1", "3", topic, status, rawPush.response));
  }
  await context.transcript(socket, expected);

  const officialInstance = await profile.topic.fresh();
  const officialPush = pick(officialInstance);
  if (!officialPush) throw new Error("The topic has no such message.");
  const { client, channel } = await officialJoin(context, profile, officialInstance);
  const answers: { status: string; response: unknown }[] = [];
  channel
    .push(officialPush.event, officialPush.payload)
    .receive("ok", (response) => answers.push({ status: "ok", response }))
    .receive("error", (response) => answers.push({ status: "error", response }));
  await until(() => answers.length > 0, context.timing.replyMs);
  assert.deepStrictEqual(answers, [{ status, response: officialPush.response }]);
  const [join] = sentOf(client, "phx_join");
  const [message] = sentOf(client, officialPush.event);
  const [joinAnswer] = client.frames();
  assertJoinOk(joinAnswer, join[0], join[1], officialInstance.topic);
  await context.transcript(client, [
    joinAnswer,
    reply(join[0], message[1], officialInstance.topic, status, officialPush.response),
  ]);
}

const b01: ConformanceCase = {
  id: "B01",
  title: "a join is answered ok, with the topic's response",
  needs,
  requiredBy: "Phoenix 1.8 socket.ex (a join that the channel accepts); every released client",
  offered: hasTopic,
  run: async (context) => {
    const profile = needTopicSocket(context);
    const instance = await profile.topic.fresh();
    const socket = await context.rawOpen(profile);
    socket.sendFrame(["1", "1", instance.topic, "phx_join", instance.payload]);
    await context.transcript(socket, [reply("1", "1", instance.topic, "ok", instance.okResponse)]);
  },
};

const b02: ConformanceCase = {
  id: "B02",
  title: "a refused join is answered with the topic's reason, and the topic is not joined",
  needs,
  requiredBy: "Phoenix 1.8 socket.ex (a join that the channel refuses); every released client",
  offered: hasTopic,
  run: async (context) => {
    const profile = needTopicSocket(context);
    const refused = await profile.topic.refused();
    const socket = await context.rawOpen(profile);
    // Here the join reference is echoed: the topic matched, and its handler refused.
    const refusal = reply("1", "1", refused.topic, "error", refused.response);
    socket.sendFrame(["1", "1", refused.topic, "phx_join", refused.payload]);
    await context.arrived(socket, [refusal]);
    socket.sendFrame([null, "2", refused.topic, "x", {}]);
    await context.transcript(socket, [
      refusal,
      reply(null, "2", refused.topic, "error", unmatched),
    ]);
  },
};

const b03: ConformanceCase = {
  id: "B03",
  title: "the official client joins and leaves: ok, ok, then `phx_close`",
  needs,
  requiredBy:
    "official client 1.8.17: join and leave; Phoenix 1.8 socket.ex (the close after a leave)",
  offered: hasTopic,
  run: async (context) => {
    const profile = needTopicSocket(context);
    const instance = await profile.topic.fresh();
    const { client, channel, joined } = await officialJoin(context, profile, instance);
    assert.deepStrictEqual(joined, [instance.okResponse]);
    let left = 0;
    let closed = 0;
    channel.onClose(() => {
      closed += 1;
    });
    channel.leave().receive("ok", () => {
      left += 1;
    });
    await until(() => left > 0 && closed > 0, context.timing.replyMs);
    assert.deepStrictEqual({ left, closed }, { left: 1, closed: 1 });
    const [join] = sentOf(client, "phx_join");
    const [leave] = sentOf(client, "phx_leave");
    await context.transcript(client, [
      reply(join[0], join[1], instance.topic, "ok", instance.okResponse),
      reply(join[0], leave[1], instance.topic, "ok", {}),
      // The reference of the close is the join reference.
      [join[0], join[0], instance.topic, "phx_close", {}],
    ]);
  },
};

const b04: ConformanceCase = {
  id: "B04",
  title: "a leave is answered ok, then `phx_close`, and the topic is gone",
  needs,
  requiredBy: "Phoenix 1.8 socket.ex and channel/server.ex (the reply to a leave, then the close)",
  offered: hasTopic,
  run: async (context) => {
    const profile = needTopicSocket(context);
    const instance = await profile.topic.fresh();
    const topic = instance.topic;
    const socket = await context.rawOpen(profile);
    const expected: Frame[] = [await rawJoin(context, socket, instance, "1")];
    socket.sendFrame(["1", "2", topic, "phx_leave", {}]);
    expected.push(reply("1", "2", topic, "ok", {}), ["1", "1", topic, "phx_close", {}]);
    await context.arrived(socket, expected);
    socket.sendFrame([null, "3", topic, "x", {}]);
    expected.push(reply(null, "3", topic, "error", unmatched));
    await context.transcript(socket, expected);
  },
};

const b05: ConformanceCase = {
  id: "B05",
  title: "a message the topic refuses is answered with an error, and the topic stays joined",
  needs: `${needs}, with a message it answers with an error`,
  requiredBy: "every released client reads the error reply to a message",
  offered: (target) => hasTopic(target),
  run: (context) =>
    pushThroughBothDrivers(context, "error", (instance) => instance.errorPush, true),
};

const b06: ConformanceCase = {
  id: "B06",
  title: "a message the topic accepts is answered ok, with its response",
  needs: `${needs}, with a message it answers ok`,
  requiredBy: "every released client reads the ok reply to a message",
  offered: (target) => hasTopic(target),
  run: (context) => pushThroughBothDrivers(context, "ok", (instance) => instance.okPush, false),
};

const b07: ConformanceCase = {
  id: "B07",
  title: "a second join of a joined topic is answered first, then the old join is closed",
  needs,
  requiredBy: "Phoenix 1.8 socket.ex (a duplicate join closes the old channel)",
  offered: hasTopic,
  run: async (context) => {
    const profile = needTopicSocket(context);
    const instance = await profile.topic.fresh();
    const topic = instance.topic;
    const socket = await context.rawOpen(profile);
    const first = await rawJoin(context, socket, instance, "1");
    socket.sendFrame(["5", "6", topic, "phx_join", instance.payload]);
    await until(() => socket.frames().length >= 3, context.timing.replyMs);
    const second = socket.frames()[1];
    assertJoinOk(second, "5", "6", topic);
    // The close carries the old join reference, and comes after the new reply.
    const expected: Frame[] = [first, second, ["1", "1", topic, "phx_close", {}]];
    await context.arrived(socket, expected);
    socket.sendFrame(heartbeat("7"));
    expected.push(reply(null, "7", "phoenix", "ok", {}));
    await context.transcript(socket, expected);
  },
};

const b08: ConformanceCase = {
  id: "B08",
  title: "a message with an old join reference is dropped, with no answer",
  needs: `${needs}, with a message it answers`,
  requiredBy: "Phoenix 1.8 socket.ex (a message whose join reference is not the channel's)",
  offered: hasTopic,
  run: async (context) => {
    const profile = needTopicSocket(context);
    const instance = await profile.topic.fresh();
    const topic = instance.topic;
    const [status, message]: ["ok" | "error", PushExpectation | undefined] = instance.errorPush
      ? ["error", instance.errorPush]
      : ["ok", instance.okPush];
    if (!message) throw new Error("The topic has no message that is answered.");
    const socket = await context.rawOpen(profile);
    const expected: Frame[] = [await rawJoin(context, socket, instance, "3")];
    socket.sendFrame(["2", "4", topic, message.event, message.payload]);
    await context.quiet(socket, expected);
    socket.sendFrame(["3", "5", topic, message.event, message.payload]);
    expected.push(reply("3", "5", topic, status, message.response));
    await context.transcript(socket, expected);
  },
};

const b09: ConformanceCase = {
  id: "B09",
  title: "a handler that fails sends `phx_error`; the socket stays open and the topic is gone",
  needs: `${needs}, with a message that makes its handler fail`,
  requiredBy: "Phoenix 1.8.17 socket.ex, encode_on_exit (a channel process that exits abnormally)",
  offered: hasTopic,
  run: async (context) => {
    const profile = needTopicSocket(context);
    const instance = await profile.topic.fresh();
    const topic = instance.topic;
    if (!instance.crashPush) throw new Error("The topic has no message that makes it fail.");
    const socket = await context.rawOpen(profile);
    const expected: Frame[] = [await rawJoin(context, socket, instance, "1")];
    socket.sendFrame(["1", "2", topic, instance.crashPush.event, instance.crashPush.payload]);
    // No reply to the message: the failure is reported on the topic, with the join reference.
    expected.push(["1", "1", topic, "phx_error", channelCrash]);
    await context.arrived(socket, expected);
    socket.sendFrame(heartbeat("3"));
    expected.push(reply(null, "3", "phoenix", "ok", {}));
    await context.arrived(socket, expected);
    socket.sendFrame([null, "4", topic, "x", {}]);
    expected.push(reply(null, "4", topic, "error", unmatched));
    await context.transcript(socket, expected);
  },
};

/** Waits for a second ok reply to a join, and checks the two joins on the wire. */
async function assertJoinedAgain(
  context: CaseContext,
  { client, channel, joined }: OfficialJoin,
  instance: TopicInstance,
  waitMs: number,
): Promise<[first: Frame, second: Frame]> {
  await until(() => joined.length >= 2, waitMs);
  assert.equal(joined.length, 2, "the second join is answered ok");
  assert.equal(channel.state, "joined", "the state of the channel");
  const joins = sentOf(client, "phx_join");
  assert.equal(joins.length, 2, "two joins were sent");
  assert.deepStrictEqual(joins[1].slice(2), joins[0].slice(2), "the same topic and payload");
  assert.notEqual(joins[1][0], joins[0][0], "the second join has a new join reference");
  const answers = client.frames().filter((frame) => frame[3] === "phx_reply");
  assertJoinOk(answers[0], joins[0][0], joins[0][1], instance.topic);
  assertJoinOk(answers[1], joins[1][0], joins[1][1], instance.topic);
  return [answers[0], answers[1]];
}

const b10: ConformanceCase = {
  id: "B10",
  title: "the official client sees the failure as a channel error, and joins again",
  needs: `${needs}, with a message that makes its handler fail`,
  requiredBy: "official client 1.8.17: `phx_error` sets `errored` and starts the rejoin timer",
  offered: hasTopic,
  run: async (context) => {
    const profile = needTopicSocket(context);
    const instance = await profile.topic.fresh();
    if (!instance.crashPush) throw new Error("The topic has no message that makes it fail.");
    const joining = await officialJoin(context, profile, instance);
    const statesAtError: string[] = [];
    joining.channel.onError(() => statesAtError.push(joining.channel.state));
    joining.channel.push(instance.crashPush.event, instance.crashPush.payload);
    await until(() => statesAtError.length > 0, context.timing.replyMs);
    assert.deepStrictEqual(statesAtError, ["errored"]);
    const [first, second] = await assertJoinedAgain(
      context,
      joining,
      instance,
      rejoinEveryMs + context.timing.replyMs,
    );
    const record: FrameRecord = joining.client;
    await context.transcript(record, [
      first,
      [first[0], first[0], instance.topic, "phx_error", channelCrash],
      second,
    ]);
  },
};

const b11: ConformanceCase = {
  id: "B11",
  title: "after a disconnect and a connect, the official client joins the topic again",
  needs,
  requiredBy:
    "a released client's watchdog: disconnect, then connect; official client 1.8.17 rejoins",
  offered: hasTopic,
  run: async (context) => {
    const profile = needTopicSocket(context);
    const instance = await profile.topic.fresh();
    const joining = await officialJoin(context, profile, instance);
    // A credential in the query string may work once: the new connection gets a new one. A
    // credential in the header cannot be replaced: the official client keeps the token it was
    // made with and sends it at every connect, as a released client's watchdog does. So a
    // server must accept a header token again, and one that does not fails here.
    const next = await profile.credential();
    joining.client.reconnect(next);
    assert.ok(
      await until(() => joining.client.opens() >= 2, context.timing.openMs + 1_000),
      next.authToken === undefined
        ? "The official client did not open a second time."
        : "The official client did not open a second time. It sends the same header token every time it connects: a header token that works once cannot serve it.",
    );
    const [first, second] = await assertJoinedAgain(
      context,
      joining,
      instance,
      context.timing.replyMs,
    );
    await context.transcript(joining.client, [first, second]);
  },
};

/** The cases that need a topic the server lets the caller join. */
export const topicCases: readonly ConformanceCase[] = [
  b01,
  b02,
  b03,
  b04,
  b05,
  b06,
  b07,
  b08,
  b09,
  b10,
  b11,
];
