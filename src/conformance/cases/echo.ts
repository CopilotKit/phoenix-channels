import assert from "node:assert/strict";
import {
  heartbeat,
  reply,
  sleep,
  until,
  type CaseContext,
  type ConformanceCase,
} from "../context.js";
import type { Frame } from "../../testing/phoenix-test-socket.js";
import type { ConformanceTarget, EchoProfile, SocketProfile, TopicInstance } from "../target.js";
import { officialJoin, rawJoin, rejoinEveryMs, sentOf } from "./topic.js";

/*
 * The cases that need the echo test topic. A server offers it only when it is
 * built for these tests. On the wire the topic does this:
 *
 *   a join with {}                 accepts, with the response {}
 *   a join with {"refuse": R}      refuses, with the response {"reason": R}
 *   a join with {"crash": true}    its join handler fails
 *   echo, with a payload           an ok reply whose response is the payload
 *   fail, with a payload           an error reply whose response is the payload
 *   push_back {event, payload}     pushes the event to this socket, then replies ok
 *   broadcast {event, payload}     broadcasts the event to the topic, then replies ok
 *   no_reply                       nothing
 *   slow {ms}                      waits, then replies ok; takes no other input meanwhile
 *   crash                          its handler fails
 *   close_topic                    closes the topic from the server's side
 *
 * Each expected frame was read in the source of Phoenix 1.8.5 and has not yet
 * been compared with a running Phoenix server. Each case names the lines.
 */

type WithEcho = SocketProfile & { readonly echo: EchoProfile };

function echoSocket(target: ConformanceTarget): WithEcho | undefined {
  return target.sockets.find((profile): profile is WithEcho => profile.echo !== undefined);
}

function needEchoSocket(context: CaseContext): WithEcho {
  const profile = echoSocket(context.target);
  if (!profile) throw new Error("The target has no echo topic.");
  return profile;
}

const hasEcho = (target: ConformanceTarget): boolean => echoSocket(target) !== undefined;
const needs = "the echo test topic";

/** An echo topic for one test, joined with `{}` and answered with `{}`. */
function echoTopic(profile: WithEcho, name: string): TopicInstance {
  return { topic: profile.echo.topic(name), payload: {}, okResponse: {} };
}

const e01: ConformanceCase = {
  id: "E01",
  title: "a reply carries the response the topic gave, member for member",
  needs,
  // Phoenix 1.8.5 lib/phoenix/channel/server.ex, lines 527 to 539: the reply to a message.
  requiredBy: "Phoenix 1.8 channel/server.ex (the reply to a message); every released client",
  offered: hasEcho,
  run: async (context) => {
    const profile = needEchoSocket(context);
    const payload = { a: [1, "é", null], b: { c: true } };

    const rawTopic = echoTopic(profile, "e01-raw");
    const socket = await context.rawOpen(profile);
    const expected: Frame[] = [await rawJoin(context, socket, rawTopic, "1")];
    socket.sendFrame(["1", "2", rawTopic.topic, "echo", payload]);
    expected.push(reply("1", "2", rawTopic.topic, "ok", payload));
    await context.transcript(socket, expected);

    const officialTopic = echoTopic(profile, "e01-official");
    const { client, channel } = await officialJoin(context, profile, officialTopic);
    const answers: unknown[] = [];
    channel.push("echo", payload).receive("ok", (response) => answers.push(response));
    await until(() => answers.length > 0, context.timing.replyMs);
    assert.deepStrictEqual(answers, [payload]);
    const [join] = sentOf(client, "phx_join");
    const [message] = sentOf(client, "echo");
    await context.transcript(client, [
      reply(join[0], join[1], officialTopic.topic, "ok", {}),
      reply(join[0], message[1], officialTopic.topic, "ok", payload),
    ]);
  },
};

const e02: ConformanceCase = {
  id: "E02",
  title: "a message the server pushes carries the join reference and a null reference",
  needs,
  // Phoenix 1.8.5 lib/phoenix/socket/serializers/v2_json_serializer.ex, the encoder of a
  // `Phoenix.Socket.Message`: [join_ref, ref, topic, event, payload], and a push has no ref.
  requiredBy: "Phoenix 1.8 v2_json_serializer.ex (a pushed message); every released client",
  offered: hasEcho,
  run: async (context) => {
    const profile = needEchoSocket(context);
    const order = { event: "note", payload: { n: 1 } };

    const rawTopic = echoTopic(profile, "e02-raw");
    const socket = await context.rawOpen(profile);
    const expected: Frame[] = [await rawJoin(context, socket, rawTopic, "1")];
    socket.sendFrame(["1", "2", rawTopic.topic, "push_back", order]);
    expected.push(["1", null, rawTopic.topic, "note", { n: 1 }]);
    expected.push(reply("1", "2", rawTopic.topic, "ok", {}));
    await context.transcript(socket, expected);

    const officialTopic = echoTopic(profile, "e02-official");
    const { client, channel } = await officialJoin(context, profile, officialTopic);
    const notes: unknown[] = [];
    channel.on("note", (payload) => notes.push(payload));
    channel.push("push_back", order);
    await until(() => notes.length > 0, context.timing.replyMs);
    assert.deepStrictEqual(notes, [{ n: 1 }]);
    const [join] = sentOf(client, "phx_join");
    const [message] = sentOf(client, "push_back");
    await context.transcript(client, [
      reply(join[0], join[1], officialTopic.topic, "ok", {}),
      [join[0], null, officialTopic.topic, "note", { n: 1 }],
      reply(join[0], message[1], officialTopic.topic, "ok", {}),
    ]);
  },
};

const e03: ConformanceCase = {
  id: "E03",
  title: "a broadcast reaches every subscriber of the topic, with both references null",
  needs,
  // Phoenix 1.8.5 lib/phoenix/socket/serializers/v2_json_serializer.ex, lines 28 to 31: the
  // fastlane encoder of a `Phoenix.Socket.Broadcast` writes [nil, nil, topic, event, payload].
  requiredBy: "Phoenix 1.8 v2_json_serializer.ex (a broadcast); topics that several sockets watch",
  offered: hasEcho,
  run: async (context) => {
    const profile = needEchoSocket(context);
    const shared = echoTopic(profile, "e03-shared");
    const other = echoTopic(profile, "e03-other");
    const news: Frame = [null, null, shared.topic, "news", { n: 2 }];

    const first = await context.rawOpen(profile);
    const firstJoin = await rawJoin(context, first, shared, "1");
    const second = await context.rawOpen(profile);
    const secondJoin = await rawJoin(context, second, shared, "1");
    const third = await officialJoin(context, profile, shared);
    const seen: unknown[] = [];
    third.channel.on("news", (payload) => seen.push(payload));
    const outsider = await context.rawOpen(profile);
    const outsiderJoin = await rawJoin(context, outsider, other, "1");

    first.sendFrame(["1", "2", shared.topic, "broadcast", { event: "news", payload: { n: 2 } }]);
    // The sender is a subscriber too: it gets the broadcast, then the reply to its message.
    await context.transcript(first, [firstJoin, news, reply("1", "2", shared.topic, "ok", {})]);
    await context.transcript(second, [secondJoin, news]);
    const [join] = sentOf(third.client, "phx_join");
    await context.transcript(third.client, [reply(join[0], join[1], shared.topic, "ok", {}), news]);
    assert.deepStrictEqual(seen, [{ n: 2 }]);
    await context.quiet(outsider, [outsiderJoin]);
  },
};

const e04: ConformanceCase = {
  id: "E04",
  title: "a message the topic does not answer gets no reply, and the client's own timeout runs",
  needs,
  // Phoenix 1.8.5 lib/phoenix/channel/server.ex, lines 260 to 262: `{:noreply, socket}`.
  requiredBy: "Phoenix 1.8 channel/server.ex (no reply); every released client sets a timeout",
  offered: hasEcho,
  run: async (context) => {
    const profile = needEchoSocket(context);
    const timeoutMs = 300;

    const rawTopic = echoTopic(profile, "e04-raw");
    const socket = await context.rawOpen(profile);
    const expected: Frame[] = [await rawJoin(context, socket, rawTopic, "1")];
    socket.sendFrame(["1", "2", rawTopic.topic, "no_reply", {}]);
    await context.quiet(socket, expected);

    const officialTopic = echoTopic(profile, "e04-official");
    const { client, channel } = await officialJoin(context, profile, officialTopic);
    const outcomes: string[] = [];
    channel
      .push("no_reply", {}, timeoutMs)
      .receive("ok", () => outcomes.push("ok"))
      .receive("error", () => outcomes.push("error"))
      .receive("timeout", () => outcomes.push("timeout"));
    await until(() => outcomes.length > 0, timeoutMs + context.timing.replyMs);
    assert.deepStrictEqual(outcomes, ["timeout"]);
    const [join] = sentOf(client, "phx_join");
    await context.transcript(client, [reply(join[0], join[1], officialTopic.topic, "ok", {})]);
  },
};

const e05: ConformanceCase = {
  id: "E05",
  title: "a topic takes one input at a time, in order, and topics do not wait for each other",
  needs,
  // Phoenix runs one process for each joined topic (lib/phoenix/channel/server.ex is a
  // GenServer): its messages are handled one at a time, and two topics run side by side.
  requiredBy: "a released client sends one batch at a time and reads the replies in order",
  offered: hasEcho,
  run: async (context) => {
    const profile = needEchoSocket(context);
    const slowTopic = echoTopic(profile, "e05-slow");
    const freeTopic = echoTopic(profile, "e05-free");
    const socket = await context.rawOpen(profile);
    const expected: Frame[] = [await rawJoin(context, socket, slowTopic, "1")];
    expected.push(await rawJoin(context, socket, freeTopic, "2", expected));
    socket.sendFrame(["1", "3", slowTopic.topic, "slow", { ms: 150 }]);
    socket.sendFrame(["1", "4", slowTopic.topic, "echo", { n: 2 }]);
    socket.sendFrame(["2", "5", freeTopic.topic, "echo", { n: 3 }]);
    expected.push(
      // The other topic answers while the slow one waits.
      reply("2", "5", freeTopic.topic, "ok", { n: 3 }),
      // The slow topic answers in the order it was asked.
      reply("1", "3", slowTopic.topic, "ok", {}),
      reply("1", "4", slowTopic.topic, "ok", { n: 2 }),
    );
    await context.transcript(socket, expected);
  },
};

const e06: ConformanceCase = {
  id: "E06",
  title: "a join whose handler fails is answered with the reason `join crashed`",
  needs,
  // Phoenix 1.8.5 lib/phoenix/channel/server.ex, lines 51 and 56: a channel process that
  // exits while it joins is reported as `%{reason: "join crashed"}`.
  requiredBy: "Phoenix 1.8 channel/server.ex (a join that crashes): a client must get a reply",
  offered: hasEcho,
  run: async (context) => {
    const profile = needEchoSocket(context);
    const topic = profile.echo.topic("e06");
    const socket = await context.rawOpen(profile);
    socket.sendFrame(["1", "1", topic, "phx_join", { crash: true }]);
    await context.transcript(socket, [reply("1", "1", topic, "error", { reason: "join crashed" })]);
  },
};

const e07: ConformanceCase = {
  id: "E07",
  title: "a topic the server closes sends `phx_close`, and the official client does not rejoin",
  needs,
  // Phoenix 1.8.5 lib/phoenix/channel/server.ex, lines 451 to 459 and 507 to 508: a channel
  // that stops normally sends `phx_close` with its join reference, and no reply.
  requiredBy: "Phoenix 1.8 channel/server.ex (a normal stop); official client 1.8.17, onClose",
  offered: hasEcho,
  run: async (context) => {
    const profile = needEchoSocket(context);

    const rawTopic = echoTopic(profile, "e07-raw");
    const socket = await context.rawOpen(profile);
    const expected: Frame[] = [await rawJoin(context, socket, rawTopic, "1")];
    socket.sendFrame(["1", "2", rawTopic.topic, "close_topic", {}]);
    expected.push(["1", "1", rawTopic.topic, "phx_close", {}]);
    await context.transcript(socket, expected);

    const officialTopic = echoTopic(profile, "e07-official");
    const { client, channel } = await officialJoin(context, profile, officialTopic);
    let closed = 0;
    channel.onClose(() => {
      closed += 1;
    });
    channel.push("close_topic", {});
    await until(() => closed > 0, context.timing.replyMs);
    assert.equal(closed, 1, "the channel's close callback runs");
    await sleep(3 * rejoinEveryMs);
    assert.equal(channel.state, "closed", "the state of the channel");
    const joins = sentOf(client, "phx_join");
    assert.equal(joins.length, 1, "no second join is sent");
    await context.transcript(client, [
      reply(joins[0][0], joins[0][1], officialTopic.topic, "ok", {}),
      [joins[0][0], joins[0][0], officialTopic.topic, "phx_close", {}],
    ]);
  },
};

type WithFrameLimit = WithEcho & { readonly echo: { readonly maxFrameBytes: number } };

function limitedSocket(target: ConformanceTarget): WithFrameLimit | undefined {
  return target.sockets.find(
    (profile): profile is WithFrameLimit => profile.echo?.maxFrameBytes !== undefined,
  );
}

const e08: ConformanceCase = {
  id: "E08",
  title:
    "a text frame at the server's limit is answered, and one byte more closes the socket with 1009",
  needs: `${needs}, on a socket with a frame limit`,
  // The reference server's websocket layer closes with 1009 when a frame is larger than its
  // `max_frame_size` (Bandit 1.10.3 lib/bandit/websocket/connection.ex, lines 176 to 177).
  requiredBy: "a server must bound the memory one frame can take",
  offered: (target) => limitedSocket(target) !== undefined,
  run: async (context) => {
    const profile = limitedSocket(context.target);
    if (!profile) throw new Error("The target has no socket with a frame limit.");
    const limit = profile.echo.maxFrameBytes;
    const socket = await context.rawOpen(profile);
    /** A well-formed heartbeat of exactly `bytes` bytes: only its size is unusual. */
    const padded = (ref: string, bytes: number): string => {
      const head = heartbeat(ref).slice(0, 4);
      const empty = JSON.stringify([...head, { pad: "" }]);
      const text = JSON.stringify([...head, { pad: "x".repeat(bytes - Buffer.byteLength(empty)) }]);
      assert.equal(Buffer.byteLength(text), bytes);
      return text;
    };
    // The control: a frame of exactly the limit is answered. Without it, a server whose real
    // limit is lower than the one it declares would pass.
    const atLimit = reply(null, "1", "phoenix", "ok", {});
    socket.sendText(padded("1", limit));
    await context.arrived(socket, [atLimit]);
    // The frame over the limit is the cause of the close: before it is sent, the socket is
    // held open for one quiet wait, so a close for the frame at the limit cannot count.
    await context.closes(socket, {
      code: 1009,
      cause: () => socket.sendText(padded("2", limit + 1)),
    });
  },
};

/** The cases that need the echo test topic. */
export const echoCases: readonly ConformanceCase[] = [e01, e02, e03, e04, e05, e06, e07, e08];
