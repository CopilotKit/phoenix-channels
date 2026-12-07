import assert from "node:assert/strict";
import { createHash } from "node:crypto";
import { readdirSync, readFileSync } from "node:fs";
import { createServer } from "node:http";
import { dirname, resolve } from "node:path";
import type { Duplex } from "node:stream";
import { fileURLToPath } from "node:url";
import { afterEach, describe, expect, it, vi } from "vitest";
import type { CaseContext, ConformanceCase } from "../conformance/context.js";
import { heartbeat, reply, until } from "../conformance/context.js";
import { openOfficialClient } from "../conformance/official-client.js";
import { allCases } from "../conformance/cases/index.js";
import { runCases } from "../conformance/runner.js";
import type { ConformanceTarget, SocketProfile } from "../conformance/target.js";
import { startModel, type StopShape } from "./support/model-server.js";
import {
  startTestServer,
  type TestConnection,
  type TestServer,
  type TestServerBehaviour,
} from "./support/test-server.js";

let server: TestServer | undefined;
const closeCodes: number[] = [];

afterEach(async () => {
  await server?.stop();
  server = undefined;
  closeCodes.length = 0;
  vi.unstubAllGlobals();
});

const timing = { replyMs: 250, openMs: 1_000, quietMs: 50 };

/** A server that answers every frame ok and empty, and a target that describes it. */
async function yesTarget(more: Partial<SocketProfile> = {}): Promise<ConformanceTarget> {
  server = await startTestServer({
    onUpgrade: (request) =>
      request.headers["sec-websocket-protocol"] === undefined
        ? { accept: true }
        : { accept: true, protocol: "phoenix" },
    onText: (connection, text) => {
      const [joinRef, ref, topic] = JSON.parse(text) as [string | null, string | null, string];
      connection.send(
        JSON.stringify([joinRef, ref, topic, "phx_reply", { status: "ok", response: {} }]),
      );
    },
    onClose: (_connection, code) => closeCodes.push(code),
  });
  return {
    name: "yes",
    sockets: [
      {
        label: "header",
        url: `${server.url}/socket`,
        credential: async () => ({ authToken: "good token" }),
        badCredential: async () => ({ authToken: "bad token" }),
        unmatchedTopic: "none:1",
        ...more,
      },
    ],
  };
}

function testCase(
  id: string,
  run: (context: CaseContext) => Promise<void>,
  more: Partial<ConformanceCase> = {},
): ConformanceCase {
  return {
    id,
    title: `the case ${id}`,
    needs: null,
    requiredBy: "a test",
    offered: () => true,
    run,
    ...more,
  };
}

/** A case that opens one raw socket and declares nothing more: no frame, and open. */
function opensOne(id: string): ConformanceCase {
  return testCase(id, async (context) => {
    await context.rawOpen(context.target.sockets[0]);
  });
}

describe("the runner", () => {
  it("passes a case that returns", async () => {
    const report = await runCases([opensOne("T01")], await yesTarget(), { timing });
    expect(report.target).toBe("yes");
    expect(report.results).toHaveLength(1);
    expect(report.results[0].error).toBeUndefined();
    expect(report.results[0]).toMatchObject({ id: "T01", title: "the case T01", status: "pass" });
    // The entry of a socket says what the case declared for it: here the defaults.
    expect(report.results[0].transcript).toEqual([
      {
        socket: "header",
        driver: "raw",
        frames: [],
        declared: { upgrade: "accepted", frames: [], end: "open" },
        // The runner closed the socket when the case was over.
        ended: { by: "test", code: null },
      },
    ]);
    expect(report.results[0].durationMs).toBeGreaterThanOrEqual(0);
  });

  it("fails a case that throws, and keeps its message", async () => {
    const failing = testCase("T01", async () => {
      assert.equal(1, 2, "one is not two");
    });
    const report = await runCases([failing], await yesTarget());
    expect(report.results[0].status).toBe("fail");
    expect(report.results[0].error).toContain("one is not two");
  });

  it("does not call a case whose need the target does not offer", async () => {
    const run = vi.fn(async () => undefined);
    const report = await runCases(
      [testCase("T01", run, { needs: "an echo topic", offered: (target) => !!target.plannedStop })],
      await yesTarget(),
    );
    expect(report.results[0].status).toBe("not-offered");
    expect(run).not.toHaveBeenCalled();
  });

  it("runs the cases one after another, in list order", async () => {
    const order: string[] = [];
    const slow = (id: string, ms: number) =>
      testCase(id, async () => {
        order.push(`${id} starts`);
        await new Promise((resolve) => setTimeout(resolve, ms));
        order.push(`${id} ends`);
      });
    const report = await runCases(
      [slow("T03", 30), slow("T01", 1), slow("T02", 10)],
      await yesTarget(),
    );
    expect(order).toEqual([
      "T03 starts",
      "T03 ends",
      "T01 starts",
      "T01 ends",
      "T02 starts",
      "T02 ends",
    ]);
    expect(report.results.map((result) => result.id)).toEqual(["T03", "T01", "T02"]);
  });

  it("fails a case that never settles at its deadline, and runs the next case", async () => {
    const never = testCase("T01", () => new Promise<void>(() => undefined), {
      deadlineMs: () => 80,
    });
    const report = await runCases([never, opensOne("T02")], await yesTarget(), { timing });
    expect(report.results[0].status).toBe("fail");
    expect(report.results[0].error).toContain("80 ms");
    expect(report.results[1].status).toBe("pass");
  });

  it("closes a socket that a case left open, whether it passed or failed", async () => {
    const target = await yesTarget();
    const leaves = (id: string, fails: boolean) =>
      testCase(id, async (context) => {
        await context.rawOpen(context.target.sockets[0]);
        if (fails) throw new Error("left open");
      });
    await runCases([leaves("T01", false), leaves("T02", true)], target, { timing });
    await vi.waitFor(() => expect(closeCodes).toHaveLength(2));
  });

  it("refuses to open a socket for a case that is over", async () => {
    let kept: CaseContext | undefined;
    const target = await yesTarget();
    await runCases(
      [
        testCase("T01", async (context) => {
          kept = context;
        }),
      ],
      target,
    );
    await expect(kept?.raw(target.sockets[0])).rejects.toThrow("The case is over.");
  });

  it("keeps every frame each socket received, with the socket's label and driver", async () => {
    const target = await yesTarget();
    const twoSockets = testCase("T01", async (context) => {
      const profile = context.target.sockets[0];
      const raw = await context.rawOpen(profile);
      raw.sendFrame(heartbeat("1"));
      raw.sendFrame(heartbeat("2"));
      await context.transcript(raw, [
        reply(null, "1", "phoenix", "ok", {}),
        reply(null, "2", "phoenix", "ok", {}),
      ]);
      const official = await context.officialOpen(profile);
      await new Promise<void>((resolve) => {
        official
          .channel("room:1", {})
          .join()
          .receive("ok", () => resolve());
      });
      const [join] = official.sent();
      await context.transcript(official, [reply(join[0], join[1], "room:1", "ok", {})]);
    });
    const report = await runCases([twoSockets], target, { timing });
    expect(report.results[0].error).toBeUndefined();
    const [raw, official] = report.results[0].transcript;
    expect(raw).toEqual({
      socket: "header",
      driver: "raw",
      frames: [
        [null, "1", "phoenix", "phx_reply", { status: "ok", response: {} }],
        [null, "2", "phoenix", "phx_reply", { status: "ok", response: {} }],
      ],
      declared: {
        upgrade: "accepted",
        frames: [
          [null, "1", "phoenix", "phx_reply", { status: "ok", response: {} }],
          [null, "2", "phoenix", "phx_reply", { status: "ok", response: {} }],
        ],
        end: "open",
      },
      ended: { by: "test", code: null },
    });
    expect(official.declared).toEqual({
      upgrade: "accepted",
      frames: official.frames,
      end: "open",
    });
    expect(official.socket).toBe("header");
    expect(official.driver).toBe("official");
    expect(official.frames).toHaveLength(1);
    expect(official.frames[0][2]).toBe("room:1");
  });

  it("runs only the cases it is told to", async () => {
    const report = await runCases(
      ["T01", "T02", "T03"].map((id) => testCase(id, async () => undefined)),
      await yesTarget(),
      { only: ["T03", "T01"] },
    );
    expect(report.results.map((result) => result.id)).toEqual(["T01", "T03"]);
  });

  it("refuses an id that no case has", async () => {
    await expect(
      runCases([testCase("T01", async () => undefined)], await yesTarget(), { only: ["T09"] }),
    ).rejects.toThrow("No case has the id T09.");
  });

  it("lists the passed, the failed and the not offered ids", async () => {
    const lines: string[] = [];
    const report = await runCases(
      [
        opensOne("T01"),
        testCase("T02", async () => {
          throw new Error("no");
        }),
        testCase("T03", async () => undefined, { offered: () => false, needs: "a thing" }),
        opensOne("T04"),
      ],
      await yesTarget(),
      { timing, log: (line) => lines.push(line) },
    );
    expect(report.passed).toEqual(["T01", "T04"]);
    expect(report.failed).toEqual(["T02"]);
    expect(report.notOffered).toEqual(["T03"]);
    expect(lines).toHaveLength(4);
    expect(lines[0]).toContain("T01");
    expect(lines[1]).toContain("no");
  });

  it("fails a case when the server sent what is not a frame, and passes it when it did not", async () => {
    const heartbeatCase = testCase("T01", async (context) => {
      const socket = await context.rawOpen(context.target.sockets[0]);
      socket.sendFrame(heartbeat("1"));
      await context.transcript(socket, [reply(null, "1", "phoenix", "ok", {})]);
    });
    const answering = (extra: string | undefined): Promise<ConformanceTarget> =>
      startTestServer({
        onUpgrade: () => ({ accept: true, protocol: "phoenix" }),
        onText: (connection) => {
          connection.send(JSON.stringify(reply(null, "1", "phoenix", "ok", {})));
          if (extra !== undefined) connection.send(extra);
        },
      }).then((running) => {
        server = running;
        return {
          name: "answers",
          sockets: [
            {
              label: "header",
              url: `${running.url}/socket`,
              credential: async () => ({ authToken: "good token" }),
              badCredential: async () => ({ authToken: "bad token" }),
              unmatchedTopic: "none:1",
            },
          ],
        };
      });

    const noisy = await runCases([heartbeatCase], await answering("not a frame"), { timing });
    expect(noisy.results[0].status).toBe("fail");
    expect(noisy.results[0].error).toBe(
      'Socket 1 of the case ("header", raw): the server sent what is not a frame of wire format version 2:\n' +
        'after 1 frames: a text message that is not a frame: "not a frame"',
    );
    expect(noisy.results[0].transcript[0].unreadable).toEqual([
      { kind: "text", detail: "not a frame", after: 1 },
    ]);
    await server?.stop();

    const clean = await runCases([heartbeatCase], await answering(undefined), { timing });
    expect(clean.results[0].status).toBe("pass");
    expect("unreadable" in clean.results[0].transcript[0]).toBe(false);
  });

  it("refuses a selection that names no case", async () => {
    const run = vi.fn(async () => undefined);
    await expect(runCases([testCase("T01", run)], await yesTarget(), { only: [] })).rejects.toThrow(
      "The selection names no case: `only` is empty.",
    );
    expect(run).not.toHaveBeenCalled();
  });

  describe("whether a run is a pass", () => {
    const failing = testCase("T02", async (context) => {
      await context.rawOpen(context.target.sockets[0]);
      throw new Error("no");
    });
    const notOffered = testCase("T03", async () => undefined, {
      offered: () => false,
      needs: "a thing",
    });

    it("is a pass when a case passed and none failed", async () => {
      const report = await runCases([opensOne("T01")], await yesTarget(), { timing });
      expect(report).toMatchObject({ ok: true, why: [] });
    });

    it("is not a pass when a case failed", async () => {
      const report = await runCases([opensOne("T01"), failing], await yesTarget(), { timing });
      expect(report).toMatchObject({ ok: false, why: ["1 failed: T02"] });
    });

    it("is not a pass when every selected case is not offered", async () => {
      const report = await runCases([opensOne("T01"), notOffered], await yesTarget(), {
        timing,
        only: ["T03"],
        acceptNotOffered: ["T03"],
      });
      expect(report).toMatchObject({ ok: false, why: ["no case ran and passed"] });
    });

    it("is not a pass when a case is not offered and the caller did not accept that", async () => {
      const report = await runCases([opensOne("T01"), notOffered], await yesTarget(), { timing });
      expect(report).toMatchObject({
        ok: false,
        why: ["not offered, and not accepted by the caller: T03"],
        passed: ["T01"],
        notOffered: ["T03"],
      });
    });

    it("is a pass when the caller accepted the case that is not offered", async () => {
      const report = await runCases([opensOne("T01"), notOffered], await yesTarget(), {
        timing,
        // A case named here that does run is no error.
        acceptNotOffered: ["T03", "T01"],
      });
      expect(report).toMatchObject({ ok: true, why: [], passed: ["T01"], notOffered: ["T03"] });
    });

    it("gives every reason when there are several", async () => {
      const report = await runCases([failing, notOffered], await yesTarget(), { timing });
      expect(report.ok).toBe(false);
      expect(report.why).toEqual([
        "1 failed: T02",
        "no case ran and passed",
        "not offered, and not accepted by the caller: T03",
      ]);
    });

    it("refuses a list of ids that cannot be meant, before any case runs", async () => {
      const run = vi.fn(async () => undefined);
      const cases = [testCase("T01", run), notOffered];
      const target = await yesTarget();
      await expect(runCases(cases, target, { only: ["T01", "T01"] })).rejects.toThrow(
        "`only` names the case T01 twice.",
      );
      await expect(
        runCases(cases, target, { only: ["T01"], acceptNotOffered: ["T03"] }),
      ).rejects.toThrow("`acceptNotOffered` names the case T03, which the selection leaves out.");
      await expect(runCases(cases, target, { acceptNotOffered: ["T09"] })).rejects.toThrow(
        "No case has the id T09.",
      );
      await expect(runCases(cases, target, { acceptNotOffered: ["T03", "T03"] })).rejects.toThrow(
        "`acceptNotOffered` names the case T03 twice.",
      );
      expect(run).not.toHaveBeenCalled();
    });
  });
});

describe("the real case list", () => {
  it("ends with the two cases of the planned stop, because the server may be gone after it", () => {
    expect(allCases.slice(-2).map((entry) => entry.id)).toEqual(["S01", "S02"]);
  });

  it("has no id twice", () => {
    const ids = allCases.map((entry) => entry.id);
    expect(new Set(ids).size).toBe(ids.length);
  });
});

describe("the two cases of the planned stop", () => {
  /** What the server of these tests hands to a planned stop of the test's own. */
  interface StopServer {
    readonly server: TestServer;
    /** Every join the server answered: its connection, its join reference and its topic. */
    readonly joins: { connection: TestConnection; joinRef: string | null; topic: string }[];
    /** Every connection the server accepted. */
    readonly connections: TestConnection[];
  }

  /**
   * A server with a topic that answers ok to a join. Its planned stop closes a connection
   * that sent a join with one code, and every other connection with another, unless the
   * test hands in a stop of its own.
   */
  async function stopTarget(
    codes: { readonly joined: number; readonly others: number },
    declaresTheDifference = false,
    custom: {
      /** A planned stop of the test's own, in place of the two close codes. */
      readonly stop?: (the: StopServer) => void;
      /** Called when a socket has opened, with the number of sockets open now. */
      readonly onOpen?: (the: StopServer, open: number) => void;
    } = {},
  ): Promise<{ target: ConformanceTarget; stops: () => number }> {
    const joined = new Set<TestConnection>();
    const joins: StopServer["joins"] = [];
    let stops = 0;
    let topics = 0;
    let open = 0;
    const connections: TestConnection[] = [];
    const the = (): StopServer => ({ server: running, joins, connections });
    const running = await startTestServer({
      onUpgrade: (request) => {
        open += 1;
        custom.onOpen?.(the(), open);
        return request.headers["sec-websocket-protocol"] === undefined
          ? { accept: true }
          : { accept: true, protocol: "phoenix" };
      },
      onOpen: (connection) => {
        connections.push(connection);
      },
      onClose: () => {
        open -= 1;
      },
      onText: (connection, text) => {
        const [joinRef, ref, topic, event] = JSON.parse(text) as [
          string | null,
          string | null,
          string,
          string,
        ];
        if (event === "phx_join") {
          joined.add(connection);
          joins.push({ connection, joinRef, topic });
        }
        connection.send(
          JSON.stringify([joinRef, ref, topic, "phx_reply", { status: "ok", response: {} }]),
        );
      },
    });
    server = running;
    const target: ConformanceTarget = {
      name: "stops",
      sockets: [
        {
          label: "header",
          url: `${running.url}/socket`,
          credential: async () => ({ authToken: "good token" }),
          badCredential: async () => ({ authToken: "bad token" }),
          unmatchedTopic: "none:1",
          topic: {
            fresh: async () => {
              topics += 1;
              return { topic: `room:${topics}`, payload: {}, okResponse: {} };
            },
            refused: async () => ({ topic: "room:refused", payload: {}, response: {} }),
          },
        },
      ],
      plannedStop: {
        run: async () => {
          stops += 1;
          if (custom.stop) return custom.stop(the());
          for (const connection of joined) connection.close(codes.joined);
          running.closeAll(codes.others);
        },
        withinMs: 500,
        ...(declaresTheDifference ? { socketWithoutTopicCloses: 1000 as const } : {}),
      },
    };
    return { target, stops: () => stops };
  }

  const both = { only: ["S01", "S02"], timing };

  it("passes both when the stop closes every socket with 1012, and stops the server once", async () => {
    const { target, stops } = await stopTarget({ joined: 1012, others: 1012 });
    const report = await runCases(allCases, target, both);
    expect(report.results.map((result) => result.error)).toEqual([undefined, undefined]);
    expect(report.passed).toEqual(["S01", "S02"]);
    expect(stops()).toBe(1);
    // Each case has its own two sockets, and is judged on them alone.
    expect(report.results.map((result) => result.transcript.map((entry) => entry.driver))).toEqual([
      ["raw", "official"],
      ["raw", "official"],
    ]);
  }, 15_000);

  it("passes the case without a topic when it runs alone, and stops the server once", async () => {
    const { target, stops } = await stopTarget({ joined: 1012, others: 1012 });
    const report = await runCases(allCases, target, { only: ["S02"], timing });
    expect(report.passed).toEqual(["S02"]);
    expect(stops()).toBe(1);
  }, 15_000);

  it("fails the case without a topic on a server that copies the reference", async () => {
    const { target, stops } = await stopTarget({ joined: 1012, others: 1000 });
    const report = await runCases(allCases, target, both);
    expect(report.passed).toEqual(["S01"]);
    expect(report.failed).toEqual(["S02"]);
    expect(report.results[1].error).toContain("1000");
    expect(stops()).toBe(1);
  }, 15_000);

  it("does not offer the case without a topic to a target that declares the difference", async () => {
    const { target } = await stopTarget({ joined: 1012, others: 1000 }, true);
    const report = await runCases(allCases, target, both);
    expect(report.passed).toEqual(["S01"]);
    expect(report.failed).toEqual([]);
    expect(report.notOffered).toEqual(["S02"]);
  }, 15_000);

  it("fails the case with a topic on a server that closes a joined socket with 1000", async () => {
    const { target } = await stopTarget({ joined: 1000, others: 1012 });
    const report = await runCases(allCases, target, both);
    expect(report.failed).toEqual(["S01"]);
    expect(report.results[0].error).toContain("1000");
    expect(report.passed).toEqual(["S02"]);
  }, 15_000);

  it("fails the case whose socket got what is not a frame at the stop", async () => {
    const { target } = await stopTarget({ joined: 1012, others: 1012 }, false, {
      stop: ({ server: running, joins }) => {
        for (const { connection } of joins) connection.send("not a frame");
        running.closeAll(1012);
      },
    });
    const report = await runCases(allCases, target, both);
    expect(report.failed).toEqual(["S01"]);
    expect(report.results[0].error).toContain(
      "the server sent what is not a frame of wire format version 2",
    );
    expect(report.passed).toEqual(["S02"]);
  }, 15_000);

  it("fails both on a server that closes with 1012 by itself, and does not ask for the stop", async () => {
    const { target, stops } = await stopTarget({ joined: 1012, others: 1012 }, false, {
      // The planned stop does nothing. The server closes every socket when a fourth is open.
      stop: () => undefined,
      onOpen: ({ server: running }, open) => {
        if (open >= 4) setImmediate(() => running.closeAll(1012));
      },
    });
    const report = await runCases(allCases, target, both);
    expect(report.failed).toEqual(["S01", "S02"]);
    for (const result of report.results)
      expect(result.error).toContain("before the planned stop was asked for");
    expect(stops()).toBe(0);
  }, 15_000);

  it("fails the case with a topic when the stop says goodbye on the topic first", async () => {
    const { target } = await stopTarget({ joined: 1012, others: 1012 }, false, {
      stop: ({ server: running, joins }) => {
        for (const { connection, joinRef, topic } of joins)
          connection.send(JSON.stringify([joinRef, joinRef, topic, "phx_close", {}]));
        running.closeAll(1012);
      },
    });
    const report = await runCases(allCases, target, both);
    expect(report.failed).toEqual(["S01"]);
    expect(report.results[0].error).toContain("phx_close");
    expect(report.passed).toEqual(["S02"]);
  }, 15_000);

  it("fails both cases when the stop sends a frame to every socket", async () => {
    const { target } = await stopTarget({ joined: 1012, others: 1012 }, false, {
      stop: ({ server: running }) => {
        running.sendAll(JSON.stringify([null, null, "phoenix", "note", {}]));
        running.closeAll(1012);
      },
    });
    const report = await runCases(allCases, target, both);
    expect(report.failed).toEqual(["S01", "S02"]);
    for (const result of report.results) expect(result.error).toContain("note");
  }, 15_000);

  it("runs the cases of the planned stop last, each in its own context, at one stop", async () => {
    const order: string[] = [];
    let stops = 0;
    const target: ConformanceTarget = {
      ...(await yesTarget()),
      // A stop that only counts: the sockets stay open, so that each case is judged on its own.
      plannedStop: {
        run: async () => {
          stops += 1;
          order.push("the stop");
        },
        withinMs: 300,
      },
    };
    const atStop = (id: string, fails = false): ConformanceCase => ({
      id,
      title: `the case ${id}`,
      needs: "a planned stop",
      requiredBy: "a test",
      offered: () => true,
      beforeStop: async (context) => {
        order.push(`${id} before`);
        if (fails) throw new Error("the set-up failed");
        await context.rawOpen(context.target.sockets[0]);
        return async () => {
          order.push(`${id} after`);
        };
      },
    });
    const ordinary = testCase("T03", async (context) => {
      order.push("T03 runs");
      await context.rawOpen(context.target.sockets[0]);
    });

    const report = await runCases([atStop("T01"), atStop("T02"), ordinary], target, { timing });
    expect(order).toEqual([
      "T03 runs",
      "T01 before",
      "T02 before",
      "the stop",
      "T01 after",
      "T02 after",
    ]);
    expect(report.results.map((result) => [result.id, result.status, result.error])).toEqual([
      ["T01", "pass", undefined],
      ["T02", "pass", undefined],
      ["T03", "pass", undefined],
    ]);
    expect(report.results.map((result) => result.transcript.length)).toEqual([1, 1, 1]);
    expect(stops).toBe(1);

    const second = await runCases([atStop("T01", true), atStop("T02")], target, { timing });
    expect(second.results.map((result) => [result.id, result.status])).toEqual([
      ["T01", "fail"],
      ["T02", "pass"],
    ]);
    expect(second.results[0].error).toContain("the set-up failed");
    expect(stops).toBe(2);
  });

  it("fails the case with a topic when the stop says goodbye to the official client alone", async () => {
    // The official client on Node's websocket offers an extension; the raw client offers none.
    const { target } = await stopTarget({ joined: 1012, others: 1012 }, false, {
      stop: ({ server: running, joins }) => {
        for (const { connection, joinRef, topic } of joins)
          if (connection.request.headers["sec-websocket-extensions"] !== undefined)
            connection.send(JSON.stringify([joinRef, joinRef, topic, "phx_close", {}]));
        running.closeAll(1012);
      },
    });
    const report = await runCases(allCases, target, both);
    expect(report.failed).toEqual(["S01"]);
    expect(report.results[0].error).toContain(
      'Socket 2 of the case ("header", official): the frames differ from the declared ones.',
    );
    expect(report.results[0].error).toContain("phx_close");
    expect(report.passed).toEqual(["S02"]);
  }, 15_000);

  it("counts the stop's time from the moment the stop was asked for, for every socket", async () => {
    // The raw client's sockets are closed in time, the official client's connections too late.
    // A wait that started when each socket's turn came would pass this server.
    const withinMs = 500;
    const { target } = await stopTarget({ joined: 1012, others: 1012 }, false, {
      stop: ({ connections }) => {
        const official = (connection: TestConnection): boolean =>
          connection.request.headers["sec-websocket-extensions"] !== undefined;
        setTimeout(() => {
          for (const connection of connections) if (!official(connection)) connection.close(1012);
        }, 0.8 * withinMs);
        setTimeout(() => {
          for (const connection of connections) if (official(connection)) connection.close(1012);
        }, 1.6 * withinMs);
      },
    });
    expect(target.plannedStop?.withinMs).toBe(withinMs);
    const report = await runCases(allCases, target, both);
    expect(report.failed).toEqual(["S01", "S02"]);
    for (const result of report.results)
      expect(result.error).toContain(
        'Socket 2 of the case ("header", official): the server did not close the connection within 500 ms.',
      );
  }, 15_000);

  it("fails both cases, in the stop's own words, when the stop throws", async () => {
    const { target, stops } = await stopTarget({ joined: 1012, others: 1012 }, false, {
      stop: () => {
        throw new Error("no such process");
      },
    });
    const report = await runCases(allCases, target, both);
    expect(report.failed).toEqual(["S01", "S02"]);
    expect(report.results.map((result) => result.error)).toEqual([
      "The planned stop failed: no such process",
      "The planned stop failed: no such process",
    ]);
    expect(stops()).toBe(1);
  }, 15_000);

  it("takes a stop whose `run` returns no promise, as a target file in JavaScript may have it", async () => {
    const { target } = await stopTarget({ joined: 1012, others: 1012 });
    const run = target.plannedStop?.run;
    const plain: ConformanceTarget = {
      ...target,
      plannedStop: {
        withinMs: 500,
        // The types ask for a promise. A file that is not type-checked may return none.
        run: (() => {
          void run?.();
        }) as unknown as () => Promise<void>,
      },
    };
    const report = await runCases(allCases, plain, both);
    expect(report.results.map((result) => result.error)).toEqual([undefined, undefined]);
    expect(report.passed).toEqual(["S01", "S02"]);
  }, 15_000);
});

describe("the planned stop of a right server, in each shape the target contract allows", () => {
  // A right server may resolve its stop at once or later, and may go on listening or be gone.
  // Each row is the right model with only its stop changed; every socket is closed with 1012.
  const late = 300;
  // The two texts a late stop fails with: which one comes depends on the Node version.
  const lateStopFails =
    /the close events of the official client|The official client did not try to connect again within 3000 ms\./;
  const rows: [string, "pass" | "the known limit", StopShape][] = [
    ["resolves at once and goes on listening (the model)", "pass", {}],
    ["stops listening and resolves at once (both real targets)", "pass", { stopsListening: true }],
    [
      `stops listening and resolves ${late} ms later`,
      "the known limit",
      { stopsListening: true, resolvesAfterMs: late },
    ],
    [
      `goes on listening and resolves ${late} ms later`,
      "the known limit",
      { resolvesAfterMs: late },
    ],
  ];

  it.each(rows)(
    "a stop that %s: %s",
    async (_name, expected, shape) => {
      const model = await startModel(undefined, shape);
      try {
        const report = await runCases(allCases, model.target, { only: ["S01", "S02"], timing });
        // The row is a right server: the last thing it sent on each of the four sockets open
        // at the stop is a close with 1012.
        expect(
          model.log.filter((connection) => !connection.afterStop).map((c) => c.events.at(-1)),
        ).toEqual(Array.from({ length: 4 }, () => ({ kind: "close", code: 1012 })));
        // The row has its shape: a server that stops listening lets no client in after the stop,
        // and one that goes on listening lets the official client in again.
        expect(model.log.some((connection) => connection.afterStop)).toBe(!shape.stopsListening);
        if (expected === "pass") {
          expect(report.results.map((result) => result.error)).toEqual([undefined, undefined]);
          expect(report.passed).toEqual(["S01", "S02"]);
        } else {
          // Known limit L1: a stop that resolves after the official client's first reconnect
          // (100 ms) fails S01 and S02 on a right server, for one of the two measured reasons.
          // A fix turns this row red; the fixer then expects "pass" here.
          const limit =
            "KNOWN LIMIT L1 (README, Limits): a run() that resolves later than 100 ms fails S01 and S02 on a right server. If this row no longer fails so, the limit has changed: correct the row and the limit together.";
          expect(report.failed, limit).toEqual(["S01", "S02"]);
          for (const result of report.results) expect(result.error, limit).toMatch(lateStopFails);
        }
      } finally {
        await model.stop();
      }
    },
    15_000,
  );
});

describe("the case of the frame limit", () => {
  /**
   * A server that answers a heartbeat whatever its payload, and closes with 1009 a text
   * frame over its real limit. Its target declares a limit of 1024 bytes.
   */
  async function limitTarget(realLimitBytes: number): Promise<ConformanceTarget> {
    server = await startTestServer({
      onUpgrade: () => ({ accept: true, protocol: "phoenix" }),
      onText: (connection, text) => {
        if (Buffer.byteLength(text) > realLimitBytes) return connection.close(1009);
        const [joinRef, ref, topic] = JSON.parse(text) as [null, string, string];
        connection.send(JSON.stringify(reply(joinRef, ref, topic, "ok", {})));
      },
    });
    return {
      name: "limited",
      sockets: [
        {
          label: "header",
          url: `${server.url}/socket`,
          credential: async () => ({ authToken: "good token" }),
          badCredential: async () => ({ authToken: "bad token" }),
          unmatchedTopic: "none:1",
          echo: { topic: (name) => `echo:${name}`, maxFrameBytes: 1024 },
        },
      ],
    };
  }

  it("passes a server whose limit is the declared one", async () => {
    const report = await runCases(allCases, await limitTarget(1024), { only: ["E08"], timing });
    expect(report.results[0].error).toBeUndefined();
    expect(report.passed).toEqual(["E08"]);
  });

  it("fails a server whose real limit is lower than the declared one", async () => {
    const report = await runCases(allCases, await limitTarget(200), { only: ["E08"], timing });
    expect(report.failed).toEqual(["E08"]);
    // The frame of exactly the declared limit was not answered.
    expect(report.results[0].error).toContain("phx_reply");
    expect(report.results[0].transcript[0].frames).toEqual([]);
  });
});

describe("the case of the reconnect", () => {
  /** A server with a topic that answers ok, whose header tokens work once or many times. */
  async function tokenTarget(worksOnce: boolean): Promise<ConformanceTarget> {
    const used = new Set<string>();
    let issued = 0;
    let topics = 0;
    server = await startTestServer({
      onUpgrade: (request) => {
        const token = String(request.headers["sec-websocket-protocol"] ?? "")
          .split(",")
          .map((protocol) => protocol.trim())
          .find((protocol) => protocol.startsWith("base64url.bearer.phx."));
        if (!token) return { accept: false, status: 403 };
        if (worksOnce && used.has(token)) return { accept: false, status: 403 };
        used.add(token);
        return { accept: true, protocol: "phoenix" };
      },
      onText: (connection, text) => {
        const [joinRef, ref, topic] = JSON.parse(text) as [string | null, string, string];
        connection.send(JSON.stringify(reply(joinRef, ref, topic, "ok", {})));
      },
    });
    return {
      name: worksOnce ? "a header token works once" : "a header token works many times",
      sockets: [
        {
          label: "header",
          url: `${server.url}/socket`,
          credential: async () => {
            issued += 1;
            return { authToken: `token-${issued}` };
          },
          badCredential: async () => ({ authToken: "" }),
          unmatchedTopic: "none:1",
          topic: {
            fresh: async () => {
              topics += 1;
              return { topic: `room:${topics}`, payload: {}, okResponse: {} };
            },
            refused: async () => ({ topic: "room:refused", payload: {}, response: {} }),
          },
        },
      ],
    };
  }

  it("passes a server whose header token is accepted again", async () => {
    const report = await runCases(allCases, await tokenTarget(false), { only: ["B11"], timing });
    expect(report.results[0].error).toBeUndefined();
    expect(report.passed).toEqual(["B11"]);
  });

  it("fails a server whose header token works once, and says why", async () => {
    const report = await runCases(allCases, await tokenTarget(true), { only: ["B11"], timing });
    expect(report.failed).toEqual(["B11"]);
    expect(report.results[0].error).toBe(
      "The official client did not open a second time. It sends the same header token every time it connects: a header token that works once cannot serve it.",
    );
  }, 15_000);
});

describe("what the runner compares", () => {
  const acceptsWithPhoenix: NonNullable<TestServerBehaviour["onUpgrade"]> = (request) =>
    request.headers["sec-websocket-protocol"] === undefined
      ? { accept: true }
      : { accept: true, protocol: "phoenix" };
  const note = JSON.stringify([null, null, "room:1", "note", {}]);

  /** A target that describes one test server with a header credential. */
  async function serverTarget(
    behaviour: TestServerBehaviour,
    more: Partial<SocketProfile> = {},
  ): Promise<ConformanceTarget> {
    await server?.stop();
    server = await startTestServer({ onUpgrade: acceptsWithPhoenix, ...behaviour });
    return {
      name: "compared",
      sockets: [
        {
          label: "header",
          url: `${server.url}/socket`,
          credential: async () => ({ authToken: "good token" }),
          badCredential: async () => ({ authToken: "bad token" }),
          unmatchedTopic: "none:1",
          ...more,
        },
      ],
    };
  }

  /** Runs one case of the test's own on a server, and gives the case's error. */
  async function errorOf(
    behaviour: TestServerBehaviour,
    run: (context: CaseContext) => Promise<void>,
  ): Promise<string | undefined> {
    const report = await runCases([testCase("T01", run)], await serverTarget(behaviour), {
      timing,
    });
    return report.results[0].error;
  }

  const onlyOpens = async (context: CaseContext): Promise<void> => {
    await context.rawOpen(context.target.sockets[0]);
  };

  it("fails a case that declared nothing when the server sends a frame", async () => {
    const error = await errorOf({ onOpen: (connection) => connection.send(note) }, onlyOpens);
    expect(error).toContain(
      'Socket 1 of the case ("header", raw): the frames differ from the declared ones.',
    );
    expect(error).toContain("note");
  });

  it("fails a case that declared nothing when the server closes the socket", async () => {
    const error = await errorOf(
      { onOpen: (connection) => void setTimeout(() => connection.close(1000), 20) },
      onlyOpens,
    );
    expect(error).toBe(
      'Socket 1 of the case ("header", raw): the connection must stay open, but it ended by the server, with the code 1000.',
    );
  });

  it("fails a case that declared nothing when the connection ends with no close frame", async () => {
    const error = await errorOf(
      { onOpen: (connection) => void setTimeout(() => connection.terminate(), 20) },
      onlyOpens,
    );
    expect(error).toContain("the connection must stay open, but it ended by the network");
  });

  it("fails a case when a frame comes after the ones it declared", async () => {
    const error = await errorOf(
      {
        onText: (connection) => {
          connection.send(JSON.stringify(reply(null, "1", "phoenix", "ok", {})));
          setTimeout(() => connection.send(note), 20);
        },
      },
      async (context) => {
        const socket = await context.rawOpen(context.target.sockets[0]);
        socket.sendFrame(heartbeat("1"));
        await context.arrived(socket, [reply(null, "1", "phoenix", "ok", {})]);
      },
    );
    expect(error).toContain("the frames differ from the declared ones.");
    expect(error).toContain("note");
  });

  it("passes a case that declared every frame, and says so in the transcript", async () => {
    const answered = [reply(null, "1", "phoenix", "ok", {})];
    const target = await serverTarget({
      onText: (connection) => connection.send(JSON.stringify(answered[0])),
    });
    const report = await runCases(
      [
        testCase("T01", async (context) => {
          const socket = await context.rawOpen(context.target.sockets[0]);
          socket.sendFrame(heartbeat("1"));
          await context.arrived(socket, answered);
        }),
      ],
      target,
      { timing },
    );
    expect(report.results[0].error).toBeUndefined();
    expect(report.results[0].transcript[0].declared).toEqual({
      upgrade: "accepted",
      frames: answered,
      end: "open",
    });
  });

  it("fails a case that opened no socket", async () => {
    expect(await errorOf({}, async () => undefined)).toBe("The case opened no socket.");
  });

  describe("a close that the case brings about", () => {
    const closedByText = async (context: CaseContext): Promise<void> => {
      const socket = await context.rawOpen(context.target.sockets[0]);
      await context.closes(socket, { code: 1011, cause: () => socket.sendText("not json") });
    };

    it("passes when the server closes with the declared code for it", async () => {
      const target = await serverTarget({ onText: (connection) => connection.close(1011) });
      const report = await runCases([testCase("T01", closedByText)], target, { timing });
      expect(report.results[0].error).toBeUndefined();
      expect(report.results[0].transcript[0]).toMatchObject({
        declared: { end: { by: "server", code: 1011 } },
        ended: { by: "server", code: 1011 },
      });
    });

    it("fails when the server closes by itself, before the cause", async () => {
      const error = await errorOf(
        { onOpen: (connection) => void setTimeout(() => connection.close(1011), 20) },
        closedByText,
      );
      expect(error).toBe(
        'Socket 1 of the case ("header", raw), before what must close it: the connection must stay open, but it ended by the server, with the code 1011.',
      );
    });

    it("fails when the server closes with another code", async () => {
      const error = await errorOf({ onText: (connection) => connection.close(1000) }, closedByText);
      expect(error).toContain(
        "the connection must be ended by the server, with the code 1011, but it is ended by the server, with the code 1000.",
      );
    });

    it("fails when the server ends the connection with no close frame", async () => {
      const error = await errorOf({ onText: (connection) => connection.terminate() }, closedByText);
      expect(error).toContain("must be ended by the server, with the code 1011");
      expect(error).toContain("ended by the network");
    });

    it("fails when the server does not close", async () => {
      const error = await errorOf({}, closedByText);
      expect(error).toContain("the server did not close the connection within 250 ms.");
    });
  });

  describe("a close that time alone brings about", () => {
    const closedByTime =
      (notBeforeMs: number) =>
      async (context: CaseContext): Promise<void> => {
        const socket = await context.rawOpen(context.target.sockets[0]);
        await context.closes(socket, {
          code: 1002,
          withinMs: 1_000,
          cause: { since: Date.now(), notBeforeMs },
        });
      };
    const closesAfter60: TestServerBehaviour = {
      onOpen: (connection) => void setTimeout(() => connection.close(1002), 60),
    };

    it("passes a close that is not sooner than the case allows", async () => {
      expect(await errorOf(closesAfter60, closedByTime(30))).toBeUndefined();
    });

    it("fails a close that is sooner", async () => {
      const error = await errorOf(closesAfter60, closedByTime(400));
      expect(error).toMatch(
        /^Socket 1 of the case \("header", raw\): closed after \d+ ms, sooner than 400 ms\.$/,
      );
    });
  });

  describe("a refusal", () => {
    const busy = { status: 503, body: '{"error":"busy"}', headers: { "retry-after": "1" } };
    const refusesBusy: TestServerBehaviour = {
      onUpgrade: () => ({
        accept: false,
        status: 503,
        headers: { "Retry-After": "1" },
        body: '{"error":"busy"}',
      }),
    };
    const declares =
      (refusal: { status: number; body: string; headers?: Record<string, string> }) =>
      async (context: CaseContext): Promise<void> => {
        const socket = await context.raw(context.target.sockets[0]);
        await context.refuses(socket, refusal);
      };

    it("passes with the declared status, body and header", async () => {
      const target = await serverTarget(refusesBusy);
      const report = await runCases([testCase("T01", declares(busy))], target, { timing });
      expect(report.results[0].error).toBeUndefined();
      expect(report.results[0].transcript[0].declared.upgrade).toEqual(busy);
    });

    it.each([
      ["another status", { ...busy, status: 403 }],
      ["another body", { ...busy, body: "" }],
      ["a header that is missing", { ...busy, headers: { "x-other": "1" } }],
    ])("fails with %s", async (_name, declared) => {
      const error = await errorOf(refusesBusy, declares(declared));
      expect(error).toContain(
        'Socket 1 of the case ("header", raw): the refusal of the upgrade request differs.',
      );
    });

    it("fails when the server accepts", async () => {
      expect(await errorOf({}, declares(busy))).toBe(
        'Socket 1 of the case ("header", raw): the upgrade request was accepted, and the case declares a refusal.',
      );
    });

    it("fails a socket that the case declared nothing for, when it is refused", async () => {
      const error = await errorOf(refusesBusy, async (context) => {
        await context.raw(context.target.sockets[0]).then((socket) => socket.handshake());
      });
      expect(error).toBe(
        'Socket 1 of the case ("header", raw): the upgrade request was refused with 503, and the case declares that it is accepted.',
      );
    });
  });

  it("fails a raw socket whose answer chose no subprotocol for a header credential", async () => {
    const error = await errorOf({ onUpgrade: () => ({ accept: true }) }, onlyOpens);
    expect(error).toBe(
      'Socket 1 of the case ("header", raw): the answer to the upgrade request chose the subprotocol null, not "phoenix".',
    );
  });

  it("fails an official client that was let in, when the case declares that it never is", async () => {
    const error = await errorOf({}, async (context) => {
      const client = await context.official(context.target.sockets[0]);
      client.connect();
      await until(() => client.opens() > 0, 500);
      context.neverOpens(client);
    });
    expect(error).toBe(
      'Socket 1 of the case ("header", official): the upgrade request was accepted, and the case declares a refusal.',
    );
  });

  it("fails the frame limit's case on a server that closes for the frame at the limit", async () => {
    // A server written by hand: it answers a frame of exactly the limit, closes with 1009 in the
    // same write, and keeps the connection open. It never sees the frame over the limit.
    const limit = 300;
    const held = new Set<Duplex>();
    const frameOf = (first: number, data: Buffer): Buffer =>
      Buffer.concat([
        Buffer.from(
          data.length < 126
            ? [first, data.length]
            : [first, 126, data.length >> 8, data.length & 0xff],
        ),
        data,
      ]);
    const http = createServer();
    http.on("upgrade", (request, socket: Duplex) => {
      held.add(socket);
      socket.on("error", () => undefined);
      const accept = createHash("sha1")
        .update(`${request.headers["sec-websocket-key"]}258EAFA5-E914-47DA-95CA-C5AB0DC85B11`)
        .digest("base64");
      socket.write(
        `HTTP/1.1 101 Switching Protocols\r\nUpgrade: websocket\r\nConnection: Upgrade\r\nSec-WebSocket-Accept: ${accept}\r\nSec-WebSocket-Protocol: phoenix\r\n\r\n`,
      );
      let buffer: Buffer = Buffer.alloc(0);
      let closed = false;
      socket.on("data", (chunk: Buffer) => {
        buffer = Buffer.concat([buffer, chunk]);
        for (;;) {
          if (buffer.length < 2) return;
          let length = buffer[1] & 0x7f;
          let offset = 2;
          if (length === 126) {
            if (buffer.length < 4) return;
            length = buffer.readUInt16BE(2);
            offset = 4;
          }
          if (buffer.length < offset + 4 + length) return;
          const key = buffer.subarray(offset, offset + 4);
          const data = Buffer.from(
            buffer
              .subarray(offset + 4, offset + 4 + length)
              .map((byte, index) => byte ^ key[index % 4]),
          );
          const opcode = buffer[0] & 0x0f;
          buffer = buffer.subarray(offset + 4 + length);
          if (opcode !== 1 || closed) continue;
          const [joinRef, ref, topic] = JSON.parse(data.toString()) as [null, string, string];
          const answer = frameOf(
            0x81,
            Buffer.from(JSON.stringify(reply(joinRef, ref, topic, "ok", {}))),
          );
          if (length >= limit) {
            closed = true;
            socket.write(Buffer.concat([answer, frameOf(0x88, Buffer.from([0x03, 0xf1]))]));
          } else socket.write(answer);
        }
      });
    });
    await new Promise<void>((done) => http.listen(0, "127.0.0.1", () => done()));
    try {
      const address = http.address();
      if (address === null || typeof address === "string") throw new Error("No port.");
      const target: ConformanceTarget = {
        name: "closes at the limit",
        sockets: [
          {
            label: "header",
            url: `ws://127.0.0.1:${address.port}/socket`,
            credential: async () => ({ authToken: "good token" }),
            badCredential: async () => ({ authToken: "bad token" }),
            unmatchedTopic: "none:1",
            echo: { topic: (name) => `echo:${name}`, maxFrameBytes: limit },
          },
        ],
      };
      const report = await runCases(allCases, target, { only: ["E08"], timing });
      expect(report.failed).toEqual(["E08"]);
      expect(report.results[0].error).toBe(
        'Socket 1 of the case ("header", raw), before what must close it: the connection must stay open, but it ended by the server, with the code 1009.',
      );
    } finally {
      for (const socket of held) socket.destroy();
      await new Promise<void>((done) => http.close(() => done()));
    }
  });

  it("ends the busy client of the idle limit's case at its fifth heartbeat", async () => {
    // A server with an idle limit of 300 ms: a socket that sends nothing is closed with 1002.
    const timers = new Map<TestConnection, NodeJS.Timeout>();
    const rearm = (connection: TestConnection): void => {
      clearTimeout(timers.get(connection));
      timers.set(
        connection,
        setTimeout(() => connection.close(1002), 300),
      );
    };
    const target = await serverTarget(
      {
        onOpen: rearm,
        onClose: (connection) => clearTimeout(timers.get(connection)),
        onText: (connection, text) => {
          rearm(connection);
          const [joinRef, ref, topic] = JSON.parse(text) as [null, string, string];
          connection.send(JSON.stringify(reply(joinRef, ref, topic, "ok", {})));
        },
      },
      { idleTimeoutMs: 300 },
    );
    const report = await runCases(allCases, target, { only: ["A14"], timing });
    expect(report.results[0].error).toBeUndefined();
    const busy = report.results[0].transcript.filter((entry) => entry.driver === "official");
    expect(busy).toHaveLength(1);
    expect(busy[0].frames).toHaveLength(5);
    expect(busy[0].frames.map((frame) => frame.slice(2))).toEqual(
      Array.from({ length: 5 }, () => ["phoenix", "phx_reply", { status: "ok", response: {} }]),
    );
  }, 15_000);

  describe("the case of the refused client", () => {
    const badToken = btoa("bad token").replace(/=/g, "");
    const isBad = (request: { headers: Record<string, unknown> }): boolean =>
      String(request.headers["sec-websocket-protocol"] ?? "").includes(badToken);
    const refused = { accept: false, status: 403 } as const;
    const only = { only: ["A07"], timing };

    it("passes a server that refuses the bad credential every time", async () => {
      const target = await serverTarget({
        onUpgrade: (request) => (isBad(request) ? refused : acceptsWithPhoenix(request)),
      });
      const report = await runCases(allCases, target, only);
      expect(report.results[0].error).toBeUndefined();
      expect(report.passed).toEqual(["A07"]);
    }, 30_000);

    it("fails a server that refuses the bad credential once and then accepts it", async () => {
      let bad = 0;
      const target = await serverTarget({
        onUpgrade: (request) => {
          if (!isBad(request)) return acceptsWithPhoenix(request);
          bad += 1;
          return bad === 1 ? refused : acceptsWithPhoenix(request);
        },
      });
      const report = await runCases(allCases, target, only);
      expect(report.failed).toEqual(["A07"]);
      expect(bad).toBe(2);
    }, 30_000);

    it("fails a server that never answers the first request with the bad credential", async () => {
      const target = await serverTarget({
        onUpgrade: (request) =>
          isBad(request) ? { accept: "never" } : acceptsWithPhoenix(request),
      });
      const report = await runCases(allCases, target, only);
      expect(report.failed).toEqual(["A07"]);
      expect(report.results[0].error).toContain("was not answered");
    }, 30_000);
  });

  it("keeps the two drivers out of the cases: a case opens a socket through its context", () => {
    const directory = resolve(dirname(fileURLToPath(import.meta.url)), "../conformance/cases");
    const files = readdirSync(directory).filter((name) => name.endsWith(".ts"));
    expect(files.length).toBeGreaterThan(5);
    for (const name of files) {
      const source = readFileSync(resolve(directory, name), "utf8");
      expect(source.includes("new PhoenixTestSocket"), name).toBe(false);
      expect(source.includes("openOfficialClient("), name).toBe(false);
    }
  });
});

describe("what a case is handed", () => {
  it("sends a header credential as the official client sends it", async () => {
    const target = await yesTarget();
    await runCases(
      [
        testCase("T01", async (context) => {
          await context.rawOpen(context.target.sockets[0]);
          await context.officialOpen(context.target.sockets[0]);
        }),
      ],
      target,
      { timing },
    );
    const [raw, official] = server?.requests ?? [];
    expect(raw.url).toBe("/socket/websocket?vsn=2.0.0");
    expect(raw.headers["sec-websocket-protocol"]).toBe(
      `phoenix, base64url.bearer.phx.${btoa("good token").replace(/=/g, "")}`,
    );
    expect(official.headers["sec-websocket-protocol"]).toBe(raw.headers["sec-websocket-protocol"]);
    expect(official.url).toBe("/socket/websocket?vsn=2.0.0");
  });

  it("sends a query credential in the query string, from both drivers", async () => {
    const target = await yesTarget({ credential: async () => ({ params: { ticket: "t1" } }) });
    const report = await runCases(
      [
        testCase("T01", async (context) => {
          await context.rawOpen(context.target.sockets[0]);
          await context.officialOpen(context.target.sockets[0]);
        }),
      ],
      target,
      { timing },
    );
    expect(report.failed).toEqual([]);
    const [raw, official] = server?.requests ?? [];
    expect(raw.url).toBe("/socket/websocket?vsn=2.0.0&ticket=t1");
    expect(raw.headers["sec-websocket-protocol"]).toBeUndefined();
    expect(official.url).toBe("/socket/websocket?ticket=t1&vsn=2.0.0");
  });

  it("sends no credential, a chosen credential and a chosen wire version", async () => {
    const target = await yesTarget();
    await runCases(
      [
        testCase("T01", async (context) => {
          const profile = context.target.sockets[0];
          await context.raw(profile, { credential: null }).then((socket) => socket.handshake());
          await context
            .raw(profile, { credential: await profile.badCredential(), vsn: "9.0.0" })
            .then((socket) => socket.handshake());
        }),
      ],
      target,
      { timing },
    );
    const [none, bad] = server?.requests ?? [];
    expect(none.headers["sec-websocket-protocol"]).toBeUndefined();
    expect(none.url).toBe("/socket/websocket?vsn=2.0.0");
    expect(bad.headers["sec-websocket-protocol"]).toContain(btoa("bad token").replace(/=/g, ""));
    expect(bad.url).toBe("/socket/websocket?vsn=9.0.0");
  });

  it("fails the case when a socket that must open is refused", async () => {
    server = await startTestServer({ onUpgrade: () => ({ accept: false, status: 403 }) });
    const target: ConformanceTarget = {
      name: "refuses",
      sockets: [
        {
          label: "query",
          url: `${server.url}/socket`,
          credential: async () => ({ params: { ticket: "t" } }),
          badCredential: async () => ({ params: { ticket: "no" } }),
          unmatchedTopic: "none:1",
        },
      ],
    };
    const report = await runCases(
      [
        testCase("T01", (context) => context.rawOpen(context.target.sockets[0]).then(() => {})),
        testCase("T02", (context) =>
          context.officialOpen(context.target.sockets[0]).then(() => {}),
        ),
      ],
      target,
      { timing },
    );
    expect(report.failed).toEqual(["T01", "T02"]);
    expect(report.results[0].error).toContain("403");
    expect(report.results[1].error).toContain("did not open");
  });

  it("names the socket a case failed on", async () => {
    const target = await yesTarget();
    const report = await runCases(
      [
        testCase("T01", (context) =>
          context.eachSocket(context.target.sockets, async () => {
            throw new Error("wrong answer");
          }),
        ),
      ],
      target,
    );
    expect(report.results[0].error).toBe('On the socket "header": wrong answer');
  });

  it("says which frames differ when a transcript is not the expected one", async () => {
    const target = await yesTarget();
    const report = await runCases(
      [
        testCase("T01", async (context) => {
          const socket = await context.rawOpen(context.target.sockets[0]);
          socket.sendFrame(heartbeat("1"));
          await context.transcript(socket, [reply(null, "1", "phoenix", "error", {})]);
        }),
        testCase("T02", async (context) => {
          const socket = await context.rawOpen(context.target.sockets[0]);
          socket.sendFrame(heartbeat("1"));
          socket.sendFrame(heartbeat("2"));
          await context.transcript(socket, [reply(null, "1", "phoenix", "ok", {})]);
        }),
        testCase("T03", async (context) => {
          const socket = await context.rawOpen(context.target.sockets[0]);
          await context.transcript(socket, [reply(null, "1", "phoenix", "ok", {})]);
        }),
      ],
      target,
      { timing },
    );
    expect(report.failed).toEqual(["T01", "T02", "T03"]);
    expect(report.results[0].error).toContain("error");
    expect(report.results[2].error).toContain("phx_reply");
  });

  it("fails a quiet wait on a socket that the server closed", async () => {
    server = await startTestServer({
      onUpgrade: () => ({ accept: true, protocol: "phoenix" }),
      onText: (connection, text) => {
        const [joinRef, ref, topic] = JSON.parse(text) as [null, string, string];
        connection.send(JSON.stringify(reply(joinRef, ref, topic, "ok", {})));
        connection.close(1000);
      },
    });
    const target: ConformanceTarget = {
      name: "hangs up",
      sockets: [
        {
          label: "header",
          url: `${server.url}/socket`,
          credential: async () => ({ authToken: "good token" }),
          badCredential: async () => ({ authToken: "bad token" }),
          unmatchedTopic: "none:1",
        },
      ],
    };
    const report = await runCases(
      [
        testCase("T01", async (context) => {
          const socket = await context.rawOpen(context.target.sockets[0]);
          socket.sendFrame(heartbeat("1"));
          await context.transcript(socket, [reply(null, "1", "phoenix", "ok", {})]);
        }),
        testCase("T02", async (context) => {
          const client = await context.officialOpen(context.target.sockets[0], {
            heartbeatIntervalMs: 50,
          });
          await vi.waitFor(() => expect(client.sent()).toHaveLength(1));
          await context.transcript(client, [reply(null, client.sent()[0][1], "phoenix", "ok", {})]);
        }),
      ],
      target,
      { timing },
    );
    const ended = "the connection must stay open, but it ended by the server, with the code 1000.";
    expect(report.results.map((result) => result.error)).toEqual([
      `Socket 1 of the case ("header", raw): ${ended}`,
      `Socket 1 of the case ("header", official): ${ended}`,
    ]);
  });
});

describe("the official client helper", () => {
  it("needs the built-in WebSocket", () => {
    vi.stubGlobal("WebSocket", undefined);
    expect(() =>
      openOfficialClient({ url: "ws://127.0.0.1:1/socket", credential: { authToken: "t" } }),
    ).toThrow("Node 22 or newer is needed");
  });

  it("records what the client sent and what it received, and counts opens and closes", async () => {
    const target = await yesTarget();
    const client = openOfficialClient({
      url: target.sockets[0].url,
      credential: { authToken: "good token" },
      heartbeatIntervalMs: 40,
    });
    try {
      expect(client.url()).toBe(`${target.sockets[0].url}/websocket?vsn=2.0.0`);
      client.connect();
      await vi.waitFor(() => expect(client.frames().length).toBeGreaterThanOrEqual(2));
      expect(client.opens()).toBe(1);
      expect(client.isConnected()).toBe(true);
      const [first] = client.sent();
      expect(first.slice(2)).toEqual(["phoenix", "heartbeat", {}]);
      expect(client.frames()[0]).toEqual([
        null,
        first[1],
        "phoenix",
        "phx_reply",
        { status: "ok", response: {} },
      ]);
      server?.closeAll(1012);
      await vi.waitFor(() => expect(client.closes()).toEqual([{ code: 1012 }]));
    } finally {
      client.stop();
    }
  });

  it("keeps what is not a frame away from the official client, and records it", async () => {
    const version1 = JSON.stringify({
      topic: "phoenix",
      event: "phx_reply",
      ref: "1",
      payload: {},
    });
    const arrayPayload = JSON.stringify([null, "1", "phoenix", "phx_reply", []]);
    let answered = false;
    server = await startTestServer({
      onUpgrade: () => ({ accept: true, protocol: "phoenix" }),
      onText: (connection, text) => {
        const [joinRef, ref, topic] = JSON.parse(text) as [null, string, string];
        if (!answered) {
          answered = true;
          connection.send("this is not a frame");
          connection.send(version1);
          connection.send(arrayPayload);
          connection.sendBinary(new Uint8Array([0, 1, 2, 3]));
        }
        connection.send(JSON.stringify(reply(joinRef, ref, topic, "ok", {})));
      },
    });
    const client = openOfficialClient({
      url: `${server.url}/socket`,
      credential: { authToken: "good token" },
      heartbeatIntervalMs: 50,
    });
    try {
      client.connect();
      await vi.waitFor(() => expect(client.frames().length).toBeGreaterThanOrEqual(1));
      const [first] = client.sent();
      expect(client.frames()[0]).toEqual(reply(null, first[1], "phoenix", "ok", {}));
      expect(client.unreadable()).toEqual([
        { kind: "text", detail: "this is not a frame", after: 0 },
        { kind: "text", detail: version1, after: 0 },
        { kind: "text", detail: arrayPayload, after: 0 },
        { kind: "binary", detail: "4 bytes", after: 0 },
      ]);
    } finally {
      client.stop();
    }
  });

  it("says how its connection ended, when this side did not ask for it", async () => {
    const target = await yesTarget();
    const client = openOfficialClient({
      url: target.sockets[0].url,
      credential: { authToken: "good token" },
    });
    try {
      client.connect();
      await vi.waitFor(() => expect(client.opens()).toBe(1));
      expect(client.ended()).toBeUndefined();
      // A reconnect of this side is not an end.
      client.reconnect();
      await vi.waitFor(() => expect(client.opens()).toBe(2));
      expect(client.closes()).toHaveLength(1);
      expect(client.ended()).toBeUndefined();
      server?.closeAll(1000);
      await vi.waitFor(() =>
        expect(client.ended()).toEqual({ by: "server", code: 1000, reason: "" }),
      );
    } finally {
      client.stop();
    }
  });

  it("sends the same header token at a reconnect, and a new query credential", async () => {
    const target = await yesTarget();
    const header = openOfficialClient({
      url: target.sockets[0].url,
      credential: { authToken: "good token" },
    });
    const query = openOfficialClient({
      url: target.sockets[0].url,
      credential: { params: { token: "first" } },
    });
    try {
      header.connect();
      await vi.waitFor(() => expect(header.opens()).toBe(1));
      header.reconnect({ authToken: "another" });
      await vi.waitFor(() => expect(header.opens()).toBe(2));
      const [one, two] = server?.requests ?? [];
      expect(one.headers["sec-websocket-protocol"]).toContain(btoa("good token").replace(/=/g, ""));
      expect(two.headers["sec-websocket-protocol"]).toBe(one.headers["sec-websocket-protocol"]);

      query.connect();
      await vi.waitFor(() => expect(query.opens()).toBe(1));
      query.reconnect({ params: { token: "second" } });
      await vi.waitFor(() => expect(query.opens()).toBe(2));
      const [, , three, four] = server?.requests ?? [];
      expect(three.url).toContain("token=first");
      expect(four.url).toContain("token=second");
    } finally {
      header.stop();
      query.stop();
    }
  });

  it("keeps apart what comes after the first close that the client did not ask for", async () => {
    // The server answers a join, closes with 1012, and answers the join again on the next connection.
    let joins = 0;
    server = await startTestServer({
      onUpgrade: () => ({ accept: true, protocol: "phoenix" }),
      onText: (connection, text) => {
        const [joinRef, ref, topic, event] = JSON.parse(text) as [string, string, string, string];
        connection.send(JSON.stringify(reply(joinRef, ref, topic, "ok", {})));
        if (event !== "phx_join") return;
        joins += 1;
        if (joins === 1) connection.close(1012);
      },
    });
    const client = openOfficialClient({
      url: `${server.url}/socket`,
      credential: { authToken: "good token" },
      rejoinAfterMs: () => 50,
    });
    try {
      client.connect();
      client.channel("room:1", {}).join();
      await vi.waitFor(() => expect(client.framesAfterEnd()).toHaveLength(1));
      const [first, second] = client.sent().filter((frame) => frame[3] === "phx_join");
      expect(client.frames()).toEqual([reply(first[0], first[1], "room:1", "ok", {})]);
      expect(client.framesAfterEnd()).toEqual([reply(second[0], second[1], "room:1", "ok", {})]);
      expect(client.ended()).toEqual({ by: "server", code: 1012, reason: "" });
    } finally {
      client.stop();
    }
  });

  it("counts each upgrade request where it is made, with how it was answered", async () => {
    server = await startTestServer({
      onUpgrade: (request) =>
        String(request.headers["sec-websocket-protocol"]).includes(
          btoa("good token").replace(/=/g, ""),
        )
          ? { accept: true, protocol: "phoenix" }
          : { accept: false, status: 403 },
    });
    const accepted = openOfficialClient({
      url: `${server.url}/socket`,
      credential: { authToken: "good token" },
    });
    const refused = openOfficialClient({
      url: `${server.url}/socket`,
      credential: { authToken: "bad token" },
    });
    try {
      expect(accepted.attempts()).toEqual([]);
      accepted.connect();
      await vi.waitFor(() =>
        expect(accepted.attempts()).toEqual([{ opened: true, failed: false }]),
      );
      refused.connect();
      await vi.waitFor(() =>
        expect(refused.attempts()[0]).toEqual({ opened: false, failed: true }),
      );
      expect(refused.opens()).toBe(0);
    } finally {
      accepted.stop();
      refused.stop();
    }
  });
});
