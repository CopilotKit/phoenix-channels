import { afterEach, describe, expect, it } from "vitest";
import { cases, runConformance } from "../conformance.js";
import { startOwnServer, type OwnServer } from "./support/own-server.js";

const timing = { replyMs: 1000, openMs: 2000, quietMs: 150 };

describe("the conformance suite against the package's own server", () => {
  let own: OwnServer | undefined;
  afterEach(async () => {
    await own?.stop();
    own = undefined;
  });

  it("passes every case, with nothing not offered", { timeout: 120_000 }, async () => {
    own = await startOwnServer();
    const report = await runConformance(own.target, { timing });
    expect(report.failed).toEqual([]);
    expect(report.notOffered).toEqual([]);
    expect(report.passed).toEqual(cases.map((entry) => entry.id));
    expect(report.ok).toBe(true);
    for (const result of report.results)
      for (const socket of result.transcript)
        expect(socket.unreadable, `${result.id} ${socket.socket}`).toBeUndefined();
    // The failures the echo topic makes on purpose, and no other: the join of E06, and the
    // handler of the message that makes the topic fail in B09 and B10.
    const failures = own.errors.map(({ where }) =>
      where.during === "join" ? `join ${where.topic}` : `${where.during} ${where.event}`,
    );
    expect(failures.sort()).toEqual(["join echo:e06", "message crash", "message crash"]);
  });
});
