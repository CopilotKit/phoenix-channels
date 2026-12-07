import { describe, expect, it } from "vitest";
import { runConformance } from "../conformance.js";
import type { ConformanceReport, ConformanceTarget } from "../conformance/target.js";
import { startModel } from "./support/model-server.js";

/*
 * What a target supplies never makes a run wait for ever. A target hands the suite functions,
 * and a wrong server's target may hand it one that never settles. The rows below are made by
 * rule: every function member of the model's target is found by a walk, and for each one the
 * right model runs with that one function replaced by one that never settles. The run must
 * still end with a report, within the deadline, and the cases that reach the function must be
 * failed in it. A function that is added to a target and has no row here fails the first test.
 */

const timing = { replyMs: 250, openMs: 1_000, quietMs: 100 };

/** The path of every function member of a value: `sockets[0].topic.fresh`. */
function functionPaths(value: unknown, path = ""): string[] {
  if (typeof value === "function") return [path];
  if (typeof value !== "object" || value === null) return [];
  return Object.entries(value).flatMap(([key, member]) =>
    functionPaths(member, Array.isArray(value) ? `${path}[${key}]` : path ? `${path}.${key}` : key),
  );
}

/** A copy of the value in which the function at `at` is `instead`. */
function withFunction<T>(value: T, at: string, instead: () => unknown, path = ""): T {
  if (typeof value === "function") return (path === at ? instead : value) as T;
  if (typeof value !== "object" || value === null) return value;
  if (Array.isArray(value))
    return value.map((member: unknown, index) =>
      withFunction(member, at, instead, `${path}[${index}]`),
    ) as T;
  return Object.fromEntries(
    Object.entries(value).map(([key, member]) => [
      key,
      withFunction(member, at, instead, path ? `${path}.${key}` : key),
    ]),
  ) as T;
}

const caseDeadline = "The case did not end within 10000 ms.";

/**
 * One row for each function: the cases that are selected, which all reach it; the deadline
 * that holds it; and the reason each of those cases must be failed with.
 */
const rows: Record<
  string,
  { readonly only: readonly string[]; readonly deadlineMs: number; readonly reason: string }
> = {
  "sockets[0].credential": { only: ["A13"], deadlineMs: 10_000, reason: caseDeadline },
  "sockets[0].badCredential": { only: ["A03"], deadlineMs: 10_000, reason: caseDeadline },
  "sockets[0].customRefusal.credential": {
    only: ["A05"],
    deadlineMs: 10_000,
    reason: caseDeadline,
  },
  "sockets[0].topic.fresh": { only: ["B01"], deadlineMs: 10_000, reason: caseDeadline },
  "sockets[0].topic.refused": { only: ["B02"], deadlineMs: 10_000, reason: caseDeadline },
  // Not awaited: the function gives a name at once. A promise in its place is a wrong name.
  "sockets[0].echo.topic": {
    only: ["E01"],
    deadlineMs: 10_000,
    reason: "The join was not answered.",
  },
  "sockets[1].credential": { only: ["A01"], deadlineMs: 10_000, reason: caseDeadline },
  "sockets[1].badCredential": { only: ["A03"], deadlineMs: 10_000, reason: caseDeadline },
  // The stop has the deadline of the cases that wait for it: 10 s and the stop's own time.
  "plannedStop.run": {
    only: ["S01", "S02"],
    deadlineMs: 10_300,
    reason: "The planned stop failed: `plannedStop.run()` did not settle within 10300 ms.",
  },
};

/** What the run has left to do beside the wait: open its sockets, and close them. */
const slackMs = 2_000;

describe("a function of the target that never settles", () => {
  it("has one row for each function that the model's target supplies", async () => {
    const model = await startModel();
    await model.stop();
    expect(functionPaths(model.target).sort()).toEqual(Object.keys(rows).sort());
  });

  describe.concurrent.each(Object.entries(rows))("%s", (path, row) => {
    it(`ends the run with a report, and fails ${row.only.join(" and ")}`, async () => {
      const model = await startModel();
      let calls = 0;
      const target: ConformanceTarget = withFunction(model.target, path, () => {
        calls += 1;
        return new Promise(() => undefined);
      });
      const limitMs = row.deadlineMs + slackMs;
      const started = Date.now();
      let late: NodeJS.Timeout | undefined;
      try {
        const report: ConformanceReport | undefined = await Promise.race([
          runConformance(target, { only: row.only, timing }),
          new Promise<undefined>((resolve) => {
            late = setTimeout(() => resolve(undefined), limitMs);
          }),
        ]);
        expect(calls, "the selected cases reach the function").toBeGreaterThan(0);
        if (report === undefined)
          throw new Error(`No report within ${limitMs} ms: the run did not end.`);
        expect(Date.now() - started).toBeLessThan(limitMs);
        expect(report.failed).toEqual(row.only);
        expect(report.passed).toEqual([]);
        expect(report.ok).toBe(false);
        for (const result of report.results) expect(result.error).toContain(row.reason);
      } finally {
        clearTimeout(late);
        await model.stop();
      }
    }, 20_000);
  });
});
