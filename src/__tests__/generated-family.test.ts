import { describe, expect, it } from "vitest";
import { cases, runConformance } from "../conformance.js";
import { kindOf, mutationsOf, wrongLimits, type Generated } from "./support/generated-family.js";
import { startModel, type ConnectionLog } from "./support/model-server.js";

/*
 * The generated family. The hand-made wrong servers of the bite matrix show the faults that
 * somebody thought of. This family is made by rule: for each case, the right model server
 * with one thing changed at one place of that case's own conversation. Each such server must
 * fail the case it was made from. A case that passes on one of them does not look at
 * everything a server sent, and a new case is held to this without a line written for it.
 *
 * The family has one generator (`mutationsOf` and `wrongLimits`) and one size. The two tables
 * below pin it: how many servers each case has, and how many there are of each kind. A kind
 * that is no longer generated, or a case whose conversation changed, fails this test.
 */

const timing = { replyMs: 250, openMs: 1_000, quietMs: 100 };
/** How many servers run at one time. Each has its own port; the cases mostly wait. */
const atOneTime = 16;

/** The servers of each case: the same on every Node the suite runs on. */
const serversOf: Record<string, number> = {
  A01: 15,
  A02: 15,
  A03: 15,
  A04: 15,
  A05: 8,
  A06: 31,
  A07: 15,
  A08: 23,
  A09: 23,
  A10: 12,
  A11: 15,
  A12: 15,
  A13: 8,
  A14: 32,
  B01: 8,
  B02: 12,
  B03: 16,
  B04: 20,
  B05: 28,
  B06: 24,
  B07: 20,
  B08: 12,
  B09: 20,
  B10: 16,
  B11: 16,
  E01: 24,
  E02: 32,
  E03: 48,
  E04: 16,
  E05: 24,
  E06: 8,
  E07: 24,
  E08: 13,
  S01: 24,
  S02: 16,
};

/** The servers of each kind: the nine kinds of mutation, and the four limits kept wrongly. */
const kindsOf: Record<string, number> = {
  altered: 94,
  body: 7,
  cut: 7,
  drop: 170,
  extra: 157,
  flip: 69,
  protocol: 46,
  status: 7,
  "wrong-close": 101,
  "frame-limit-off-by-one": 1,
  "idle-limit-for-all": 1,
  "idle-limit-too-short": 1,
  "stop-too-late-for-one-client": 2,
};

const tally = (names: readonly string[]): Record<string, number> => {
  const counts: Record<string, number> = {};
  for (const name of names) counts[name] = (counts[name] ?? 0) + 1;
  return counts;
};

async function runOn(
  wrong: Generated["wrong"] | undefined,
  caseId: string,
): Promise<{ status: string; error?: string; log: readonly ConnectionLog[] }> {
  const model = await startModel(wrong);
  try {
    const report = await runConformance(model.target, { only: [caseId], timing });
    const [result] = report.results;
    return { status: result.status, error: result.error, log: model.log };
  } finally {
    await model.stop();
  }
}

async function inPool<T>(jobs: readonly T[], work: (job: T) => Promise<void>): Promise<void> {
  let next = 0;
  await Promise.all(
    Array.from({ length: atOneTime }, async () => {
      for (let job = jobs[next++]; job !== undefined; job = jobs[next++]) await work(job);
    }),
  );
}

describe("the model server", () => {
  it("passes every case of the suite", async () => {
    const model = await startModel();
    try {
      const report = await runConformance(model.target, { timing });
      expect(report.results.map((result) => result.error)).toEqual(cases.map(() => undefined));
      expect(report.passed).toEqual(cases.map((entry) => entry.id));
      expect(report.ok).toBe(true);
    } finally {
      await model.stop();
    }
  }, 60_000);
});

describe("the generated family", () => {
  it("has its pinned size, and fails every case on every server generated from it", async () => {
    const family: Generated[] = [];
    const notRight: string[] = [];
    await inPool(cases, async ({ id }) => {
      const right = await runOn(undefined, id);
      if (right.status !== "pass") notRight.push(`${id}: ${right.error}`);
      else for (const wrong of mutationsOf(right.log)) family.push({ caseId: id, wrong });
    });
    expect(notRight, "each case passes on the right model, alone").toEqual([]);
    family.push(...wrongLimits);
    const survivors: string[] = [];
    await inPool(family, async ({ caseId, wrong }) => {
      const result = await runOn(wrong, caseId);
      if (result.status !== "fail")
        survivors.push(`${caseId} ${result.status} on ${JSON.stringify(wrong)}`);
    });
    console.log(
      `--- the generated family: ${family.length} servers for ${cases.length} cases, ` +
        `${survivors.length} passed (Node ${process.versions.node})`,
    );
    // First the servers that passed: they are the finding. Then the size.
    expect(survivors).toEqual([]);
    // One generator, one size: exactly these servers for each case, and of each kind.
    expect(tally(family.map((entry) => entry.caseId))).toEqual(serversOf);
    expect(tally(family.map((entry) => kindOf(entry.wrong)))).toEqual(kindsOf);
  }, 180_000);
});
