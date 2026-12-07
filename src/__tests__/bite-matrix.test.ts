import { describe, expect, it } from "vitest";
import { cases, runConformance } from "../conformance.js";
import { startWrongServer, type WrongServerName } from "./support/wrong-servers.js";

/**
 * The bite matrix: for each case, the wrong servers it may pass on. Most
 * cases may pass on none. A case that passes against `silent` or `refuse-all`
 * asserts nothing; a case that passes against `yes` and is not listed for it
 * asserts too little. A new case needs a row here: a case with no row fails
 * this test.
 */
/**
 * The servers that are `yes` with a defect that only some cases can see. Every case that
 * passes on `yes` passes on them too; the cases that see the defect must fail.
 */
const likeYes: readonly WrongServerName[] = [
  "yes",
  "yes-low-limit",
  "yes-three-at-a-time",
  "yes-says-goodbye",
];

const mayPassOn: Record<string, readonly WrongServerName[]> = {
  A01: likeYes,
  A02: [],
  A03: [],
  A04: [],
  A05: [],
  A06: likeYes,
  A07: [],
  A08: likeYes,
  A09: [],
  A10: [],
  A11: likeYes,
  A12: [],
  A13: [],
  A14: [],
  B01: likeYes,
  B02: [],
  B03: [],
  B04: [],
  B05: [],
  B06: likeYes,
  B07: [],
  B08: [],
  B09: [],
  B10: [],
  B11: likeYes,
  E01: [],
  E02: [],
  E03: [],
  E04: [],
  E05: [],
  E06: [],
  E07: [],
  E08: [],
  S01: [],
  // The stop of this server is right for a socket that holds no topic: 1012, and no frame.
  S02: ["yes-says-goodbye"],
};

const servers: readonly WrongServerName[] = [
  "silent",
  "refuse-all",
  "yes",
  "yes-noise",
  "yes-low-limit",
  "yes-hangs-up",
  "yes-three-at-a-time",
  "yes-says-goodbye",
];
const timing = { replyMs: 250, openMs: 1_000, quietMs: 100 };

describe("the bite matrix", () => {
  it("has one row for each case of the suite", () => {
    expect(Object.keys(mayPassOn)).toEqual(cases.map((entry) => entry.id));
  });

  it.each(servers)(
    "the suite passes on the wrong server `%s` only where the matrix says it may",
    async (name) => {
      const server = await startWrongServer(name);
      try {
        const lines: string[] = [];
        const report = await runConformance(server.target, {
          timing,
          log: (line) => lines.push(line),
        });
        // Shown with --silent=false: why each case failed on this server.
        console.log(
          [
            `--- ${name}: ${report.results.length} cases, ${report.passed.length} passed, ` +
              `${report.failed.length} failed, ${report.notOffered.length} not offered`,
            ...lines,
          ].join("\n"),
        );
        expect(report.notOffered).toEqual([]);
        expect(report.passed).toEqual(
          cases.map((entry) => entry.id).filter((id) => mayPassOn[id]?.includes(name)),
        );
        expect(report.passed.length + report.failed.length).toBe(cases.length);
      } finally {
        await server.stop();
      }
    },
    120_000,
  );
});
