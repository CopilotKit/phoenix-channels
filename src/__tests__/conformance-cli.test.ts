import { mkdirSync, readFileSync, rmSync, writeFileSync } from "node:fs";
import { dirname, resolve } from "node:path";
import { fileURLToPath } from "node:url";
import { afterAll, beforeAll, describe, expect, it } from "vitest";
import { main } from "../conformance/command.js";
import type { ConformanceCase } from "../conformance/context.js";
import { runCases } from "../conformance/runner.js";
import type { ConformanceReport, ConformanceTarget, RunOptions } from "../conformance/target.js";
import { startTestServer, type TestServer } from "./support/test-server.js";

// Target files are written under the repository, never under the system's temporary directory.
const directory = resolve(dirname(fileURLToPath(import.meta.url)), "../../.tmp-test");

/** A server that accepts every upgrade and sends nothing: a case that opens a socket passes on it. */
let server: TestServer | undefined;
const timing = { replyMs: 250, openMs: 1_000, quietMs: 50 };

const targetSource = (name: string): string => `
export default {
  name: ${JSON.stringify(name)},
  sockets: [
    {
      label: "header",
      url: ${JSON.stringify(`${server?.url}/socket`)},
      credential: async () => ({ authToken: "t" }),
      badCredential: async () => ({ authToken: "no" }),
      unmatchedTopic: "none:1",
    },
  ],
};
`;

function testCase(id: string, passes: boolean, offered = true): ConformanceCase {
  return {
    id,
    title: `the case ${id}`,
    needs: offered ? null : "a thing",
    requiredBy: "a test",
    offered: () => offered,
    // A case opens a socket: a case that opened none has shown nothing, and fails.
    run: async (context) => {
      await context.rawOpen(context.target.sockets[0]);
      if (!passes) throw new Error(`${id} was answered wrongly`);
    },
  };
}

/** A runner with a case list of the test's own, in place of the real one. */
function runnerOf(cases: readonly ConformanceCase[]) {
  return (target: ConformanceTarget, options?: RunOptions): Promise<ConformanceReport> =>
    runCases(cases, target, { ...options, timing });
}

function write(name: string, text: string): string {
  const path = resolve(directory, name);
  writeFileSync(path, text);
  return path;
}

beforeAll(async () => {
  mkdirSync(directory, { recursive: true });
  server = await startTestServer({ onUpgrade: () => ({ accept: true, protocol: "phoenix" }) });
});

afterAll(async () => {
  rmSync(directory, { recursive: true, force: true });
  await server?.stop();
});

describe("the command", () => {
  it("returns 0 when no case failed, and prints one line for each case and the counts", async () => {
    const lines: string[] = [];
    const reportFile = resolve(directory, "green.json");
    const code = await main(
      [write("green.mjs", targetSource("green")), "--not-offered", "T02", "--report", reportFile],
      (line) => lines.push(line),
      runnerOf([testCase("T01", true), testCase("T02", true, false)]),
    );
    expect(code).toBe(0);
    expect(JSON.parse(readFileSync(reportFile, "utf8"))).toMatchObject({ ok: true, why: [] });
    expect(lines).toHaveLength(3);
    expect(lines[0]).toContain("PASS");
    expect(lines[0]).toContain("T01");
    expect(lines[1]).toContain("NOT OFFERED");
    expect(lines[2]).toBe("green: 1 passed, 0 failed, 1 not offered");
  });

  it("returns 1 when a case failed, and prints why", async () => {
    const lines: string[] = [];
    const code = await main(
      [write("red.mjs", targetSource("red"))],
      (line) => lines.push(line),
      runnerOf([testCase("T01", true), testCase("T02", false)]),
    );
    expect(code).toBe(1);
    expect(lines[1]).toContain("FAIL");
    expect(lines[1]).toContain("T02 was answered wrongly");
    expect(lines[2]).toBe("red: 1 passed, 1 failed, 0 not offered");
    expect(lines[3]).toBe("Not a pass: 1 failed: T02.");
    expect(lines).toHaveLength(4);
  });

  it("takes a target file whose default export is a function", async () => {
    const source = targetSource("made").replace(
      "export default {",
      "export default async () => ({",
    );
    const lines: string[] = [];
    const code = await main(
      [write("function.mjs", source.replace(/\};\s*$/, "});\n"))],
      (line) => lines.push(line),
      runnerOf([testCase("T01", true)]),
    );
    expect(code).toBe(0);
    expect(lines.at(-1)).toBe("made: 1 passed, 0 failed, 0 not offered");
  });

  it("writes the report as JSON when asked", async () => {
    const reportFile = resolve(directory, "report.json");
    const code = await main(
      [write("report.mjs", targetSource("reported")), "--report", reportFile],
      () => undefined,
      runnerOf([testCase("T01", true), testCase("T02", false)]),
    );
    expect(code).toBe(1);
    const report: unknown = JSON.parse(readFileSync(reportFile, "utf8"));
    expect(report).toMatchObject({
      target: "reported",
      passed: ["T01"],
      failed: ["T02"],
      ok: false,
      why: ["1 failed: T02"],
    });
  });

  it("runs only the ids it is given", async () => {
    const lines: string[] = [];
    const code = await main(
      [write("only.mjs", targetSource("only")), "--only", "T02,T03"],
      (line) => lines.push(line),
      runnerOf([testCase("T01", false), testCase("T02", true), testCase("T03", true)]),
    );
    expect(code).toBe(0);
    expect(lines.at(-1)).toBe("only: 2 passed, 0 failed, 0 not offered");
  });

  // Each row says what the command prints first: the exit code 2 has many causes, and the
  // file `x.mjs` of the last two rows does not exist, which is one of them.
  it.each([
    ["no target file", [], "No target file was given."],
    [
      "a file that does not exist",
      [resolve(directory, "absent.mjs")],
      `Cannot load the target file ${resolve(directory, "absent.mjs")}: `,
    ],
    ["an option it does not know", ["x.mjs", "--verbose"], "Unknown option --verbose."],
    ["an option with no value", ["x.mjs", "--report"], "--report needs a value."],
  ])("returns 2 for %s", async (_name, argv, first) => {
    const lines: string[] = [];
    expect(await main(argv, (line) => lines.push(line), runnerOf([]))).toBe(2);
    expect(lines[0]).toContain(first);
  });

  it("returns 2 for a target file that does not describe a target", async () => {
    const lines: string[] = [];
    const code = await main(
      [write("shapeless.mjs", "export default { name: 'x' };\n")],
      (line) => lines.push(line),
      runnerOf([]),
    );
    expect(code).toBe(2);
    expect(lines[0]).toContain("shapeless.mjs");
  });

  it("returns 2 for a target file that throws when it is loaded", async () => {
    const lines: string[] = [];
    const code = await main(
      [write("throws.mjs", "throw new Error('a setting is not set');\n")],
      (line) => lines.push(line),
      runnerOf([]),
    );
    expect(code).toBe(2);
    // The words of the throw: a file that exports nothing is refused too, in other words.
    expect(lines[0]).toContain("a setting is not set");
  });

  // The function a target file exports, and the file's own load, are the target's. Neither
  // may hold the command: the load has a deadline, a minute by default and 300 ms here.
  it.concurrent.each([
    [
      "whose function never settles",
      "function-never-settles.mjs",
      "export default () => new Promise(() => undefined);\n",
    ],
    [
      "that never finishes loading",
      "load-never-ends.mjs",
      "await new Promise(() => undefined);\nexport default {};\n",
    ],
  ])(
    "returns 2 for a target file %s, within its deadline, and says so",
    async (_name, file, source) => {
      const lines: string[] = [];
      const started = Date.now();
      let late: NodeJS.Timeout | undefined;
      const code = await Promise.race([
        main(
          [write(file, source)],
          (line) => lines.push(line),
          runnerOf([testCase("T01", true)]),
          300,
        ),
        new Promise<undefined>((resolve) => {
          late = setTimeout(() => resolve(undefined), 2_000);
        }),
      ]);
      clearTimeout(late);
      if (code === undefined)
        throw new Error("No exit code within 2000 ms: the command did not end.");
      expect(code).toBe(2);
      expect(Date.now() - started).toBeLessThan(2_000);
      expect(lines[0]).toBe(
        `Cannot load the target file ${resolve(directory, file)}: it did not give a target within 300 ms.`,
      );
    },
  );

  it("returns 2 for an id that no case has", async () => {
    const lines: string[] = [];
    const code = await main(
      [write("unknown.mjs", targetSource("unknown")), "--only", "T09"],
      (line) => lines.push(line),
      runnerOf([testCase("T01", true)]),
    );
    expect(code).toBe(2);
    expect(lines[0]).toContain("T09");
  });

  it.each([",", " ", ", ,"])(
    "returns 2 for the selection %j, which names no case",
    async (selection) => {
      const lines: string[] = [];
      let ran = 0;
      const counting: ConformanceCase = {
        ...testCase("T01", true),
        run: async () => {
          ran += 1;
        },
      };
      const code = await main(
        [write("empty-selection.mjs", targetSource("empty")), "--only", selection],
        (line) => lines.push(line),
        runnerOf([counting]),
      );
      expect(code).toBe(2);
      expect(lines).toEqual(["The selection names no case: `only` is empty."]);
      expect(ran).toBe(0);
    },
  );

  describe("a run that passes has run", () => {
    const nothingListens = (): string =>
      targetSource("silent").replace(/url: "[^"]+"/, 'url: "ws://127.0.0.1:9/socket"');
    const cases = (): ConformanceCase[] => [testCase("T01", true), testCase("T02", true, false)];
    const run = async (
      source: string,
      ...options: string[]
    ): Promise<{ code: number; lines: string[] }> => {
      const lines: string[] = [];
      const code = await main(
        [write("has-run.mjs", source), ...options],
        (line) => lines.push(line),
        runnerOf(cases()),
      );
      return { code, lines };
    };

    it.each([
      ["on a server that answers", () => targetSource("answers")],
      ["on a target where nothing listens", nothingListens],
    ])("returns 1 when the one case selected is not offered, %s", async (_name, source) => {
      const { code, lines } = await run(source(), "--only", "T02");
      expect(code).toBe(1);
      expect(lines).toContain("Not a pass: no case ran and passed.");
      expect(lines).toContain("Not a pass: not offered, and not accepted by the caller: T02.");
      // Accepting the case does not make the run a pass: nothing ran.
      const accepted = await run(source(), "--only", "T02", "--not-offered", "T02");
      expect(accepted.code).toBe(1);
      expect(accepted.lines.filter((line) => line.startsWith("Not a pass"))).toEqual([
        "Not a pass: no case ran and passed.",
      ]);
    });

    it("returns 1 when a case is not offered, and 0 when the caller accepts that", async () => {
      const source = targetSource("answers");
      const refusedRun = await run(source, "--only", "T01,T02");
      expect(refusedRun.code).toBe(1);
      expect(refusedRun.lines.at(-1)).toBe(
        "Not a pass: not offered, and not accepted by the caller: T02.",
      );
      const acceptedRun = await run(source, "--only", "T01,T02", "--not-offered", "T02");
      expect(acceptedRun.code).toBe(0);
      expect(acceptedRun.lines.at(-1)).toBe("answers: 1 passed, 0 failed, 1 not offered");
    });

    it.each([
      ["--only", ["--only", "T01", "--only", "T02"]],
      [
        "--report",
        ["--report", resolve(directory, "a.json"), "--report", resolve(directory, "b.json")],
      ],
      ["--not-offered", ["--not-offered", "T02", "--not-offered", "T02"]],
    ])("returns 2 when %s is given twice, and runs nothing", async (option, options) => {
      const { code, lines } = await run(targetSource("answers"), ...options);
      expect(code).toBe(2);
      expect(lines[0]).toBe(`${option} is given twice. Give it once, with every id.`);
      expect(lines.some((line) => line.includes("PASS"))).toBe(false);
    });

    it("returns 2 when a case is accepted as not offered and the selection leaves it out", async () => {
      const { code, lines } = await run(
        targetSource("answers"),
        "--only",
        "T01",
        "--not-offered",
        "T02",
      );
      expect(code).toBe(2);
      expect(lines[0]).toContain("T02");
      expect(lines.some((line) => line.includes("PASS"))).toBe(false);
    });
  });
});
