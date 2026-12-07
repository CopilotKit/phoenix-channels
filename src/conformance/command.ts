import { writeFile } from "node:fs/promises";
import { resolve } from "node:path";
import { pathToFileURL } from "node:url";
import { bounded, runConformance } from "./runner.js";
import type { ConformanceReport, ConformanceTarget, RunOptions } from "./target.js";

const usage =
  "usage: phoenix-channels-conformance <target-file> [--report <file>] [--only <id,id,...>] [--not-offered <id,id,...>]";

interface Arguments {
  readonly targetFile: string;
  readonly reportFile?: string;
  readonly only?: readonly string[];
  readonly notOffered?: readonly string[];
}

const idList = (value: string): string[] =>
  value
    .split(",")
    .map((id) => id.trim())
    .filter(Boolean);

/** Reads the command line, or says what is wrong with it. An option is given once. */
function readArguments(argv: readonly string[]): Arguments | string {
  let targetFile: string | undefined;
  const values = new Map<string, string>();
  for (let index = 0; index < argv.length; index += 1) {
    const argument = argv[index];
    if (argument === "--report" || argument === "--only" || argument === "--not-offered") {
      const value = argv[index + 1];
      if (value === undefined || value.startsWith("--")) return `${argument} needs a value.`;
      if (values.has(argument)) return `${argument} is given twice. Give it once, with every id.`;
      values.set(argument, value);
      index += 1;
    } else if (argument.startsWith("--")) {
      return `Unknown option ${argument}.`;
    } else if (targetFile === undefined) {
      targetFile = argument;
    } else {
      return `More than one target file: ${targetFile} and ${argument}.`;
    }
  }
  if (targetFile === undefined) return "No target file was given.";
  const only = values.get("--only");
  const notOffered = values.get("--not-offered");
  return {
    targetFile,
    reportFile: values.get("--report"),
    ...(only === undefined ? {} : { only: idList(only) }),
    ...(notOffered === undefined ? {} : { notOffered: idList(notOffered) }),
  };
}

function isTarget(value: unknown): value is ConformanceTarget {
  if (typeof value !== "object" || value === null) return false;
  const { name, sockets } = value as { name?: unknown; sockets?: unknown };
  return typeof name === "string" && Array.isArray(sockets) && sockets.length > 0;
}

/** Imports a target file: a module whose default export is a target or a function that returns one. */
async function loadTarget(file: string): Promise<ConformanceTarget> {
  const loaded: { default?: unknown } = await import(pathToFileURL(resolve(file)).href);
  const exported = loaded.default;
  const target: unknown = typeof exported === "function" ? await exported() : exported;
  if (!isTarget(target))
    throw new Error("its default export is not a target: a name and one socket or more.");
  return target;
}

/**
 * The command `phoenix-channels-conformance`: runs the suite against the
 * target that a file describes.
 *
 * @param argv - The arguments after the command's name.
 * @param write - Receives each line of output.
 * @param run - Runs the suite. Tests hand in a runner with their own cases.
 * @param loadDeadlineMs - How long the target file has to give its target. Default: a
 *   minute, which is enough for a file that starts its server. Tests hand in less.
 * @returns The exit code: 0 when no case failed, 1 when one did, 2 when the
 *   command line or the target file could not be used.
 */
export async function main(
  argv: readonly string[],
  write: (line: string) => void,
  run: (
    target: ConformanceTarget,
    options?: RunOptions,
  ) => Promise<ConformanceReport> = runConformance,
  loadDeadlineMs = 60_000,
): Promise<number> {
  const read = readArguments(argv);
  if (typeof read === "string") {
    write(read);
    write(usage);
    return 2;
  }
  let target: ConformanceTarget;
  try {
    // A target file may export a function, and may wait when it is loaded: both are the
    // target's, so the load has a deadline, and a file that never answers ends the command.
    target = await bounded(loadTarget(read.targetFile), loadDeadlineMs, "it did not give a target");
  } catch (error) {
    write(
      `Cannot load the target file ${read.targetFile}: ${error instanceof Error ? error.message : String(error)}`,
    );
    return 2;
  }
  let report: ConformanceReport;
  try {
    report = await run(target, {
      only: read.only,
      acceptNotOffered: read.notOffered,
      log: write,
    });
  } catch (error) {
    write(error instanceof Error ? error.message : String(error));
    return 2;
  }
  if (read.reportFile !== undefined)
    await writeFile(resolve(read.reportFile), `${JSON.stringify(report, null, 2)}\n`);
  write(
    `${report.target}: ${report.passed.length} passed, ${report.failed.length} failed, ${report.notOffered.length} not offered`,
  );
  for (const reason of report.why) write(`Not a pass: ${reason}.`);
  return report.ok ? 0 : 1;
}
