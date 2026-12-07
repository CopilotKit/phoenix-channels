import { allCases } from "./cases/index.js";
import {
  CaseContext,
  sleep,
  type AfterStop,
  type ConformanceCase,
  type Timing,
} from "./context.js";
import type {
  CaseResult,
  ConformanceCaseInfo,
  ConformanceReport,
  ConformanceTarget,
  RunOptions,
} from "./target.js";

const defaultTiming: Timing = { replyMs: 5_000, openMs: 5_000, quietMs: 500 };
const defaultDeadlineMs = 10_000;

function messageOf(error: unknown): string {
  return error instanceof Error ? error.message : String(error);
}

/**
 * Resolves with the value, or rejects when the deadline passes first. It is the one place
 * where the runner and the command wait for something that is not theirs: a case, and with
 * it every function of the target that the case calls; the planned stop; the load of a
 * target file. So nothing that a target or a case does can make a run wait for ever.
 *
 * @param running - What is waited for. A value that is no promise counts as settled.
 * @param deadlineMs - How long to wait.
 * @param what - What did not happen in time, for the message.
 */
export function bounded<T>(
  running: T | Promise<T>,
  deadlineMs: number,
  what = "The case did not end",
): Promise<T> {
  const settling = Promise.resolve(running);
  // What loses the race goes on in the background: a case, until its sockets are closed.
  settling.catch(() => undefined);
  let timer: NodeJS.Timeout | undefined;
  return Promise.race([
    settling,
    new Promise<never>((_resolve, reject) => {
      timer = setTimeout(() => reject(new Error(`${what} within ${deadlineMs} ms.`)), deadlineMs);
    }),
  ]).finally(() => clearTimeout(timer));
}

function resultOf(
  entry: ConformanceCase,
  context: CaseContext,
  started: number,
  error: string | undefined,
): CaseResult {
  return {
    id: entry.id,
    title: entry.title,
    status: error === undefined ? "pass" : "fail",
    ...(error === undefined ? {} : { error }),
    durationMs: Date.now() - started,
    transcript: context.transcripts(),
  };
}

/**
 * Runs one case to its end or to its deadline, whichever comes first. Then the runner, not
 * the case, compares every socket the case opened with what the case declared for it.
 */
async function runOne(
  entry: ConformanceCase,
  target: ConformanceTarget,
  timing: Timing,
): Promise<CaseResult> {
  const started = Date.now();
  const context = new CaseContext(target, timing);
  let error: string | undefined;
  try {
    if (!entry.run) throw new Error("The case has no `run`.");
    await bounded(entry.run(context), entry.deadlineMs?.(target) ?? defaultDeadlineMs);
    await context.audit();
  } catch (caught) {
    error = messageOf(caught);
  } finally {
    context.end();
  }
  return resultOf(entry, context, started, error);
}

/**
 * Runs the cases that need the planned stop. A run can ask for the stop once, so the
 * structure is the runner's: each case opens its own sockets in its own context; then all of
 * them are held open for one quiet wait; then the stop is asked for, once; then each case is
 * judged on its own sockets alone.
 */
async function runAtStop(
  entries: readonly ConformanceCase[],
  target: ConformanceTarget,
  timing: Timing,
): Promise<CaseResult[]> {
  const parts = entries.map((entry) => ({
    entry,
    context: new CaseContext(target, timing),
    started: Date.now(),
    deadlineMs: entry.deadlineMs?.(target) ?? defaultDeadlineMs,
    after: undefined as AfterStop | undefined,
    error: undefined as string | undefined,
  }));
  const ready = (): typeof parts => parts.filter((part) => part.error === undefined);
  try {
    for (const part of parts) {
      try {
        if (!part.entry.beforeStop) throw new Error("The case has no `beforeStop`.");
        part.after = await bounded(part.entry.beforeStop(part.context), part.deadlineMs);
      } catch (caught) {
        part.error = messageOf(caught);
      }
    }
    // The control: with no stop asked for, the sockets stay open for the quiet time, and
    // each is compared with what its case declared. The last comparison and the call of the
    // stop are in one turn of the event loop.
    if (ready().length > 0) await sleep(timing.quietMs);
    for (const part of ready()) {
      try {
        await part.context.compareAll("before the planned stop was asked for");
      } catch (caught) {
        part.error = messageOf(caught);
      }
    }
    if (ready().length > 0) {
      try {
        if (!target.plannedStop) throw new Error("The target has no planned stop.");
        // The moment the runner asks for the stop is the one moment from which the stop's
        // time runs, for every socket of every case: no wait starts later than this.
        for (const part of ready()) part.context.stopWasAsked();
        // The stop belongs to every case that waits for it, so it has their deadline. A
        // target whose `run()` never settles fails those cases; it does not hold the run.
        await bounded(
          target.plannedStop.run(),
          Math.max(...ready().map((part) => part.deadlineMs)),
          "`plannedStop.run()` did not settle",
        );
      } catch (caught) {
        for (const part of ready()) part.error = `The planned stop failed: ${messageOf(caught)}`;
      }
      await Promise.all(
        ready().map(async (part) => {
          try {
            if (part.after) await bounded(part.after(), part.deadlineMs);
            await part.context.audit();
          } catch (caught) {
            part.error = messageOf(caught);
          }
        }),
      );
    }
  } finally {
    for (const part of parts) part.context.end();
  }
  return parts.map((part) => resultOf(part.entry, part.context, part.started, part.error));
}

function lineOf(result: CaseResult): string {
  const word = { pass: "PASS", fail: "FAIL", "not-offered": "NOT OFFERED" }[result.status];
  const head = `${word.padEnd(11)} ${result.id}  ${result.title}`;
  if (result.status !== "fail") return head;
  return `${head}\n            ${(result.error ?? "").split("\n").join("\n            ")}`;
}

/** Checks one list of case ids that a caller handed in. It throws on a list that cannot be meant. */
function checkedIds(
  what: string,
  ids: readonly string[],
  known: readonly string[],
  mayBeEmpty: boolean,
): readonly string[] {
  if (!mayBeEmpty && ids.length === 0)
    throw new Error(`The selection names no case: \`${what}\` is empty.`);
  for (const id of ids) {
    if (!known.includes(id)) throw new Error(`No case has the id ${id}.`);
    if (ids.indexOf(id) !== ids.lastIndexOf(id))
      throw new Error(`\`${what}\` names the case ${id} twice.`);
  }
  return ids;
}

/**
 * Runs a list of cases against a target, one after another, in list order. The cases that
 * need the planned stop run last, together, at one stop.
 *
 * @param cases - The cases to run.
 * @param target - The server under test.
 * @param options - A selection of cases, the waits, and a log.
 * @returns The report of the run. `ok` says whether it can be read as a pass.
 * @throws When a list of ids in `options` is empty, names an id that no case has, names an
 *   id twice, or accepts as not offered a case that the selection leaves out.
 */
export async function runCases(
  cases: readonly ConformanceCase[],
  target: ConformanceTarget,
  options: RunOptions = {},
): Promise<ConformanceReport> {
  const timing: Timing = { ...defaultTiming, ...options.timing };
  const known = cases.map((entry) => entry.id);
  const only = options.only === undefined ? known : checkedIds("only", options.only, known, false);
  const accepted = checkedIds("acceptNotOffered", options.acceptNotOffered ?? [], known, true);
  for (const id of accepted)
    if (!only.includes(id))
      throw new Error(`\`acceptNotOffered\` names the case ${id}, which the selection leaves out.`);
  const selected = cases.filter((entry) => only.includes(entry.id));
  const byId = new Map<string, CaseResult>();
  const notOffered = (entry: ConformanceCase): CaseResult => ({
    id: entry.id,
    title: entry.title,
    status: "not-offered",
    durationMs: 0,
    transcript: [],
  });
  const done = (result: CaseResult): void => {
    byId.set(result.id, result);
    options.log?.(lineOf(result));
  };
  for (const entry of selected.filter((entry) => entry.beforeStop === undefined))
    done(entry.offered(target) ? await runOne(entry, target, timing) : notOffered(entry));
  const atStop = selected.filter((entry) => entry.beforeStop !== undefined);
  for (const entry of atStop.filter((entry) => !entry.offered(target))) done(notOffered(entry));
  const offeredAtStop = atStop.filter((entry) => entry.offered(target));
  if (offeredAtStop.length > 0)
    for (const result of await runAtStop(offeredAtStop, target, timing)) done(result);
  const results = selected.map((entry) => byId.get(entry.id) ?? notOffered(entry));
  const ids = (status: CaseResult["status"]): string[] =>
    results.filter((result) => result.status === status).map((result) => result.id);
  const passed = ids("pass");
  const failed = ids("fail");
  const left = ids("not-offered");
  const notAccepted = left.filter((id) => !accepted.includes(id));
  const why = [
    ...(failed.length > 0 ? [`${failed.length} failed: ${failed.join(" ")}`] : []),
    ...(passed.length === 0 ? ["no case ran and passed"] : []),
    ...(notAccepted.length > 0
      ? [`not offered, and not accepted by the caller: ${notAccepted.join(" ")}`]
      : []),
  ];
  return {
    target: target.name,
    results,
    passed,
    failed,
    notOffered: left,
    ok: why.length === 0,
    why,
  };
}

/**
 * Runs the conformance suite against a target.
 *
 * @param target - The server under test, described.
 * @param options - A selection of cases, the waits, and a log.
 * @returns The report of the run. A case the target does not offer is reported
 *   `not-offered`, never passed.
 */
export function runConformance(
  target: ConformanceTarget,
  options?: RunOptions,
): Promise<ConformanceReport> {
  return runCases(allCases, target, options);
}

/** Every case, in the order it runs. */
export const cases: readonly ConformanceCaseInfo[] = allCases.map(
  ({ id, title, needs, requiredBy }) => ({ id, title, needs, requiredBy }),
);
