import assert from "node:assert/strict";
import {
  PhoenixTestSocket,
  type Frame,
  type SocketClose,
  type UnreadableMessage,
} from "../testing/phoenix-test-socket.js";
import { openOfficialClient, type OfficialClient } from "./official-client.js";
import type {
  CaseResult,
  ConformanceCaseInfo,
  ConformanceTarget,
  Credential,
  SocketProfile,
} from "./target.js";

/** The waits of one run, in milliseconds. */
export interface Timing {
  /** How long a case waits for a frame it expects. */
  readonly replyMs: number;
  /** How long a case waits for a connection to open or to be refused. */
  readonly openMs: number;
  /** How long a case waits to see that no further frame comes. */
  readonly quietMs: number;
}

/** What a case that needs the one planned stop of a run checks after the stop. */
export type AfterStop = () => Promise<void>;

/**
 * One case of the suite: what a reader can know of it, and how it runs. A case has `run`, or
 * it has `beforeStop`: never both.
 */
export interface ConformanceCase extends ConformanceCaseInfo {
  /** Whether the target offers what the case needs. */
  offered(target: ConformanceTarget): boolean;
  /** The deadline of the case for this target. Default: 10 seconds. */
  deadlineMs?(target: ConformanceTarget): number;
  /** Runs the case. It throws when the server answers wrongly. */
  run?(context: CaseContext): Promise<void>;
  /**
   * For a case that needs the planned stop, which a run can ask for once. It opens the
   * sockets of the case, in the context of the case, and returns what to check when the
   * runner has asked for the stop. The runner asks once, for all such cases together.
   */
  beforeStop?(context: CaseContext): Promise<AfterStop>;
}

/** How a case opens a raw socket. */
export interface RawOptions {
  /** The credential to send. Left out: the socket's valid credential. `null`: none at all. */
  readonly credential?: Credential | null;
  /** The wire version to send. Left out: `2.0.0`. `null`: none. */
  readonly vsn?: string | null;
}

/** How a case opens the official client. */
export interface OfficialOptions {
  /** The credential to send. Left out: the socket's valid credential. */
  readonly credential?: Credential;
  /** Left out: 15000, as the released clients set it. */
  readonly heartbeatIntervalMs?: number;
  /** Left out: the released clients' backoff. */
  readonly rejoinAfterMs?: (tries: number) => number;
}

/** The prefix the official client puts before a credential in the subprotocol header. */
const authTokenPrefix = "base64url.bearer.phx.";

/** One message that is not a frame, in words. */
export function describeUnreadable(kind: UnreadableMessage["kind"], detail: string): string {
  if (kind === "text") return `a text message that is not a frame: ${JSON.stringify(detail)}`;
  if (kind === "binary") return `a binary message of ${detail}`;
  return `a breach of the websocket protocol: ${detail}`;
}

/** The `phx_reply` frame with this status and response. */
export function reply(
  joinRef: string | null,
  ref: string | null,
  topic: string,
  status: "ok" | "error",
  response: Record<string, unknown>,
): Frame {
  return [joinRef, ref, topic, "phx_reply", { status, response }];
}

/** The heartbeat frame with this reference. */
export function heartbeat(ref: string): Frame {
  return [null, ref, "phoenix", "heartbeat", {}];
}

/** Resolves after `ms` milliseconds. */
export function sleep(ms: number): Promise<void> {
  return new Promise((resolve) => setTimeout(resolve, ms));
}

/**
 * Waits until `condition` holds.
 *
 * @returns `true` when it held within `ms` milliseconds, `false` when it did not.
 */
export async function until(condition: () => boolean, ms: number): Promise<boolean> {
  const deadline = Date.now() + ms;
  for (;;) {
    if (condition()) return true;
    if (Date.now() >= deadline) return false;
    await sleep(5);
  }
}

/** Resolves with the promise's value, or rejects when it takes longer than `ms` milliseconds. */
export function within<T>(promise: Promise<T>, ms: number, what: string): Promise<T> {
  return new Promise<T>((resolve, reject) => {
    const timer = setTimeout(() => reject(new Error(`${what} within ${ms} ms.`)), ms);
    promise.then(
      (value) => {
        clearTimeout(timer);
        resolve(value);
      },
      (error: unknown) => {
        clearTimeout(timer);
        reject(error instanceof Error ? error : new Error(String(error)));
      },
    );
  });
}

/** Something that keeps what a server sent. Both drivers do. */
export interface FrameRecord {
  /** Every frame received so far, in order. */
  frames(): readonly Frame[];
  /** Everything the server sent that is not a frame of wire format version 2, in order. */
  unreadable(): readonly UnreadableMessage[];
  /** How the connection ended, when this side did not ask for it; `undefined` while it is open. */
  ended(): SocketClose | undefined;
}

/** A refusal of an upgrade request, as a case declares it. */
export interface DeclaredRefusal {
  readonly status: number;
  readonly body: string;
  /** Headers the refusal must carry. Names are compared without regard to case. */
  readonly headers?: Readonly<Record<string, string>>;
}

/**
 * What a case declares for one socket: everything the server may do on it, from the answer
 * to the upgrade request to the end of the connection. The runner compares it with what the
 * socket saw. What is not declared fails the case.
 */
export interface Declared {
  /** `accepted` (the default), `refused` (the official client sees no more), or the refusal. */
  upgrade: "accepted" | "refused" | DeclaredRefusal;
  /** Every frame the server sends, in order. The default: none. */
  frames: readonly Frame[];
  /** `open` (the default): the server does not end the connection. Or the code it closes with. */
  end: "open" | { readonly by: "server"; readonly code: number };
}

/** Why a close is the answer to something, and not a thing the server did by itself. */
export type CloseCause =
  /** Something the case does. The socket is first held open for one quiet wait. */
  | (() => void)
  /** The planned stop that the runner asked for. The runner held the sockets open before it. */
  | "the planned stop"
  /** Time alone: the close must not come sooner than this after `since`. */
  | { readonly since: number; readonly notBeforeMs: number };

interface Opened {
  readonly socket: string;
  readonly driver: "raw" | "official";
  readonly record: FrameRecord;
  readonly close: () => void;
  readonly declared: Declared;
  /** How the upgrade was answered, when it has been. */
  readonly answered: () => Promise<
    | {
        readonly accepted: boolean;
        readonly refusal?: DeclaredRefusal;
        /** The subprotocol the answer chose, when the driver can read it. */
        readonly protocol?: string | null;
      }
    | undefined
  >;
  /** For a raw socket: whether its upgrade request offered subprotocols. */
  readonly offeredProtocols?: boolean;
}

/**
 * What a case is handed: the target, the waits, and the two drivers. It keeps every socket
 * the case opens, with what the case declared for it, so that the runner can compare each
 * whole transcript, report it, and close what the case left open.
 */
export class CaseContext {
  private readonly opened: Opened[] = [];
  private over = false;
  private stopAskedAt: number | undefined;

  /**
   * @param target - The server under test.
   * @param timing - The waits of this run.
   */
  constructor(
    readonly target: ConformanceTarget,
    readonly timing: Timing,
  ) {}

  /**
   * Opens a raw socket on `profile` and does not wait for the answer: the
   * case reads it with `handshake()`.
   */
  async raw(profile: SocketProfile, options: RawOptions = {}): Promise<PhoenixTestSocket> {
    if (this.over) throw new Error("The case is over.");
    const credential =
      options.credential === undefined ? await profile.credential() : options.credential;
    if (this.over) throw new Error("The case is over.");
    const protocols =
      credential?.authToken === undefined
        ? undefined
        : ["phoenix", `${authTokenPrefix}${btoa(credential.authToken).replace(/=/g, "")}`];
    const socket = new PhoenixTestSocket(
      `${profile.url}/websocket`,
      { ...credential?.params },
      protocols,
      {
        vsn: options.vsn,
        replyTimeoutMs: this.timing.replyMs,
        // A case waits `openMs` for the answer and reports in its own words. The socket's
        // own bound is longer: it only makes sure that nothing waits for ever.
        openTimeoutMs: 2 * this.timing.openMs,
      },
    );
    this.opened.push({
      socket: profile.label,
      driver: "raw",
      record: socket,
      close: () => socket.close(),
      declared: { upgrade: "accepted", frames: [], end: "open" },
      offeredProtocols: protocols !== undefined,
      answered: async () => {
        // The first of two settled promises wins a race, so this does not wait.
        const handshake = await Promise.race([socket.handshake(), Promise.resolve(undefined)]);
        if (handshake === undefined) return undefined;
        if (handshake.accepted) {
          const chosen = handshake.headers["sec-websocket-protocol"];
          return { accepted: true, protocol: chosen === undefined ? null : String(chosen) };
        }
        if (handshake.status === null) return undefined;
        return {
          accepted: false,
          refusal: {
            status: handshake.status,
            body: handshake.body,
            headers: Object.fromEntries(
              Object.entries(handshake.headers).map(([name, value]) => [name, String(value)]),
            ),
          },
        };
      },
    });
    return socket;
  }

  /** Opens a raw socket on `profile`, and throws when the server does not accept it. */
  async rawOpen(profile: SocketProfile, options: RawOptions = {}): Promise<PhoenixTestSocket> {
    const socket = await this.raw(profile, options);
    const handshake = await within(
      socket.handshake(),
      this.timing.openMs,
      "The upgrade request was not answered",
    );
    if (!handshake.accepted)
      throw new Error(
        handshake.status === null
          ? "The connection failed before the upgrade request was answered."
          : `The upgrade request was answered ${handshake.status}, not accepted.`,
      );
    return socket;
  }

  /** Makes the official client for `profile`. It is not connected yet. */
  async official(profile: SocketProfile, options: OfficialOptions = {}): Promise<OfficialClient> {
    if (this.over) throw new Error("The case is over.");
    const credential = options.credential ?? (await profile.credential());
    if (this.over) throw new Error("The case is over.");
    const client = openOfficialClient({
      url: profile.url,
      credential,
      heartbeatIntervalMs: options.heartbeatIntervalMs,
      rejoinAfterMs: options.rejoinAfterMs,
    });
    this.opened.push({
      socket: profile.label,
      driver: "official",
      record: client,
      close: () => client.stop(),
      declared: { upgrade: "accepted", frames: [], end: "open" },
      answered: async () => (client.opens() > 0 ? { accepted: true } : { accepted: false }),
    });
    return client;
  }

  /** Connects the official client on `profile`, and throws when it does not open. */
  async officialOpen(
    profile: SocketProfile,
    options: OfficialOptions = {},
  ): Promise<OfficialClient> {
    const client = await this.official(profile, options);
    client.connect();
    if (!(await until(() => client.opens() > 0, this.timing.openMs)))
      throw new Error(`The official client did not open within ${this.timing.openMs} ms.`);
    return client;
  }

  private entry(record: FrameRecord): Opened {
    const found = this.opened.find((entry) => entry.record === record);
    if (!found) throw new Error("This socket was not opened through the case's context.");
    return found;
  }

  /**
   * Declares the frames a socket has received so far, waits for them, and compares. A case
   * sends its next frame after this. The last declaration of a socket is its whole transcript:
   * the runner compares it again when the case is over.
   */
  async arrived(record: FrameRecord, expected: readonly Frame[]): Promise<void> {
    this.entry(record).declared.frames = expected;
    await until(() => record.frames().length >= expected.length, this.timing.replyMs);
    assert.deepStrictEqual(record.frames(), expected);
  }

  /**
   * Declares the frames, waits out the quiet time, and compares the socket with what is
   * declared for it: no further frame, and the connection still open. For a silence in the
   * middle of a case. At the end of a case the runner does this for every socket.
   */
  async quiet(record: FrameRecord, expected: readonly Frame[]): Promise<void> {
    const entry = this.entry(record);
    entry.declared.frames = expected;
    await sleep(this.timing.quietMs);
    await this.compare(entry, this.opened.indexOf(entry));
  }

  /** The whole transcript of a socket: the same as `arrived`. The runner waits out the quiet time. */
  async transcript(record: FrameRecord, expected: readonly Frame[]): Promise<void> {
    await this.arrived(record, expected);
  }

  /**
   * Declares that the upgrade request of a raw socket is refused, with this status and body
   * and these headers, waits for the answer, and compares.
   */
  async refuses(socket: PhoenixTestSocket, refusal: DeclaredRefusal): Promise<void> {
    const entry = this.entry(socket);
    entry.declared.upgrade = refusal;
    await within(socket.handshake(), this.timing.openMs, "The upgrade request was not answered");
    await this.compare(entry, this.opened.indexOf(entry));
  }

  /** Declares that the official client is never let in. It cannot see how it was refused. */
  neverOpens(client: OfficialClient): void {
    this.entry(client).declared.upgrade = "refused";
  }

  /**
   * Declares that the server closes the socket with `code`, as the answer to `cause`, and
   * waits for the close. A close needs a cause, so that a close the server makes by itself
   * cannot count: before a cause that the case brings about, the socket is held for one
   * quiet wait and must be open, with the frames declared so far and no other.
   *
   * @returns How long after the cause the close came, in milliseconds.
   */
  async closes(
    record: FrameRecord,
    expectation: { readonly code: number; readonly withinMs?: number; readonly cause: CloseCause },
  ): Promise<number> {
    const entry = this.entry(record);
    const index = this.opened.indexOf(entry);
    const { code, cause } = expectation;
    const withinMs = expectation.withinMs ?? this.timing.replyMs;
    let since = Date.now();
    if (typeof cause === "function") {
      await sleep(this.timing.quietMs);
      await this.compare(entry, index, "before what must close it");
      since = Date.now();
      cause();
    } else if (cause === "the planned stop") {
      if (this.stopAskedAt === undefined)
        throw new Error(
          "Only the runner asks for the planned stop: this case has no `beforeStop`.",
        );
      // The stop's time runs from the stop, for every socket of the case: not from this call.
      since = this.stopAskedAt;
    } else {
      since = cause.since;
    }
    await until(() => record.ended() !== undefined, Math.max(0, withinMs - (Date.now() - since)));
    const ended = record.ended();
    const afterMs = Date.now() - since;
    if (ended === undefined)
      throw new Error(
        `${this.name(entry, index)}: the server did not close the connection within ${withinMs} ms.`,
      );
    entry.declared.end = { by: "server", code };
    await this.compare(entry, index);
    if (typeof cause === "object" && afterMs < cause.notBeforeMs)
      throw new Error(
        `${this.name(entry, index)}: closed after ${afterMs} ms, sooner than ${cause.notBeforeMs} ms.`,
      );
    return afterMs;
  }

  /** Runs `check` on each of `profiles` in turn. A failure names the socket. */
  async eachSocket(
    profiles: readonly SocketProfile[],
    check: (profile: SocketProfile) => Promise<void>,
  ): Promise<void> {
    for (const profile of profiles) {
      try {
        await check(profile);
      } catch (error) {
        const message = error instanceof Error ? error.message : String(error);
        throw new Error(`On the socket "${profile.label}": ${message}`);
      }
    }
  }

  private name(entry: Opened, index: number): string {
    return `Socket ${index + 1} of the case ("${entry.socket}", ${entry.driver})`;
  }

  /** Compares one socket with what the case declared for it. It throws at the first difference. */
  private async compare(entry: Opened, index: number, when = ""): Promise<void> {
    const name = this.name(entry, index) + (when === "" ? "" : `, ${when}`);
    const { record, declared } = entry;
    const unreadable = record.unreadable();
    if (unreadable.length > 0)
      throw new Error(
        `${name}: the server sent what is not a frame of wire format version 2:\n${unreadable
          .map(
            ({ kind, detail, after }) =>
              `after ${after} frames: ${describeUnreadable(kind, detail)}`,
          )
          .join("\n")}`,
      );
    const answered = await entry.answered();
    if (declared.upgrade === "accepted") {
      if (answered === undefined) throw new Error(`${name}: the upgrade request was not answered.`);
      if (!answered.accepted)
        throw new Error(
          `${name}: the upgrade request was refused${answered.refusal ? ` with ${answered.refusal.status}` : ""}, and the case declares that it is accepted.`,
        );
      // A client that offers subprotocols must be answered with one of them, and a client
      // that offers none with none (RFC 6455, section 4.1). The credential in the header
      // travels as a subprotocol beside `phoenix`, so the answer is `phoenix`.
      if (entry.offeredProtocols !== undefined && answered.protocol !== undefined) {
        const wanted = entry.offeredProtocols ? "phoenix" : null;
        if (answered.protocol !== wanted)
          throw new Error(
            `${name}: the answer to the upgrade request chose the subprotocol ${JSON.stringify(answered.protocol)}, not ${JSON.stringify(wanted)}.`,
          );
      }
    } else {
      if (answered?.accepted)
        throw new Error(
          `${name}: the upgrade request was accepted, and the case declares a refusal.`,
        );
      if (declared.upgrade !== "refused") {
        if (answered?.refusal === undefined)
          throw new Error(`${name}: the upgrade request was not answered.`);
        const wanted = declared.upgrade;
        const got = answered.refusal;
        const headers = Object.fromEntries(
          Object.keys(wanted.headers ?? {}).map((header) => [
            header.toLowerCase(),
            got.headers?.[header.toLowerCase()],
          ]),
        );
        try {
          assert.deepStrictEqual(
            { status: got.status, body: got.body, headers },
            {
              status: wanted.status,
              body: wanted.body,
              headers: Object.fromEntries(
                Object.entries(wanted.headers ?? {}).map(([header, value]) => [
                  header.toLowerCase(),
                  value,
                ]),
              ),
            },
          );
        } catch (error) {
          throw new Error(
            `${name}: the refusal of the upgrade request differs. ${messageOf(error)}`,
          );
        }
      }
    }
    try {
      assert.deepStrictEqual(record.frames(), declared.frames);
    } catch (error) {
      throw new Error(`${name}: the frames differ from the declared ones. ${messageOf(error)}`);
    }
    // A connection that was never made has no end to compare.
    if (declared.upgrade !== "accepted") return;
    const ended = record.ended();
    const sawEnd =
      ended === undefined || ended.by === "test"
        ? "open"
        : `ended by the ${ended.by}, with the code ${ended.code}`;
    const wanted =
      declared.end === "open" ? "open" : `ended by the server, with the code ${declared.end.code}`;
    if (sawEnd !== wanted)
      throw new Error(
        declared.end === "open"
          ? `${name}: the connection must stay open, but it ${sawEnd}.`
          : `${name}: the connection must be ${wanted}, but it is ${sawEnd}.`,
      );
  }

  /** Compares every socket of the case with what the case declared for it, now. */
  async compareAll(when = ""): Promise<void> {
    for (const [index, entry] of this.opened.entries()) await this.compare(entry, index, when);
  }

  /**
   * The end of a case: waits out the quiet time once, then compares every socket the case
   * opened with what the case declared for it. A case that opened no socket has shown nothing.
   */
  async audit(): Promise<void> {
    if (this.opened.length === 0) throw new Error("The case opened no socket.");
    await sleep(this.timing.quietMs);
    await this.compareAll();
  }

  /** The runner calls this when it has asked for the planned stop: the stop's time runs from here. */
  stopWasAsked(): void {
    this.stopAskedAt = Date.now();
  }

  /**
   * For each socket the case opened: its label, its driver, every frame the server sent,
   * what the case declared for it, and how its connection ended.
   */
  transcripts(): CaseResult["transcript"] {
    return this.opened.map(({ socket, driver, record, declared }) => {
      const unreadable = record.unreadable();
      const ended = record.ended();
      return {
        socket,
        driver,
        frames: record.frames(),
        ...(unreadable.length > 0 ? { unreadable } : {}),
        declared: { upgrade: declared.upgrade, frames: declared.frames, end: declared.end },
        ...(ended === undefined ? {} : { ended: { by: ended.by, code: ended.code } }),
      };
    });
  }

  /** Ends the case: closes every socket it opened, and lets it open no other. */
  end(): void {
    this.over = true;
    for (const { close } of this.opened) {
      try {
        close();
      } catch {
        // A socket that is already gone needs no close.
      }
    }
  }
}

function messageOf(error: unknown): string {
  return error instanceof Error ? error.message : String(error);
}
