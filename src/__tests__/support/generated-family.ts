import type { ConnectionLog, Mutation, WrongLimit } from "./model-server.js";

/** One generated wrong server: the case it was generated from, and what it does wrong. */
export interface Generated {
  readonly caseId: string;
  readonly wrong: Mutation | WrongLimit;
}

/** The kind of a generated server: the kind of its mutation, or the limit it keeps wrongly. */
export function kindOf(wrong: Generated["wrong"]): string {
  return typeof wrong === "string" ? wrong : wrong.kind;
}

/** The limits a server can keep wrongly, and each case that must see it. */
export const wrongLimits: readonly Generated[] = [
  { caseId: "E08", wrong: "frame-limit-off-by-one" },
  { caseId: "A14", wrong: "idle-limit-too-short" },
  { caseId: "A14", wrong: "idle-limit-for-all" },
  { caseId: "S01", wrong: "stop-too-late-for-one-client" },
  { caseId: "S02", wrong: "stop-too-late-for-one-client" },
];

/**
 * Every mutation of one case: one for each place of each connection of the conversation the
 * case had with the right model. This is the one generator: the test and every script use it.
 * Three kinds of place are left out, each because no client can see a change there, and for
 * no other reason:
 *
 * - a connection that was made after the planned stop was asked for (the server may be gone);
 * - the status and the body of a refusal that the official client got (it sees a failure only);
 * - a frame after a close frame, to the official client (a websocket client discards it).
 */
export function mutationsOf(log: readonly ConnectionLog[]): Mutation[] {
  const all: Mutation[] = [];
  log.forEach((entry, connection) => {
    if (entry.afterStop) return;
    const [upgrade, ...events] = entry.events;
    all.push({ connection, at: 0, kind: "drop" }, { connection, at: 0, kind: "flip" });
    if (upgrade.kind !== "upgrade" || !upgrade.accepted) {
      if (entry.client === "raw")
        all.push({ connection, at: 0, kind: "status" }, { connection, at: 0, kind: "body" });
      return;
    }
    if (upgrade.protocol) all.push({ connection, at: 0, kind: "protocol" });
    events.forEach((event, index) => {
      const at = index + 1;
      all.push(
        { connection, at, kind: "extra" },
        { connection, at, kind: "drop" },
        { connection, at, kind: "wrong-close" },
        { connection, at, kind: event.kind === "close" ? "cut" : "altered" },
      );
    });
    const last = events.at(-1);
    if (!(last?.kind === "close" && entry.client === "official"))
      all.push({ connection, at: events.length + 1, kind: "extra" });
  });
  return all;
}
