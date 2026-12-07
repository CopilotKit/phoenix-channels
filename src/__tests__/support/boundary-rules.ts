/**
 * The rules of the boundary scan: text that must never be in this repository,
 * because the repository is public and these names, hosts and secrets are not
 * its own. This is the one file that holds the forbidden names, because it must.
 */

/** One place where a text breaks a rule. */
export interface Violation {
  /** The file, or another name for where the text came from. */
  readonly path: string;
  /** The line of the text, counted from 1. */
  readonly line: number;
  /** The rule that was broken. */
  readonly rule: string;
  /** The text that broke it. */
  readonly match: string;
}

/** Names of the product this package was first built for. Case does not matter. */
const forbiddenNames: readonly string[] = [
  "intelligence",
  "cpki",
  "copilotcloud",
  "copilot-cloud",
  "realtime-gateway",
  "realtime_gateway",
  "realtimegateway",
  "app-api",
  "app_api",
  "ingestion:",
  "user_meta",
  "project_meta",
  "trajector",
  "agent-runs",
  "ag_ui",
  "ag-ui",
  "join_token",
  "runner_event_batch",
  "stop_run",
  "thread_id",
  "run_id",
  "casa-de-erlang",
  "cpk_",
  "cpk-",
];

/** The only hosts an address in this repository may name. */
const allowedHosts: ReadonlySet<string> = new Set([
  "127.0.0.1",
  "localhost",
  "example.com",
  "github.com",
  "registry.npmjs.org",
  "www.npmjs.com",
  "hexdocs.pm",
  "www.phoenixframework.org",
]);

const address = /\b(?:https?|wss?):\/\/([^\s/"'`<>)\]},;:?#\\]*)/gi;
/** A host that is a template placeholder names no host. */
const placeholderHost = /^\$\{/;
const foreignPort = /\b(?:localhost|127\.0\.0\.1):(?:70[5-7][0-9]|708[0-5]|4401)(?![0-9])/g;

const secrets: readonly { readonly rule: string; readonly pattern: RegExp }[] = [
  { rule: "a private-key header", pattern: /-----BEGIN [A-Z ]*PRIVATE KEY-----/g },
  { rule: "an AWS access key id", pattern: /\b(?:AKIA|ASIA)[0-9A-Z]{16}\b/g },
  {
    rule: "a GitHub token",
    pattern: /\b(?:gh[pousr]_[A-Za-z0-9]{20,}|github_pat_[A-Za-z0-9_]{20,})/g,
  },
  { rule: "an npm token", pattern: /\bnpm_[A-Za-z0-9]{20,}/g },
  { rule: "a Slack token", pattern: /\bxox[abprs]-[A-Za-z0-9-]{10,}/g },
  { rule: "a secret key", pattern: /\bsk-[A-Za-z0-9_]{20,}/g },
  { rule: "a bearer credential", pattern: /\bBearer [A-Za-z0-9._~+/=-]{20,}/g },
];

function escapeForPattern(text: string): string {
  return text.replace(/[.*+?^${}()|[\]\\]/g, "\\$&");
}

const namePattern = new RegExp(forbiddenNames.map(escapeForPattern).join("|"), "gi");

function lineOf(text: string, index: number): number {
  let line = 1;
  for (let position = 0; position < index; position += 1) if (text[position] === "\n") line += 1;
  return line;
}

/**
 * Finds every place where `text` breaks a boundary rule.
 *
 * @param path - The name reported with each violation.
 * @param text - The text to read.
 * @returns The violations, in the order of the rules; empty when the text is clean.
 */
export function findViolations(path: string, text: string): Violation[] {
  const violations: Violation[] = [];
  const add = (rule: string, match: RegExpMatchArray): void => {
    violations.push({ path, line: lineOf(text, match.index ?? 0), rule, match: match[0] });
  };
  for (const match of text.matchAll(namePattern)) add("a name of another product", match);
  for (const match of text.matchAll(address)) {
    const host = match[1].toLowerCase();
    if (!allowedHosts.has(host) && !placeholderHost.test(host))
      add("a host not on the list", match);
  }
  for (const match of text.matchAll(foreignPort)) add("a port of another build", match);
  for (const secret of secrets)
    for (const match of text.matchAll(secret.pattern)) add(secret.rule, match);
  return violations;
}
