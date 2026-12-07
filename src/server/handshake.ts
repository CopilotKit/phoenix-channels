import { STATUS_CODES } from "node:http";

/*
 * The parts of an upgrade request that are read before the websocket handshake: the wire
 * version, and the token in the subprotocol header. And the bytes of an answer that refuses
 * the request. Pure functions; the server calls them.
 */

/** The prefix of the subprotocol entry that carries the token (Phoenix's `websocket.ex`). */
const tokenPrefix = "base64url.bearer.phx.";

/** True when the query parameter `vsn` names wire format version 2: `2.0.<digits>`. */
export function servesWireVersion(vsn: string | null): boolean {
  return vsn !== null && /^2\.0\.\d+$/.test(vsn);
}

/** The token of the subprotocol header, and the header without it. */
export interface SubprotocolHeader {
  /** The decoded token; `undefined` when there was none, two, or one that is not base64. */
  readonly authToken: string | undefined;
  /** The other entries, joined with `, `; `undefined` when none is left. */
  readonly remaining: string | undefined;
}

const utf8 = new TextDecoder("utf-8", { fatal: true });

/** Decodes base64 in either alphabet, with or without padding, as UTF-8. */
function decodeToken(text: string): string | undefined {
  if (!/^[A-Za-z0-9+/_-]*(={0,2})$/.test(text)) return undefined;
  const unpadded = text.replace(/=+$/, "");
  if (unpadded.length % 4 === 1) return undefined;
  if (unpadded.length !== text.length && text.length % 4 !== 0) return undefined;
  const bytes = Buffer.from(unpadded.replace(/-/g, "+").replace(/_/g, "/"), "base64");
  try {
    return utf8.decode(bytes);
  } catch {
    return undefined;
  }
}

/** Splits the subprotocol header at commas, and takes the one token entry out of it. */
export function readSubprotocolHeader(header: string | undefined): SubprotocolHeader {
  if (header === undefined) return { authToken: undefined, remaining: undefined };
  const entries = header
    .split(",")
    .map((entry) => entry.trim())
    .filter((entry) => entry.length > 0);
  const tokens = entries.filter((entry) => entry.startsWith(tokenPrefix));
  const others = entries.filter((entry) => !entry.startsWith(tokenPrefix));
  return {
    authToken: tokens.length === 1 ? decodeToken(tokens[0].slice(tokenPrefix.length)) : undefined,
    remaining: others.length > 0 ? others.join(", ") : undefined,
  };
}

/** True when a header name or value could not be written as one header line. */
function breaksTheLine(text: string): boolean {
  return /[\r\n]/.test(text);
}

/**
 * The bytes of an answer that refuses an upgrade request: the status, the host's headers,
 * `Connection: close`, the length of the body in bytes, and the body.
 *
 * @throws TypeError - when the status is not 100 to 599, or a header would break its line.
 */
export function refusalResponse(
  status: number,
  headers: Readonly<Record<string, string>>,
  body: string,
): string {
  if (!Number.isInteger(status) || status < 100 || status > 599)
    throw new TypeError(`The status ${String(status)} cannot be written.`);
  const lines = [`HTTP/1.1 ${status} ${STATUS_CODES[status] ?? ""}`.trimEnd()];
  for (const [name, value] of Object.entries(headers)) {
    const lower = name.toLowerCase();
    if (lower === "connection" || lower === "content-length") continue;
    if (breaksTheLine(name) || breaksTheLine(value) || name.includes(":"))
      throw new TypeError(`The header ${JSON.stringify(name)} cannot be written.`);
    lines.push(`${name}: ${value}`);
  }
  lines.push("Connection: close", `Content-Length: ${Buffer.byteLength(body)}`);
  return `${lines.join("\r\n")}\r\n\r\n${body}`;
}
