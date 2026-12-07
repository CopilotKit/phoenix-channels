import { describe, expect, it, vi } from "vitest";
import { readSubprotocolHeader, refusalResponse, servesWireVersion } from "../server/handshake.js";
import { decodeFrame, encodeFrame } from "../server/wire.js";

describe("the wire version (U2)", () => {
  it.each(["2.0.0", "2.0.7", "2.0.12"])("serves %s", (vsn) => {
    expect(servesWireVersion(vsn)).toBe(true);
  });

  it.each(["1.0.0", "2.1.0", "9.0.0", "2.0", "2.0.0-rc", ""])("does not serve %j", (vsn) => {
    expect(servesWireVersion(vsn)).toBe(false);
  });

  it("does not serve a request with no version", () => {
    expect(servesWireVersion(null)).toBe(false);
  });
});

describe("the subprotocol header and its token (U3, U4)", () => {
  it.each<[string, string | undefined, string | undefined, string | undefined]>([
    ["none", undefined, undefined, undefined],
    ["phoenix alone", "phoenix", undefined, "phoenix"],
    [
      "a token after phoenix",
      "phoenix, base64url.bearer.phx.YSBnb29kIHRva2Vu",
      "a good token",
      "phoenix",
    ],
    ["the standard alphabet, with a /", "base64url.bearer.phx.YWI/, phoenix", "ab?", "phoenix"],
    ["the URL-safe alphabet, with a _", "phoenix, base64url.bearer.phx.YWI_", "ab?", "phoenix"],
    ["the standard alphabet, with a +", "phoenix, base64url.bearer.phx.YWI+", "ab>", "phoenix"],
    ["the URL-safe alphabet, with a -", "phoenix, base64url.bearer.phx.YWI-", "ab>", "phoenix"],
    ["a padded token", "phoenix, base64url.bearer.phx.YQ==", "a", "phoenix"],
    [
      "a token that is not base64",
      "phoenix, base64url.bearer.phx.not base64!",
      undefined,
      "phoenix",
    ],
    [
      "two entries with the prefix",
      "phoenix, base64url.bearer.phx.YQ, other, base64url.bearer.phx.Yg",
      undefined,
      "phoenix, other",
    ],
    ["a token alone", "base64url.bearer.phx.YQ", "a", undefined],
  ])("reads %s", (_name, header, authToken, remaining) => {
    expect(readSubprotocolHeader(header)).toEqual({ authToken, remaining });
  });
});

/** The status line, the headers by lower-case name, and the body of a refusal. */
function parseResponse(text: string): {
  statusLine: string;
  headers: Record<string, string>;
  body: string;
} {
  const end = text.indexOf("\r\n\r\n");
  const [statusLine, ...lines] = text.slice(0, end).split("\r\n");
  const headers: Record<string, string> = {};
  for (const line of lines) {
    const colon = line.indexOf(":");
    headers[line.slice(0, colon).toLowerCase()] = line.slice(colon + 1).trim();
  }
  return { statusLine, headers, body: text.slice(end + 4) };
}

describe("the bytes of a refusal (U6)", () => {
  it("answers 403 with nothing else as an empty response that closes the connection", () => {
    expect(parseResponse(refusalResponse(403, {}, ""))).toEqual({
      statusLine: "HTTP/1.1 403 Forbidden",
      headers: { connection: "close", "content-length": "0" },
      body: "",
    });
  });

  it("carries the host's status, headers and body", () => {
    expect(parseResponse(refusalResponse(503, { "retry-after": "1" }, '{"error":"busy"}'))).toEqual(
      {
        statusLine: "HTTP/1.1 503 Service Unavailable",
        headers: { "retry-after": "1", connection: "close", "content-length": "16" },
        body: '{"error":"busy"}',
      },
    );
  });

  it("counts the length of the body in bytes", () => {
    const parsed = parseResponse(refusalResponse(403, {}, "é"));
    expect(parsed.headers["content-length"]).toBe("2");
    expect(parsed.body).toBe("é");
  });
});

describe("the text of a frame (W1 to W3, F2)", () => {
  it("encodes a reply through the official serializer", () => {
    expect(
      encodeFrame({
        joinRef: null,
        ref: "1",
        topic: "phoenix",
        event: "phx_reply",
        payload: { status: "ok", response: {} },
      }),
    ).toBe('[null,"1","phoenix","phx_reply",{"status":"ok","response":{}}]');
  });

  it("keeps the digits of a value a digit-keeping parse made", () => {
    const rawJSON: unknown = Reflect.get(JSON, "rawJSON");
    if (typeof rawJSON !== "function") throw new Error("This Node has no JSON.rawJSON.");
    const big: unknown = rawJSON("12345678901234567890");
    expect(
      encodeFrame({ joinRef: "1", ref: null, topic: "room:1", event: "note", payload: { big } }),
    ).toBe('["1",null,"room:1","note",{"big":12345678901234567890}]');
  });

  it("decodes a good text with the default parse", () => {
    expect(decodeFrame('[null,"1","phoenix","heartbeat",{}]')).toEqual([
      null,
      "1",
      "phoenix",
      "heartbeat",
      {},
    ]);
  });

  it("decodes with the parse function it is handed, called once with the text", () => {
    const text = '["1","2","room:1","ping",{}]';
    const parse = vi.fn((input: string): unknown =>
      JSON.parse(input.replace('"ping"', '"heartbeat"')),
    );
    expect(decodeFrame(text, parse)).toEqual(["1", "2", "room:1", "heartbeat", {}]);
    expect(parse.mock.calls).toEqual([[text]]);
  });

  it("returns undefined for a text the parse rejects, and does not throw", () => {
    expect(decodeFrame("not json")).toBeUndefined();
    expect(
      decodeFrame("[]", () => {
        throw new Error("no");
      }),
    ).toBeUndefined();
  });

  it("returns undefined for a text that is not a frame, and does not throw", () => {
    expect(decodeFrame("[1,2,3]")).toBeUndefined();
    expect(decodeFrame('[null,"1","phoenix","heartbeat",[]]')).toBeUndefined();
    expect(decodeFrame('[null,"1","phoenix","heartbeat",{},{}]')).toBeUndefined();
  });
});
