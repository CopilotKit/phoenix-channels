import { describe, expect, it } from "vitest";
import { asFrame } from "../frame.js";
import { asFrame as asFrameOfTheTestClient } from "../testing/phoenix-test-socket.js";

describe("the definition of a frame", () => {
  it("reads a heartbeat with a null join reference as a frame", () => {
    expect(asFrame([null, "1", "phoenix", "heartbeat", {}])).toEqual([
      null,
      "1",
      "phoenix",
      "heartbeat",
      {},
    ]);
  });

  it("reads a frame whose join reference is a string", () => {
    expect(asFrame(["3", "4", "room:1", "note", { n: 1 }])).toEqual([
      "3",
      "4",
      "room:1",
      "note",
      { n: 1 },
    ]);
  });

  it.each([
    ["a value that is not an array", { joinRef: null }],
    ["four members", [null, "1", "phoenix", "heartbeat"]],
    ["six members", [null, "1", "phoenix", "heartbeat", {}, {}]],
    ["a number as a reference", [null, 1, "phoenix", "heartbeat", {}]],
    ["a topic that is not a string", [null, "1", 7, "heartbeat", {}]],
    ["a payload that is an array", [null, "1", "phoenix", "heartbeat", []]],
    ["a payload that is null", [null, "1", "phoenix", "heartbeat", null]],
    ["a payload that is a string", [null, "1", "phoenix", "heartbeat", "{}"]],
  ])("throws for %s", (_name, value) => {
    expect(() => asFrame(value)).toThrow();
  });

  it("is the same function the raw test client exports", () => {
    expect(asFrameOfTheTestClient).toBe(asFrame);
  });
});
