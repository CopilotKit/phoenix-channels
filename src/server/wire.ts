import * as phoenix from "phoenix";
import { asFrame, type Frame } from "../frame.js";
import type { JsonObject } from "./types.js";

/*
 * The text of a frame. Every frame the server writes is encoded by the official client's own
 * serializer, so that its text is what a Phoenix server writes. The only module of the server
 * that imports `phoenix`.
 */

/** One message, as the official serializer takes it. */
interface SerializerMessage {
  readonly join_ref: string | null;
  readonly ref: string | null;
  readonly topic: string;
  readonly event: string;
  readonly payload: JsonObject;
}

/** The part of the official serializer the server uses. */
interface OfficialSerializer {
  encode(message: SerializerMessage, callback: (text: string) => string): string;
}

function isSerializer(value: unknown): value is OfficialSerializer {
  return (
    typeof value === "object" &&
    value !== null &&
    typeof Reflect.get(value, "encode") === "function"
  );
}

let serializer: OfficialSerializer | undefined;

/**
 * The official serializer. The module exports it as `Serializer`, and its type declarations do
 * not declare it, so it is read and checked here.
 */
function officialSerializer(): OfficialSerializer {
  if (serializer) return serializer;
  const value: unknown = Reflect.get(phoenix, "Serializer");
  if (!isSerializer(value))
    throw new Error("The phoenix module does not export a serializer with an encode function.");
  serializer = value;
  return value;
}

/** One frame to write. */
export interface OutgoingFrame {
  /** The join reference: the first member. */
  readonly joinRef: string | null;
  /** The message reference: the second member. */
  readonly ref: string | null;
  /** The topic: the third member. */
  readonly topic: string;
  /** The event: the fourth member. */
  readonly event: string;
  /** The payload: the fifth member. */
  readonly payload: JsonObject;
}

/** The text of one frame of wire format version 2, written by the official serializer. */
export function encodeFrame(frame: OutgoingFrame): string {
  return officialSerializer().encode(
    {
      join_ref: frame.joinRef,
      ref: frame.ref,
      topic: frame.topic,
      event: frame.event,
      payload: frame.payload,
    },
    (text) => text,
  );
}

/**
 * Reads the text of one incoming frame with `parse`, and checks that it is a frame.
 * Returns `undefined` when the parse throws or the value is not a frame; never throws.
 */
export function decodeFrame(
  text: string,
  parse: (text: string) => unknown = JSON.parse,
): Frame | undefined {
  try {
    return asFrame(parse(text));
  } catch {
    return undefined;
  }
}
