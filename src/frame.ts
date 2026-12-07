/** One frame of wire format version 2. */
export type Frame = [
  joinRef: string | null,
  ref: string | null,
  topic: string,
  event: string,
  payload: Record<string, unknown>,
];

function isReference(value: unknown): value is string | null {
  return value === null || typeof value === "string";
}

function isPayload(value: unknown): value is Record<string, unknown> {
  return typeof value === "object" && value !== null && !Array.isArray(value);
}

/** Reads one parsed text frame as a frame of five members, or throws. */
export function asFrame(value: unknown): Frame {
  if (!Array.isArray(value) || value.length !== 5) throw new Error("A frame has five members.");
  const [joinRef, ref, topic, event, payload]: unknown[] = value;
  if (
    !isReference(joinRef) ||
    !isReference(ref) ||
    typeof topic !== "string" ||
    typeof event !== "string" ||
    !isPayload(payload)
  )
    throw new Error("A member of the frame has the wrong type.");
  return [joinRef, ref, topic, event, payload];
}
