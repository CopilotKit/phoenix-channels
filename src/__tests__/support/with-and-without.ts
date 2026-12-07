import { expect, it } from "vitest";

/**
 * A test and its twin. The twin runs the same script without the one thing the test is named
 * for, and must see something else. If the test server, a library or the code under test
 * brought about what the test expects by itself, the twin would see it too, and fail: so the
 * test cannot pass without the thing it names.
 *
 * @param name - The name of the test. It says what is done and what is seen then.
 * @param the - What is seen with the thing and without it, and the script: `see(true)` does
 *   the thing, `see(false)` leaves out that one thing and nothing else.
 */
export function withAndWithout<Seen>(
  name: string,
  the: { readonly with: Seen; readonly without: Seen; see(stimulus: boolean): Promise<Seen> },
): void {
  it(name, async () => {
    expect(await the.see(true)).toEqual(the.with);
  });
  it(`${name} (the twin: without it, not)`, async () => {
    expect(the.without, "the twin must expect something else").not.toEqual(the.with);
    expect(await the.see(false)).toEqual(the.without);
  });
}
