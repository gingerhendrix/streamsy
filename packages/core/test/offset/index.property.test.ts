import { expect, it } from "@effect/vitest";
import { Arbitrary, Array, Schema } from "effect";
import { compare, isStreamsyOffset, isValid, next } from "../../src/offset/index.ts";
import { StreamsyOffset } from "../../src/schema/index.ts";

/** A fixed seed keeps CI repeatable. */
const checks = { seed: "streamsy-offsets", runs: 500, size: 20, maxShrinks: 1000 };

const int = (maximum: number) =>
  Arbitrary.schema(Schema.Int.check(Schema.isBetween({ minimum: 0, maximum })));

const digit = Arbitrary.map(int(9), String);

const digits = Arbitrary.array(digit, { minLength: 16, maxLength: 16 });

/**
 * Sixteen digits that end in `nines` nines, so a carry of every length is as likely as none.
 * Some are among the last ten numbers before the maximum.
 */
const field = Arbitrary.map(Arbitrary.all([digits, int(15), int(9)]), ([all, nines, kind]) =>
  kind === 5
    ? `${"9".repeat(15)}${nines % 10}`
    : Array.join(all.slice(0, 16 - nines), "").padEnd(16, "9"),
);

const second = Arbitrary.map(digits, (all) => Array.join(all, ""));

const streamsyOffset = Arbitrary.map(Arbitrary.all([field, second]), ([a, b]) =>
  StreamsyOffset.make(`${a}_${b}`),
);

/** The successor of a run of decimal digits, by hand. `undefined` when every digit is 9. */
const increment = (value: string): string | undefined => {
  const head = value.replace(/9+$/, "");

  if (head === "") return undefined;
  const last = "123456789"["012345678".indexOf(head.slice(-1))];

  return `${head.slice(0, -1)}${last}${"0".repeat(value.length - head.length)}`;
};

it.prop(
  "next gives the first offset of the following write, which sorts after its input",
  { offset: Arbitrary.filter(streamsyOffset, (offset) => !offset.startsWith("9".repeat(16))) },
  ({ offset }) => {
    const successor = next(offset);

    expect(successor).toBe(`${increment(offset.slice(0, 16))}_${"0".repeat(16)}`);
    expect(isStreamsyOffset(successor)).toBe(true);
    expect(compare(offset, successor)).toBeLessThan(0);
  },
  { arbitrary: checks },
);

it.prop(
  "next throws at the maximum write, whatever the second field",
  { second },
  ({ second: tail }) => {
    expect(() => next(StreamsyOffset.make(`${"9".repeat(16)}_${tail}`))).toThrow(RangeError);
  },
  { arbitrary: { ...checks, runs: 50 } },
);

/** Two offsets that share the first `shared` characters, so each position can decide the order. */
const related = Arbitrary.map(
  Arbitrary.all([streamsyOffset, streamsyOffset, int(33)]),
  ([a, b, shared]) => [a, StreamsyOffset.make(a.slice(0, shared) + b.slice(shared))] as const,
);

const value = (offset: string) => BigInt(offset.replace("_", ""));

it.prop(
  "Streamsy offsets sort as strings in the order of their two numbers",
  { pair: related },
  ({ pair: [a, b] }) => {
    const difference = value(a) - value(b);
    expect(Math.sign(compare(a, b))).toBe(difference === 0n ? 0 : difference < 0n ? -1 : 1);
    // A read can start from the sentinel, which precedes every position.
    expect(compare("-1", a)).toBeLessThan(0);
  },
  { arbitrary: checks },
);

// Few characters, of one and two UTF-16 units, so that offsets often share a prefix.
const character = Arbitrary.schema(
  Schema.Literals(["0", "1", "9", "A", "a", "/", "é", "\u{1F600}"]),
);

const opaque = Arbitrary.filter(
  Arbitrary.map(Arbitrary.array(character, { minLength: 1, maxLength: 4 }), (all) =>
    Array.join(all, ""),
  ),
  isValid,
);

/** Lexicographic order by hand: the first code unit that differs decides, then the length. */
const lexicographic = (a: string, b: string): number => {
  for (let index = 0; index < Math.min(a.length, b.length); index++) {
    const difference = a.charCodeAt(index) - b.charCodeAt(index);

    if (difference !== 0) return Math.sign(difference);
  }

  return Math.sign(a.length - b.length);
};

it.prop(
  "compare is a total order on opaque offsets, and the order is lexicographic",
  { offsets: Arbitrary.all([opaque, opaque, opaque]) },
  ({ offsets: [a, b, c] }) => {
    expect(Math.sign(compare(a, b))).toBe(lexicographic(a, b));
    expect(Math.sign(compare(a, b)) + Math.sign(compare(b, a))).toBe(0);
    expect(compare(a, b) === 0).toBe(a === b);
    expect(compare(a, a)).toBe(0);

    if (compare(a, b) <= 0 && compare(b, c) <= 0) expect(compare(a, c)).toBeLessThanOrEqual(0);
  },
  { arbitrary: checks },
);
