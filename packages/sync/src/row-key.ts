import type { LocalOutputChange } from "@streamsy/views";
import { Array as Arr } from "effect";

type RowKey = LocalOutputChange["key"];

type RowKeyPart = Exclude<RowKey, ReadonlyArray<unknown>>;

// Copied from packages/views/src/runtime/key.ts to preserve the local circuit's key order.
/* oxlint-disable anti-slop/no-runtime-typeof -- The codec discriminates JSON scalar representations. */
/** Collision-safe structural identity for public scalar and composite row keys. */
export function encodeRowKey(key: RowKey): string {
  return Arr.isArray<typeof key>(key)
    ? `a:${Arr.join(Arr.map(key, encodePart), "")}`
    : encodePart(key);
}

/**
 * Order encoded row keys by code point, matching lexicographic UTF-8 byte order.
 * Lone surrogates have the order of U+FFFD, then of their code units, so only equal keys tie.
 */
export function compareRowKeys(left: string, right: string): number {
  let i = 0,
    j = 0;

  while (i < left.length && j < right.length) {
    const a = left.codePointAt(i)!,
      b = right.codePointAt(j)!;

    const order = utf8CodePoint(a) - utf8CodePoint(b);

    if (order !== 0) return order;
    i += a > 0xffff ? 2 : 1;
    j += b > 0xffff ? 2 : 1;
  }

  return left.length - i - (right.length - j) || (left < right ? -1 : left > right ? 1 : 0);
}

function utf8CodePoint(point: number): number {
  // codePointAt only returns a surrogate code point for an unpaired code unit.
  return point >= 0xd800 && point <= 0xdfff ? 0xfffd : point;
}

function encodePart(part: RowKeyPart): string {
  if (typeof part === "string") return `s${part.length}:${part}`;

  if (typeof part === "boolean") return part ? "b1:" : "b0:";

  if (!Number.isFinite(part)) throw new TypeError("row keys require finite numbers");
  const value = Object.is(part, -0) ? "0" : String(part);

  return `n${value.length}:${value}`;
}

/* oxlint-enable anti-slop/no-runtime-typeof */
