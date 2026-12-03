/* oxlint-disable anti-slop/no-runtime-typeof -- Canonical JSON checks primitive number values. */
/**
 * Canonical JSON and the entity tag `Http.value` serves.
 *
 * Object keys are sorted and array order is preserved, so two values that
 * differ only in property order encode identically and cannot invalidate a
 * consumer's cache for no reason.
 *
 * The entity tag is a change-detection identity, not a security digest.
 */

import { Array, Order, Record } from "effect";

export type CanonicalValue =
  | string
  | number
  | boolean
  | null
  | readonly CanonicalValue[]
  | { readonly [key: string]: CanonicalValue };

/** Encode a value with object keys sorted, recursively. Array order is preserved. */
export function canonicalJson(value: CanonicalValue): string {
  if (isCanonicalArray(value))
    return `[${Array.join(
      Array.map(value, (item) => canonicalJson(item)),
      ",",
    )}]`;

  if (value === null) return "null";

  if (value instanceof Object) return canonicalObject(value);

  if (typeof value === "number" && !Number.isFinite(value))
    throw new TypeError("Expected finite JSON number");

  return JSON.stringify(value);
}

/**
 * A written predicate rather than a bare `Array.isArray` call, because only a
 * predicate narrows the non-array branch of this union to the record type.
 */
function isCanonicalArray(value: CanonicalValue): value is readonly CanonicalValue[] {
  return Array.isArray(value);
}

function canonicalObject(value: { readonly [key: string]: CanonicalValue }): string {
  const entries: string[] = [];

  for (const key of Array.sort(Record.keys(value), Order.String)) {
    const member = value[key];

    if (member === undefined) continue;
    entries.push(`${JSON.stringify(key)}:${canonicalJson(member)}`);
  }

  return `{${Array.join(entries, ",")}}`;
}

/**
 * Sixteen lowercase hex characters, as a strong entity tag body.
 *
 * Two FNV-1a passes with different offset bases are concatenated, because a
 * cache validator that collides serves a stale value, and eight hex
 * characters are not enough to key a consumer's cache on.
 */
export function valueEtag(canonical: string): string {
  return `"${hex(fnv1a(canonical, 0x81_1c_9d_c5))}${hex(fnv1a(canonical, 0x01_00_01_93))}"`;
}

function fnv1a(input: string, seed: number): number {
  let hash = seed;

  for (let index = 0; index < input.length; index += 1) {
    hash ^= input.charCodeAt(index);
    hash = Math.imul(hash, 0x01_00_01_93);
  }

  return hash >>> 0;
}

function hex(value: number): string {
  return value.toString(16).padStart(8, "0");
}
