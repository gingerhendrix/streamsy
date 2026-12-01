import { describe, expect, it } from "vitest";
import { Schema } from "effect";
import { Offset, StreamsyOffset } from "../../src/schema/index.ts";
import { ZERO_OFFSET, next, isValid, isStreamsyOffset, compare } from "../../src/offset/index.ts";

describe("fixed offsets", () => {
  it("preserves the 33-character two-field wire format", () => {
    expect(ZERO_OFFSET).toBe(Offset.make("0000000000000000_0000000000000000"));
    expect(next(ZERO_OFFSET)).toBe(Offset.make("0000000000000001_0000000000000000"));
  });
  it("accepts only canonical Streamsy boundaries at the server edge", () => {
    for (const invalid of [
      "",
      "1_0",
      "now",
      "-1",
      "a/b",
      "a,b",
      "a&b",
      "a=b",
      "a?b",
      "0000000000000001_0",
    ]) {
      expect(isStreamsyOffset(invalid)).toBe(false);
      expect(() => Schema.decodeSync(StreamsyOffset)(invalid)).toThrow();
    }
  });
  it("accepts any other server's opaque offset but not the read sentinels", () => {
    for (const valid of ["1_0", "0/16B3748", "a?b", ZERO_OFFSET]) {
      expect(isValid(valid)).toBe(true);
      expect(Schema.decodeSync(Offset)(valid)).toBe(valid);
    }

    for (const invalid of ["", "-1", "now"]) {
      expect(isValid(invalid)).toBe(false);
      expect(() => Schema.decodeSync(Offset)(invalid)).toThrow();
    }
  });
  it("gives every Streamsy offset the opaque brand", () => {
    const offset: Offset = next(ZERO_OFFSET);
    expect(isValid(offset)).toBe(true);
  });
  it("orders lexically including equality and reverse", () => {
    expect(compare(ZERO_OFFSET, next(ZERO_OFFSET))).toBe(-1);
    expect(compare(next(ZERO_OFFSET), ZERO_OFFSET)).toBe(1);
    expect(compare(ZERO_OFFSET, ZERO_OFFSET)).toBe(0);
  });
  it("advances beyond safe integer precision without duplicate offsets", () => {
    expect(next(StreamsyOffset.make("9007199254740992_0000000000000000"))).toBe(
      StreamsyOffset.make("9007199254740993_0000000000000000"),
    );
  });
  it("rejects overflow instead of widening the token", () => {
    expect(() => next(StreamsyOffset.make("9999999999999999_0000000000000000"))).toThrow(
      RangeError,
    );
  });
  it("preserves lexical advance from a nonzero second field", () => {
    expect(next(StreamsyOffset.make("0000000000000041_0000000000000009"))).toBe(
      Offset.make("0000000000000042_0000000000000000"),
    );
  });
});
