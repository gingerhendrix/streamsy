import { expect, it } from "@effect/vitest";
import fc from "fast-check";
import { encodePosition, lsnHex, lsnValue } from "../src/position.ts";

it("positions preserve tuple order across generations, LSNs, phases and pages", () => {
  const position = fc.record({
    generation: fc.integer({ min: 0, max: 0xffffff }),
    lsn: fc.bigInt({ min: 0n, max: 0xffffffffffffffffn }),
    phase: fc.constantFrom<0 | 1>(0, 1),
    page: fc.integer({ min: 0, max: 0xffffffff }),
  });

  fc.assert(
    fc.property(position, position, (a, b) => {
      const encode = (p: typeof a) =>
        encodePosition({
          ...p,
          lsn: `${(p.lsn >> 32n).toString(16)}/${(p.lsn & 0xffffffffn).toString(16)}`,
        });

      const compare =
        a.generation - b.generation ||
        (a.lsn < b.lsn ? -1 : a.lsn > b.lsn ? 1 : 0) ||
        a.phase - b.phase ||
        a.page - b.page;

      const encodedA = encode(a);
      const encodedB = encode(b);
      expect(encodedA < encodedB ? -1 : encodedA > encodedB ? 1 : 0).toBe(Math.sign(compare));
    }),
    { numRuns: 10000, seed: 473902 },
  );
});

it("positions reject invalid LSNs and overflowing generation/page counters", () => {
  expect(lsnValue("FFFFFFFF/FFFFFFFF")).toBe(0xffffffffffffffffn);
  expect(() => lsnValue("0/nothex")).toThrow();
  expect(() => encodePosition({ generation: 0x1000000, lsn: "0/1", phase: 0 })).toThrow();
  expect(() =>
    encodePosition({ generation: 1, lsn: "0/1", phase: 0, page: 0x100000000 }),
  ).toThrow();
});

it("an LSN as 16 lowercase hex digits is the frontier offset form", () => {
  expect(lsnHex("0/16B6C50")).toBe("00000000016b6c50");
  expect(lsnHex("FFFFFFFF/FFFFFFFF")).toBe("ffffffffffffffff");
});
