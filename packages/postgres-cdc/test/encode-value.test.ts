import { expect, it } from "@effect/vitest";
import { PgTypes } from "@effect/sql-pg";
import { Effect, Result } from "effect";
import { decodeTuple, encodeValue, mapChange } from "../src/changes.ts";
import { projects, relation } from "./support/fixtures.ts";

const OID = PgTypes.OID;

// oxlint-disable-next-line anti-slop/no-unknown-parameters -- Driver values are the data under test.
const ok = (typeOid: number, value: unknown) => Result.getOrThrow(encodeValue(typeOid, value));

const interval = (months: number, days: number, microseconds: bigint) => ({
  months,
  days,
  microseconds,
});

it("date stays YYYY-MM-DD, and timestamps become ISO text", () => {
  expect(ok(OID.date, "2026-11-27")).toBe("2026-11-27");
  expect(ok(OID.date, "infinity")).toBe("infinity");
  // oxlint-disable-next-line effecttsgo/global-date -- A Date is the PgTypes timestamp value under test.
  expect(ok(OID.timestamptz, new Date("2026-11-27T10:00:00Z"))).toBe("2026-11-27T10:00:00.000Z");
});

it("an infinite timestamp has no JSON form", () => {
  // oxlint-disable-next-line effecttsgo/global-date -- PgTypes decodes timestamp infinity as an invalid Date.
  expect(Result.isFailure(encodeValue(OID.timestamp, new Date(Number.NaN)))).toBe(true);
});

for (const [micros, text] of [
  [0n, "00:00:00"],
  [36_672_000_000n, "10:11:12"],
  [36_672_500_000n, "10:11:12.5"],
  [36_672_000_001n, "10:11:12.000001"],
  [86_399_999_999n, "23:59:59.999999"],
  [86_400_000_000n, "24:00:00"],
] as const) {
  it(`time ${micros} microseconds is ${text}`, () => {
    expect(ok(OID.time, micros)).toBe(text);
  });
}

for (const [value, text] of [
  [interval(0, 0, 0n), "PT0S"],
  [interval(0, 1, 7_200_000_000n), "P1DT2H"],
  [interval(14, 3, 0n), "P1Y2M3D"],
  [interval(0, 0, 1_500_000n), "PT1.5S"],
  [interval(0, 0, 3_723_000_001n), "PT1H2M3.000001S"],
  [interval(-14, -3, -14_706_000_000n), "P-1Y-2M-3DT-4H-5M-6S"],
  [interval(13, -1, -1_500_000n), "P1Y1M-1DT-1.5S"],
  [interval(-1, 2, 61_000_000n), "P-1M2DT1M1S"],
  [interval(0, 0, -500_000n), "PT-0.5S"],
  [interval(2147483647, 2147483647, 9223372036854775807n), "infinity"],
  [interval(-2147483648, -2147483648, -9223372036854775808n), "-infinity"],
] as const) {
  it(`interval ${value.months} months ${value.days} days ${value.microseconds} us is ${text}`, () => {
    expect(ok(OID.interval, value)).toBe(text);
  });
}

it("bytea is base64, including an empty value", () => {
  expect(ok(OID.bytea, new Uint8Array([0xde, 0xad, 0xbe, 0xef]))).toBe("3q2+7w==");
  expect(ok(OID.bytea, new Uint8Array())).toBe("");
});

it("int8 and other bigints are decimal text, and JSON values pass through", () => {
  expect(ok(OID.int8, 9007199254740993n)).toBe("9007199254740993");
  expect(ok(OID.numeric, "12345678901234567890.123")).toBe("12345678901234567890.123");
  expect(ok(OID.jsonb, { b: [1, 2] })).toEqual({ b: [1, 2] });
  expect(ok(OID.int4Array, [1, 2, 3])).toEqual([1, 2, 3]);
  expect(ok(OID.timetz, "10:11:12+02")).toBe("10:11:12+02");
  expect(ok(OID.bool, null)).toBeNull();
});

it("a value that is not JSON fails, including arrays that hold bigints", () => {
  expect(Result.isFailure(encodeValue(OID.timeArray, [1n]))).toBe(true);
  expect(Result.isFailure(encodeValue(OID.byteaArray, [new Uint8Array([1])]))).toBe(true);
  expect(Result.isFailure(encodeValue(0, new Set()))).toBe(true);
});

it.effect("binary tuple values decode with PgTypes by the relation's type OIDs", () =>
  Effect.gen(function* () {
    const id = Result.getOrThrow(PgTypes.encode(7, OID.int4));
    const name = new TextEncoder().encode("binary");

    expect(yield* decodeTuple(projects, relation(projects), { id, name, extra: null })).toEqual({
      id: 7,
      name: "binary",
      extra: null,
    });

    const changes = yield* mapChange([projects], {
      tag: "insert",
      relation: relation(projects),
      new: { id, name },
    });

    expect(changes).toMatchObject([{ _tag: "Upsert", value: { id: 7, name: "binary" } }]);
  }),
);

it.effect("a binary value that does not decode fails RowDecodeFailed with its column", () =>
  Effect.gen(function* () {
    const error = yield* decodeTuple(projects, relation(projects), {
      id: new Uint8Array([1, 2]),
    }).pipe(Effect.flip);

    expect(error).toMatchObject({
      _tag: "RowDecodeFailed",
      table: "public.projects",
      column: "id",
    });
  }),
);
