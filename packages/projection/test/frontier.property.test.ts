import { expect, it } from "@effect/vitest";
import { Arbitrary, Array, Effect, Match, Record, Schema } from "effect";
import { DurableState, Frontier, type InputOffset, StreamsyOffset } from "@streamsy/core";
import { RawCollections, unitFrontiers } from "../src/frontier.ts";
import type { Range } from "../src/unit.ts";
import * as Family from "./support/families.ts";

/** A fixed seed keeps CI repeatable. */
const checks = { seed: "streamsy-frontier-ties", runs: 300, size: 20, maxShrinks: 1000 };

const collections = {
  row: { schema: Schema.Struct({ id: Schema.String }), key: "id" },
  position: Frontier.collection,
} as const;

const decoded = Family.state("properties/decoded", { collections });

// A State input that is read as raw JSON text, as the stream of a StateTable is.
const raw = Object.assign(Family.json("properties/raw", { schema: Schema.String }), {
  [RawCollections]: collections,
});

// This input declares no frontier collection, so its items are never frontier rows.
const plain = Family.json("properties/plain", { schema: Schema.Unknown });

const addresses = { decoded, raw, plain };

const names = ["decoded", "raw", "plain"] as const;

const sources = ["elsewhere", "other", decoded.id, raw.id, plain.id] as const;

const int = (maximum: number) =>
  Arbitrary.schema(Schema.Int.check(Schema.isBetween({ minimum: 0, maximum })));

const boolean = Arbitrary.schema(Schema.Boolean);

const offsetAt = (n: number) =>
  StreamsyOffset.make(`${`${n}`.padStart(16, "0")}_${"0".repeat(16)}`);

const rowAt = (stream: string, n: number, closed: boolean): Frontier.Row =>
  closed ? { stream, offset: offsetAt(n), closed: true } : { stream, offset: offsetAt(n) };

/** The rarer kinds. The other numbers give a frontier row. */
const kinds = new Map<number, "data" | "delete" | "control">([
  [5, "data"],
  [6, "delete"],
  [7, "control"],
]);

const item = Arbitrary.map(
  Arbitrary.all({
    kind: Arbitrary.map(int(7), (n) => kinds.get(n) ?? "frontier"),
    source: Arbitrary.schema(Schema.Literals(sources)),
    at: int(6),
    closed: boolean,
  }),
  ({ kind, source, at, closed }) => {
    const value = rowAt(source, at, closed);

    const entry = Match.value(kind).pipe(
      Match.when("control", () => DurableState.reset()),
      Match.when("delete", () => DurableState.remove("position", source, { oldValue: value })),
      Match.orElse(() => DurableState.upsert("position", value)),
    );

    const [event] = DurableState.changes(decoded, [entry]);

    return {
      // A data row can have the shape of a frontier row. Only its collection tells them apart.
      event: kind === "data" ? { ...event, type: "row" } : event,
      row: kind === "frontier" ? value : undefined,
    };
  },
);

const presences = new Map<number, "gone" | "absent">([
  [4, "gone"],
  [5, "absent"],
]);

const input = Arbitrary.all({
  items: Arbitrary.array(item, { maxLength: 6 }),
  from: int(6),
  moved: int(2),
  present: Arbitrary.map(int(6), (n) => presences.get(n) ?? "range"),
  started: boolean,
  closedBefore: boolean,
  closes: boolean,
});

type Input = typeof input extends Arbitrary.Arbitrary<infer A> ? A : never;

type Unit = { readonly [K in (typeof names)[number]]: Input };

const inputs = { unit: Arbitrary.all({ decoded: input, raw: input, plain: input }) };

const encode = Schema.encodeSync(Schema.fromJsonString(Schema.Unknown));

const rangeOf = ({ from, moved, present, started, closes }: Input): Range => {
  const start: InputOffset = started ? offsetAt(from) : "-1";
  const end = from + moved;

  const nextOffset: InputOffset = !started && moved === 0 ? "-1" : offsetAt(end);
  // An input that was never read and did not move has no position to close at.
  const closed = closes && nextOffset !== "-1";

  return present === "gone"
    ? { from: start, nextOffset, closed, gone: true }
    : { from: start, nextOffset, closed };
};

const run = (unit: Unit) => {
  const slice = (name: keyof Unit) => {
    const range = rangeOf(unit[name]);

    return {
      from: range.from,
      nextOffset: range.nextOffset,
      items: Array.map(unit[name].items, ({ event }) => (name === "raw" ? encode(event) : event)),
      upToDate: true,
      closed: range.closed === true,
    };
  };

  return unitFrontiers(
    addresses,
    {
      ranges: Record.fromEntries(
        Array.flatMap(names, (name) =>
          unit[name].present === "absent" ? [] : [[name, rangeOf(unit[name])] as const],
        ),
      ),
    },
    { decoded: slice("decoded"), raw: slice("raw"), plain: slice("plain") },
    Record.map(unit, ({ closedBefore }) => closedBefore),
  );
};

/** Each row that the unit can report, before any merge. */
const reported = (unit: Unit) => {
  const forwarded = Array.flatMap(["decoded", "raw"] as const, (name) =>
    Array.flatMap(unit[name].items, ({ row }) => (row === undefined ? [] : [row])),
  );

  const direct = Array.flatMap(names, (name): ReadonlyArray<Frontier.Row> => {
    const { present, from, moved, started, closes, closedBefore } = unit[name];

    const end = from + moved;
    const closesNow = closes && started && !closedBefore;

    return present === "range" && (moved > 0 || closesNow)
      ? [rowAt(addresses[name].id, end, closes)]
      : [];
  });

  return { forwarded, direct };
};

/** The row the unit should keep for each source: the highest offset, closed if a row at it is. */
const expectedRows = (rows: ReadonlyArray<Frontier.Row>) => {
  const highest = new Map<string, Frontier.Row>();

  for (const row of rows) {
    const prior = highest.get(row.stream);

    if (prior === undefined || row.offset > prior.offset) highest.set(row.stream, row);
    else if (row.offset === prior.offset && row.closed === true) highest.set(row.stream, row);
  }

  return highest;
};

it.prop(
  "unitFrontiers gives one row for each source, at the highest offset that the unit reports",
  inputs,
  ({ unit }) => {
    const rows = run(unit);
    const { forwarded, direct } = reported(unit);
    const highest = expectedRows([...forwarded, ...direct]);

    expect(rows).toHaveLength(highest.size);
    expect(new Map(Array.map(rows, (row) => [row.stream, row]))).toEqual(highest);

    // The rows of the unit's own inputs come last.
    const own = Array.map(direct, (row) => row.stream);
    expect(Array.map(rows.slice(rows.length - own.length), (row) => row.stream)).toEqual(own);
  },
  { arbitrary: checks },
);

it.effect("the generated units reach each case", () =>
  Effect.gen(function* () {
    const seen = {
      "two forwarded rows of one source": 0,
      "a lower row after a higher one": 0,
      "a closed row": 0,
      "a tie that differs in closed": 0,
      "a forwarded row ahead of the input's own": 0,
      "a forwarded row behind the input's own": 0,
      "an input that closes without a move": 0,
      "an input that closed before": 0,
      "an input that is gone": 0,
      "a data row with the shape of a frontier row": 0,
      "a deleted frontier row": 0,
      "a unit with no rows": 0,
    };

    const result = yield* Arbitrary.checkEffect(
      Arbitrary.all(inputs),
      ({ unit }) => {
        const { forwarded, direct } = reported(unit);
        const highest = new Map<string, string>();

        for (const { stream, offset, closed } of forwarded) {
          const prior = highest.get(stream);

          if (prior !== undefined) seen["two forwarded rows of one source"] += 1;

          if (prior !== undefined && prior > offset) seen["a lower row after a higher one"] += 1;
          else highest.set(stream, offset);

          if (closed === true) seen["a closed row"] += 1;
        }

        for (const { stream, offset } of direct) {
          const prior = highest.get(stream);

          if (prior !== undefined && prior > offset)
            seen["a forwarded row ahead of the input's own"] += 1;

          if (prior !== undefined && prior < offset)
            seen["a forwarded row behind the input's own"] += 1;
        }

        for (const name of names) {
          const { items, present, closedBefore, started, moved, closes } = unit[name];

          if (present === "gone") seen["an input that is gone"] += 1;

          if (present === "range" && started && moved === 0 && closes)
            seen[
              closedBefore ? "an input that closed before" : "an input that closes without a move"
            ] += 1;

          if (name === "plain") continue;

          for (const { event } of items) {
            if ("type" in event && event.type === "row")
              seen["a data row with the shape of a frontier row"] += 1;

            if ("old_value" in event) seen["a deleted frontier row"] += 1;
          }
        }

        const closedAt = new Map<string, boolean>();

        for (const { stream, offset, closed } of [...forwarded, ...direct]) {
          const key = `${stream}@${offset}`;
          const prior = closedAt.get(key);

          if (prior !== undefined && prior !== (closed === true))
            seen["a tie that differs in closed"] += 1;
          closedAt.set(key, closed === true);
        }

        if (forwarded.length + direct.length === 0) seen["a unit with no rows"] += 1;

        return true;
      },
      checks,
    );

    expect(result._tag).toBe("Passed");
    expect(Record.filter(seen, (count) => count < 5)).toEqual({});
  }),
);
