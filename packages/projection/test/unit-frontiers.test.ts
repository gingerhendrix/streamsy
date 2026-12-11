import { describe, expect, it } from "@effect/vitest";
import { Array, Schema } from "effect";
import { DurableState, Frontier, StreamsyOffset } from "@streamsy/core";
import { unitFrontiers } from "../src/frontier.ts";
import * as Family from "./support/families.ts";

const collections = { position: Frontier.collection } as const;

const up = Family.state("unit-frontiers/up", { collections });

const up2 = Family.state("unit-frontiers/up2", { collections });

const source = Family.json("unit-frontiers/source", { schema: Schema.String });

const offsetAt = (n: number) =>
  StreamsyOffset.make(`${`${n}`.padStart(16, "0")}_${"0".repeat(16)}`);

const open: Frontier.Row = { stream: source.id, offset: offsetAt(5) };

const closed: Frontier.Row = { ...open, closed: true };

/** A slice of an upstream State input that carries the given frontier rows. */
const forwarding = (...rows: ReadonlyArray<Frontier.Row>) => ({
  from: "-1" as const,
  nextOffset: offsetAt(9),
  items: DurableState.changes(
    up,
    Array.map(rows, (row) => DurableState.upsert("position", row)),
  ),
  upToDate: true,
  closed: false,
});

const empty = {
  from: "-1" as const,
  nextOffset: offsetAt(5),
  items: [],
  upToDate: true,
  closed: false,
};

const rowsOf = (rows: ReadonlyArray<Frontier.Row>) =>
  Array.filter(rows, (row) => row.stream === source.id);

describe("unitFrontiers keeps closed: true on a tie", () => {
  it("one State input forwards the open row, then the closed row at the same offset", () => {
    const rows = unitFrontiers({ up }, { ranges: {} }, { up: forwarding(open, closed) });

    expect(rowsOf(rows)).toEqual([closed]);
  });

  it("two State inputs forward the open row and the closed row at the same offset", () => {
    const rows = unitFrontiers(
      { up, up2 },
      { ranges: {} },
      { up: forwarding(open), up2: forwarding(closed) },
    );

    expect(rowsOf(rows)).toEqual([closed]);
  });

  it("a forwarded closed row ties with the direct input that moved to the same offset", () => {
    const rows = unitFrontiers(
      { up, source },
      { ranges: { source: { from: offsetAt(3), nextOffset: offsetAt(5), closed: false } } },
      { up: forwarding(closed), source: empty },
    );

    expect(rowsOf(rows)).toEqual([closed]);
  });

  it("a higher open row still wins over a lower closed row", () => {
    const higher: Frontier.Row = { stream: source.id, offset: offsetAt(6) };
    const rows = unitFrontiers({ up }, { ranges: {} }, { up: forwarding(closed, higher) });

    expect(rowsOf(rows)).toEqual([higher]);
  });
});
