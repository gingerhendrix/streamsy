import { expect, layer } from "@effect/vitest";
import { Effect, Schema } from "effect";
import { DurableState, StreamAddress, Streamsy, ZERO_OFFSET } from "@streamsy/core";
import { Streams } from "@streamsy/core/protocol";
import { Commit, Projection } from "@streamsy/projection";
import { memoryHost } from "./support/memory-host.ts";
import * as Family from "./support/families.ts";

const Row = Schema.Struct({ id: Schema.String, score: Schema.Finite });

const events = Family.json("forward/events", {
  schema: Schema.Struct({
    action: Schema.Literals(["set", "remove", "noop"]),
    id: Schema.String,
    score: Schema.Finite,
  }),
});

const rows = Family.state("forward/rows", {
  collections: { row: { schema: Row, key: "id" }, reflected: Streamsy.frontier },
});

const view = Family.state("forward/view", {
  collections: { view: { schema: Row, key: "id" }, position: Streamsy.frontier },
});

const first = Projection.emit({
  id: "forward-first",
  params: {},
  inputs: { events },
  outputs: { rows },
  commit: Commit.producer,
  frontier: true,
  emit: ({ item }) => {
    if (item.action === "noop") return {};

    return {
      rows: [
        item.action === "set"
          ? DurableState.upsert("row", { id: item.id, score: item.score })
          : DurableState.remove("row", item.id),
      ],
    };
  },
}).at({});

const second = Projection.emit({
  id: "forward-second",
  params: {},
  inputs: { rows },
  outputs: { view },
  commit: Commit.producer,
  frontier: true,
  emit: ({ item }) => {
    if (StreamAddress.isControl(item) || item.type !== "row") return {};

    return {
      view: [
        StreamAddress.isUpsert(item)
          ? DurableState.upsert("view", { id: item.value.id, score: item.value.score * 2 })
          : DurableState.remove("view", item.key),
      ],
    };
  },
}).at({});

layer(Family.withFamilies(memoryHost()))((it) => {
  it.effect("every forwarded frontier in a two-step chain follows the state it covers", () =>
    Effect.gen(function* () {
      yield* Streams.create(events);
      yield* Streams.create(rows);
      yield* Streams.create(view);

      let seed = 7;

      const random = () => {
        seed = (Math.imul(1664525, seed) + 1013904223) >>> 0;

        return seed / 4294967296;
      };

      const expected = new Map<string, typeof Row.Type>();
      const expectedAt = new Map<string, ReadonlyMap<string, typeof Row.Type>>();
      const actions = ["set", "remove", "noop"] as const;
      let lastWrite: string = ZERO_OFFSET;

      for (let step = 0; step < 300; step++) {
        const roll = random();

        if (roll < 0.6) {
          const action = actions[Math.floor(random() * actions.length)] ?? "noop";
          const id = `row-${Math.floor(random() * 12)}`;
          const score = Math.floor(random() * 100);
          const receipt = yield* Streams.append(events, [{ action, id, score }]);

          if (action === "set") expected.set(id, { id, score: score * 2 });

          if (action === "remove") expected.delete(id);

          expectedAt.set(receipt.offset, new Map(expected));
          lastWrite = receipt.offset;
        } else if (roll < 0.8) yield* Projection.run(first);
        else yield* Projection.run(second);
      }

      yield* Projection.run(first);
      yield* Projection.run(second);

      const { items } = yield* Streams.collect(view);
      let folded = DurableState.materialized(view);
      let lastForwarded: string = ZERO_OFFSET;
      let forwarded = 0;

      for (const item of items) {
        folded = DurableState.materialize(folded, [item]);

        if (!StreamAddress.isUpsert(item) || item.type !== "position") continue;
        const { stream, offset } = item.value;

        if (stream !== events.id) continue;

        expect(folded.rows.view).toEqual(expectedAt.get(offset));
        expect(offset > lastForwarded).toBe(true);
        lastForwarded = offset;
        forwarded += 1;
      }

      expect(forwarded).toBeGreaterThan(1);
      expect(lastForwarded).toBe(lastWrite);
      expect(folded.rows.position.get(rows.id)?.offset).toBe(
        (yield* Streams.head(rows)).nextOffset,
      );
    }),
  );
});

layer(Family.withFamilies(memoryHost()))((it) => {
  it.effect(
    "forwarding merges by source using its highest offset, then reports the direct input",
    () =>
      Effect.gen(function* () {
        yield* Streams.create(rows);
        yield* Streams.create(view);

        const higher = { stream: "postgres", offset: "00000000000000F1" };
        const lower = { stream: higher.stream, offset: "0000000000000010" };
        const other = { stream: "another-postgres", offset: "0000000000000001" };

        const tail = yield* Streams.append(
          rows,
          DurableState.changes(rows, {}, [
            DurableState.upsert("reflected", higher),
            DurableState.upsert("reflected", other),
            DurableState.upsert("reflected", lower),
            DurableState.upsert("reflected", { stream: rows.id, offset: ZERO_OFFSET }),
          ]),
        );

        yield* Projection.run(second);

        const expected = DurableState.changes(view, {}, [
          DurableState.upsert("position", higher),
          DurableState.upsert("position", other),
          DurableState.upsert("position", { stream: rows.id, offset: tail.offset }),
        ]);

        expect((yield* Streams.collect(view)).items).toEqual(expected);
      }),
  );
});
