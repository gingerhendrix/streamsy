import { expect, layer } from "@effect/vitest";
import { Effect, Schema } from "effect";
import { DurableState } from "@streamsy/core";
import { Streams } from "@streamsy/core/protocol";
import { Commit, Projection } from "@streamsy/projection";
import { memoryHost } from "./support/memory-host.ts";
import * as Family from "./support/families.ts";

const row = { schema: Schema.Struct({ id: Schema.String }), key: "id" } as const;

const input = Family.state("state-subset", { collections: { row } });

const source = Family.state(input.id, { collections: { row, extra: row } });

const [hidden] = DurableState.changes(source, {}, [DurableState.upsert("extra", { id: "x" })]);

const [visible] = DurableState.changes(source, {}, [DurableState.upsert("row", { id: "a" })]);

layer(Family.withFamilies(memoryHost({ readLimit: 3 })))((it) => {
  it.effect("State inputs advance past skipped pages and replay their original stored range", () =>
    Effect.gen(function* () {
      yield* Streams.create(source);
      const skipped = yield* Streams.append(source, [hidden]);

      const fold = Projection.fold({
        id: "state-subset-current",
        params: {},
        inputs: { input },
        state: { schema: Schema.Finite, initial: 0 },
        fold: (count) => count + 1,
      }).at({});

      expect(yield* Projection.current(fold)).toEqual({
        state: 0,
        offsets: { input: skipped.offset },
      });

      const seen: unknown[] = [];
      let fail = true;

      const projection = Projection.process({
        id: "state-subset-replay",
        params: {},
        inputs: { input },
        commit: Commit.atLeastOnce,
        process: ({ input: slice }) => {
          seen.push(slice);

          return fail ? Effect.fail("retry the pin") : Effect.void;
        },
      }).at({});

      expect(yield* Projection.run(projection).pipe(Effect.flip)).toBe("retry the pin");

      const first = yield* Streams.append(source, [visible]);
      yield* Streams.append(source, [hidden]);
      const last = yield* Streams.append(source, [visible]);
      fail = false;

      expect(yield* Projection.run(projection, { limit: 1 })).toMatchObject({
        units: 1,
        items: 0,
        offsets: { input: skipped.offset },
      });
      expect(yield* Projection.run(projection)).toMatchObject({
        units: 1,
        items: 2,
        offsets: { input: last.offset },
      });
      expect(seen).toMatchObject([
        { items: [], offsets: [], nextOffset: skipped.offset },
        { items: [], offsets: [], nextOffset: skipped.offset },
        {
          items: [visible, visible],
          offsets: [first.offset, last.offset],
          nextOffset: last.offset,
        },
      ]);
    }),
  );
});
