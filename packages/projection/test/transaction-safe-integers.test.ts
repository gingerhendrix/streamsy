import { layer } from "@effect/vitest";
import { expect } from "vitest";
import { Effect, Layer, Schema } from "effect";
import { SqlClient } from "effect/sql";
import { Streamsy } from "@streamsy/core";
import { BunStorage } from "@streamsy/storage/bun";
import { CheckpointStore, Projection } from "@streamsy/projection";

class Input extends Streamsy.json<Input>()("SafeIntegers/Input", "safe-integers/input", {
  schema: Schema.Finite,
}) {}

class Sink extends Streamsy.json<Sink>()("SafeIntegers/Sink", "safe-integers/sink/:generation", {
  params: { generation: Schema.FiniteFromString },
  schema: Schema.Finite,
}) {}

const host = CheckpointStore.layer.pipe(
  Layer.provideMerge(
    BunStorage.layer(Streamsy.group(Input, Sink), { client: { filename: ":memory:" } }),
  ),
);

const generation = 1;

// Storage reads its own rows as numbers. A transaction: true handler's own SQL runs in the
// owner's transaction but keeps the app's SafeIntegers setting.
layer(host)((it) => {
  it.effect("a transaction: true handler's own SQL keeps the fiber's SafeIntegers", () =>
    Effect.gen(function* () {
      const input = (yield* Input).singleton;
      const sink = yield* Sink;
      yield* input.create();
      yield* input.append([7]);
      const seen: Array<number | bigint | undefined> = [];

      const projection = Projection.process({
        id: "safe-integers",
        params: {},
        generation,
        inputs: { input: Input },
        outputs: { sink: Projection.perGeneration(Sink, "generation") },
        transaction: true,
        process: Projection.each(({ item }) =>
          Effect.gen(function* () {
            const sql = yield* SqlClient.SqlClient;
            const rows = yield* sql<{ readonly n: number | bigint }>`SELECT 1 AS n`;
            seen.push(rows[0]?.n);
            yield* sink.at({ generation }).append([item]);
          }),
        ),
      }).singleton;

      const result = yield* Projection.run(projection);
      expect(seen).toEqual([1n]);
      expect(result.units).toBe(1);
      expect((yield* (yield* CheckpointStore).load(projection)).token).toBe("1");
      expect((yield* sink.at({ generation }).collect()).items).toEqual([7]);
    }).pipe(Effect.provideService(SqlClient.SafeIntegers, true)),
  );
});
