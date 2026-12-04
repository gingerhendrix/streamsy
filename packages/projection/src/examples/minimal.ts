import { Effect, Schema } from "effect";
import { Streamsy } from "@streamsy/core";
import { Projection } from "../index.ts";

export class Numbers extends Streamsy.json<Numbers>()("Minimal/Numbers", "numbers", {
  schema: Schema.Finite,
}) {}

export class Doubled extends Streamsy.json<Doubled>()("Minimal/Doubled", "doubled", {
  schema: Schema.Finite,
}) {}

/** A per-entry map with outputs and offsets in one transaction. */
export const minimal = Effect.gen(function* () {
  const numbers = (yield* Numbers).singleton;
  const doubled = (yield* Doubled).singleton;
  yield* numbers.create();
  yield* doubled.create();
  yield* numbers.append([1, 2, 3]);

  return yield* Projection.run(
    Projection.emit({
      id: "doubled",
      inputs: { input: Numbers },
      outputs: { output: Doubled },
      transaction: true,
      emit: ({ item }) => ({ output: [item * 2] }),
    }).singleton,
    { limit: 10 },
  );
});
