import { layer } from "@effect/vitest";
import { expect } from "vitest";
import { Effect, Layer, Schema } from "effect";
import { Streamsy } from "@streamsy/core";
import { Protocol } from "@streamsy/core/protocol";
import { Projection } from "@streamsy/projection";
import { memoryHost } from "./support/memory-host.ts";

class Source extends Streamsy.json<Source>()("InputNames/Source", "input-names/source/:id", {
  params: { id: Schema.String },
  schema: Schema.Finite,
}) {}

class Other extends Streamsy.json<Other>()("InputNames/Other", "input-names/other/:id", {
  params: { id: Schema.String },
  schema: Schema.Finite,
}) {}

const memory = memoryHost();

const host = Protocol.bindOwned(memory, Streamsy.group(Source, Other)).pipe(
  Layer.provideMerge(memory),
);

/** Input names that a plain object inherits from `Object.prototype`, and a control. */
const names = ["constructor", "toString", "hasOwnProperty", "normal"] as const;

layer(host)((it) => {
  for (const name of names) {
    it.effect(`an input named ${name} gets its final close unit`, () =>
      Effect.gen(function* () {
        const params = { id: `close-${name}` };
        const source = (yield* Source).at(params);
        yield* source.create();
        const closes: Array<boolean> = [];

        const binding = Projection.process({
          id: `input-names-close-${name}`,
          params: { id: Schema.String },
          inputs: { [name]: Source },
          process: (batch) =>
            Effect.sync(() => {
              const slice = batch[name];

              if (slice !== undefined) closes.push(slice.closed);
            }),
        }).at(params);

        // An earlier unit saves an empty `closed` record.
        yield* source.append([1]);
        yield* Projection.run(binding);
        yield* source.append([], { close: true });

        const result = yield* Projection.run(binding);

        expect(result).toMatchObject({ status: "source-closed", units: 1 });
        expect(closes).toEqual([false, true]);
        expect((yield* Projection.lag(binding)).caughtUp).toBe(true);
      }),
    );

    it.effect(`a retry reproduces a pinned unit with a quiet input named ${name}`, () =>
      Effect.gen(function* () {
        const params = { id: `pin-${name}` };
        yield* (yield* Source).at(params).create();
        yield* (yield* Other).at(params).create();
        const calls: Array<ReadonlyArray<number>> = [];
        let failing = true;

        const binding = Projection.process({
          id: `input-names-pin-${name}`,
          params: { id: Schema.String },
          inputs: { busy: Other, [name]: Source },
          process: (batch) =>
            Effect.gen(function* () {
              calls.push(batch.busy?.items ?? []);

              if (!failing) return yield* Effect.void;
              failing = false;

              return yield* Effect.fail("failed after the external effect");
            }),
        }).at(params);

        yield* (yield* Other).at(params).append([1]);
        expect((yield* Projection.pass(binding).pipe(Effect.result))._tag).toBe("Failure");
        yield* Projection.pass(binding);

        expect(calls).toEqual([[1], [1]]);
      }),
    );
  }
});
