/** A pinned unit whose input range a compact replaced. Its retry must not read other messages. */
import { layer } from "@effect/vitest";
import { Array, Effect, Layer, Schema } from "effect";
import { expect } from "vitest";
import { DurableState, MemoryStorage, StorageFault, Streamsy } from "@streamsy/core";
import { Streams } from "@streamsy/core/protocol";
import { CheckpointStore, Projection, ProjectionFault } from "@streamsy/projection";
import { Workspace } from "./support/compact.ts";
import { withFamilies } from "./support/families.ts";

class Out extends Streamsy.json<Out>()("CompactPinned/Out", "out/:name", {
  params: { name: Schema.String },
  schema: Schema.Finite,
}) {}

const storage = MemoryStorage.layerProtocol();

const host = Layer.merge(storage, CheckpointStore.layer.pipe(Layer.provide(storage)));

const lost = new StorageFault({ operation: "append", message: "lost", isRetryable: true });

/** Four writes of one row are pinned, the append is lost, and a compact then runs. */
const pinnedThenCompacted = Effect.fn("Test.pinnedThenCompacted")(function* (
  name: string,
  through: number,
) {
  const input = Workspace.address({ id: name });
  const output = Out.address({ name });
  const stream = (yield* Workspace).at({ id: name });
  yield* stream.create();
  yield* Streams.create(output);

  const offsets = yield* Effect.forEach(Array.range(1, 4), (count) =>
    Effect.map(
      stream.append(
        DurableState.changes(input, [DurableState.upsert("issue", { id: "a", count })]),
      ),
      ({ offset }) => offset,
    ),
  );

  const counted = Projection.mapAccumBatch({
    id: `counted-${name}`,
    params: {},
    generation: 1,
    inputs: { input },
    outputs: { output },
    state: { schema: Schema.Null, initial: null },
    mapAccumBatch: (_state, batch) =>
      Effect.succeed([null, { output: [batch.input.items.length] }] as const),
  }).singleton;

  const out = yield* Out;

  const crashed = yield* Projection.run(counted).pipe(
    Effect.provideService(Out, { ...out, wire: { ...out.wire, append: () => Effect.fail(lost) } }),
    Effect.result,
  );

  expect(crashed._tag).toBe("Failure");
  yield* stream.compact({ through: offsets[through]! });

  return yield* Effect.result(Projection.run(counted));
});

layer(withFamilies(host, Workspace, Out))((it) => {
  it.effect("the retry fails with RangeUnreproducible when the range ends at another message", () =>
    Effect.gen(function* () {
      // The stream is now four messages for the first two writes, and then the other two.
      const result = yield* pinnedThenCompacted("inside", 1);

      if (result._tag !== "Failure" || !Schema.is(ProjectionFault)(result.failure))
        throw new Error("Expected a ProjectionFault");
      expect(result.failure.reason._tag).toBe("RangeUnreproducible");
      expect(String(result.failure.reason)).toContain("message 4 is at");
    }),
  );
});
