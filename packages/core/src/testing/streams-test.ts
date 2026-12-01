// The accepted storage contract explicitly names StorageShape.
/* oxlint-disable anti-slop/no-shape-in-symbol-names */
import { Context, Effect, Layer, Queue, Ref, Stream } from "effect";
import { decorateOwner, ownerParts } from "../internal/storage-owner.ts";
import { StorageOwner } from "../storage/owner.ts";
import type { StorageShape } from "../storage/storage.ts";
import * as Memory from "../storage/memory/layer.ts";
import * as Protocol from "../protocol/layer.ts";
import type { ChangeSnapshot, StreamId } from "../schema/index.ts";

export class StreamsTest extends Context.Service<
  StreamsTest,
  {
    readonly storage: StorageShape;
    readonly subscribers: Effect.Effect<number>;
    readonly snapshot: Effect.Effect<{ readonly id: StreamId; readonly value: ChangeSnapshot }>;
  }
>()("@streamsy/core/StreamsTest") {}

/** Real protocol and memory, with deterministic observation at the scoped changes boundary. */
export const layerTest = (options: Memory.MemoryOptions & Protocol.ProtocolOptions = {}) =>
  Layer.effectContext(
    Effect.gen(function* () {
      const owner = yield* StorageOwner;
      const { storage } = ownerParts(owner);
      const count = yield* Ref.make(0);

      const snapshots = yield* Effect.acquireRelease(
        Queue.unbounded<{ id: StreamId; value: ChangeSnapshot }>(),
        Queue.shutdown,
      );

      const observedOwner = decorateOwner(owner, {
        storage: {
          ...storage,
          changes: (id) =>
            Stream.unwrap(
              Effect.gen(function* () {
                yield* Effect.acquireRelease(
                  Ref.update(count, (n) => n + 1),
                  () => Ref.update(count, (n) => n - 1),
                );

                return storage
                  .changes(id)
                  .pipe(Stream.tap((value) => Queue.offer(snapshots, { id, value })));
              }),
            ),
        },
      });

      const observed = ownerParts(observedOwner).storage;

      const context = yield* Layer.build(
        Protocol.layer(options).pipe(Layer.provide(Layer.succeed(StorageOwner, observedOwner))),
      );

      return Context.add(
        context,
        StreamsTest,
        StreamsTest.of({
          storage: observed,
          subscribers: Ref.get(count),
          snapshot: Queue.take(snapshots),
        }),
      );
    }),
  ).pipe(Layer.provide(Memory.layer(options)));
