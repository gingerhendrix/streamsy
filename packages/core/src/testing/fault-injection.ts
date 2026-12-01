import { Effect, Layer } from "effect";
import { StorageFault } from "../fault.ts";
import { decorateOwner, ownerParts } from "../internal/storage-owner.ts";
import { StorageOwner } from "../storage/owner.ts";

/** One selected attempt per decorator; "after" injects only if that mutation applies. */
export function faultyStorage(
  source: Layer.Layer<StorageOwner>,
  options: { readonly failOn: number; readonly when: "before" | "after" },
): Layer.Layer<StorageOwner> {
  return Layer.effect(
    StorageOwner,
    Effect.gen(function* () {
      const owner = yield* StorageOwner;

      if (!Number.isInteger(options.failOn) || options.failOn < 1)
        return yield* Effect.die(new RangeError("failOn must be a positive integer"));
      let calls = 0;

      const storage = ownerParts(owner).storage;

      return decorateOwner(owner, {
        storage: {
          ...storage,
          mutate: Effect.fn("Testing.faultyStorage.mutate")(function* (mutation) {
            const fail = ++calls === options.failOn;

            const fault = new StorageFault({
              operation: "mutate",
              message: `Injected ${options.when} mutation failure`,
              isRetryable: true,
            });

            if (fail && options.when === "before") return yield* fault;
            const result = yield* storage.mutate(mutation);

            if (fail && options.when === "after") return yield* fault;

            return result;
          }),
        },
      });
    }),
  ).pipe(Layer.provide(source));
}
