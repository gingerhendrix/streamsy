import { Effect } from "effect";
import { StorageFault, StorageOwner } from "@streamsy/core";
import { decorateOwner, ownerParts } from "@streamsy/core/internal";

/** Checkpoint record keys are JSON arrays that start with the checkpoint namespace. */
const CHECKPOINT_PREFIX = '["streamsy.projection.v1"';

/** Run with each checkpoint write on `owner` failing, where `Commit.transaction` saves it. */
export const failCheckpointWrites =
  (owner: typeof StorageOwner.Service, message: string) =>
  <A, E, R>(effect: Effect.Effect<A, E, R>) => {
    const { records } = ownerParts(owner);

    const failing = decorateOwner(owner, {
      records: {
        ...records,
        write: (key, value) =>
          key.startsWith(CHECKPOINT_PREFIX)
            ? Effect.fail(
                new StorageFault({ operation: "test.injected", message, isRetryable: true }),
              )
            : records.write(key, value),
      },
    });

    return effect.pipe(Effect.provideService(StorageOwner, failing));
  };
