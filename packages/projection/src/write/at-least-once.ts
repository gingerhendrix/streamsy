/* oxlint-disable typescript/no-misused-spread -- CheckpointRecord is a Schema.Struct plain data record. */
import { Effect, Option } from "effect";
import type { WakeAt } from "../wake-at.ts";
import type { Pending } from "./model.ts";
import { CheckpointStore } from "../checkpoint-store.ts";
import { beforeRecord, withState } from "./internal.ts";

/**
 * The `process` default: pin the range, run the handler, then save the offsets. A crash
 * between the handler and the save repeats the handler on the same range.
 */
export const applyAtLeastOnce = (pending: Pending<void | WakeAt>) =>
  Effect.gen(function* () {
    const store = yield* CheckpointStore;
    const before = beforeRecord(pending);
    const ranges = pending.ranges;

    const unit = Option.isSome(pending.unit.due)
      ? { ranges, due: pending.unit.due.value }
      : { ranges };

    const token =
      before.pending === undefined
        ? yield* store.compareAndSet(pending.key, pending.loaded.token, {
            ...before,
            pending: unit,
          })
        : pending.loaded.token;

    const result = yield* pending.run;

    yield* store.compareAndSet(pending.key, token, withState(pending.next, result));
  });
