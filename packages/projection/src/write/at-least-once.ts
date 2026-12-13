/* oxlint-disable typescript/no-misused-spread -- CheckpointRecord is a Schema.Struct plain data record. */
import { Effect, Option } from "effect";
import type { WakeAt } from "../wake-at.ts";
import type { Pending } from "./model.ts";
import type { PendingUnit } from "../unit.ts";
import { CheckpointStore } from "../checkpoint-store.ts";
import { beforeRecord, withState } from "./internal.ts";

/**
 * The pinned unit of `pending`: its ranges, and its due wake time when it has one. Every path
 * that pins a unit stores this form, so a retry gets the same `due` and the same key.
 */
export const pinnedUnit = (pending: Pending<unknown>): PendingUnit =>
  Option.isSome(pending.unit.due)
    ? { ranges: pending.ranges, due: pending.unit.due.value }
    : { ranges: pending.ranges };

/**
 * The `process` default: pin the range, run the handler, then save the offsets. A crash
 * between the handler and the save repeats the handler on the same range.
 */
export const applyAtLeastOnce = (pending: Pending<void | WakeAt>) =>
  Effect.gen(function* () {
    const store = yield* CheckpointStore;
    const before = beforeRecord(pending);
    const unit = pinnedUnit(pending);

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
