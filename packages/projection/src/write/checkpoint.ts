import { Effect } from "effect";
import type { Folded, Pending } from "./model.ts";
import { settle } from "./internal.ts";

/** The `fold` default: run the handler, then save state and offsets in one compare-and-set. */
export const applyCheckpoint = (pending: Pending<Folded<unknown>>) =>
  Effect.flatMap(pending.run, (result) => settle(pending, result));
