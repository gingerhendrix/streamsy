import { Equal } from "effect";
import type { Failure } from "../failure.ts";

const known = new WeakMap<Failure, Failure>();

/** Effect UI hashes results. A failure's diagnostic cause can contain host objects. */
export const cacheFailure = (failure: Failure): Failure => {
  const existing = known.get(failure);

  if (existing !== undefined) return existing;

  const wrapped = Equal.byReference(failure);
  known.set(failure, wrapped);

  return wrapped;
};
