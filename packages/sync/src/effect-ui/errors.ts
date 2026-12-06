import { Equal } from "effect";

const known = new WeakMap<object, object>();

/**
 * Effect UI hashes query results and errors. A sync error can hold host objects, such as the
 * fetch error in a `SyncStreamFault.reason` or a `MutationOutcomeUnknown.cause`, so the adapter
 * compares each error instance by reference. The same instance always gets the same wrapper.
 */
export const byReference = <A extends object>(error: A): A => {
  const existing = known.get(error);

  if (existing !== undefined)
    // SAFETY: the map stores each error's wrapper under the error, so it has the error's type.
    // oxlint-disable-next-line typescript/no-unsafe-type-assertion -- WeakMap cannot relate key and value types.
    return existing as A;

  const wrapped = Equal.byReference(error);
  known.set(error, wrapped);

  return wrapped;
};
