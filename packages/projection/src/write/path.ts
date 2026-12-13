/* oxlint-disable typescript/no-unsafe-type-assertion, effecttsgo/unsafe-effect-type-assertion -- Each path erases its services to the binding's Q; see SAFETY on `erase`. */
import type { Effect } from "effect";
import type { StorageOwner } from "@streamsy/core";
import type {
  CheckpointStore,
  ListedBinding,
  Loaded,
  ProjectionKey,
  RetirementStatus,
} from "../checkpoint-store.ts";
import type { ProjectionFault } from "../fault.ts";
import { applyAtLeastOnce } from "./at-least-once.ts";
import { applyCheckpoint } from "./checkpoint.ts";
import {
  list as listStore,
  load as loadStore,
  remove as removeStore,
  retire as retireStore,
} from "./internal.ts";
import type { Result } from "./internal.ts";
import type { HandlerFailed, Kind, Pending, RetireRequest, WritePath } from "./model.ts";
import { applyProducer, loadProducer } from "./producer.ts";
import {
  applyTransaction,
  listTransaction,
  loadTransaction,
  removeTransaction,
  retireTransaction,
} from "./transaction.ts";

/** Build the write path of a binding from its kind and its `transaction` option. */
export const writePath = <Q>(
  kind: Kind,
  transaction: boolean,
  options: {
    readonly cleanup?:
      | ((key: ProjectionKey) => Effect.Effect<void, ProjectionFault, Q>)
      | undefined;
    readonly frontierStream?: boolean | undefined;
  } = {},
): WritePath<Q> => {
  const base: WritePath<Q> = { kind, transaction };

  const streaming: WritePath<Q> =
    options.frontierStream === true ? { ...base, frontierStream: true } : base;

  return options.cleanup === undefined ? streaming : { ...streaming, cleanup: options.cleanup };
};

/**
 * On the default path, the emit kinds and any binding with a frontier stream write output
 * batches under a producer tuple.
 */
const isProducer = (path: WritePath<unknown>) =>
  !path.transaction &&
  (path.frontierStream === true || (path.kind !== "fold" && path.kind !== "process"));

/**
 * True when the path pins the input range before the handler runs, and so can finish a unit
 * that a crash left in the record. The default paths of `process` and the producer pin.
 */
export const isPinned = (path: WritePath<unknown>) =>
  !path.transaction && (path.kind !== "fold" || isProducer(path));

// SAFETY: the constructors compute Q from the same kind and flag: `StorageOwner` and the
// cleanup's services with a transaction, `CheckpointStore` otherwise. Each body below needs no more.
const erase = <A, E, Q>(effect: Effect.Effect<A, E, CheckpointStore | StorageOwner | NoInfer<Q>>) =>
  effect as Effect.Effect<A, E, Q>;

// SAFETY: the adapter of each kind returns the result its default path reads. A frontier
// stream adds an output batch to the result of every kind. `Pending` is covariant in its result.
const unchecked = (pending: Pending<Result>) => pending as Pending<never>;

export const load = <Q>(
  path: WritePath<Q>,
  key: ProjectionKey,
): Effect.Effect<Loaded, ProjectionFault, Q> =>
  erase(
    path.transaction ? loadTransaction(key) : isProducer(path) ? loadProducer(key) : loadStore(key),
  );

/** A value with `load`, for `restore`. */
export const loader = <Q>(path: WritePath<Q>) => ({
  load: (key: ProjectionKey) => load(path, key),
});

export const list = <Q>(
  path: WritePath<Q>,
  id: string,
): Effect.Effect<ReadonlyArray<ListedBinding>, ProjectionFault, Q> =>
  erase(path.transaction ? listTransaction(id) : listStore(id));

export const remove = <Q>(
  path: WritePath<Q>,
  key: ProjectionKey,
): Effect.Effect<void, ProjectionFault, Q> =>
  erase(path.transaction ? removeTransaction(key, path.cleanup) : removeStore(key));

export const retire = <Q, R>(
  path: WritePath<Q>,
  request: RetireRequest<R>,
): Effect.Effect<RetirementStatus, ProjectionFault, Q | R> =>
  erase<RetirementStatus, ProjectionFault, Q | R>(
    path.transaction ? retireTransaction(request, path.cleanup) : retireStore(request),
  );

/** Land one unit. The kernel resolves the request; the path owns every write. */
export const apply = <Q>(
  path: WritePath<Q>,
  pending: Pending<Result>,
): Effect.Effect<void, ProjectionFault | HandlerFailed, Q> => {
  if (path.transaction) return erase(applyTransaction(pending));

  // A `process` handler may have external effects, so its unit is pinned before it runs.
  if (isProducer(path)) return erase(applyProducer(unchecked(pending), path.kind === "process"));

  return path.kind === "fold"
    ? erase(applyCheckpoint(unchecked(pending)))
    : erase(applyAtLeastOnce(unchecked(pending)));
};
