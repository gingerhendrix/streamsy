import { Array, Context, Effect, Option, Predicate, Record, Semaphore } from "effect";
import { InvalidStreamParams, ZERO_OFFSET, type Streamsy } from "@streamsy/core";
import { bindDeclaration, CurrentOwner, resolveParams } from "@streamsy/core/internal";
import {
  recordKey,
  type CheckpointStoreApi,
  type ProjectionKey,
  type RouteRecords,
} from "./checkpoint-store.ts";
import type { DecodedParams, StreamDeclaration } from "./declaration.ts";
import {
  OutputRejected,
  ProjectionFault,
  UnsupportedComposition,
  type ProjectionFaultReason,
} from "./fault.ts";
import { createOutput } from "./outputs.ts";
import type { ResolvedOutput } from "./write/internal.ts";

/** Open one generation-owned stream in the current process transaction. */
export interface RoutedHandle<A, Params, R> {
  readonly open: (params: Params) => Effect.Effect<A, ProjectionFault, R>;
}

export const RoutedOutputs = Symbol.for("@streamsy/projection/internal/RoutedOutputs");

export interface RoutedDefinition<R> {
  readonly matches: (streamId: string) => boolean;
  readonly restore: (streamId: string) => Streamsy.Address<unknown, R> | undefined;
}

export interface RoutedOutputBindings<R> {
  readonly [RoutedOutputs]?: ReadonlyMap<string, RoutedDefinition<R>>;
}

const processFault = (reason: ProjectionFaultReason) =>
  new ProjectionFault({ phase: "handler", reason });

const rejected = (message: string) => processFault(new OutputRejected({ message }));

export const requireRouteRecords = (
  store: CheckpointStoreApi | undefined,
  phase: "handler" | "checkpoint",
) =>
  store?.routes === undefined
    ? Effect.fail(
        new ProjectionFault({
          phase,
          reason: new UnsupportedComposition({
            message: "This CheckpointStore does not support routed outputs",
          }),
        }),
      )
    : Effect.succeed(store.routes);

/** The checkpoint store of the binding whose retire runs the current cleanup. */
export const CleanupCheckpoints = Context.Reference<CheckpointStoreApi | undefined>(
  "@streamsy/projection/internal/CleanupCheckpoints",
  { defaultValue: () => undefined },
);

/**
 * The route records of the store whose retire runs the current cleanup. A routed binding
 * requires them. Another binding uses them when the store has them.
 */
export const routeRecordsFor = (required: boolean) =>
  Effect.gen(function* (): Effect.fn.Return<RouteRecords | undefined, ProjectionFault> {
    const store = yield* CleanupCheckpoints;

    return required ? yield* requireRouteRecords(store, "checkpoint") : store?.routes;
  });

/**
 * A unit with no checkpoint starts a new run of the key. A live route record left by an earlier
 * run, after a bare-key `forget` or `CheckpointStore.remove`, no longer proves ownership, so mark
 * every route record of the key forgotten before the handler runs. `open` then reclaims a stream
 * only when it is empty and open. A store that cannot list route records has none to forget.
 *
 * The listing takes no lock, so on MySQL it does not wait on the row just past the key's range,
 * such as another binding's checkpoint. Each listed record is locked by its key instead. At
 * REPEATABLE READ the listing can miss a record committed after the snapshot, but only a unit of
 * the same key writes one. That unit also commits the key's checkpoint, so this unit's first
 * checkpoint insert fails with a retryable `TokenConflict` and the forget rolls back with it.
 */
export const forgetStaleRoutes = (store: CheckpointStoreApi, key: ProjectionKey) =>
  store.routes === undefined
    ? Effect.void
    : store.routes.forget(key, { ignoreUnsupportedList: true, pointLocks: true });

/**
 * Record each exclusively owned generation output of the key under its output name, in the
 * route record namespace, so `retire` and `drop` find the stream from the records alone. The
 * first unit writes every record, which also makes a record that `forgetStaleRoutes` marked
 * live again. A later unit adds only a missing one, for a binding that predates the records.
 * A store without route records keeps none; `retire` then uses the declared address.
 */
export const recordOwnedStreams = (
  store: CheckpointStoreApi,
  key: ProjectionKey,
  outputs: Iterable<readonly [name: string, output: ResolvedOutput]>,
  first: boolean,
) => {
  const records = store.routes;

  if (records === undefined) return Effect.void;

  return Effect.forEach(
    outputs,
    ([name, { address, generation }]) => {
      if (generation === undefined || generation.shared) return Effect.void;
      const add = records.add(key, name, address.id);

      return first
        ? add
        : Effect.flatMap(records.has(key, name, address.id), (has) => (has ? Effect.void : add));
    },
    { discard: true },
  );
};

export const routedUnit = (key: ProjectionKey, store: CheckpointStoreApi) => ({
  key: recordKey(key),
  store,
  opened: new Map<string, string>(),
  lock: Semaphore.makeUnsafe(1),
});

export const TransactionRoutedOutputs = Context.Reference<
  ReturnType<typeof routedUnit> | undefined
>("@streamsy/projection/internal/TransactionRoutedOutputs", { defaultValue: () => undefined });

export const routedDefinition = (
  route: StreamDeclaration,
): RoutedDefinition<Streamsy.Any["Identifier"]> => ({
  matches: route.match,
  restore: (id) => {
    const parsed = route.parse(id);

    if (Option.isNone(parsed)) return undefined;
    const address = bindDeclaration(route, parsed.value);

    return address.id === id ? address : undefined;
  },
});

export const routedHandle = <R>(
  name: string,
  route: StreamDeclaration,
  names: readonly string[],
  params: DecodedParams,
  key: ProjectionKey,
  occupied: ReadonlySet<string>,
  routed: ReadonlyMap<string, RoutedDefinition<R>>,
): RoutedHandle<Streamsy.Address<unknown, R>, DecodedParams, R> => ({
  open: (values) =>
    Effect.gen(function* () {
      const unit = yield* TransactionRoutedOutputs;

      if (unit === undefined || unit.key !== recordKey(key))
        return yield* processFault(
          new UnsupportedComposition({
            message: `Routed output ${name} requires its binding's process transaction`,
          }),
        );

      const unexpected = Array.findFirst(
        [...names, ...Record.keys(values)],
        (param) => !Record.has(values, param) || !names.includes(param),
      );

      const address: Streamsy.Address<unknown, R> = yield* (
        Option.isSome(unexpected)
          ? Effect.fail(
              new InvalidStreamParams({
                stream: route.template,
                parameter: unexpected.value,
                message: `Expected route parameters ${Array.join(names, ", ")}`,
              }),
            )
          : resolveParams(() => bindDeclaration(route, { ...params, ...values }))
      ).pipe(Effect.mapError(processFault));

      if (occupied.has(address.id))
        return yield* rejected(
          `Routed output ${name} overlaps an input or output at ${address.id}`,
        );

      if (!Predicate.isTagged(address, "Json"))
        return yield* rejected("Projection outputs require JSON or state routes");

      const service = yield* address.stream;
      const owner = yield* CurrentOwner;

      if (service.owner !== owner)
        return yield* Effect.die(
          new Error(
            `Projection ${key.id}: routed output ${name} at ${address.id} is on storage owner ${service.owner}, but the projection's transaction runs on storage owner ${String(owner)}. Provide the output stream from the storage layer that provides the projection's StorageOwner.`,
          ),
        );

      return yield* unit.lock.withPermits(1)(
        Effect.gen(function* () {
          const opened = unit.opened.get(address.id);

          if (opened === name) return address;

          if (opened !== undefined)
            return yield* rejected(`Routed outputs ${opened} and ${name} both name ${address.id}`);

          const records = yield* requireRouteRecords(unit.store, "handler");

          if ((yield* records.state(key, name, address.id)) !== "live") {
            for (const [other, definition] of routed) {
              if (
                other !== name &&
                definition.matches(address.id) &&
                (yield* records.has(key, other, address.id))
              )
                return yield* rejected(
                  `Routed outputs ${other} and ${name} both name ${address.id}`,
                );
            }

            const created = yield* createOutput(address, service.wire);

            if (created.closed || created.offset !== ZERO_OFFSET)
              return yield* rejected(
                `Generation-bound output ${address.id} must start empty and open`,
              );

            yield* records.add(key, name, address.id);
          }

          unit.opened.set(address.id, name);

          return address;
        }),
      );
    }),
});
