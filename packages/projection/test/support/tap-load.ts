import { Effect } from "effect";
import {
  CheckpointStore,
  type Loaded,
  type ProjectionFault,
  type ProjectionKey,
} from "@streamsy/projection";

/**
 * Run `self` with a `CheckpointStore` whose `load` passes through `tap`. Bindings without
 * `transaction: true` load through this service, so a test can observe or fail their reads.
 * `tap` runs with the caller's services, not the wrapped store.
 */
export const tapLoad =
  <TR = never>(
    tap: (
      loaded: Effect.Effect<Loaded, ProjectionFault>,
      key: ProjectionKey,
    ) => Effect.Effect<Loaded, ProjectionFault, TR>,
  ) =>
  <A, E, R>(self: Effect.Effect<A, E, R>) =>
    Effect.gen(function* () {
      const store = yield* CheckpointStore;
      const context = yield* Effect.context<TR>();

      return yield* self.pipe(
        Effect.provideService(CheckpointStore, {
          ...store,
          load: (key) => tap(store.load(key), key).pipe(Effect.provideContext(context)),
        }),
      );
    });
