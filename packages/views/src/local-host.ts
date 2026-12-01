import { MemoryStorage, StorageOwner, Streamsy } from "@streamsy/core";
import type { MemoryBackend } from "@streamsy/core/internal";
import { memoryEnlist } from "./memory/enlist.ts";
import { Context, Effect, Layer, type Scope } from "effect";
import type { Backend } from "./backend.ts";
import type { ViewDataFault } from "./sql/data-fault.ts";
import type { MemoryEnlistFailure } from "./store.ts";
import type { SqlEngineFault } from "./sql/engine.ts";
import { currentBackend, ViewBackend } from "./view-backend.ts";
import { ViewFault } from "./view-fault.ts";

/** A scoped memory host shared by independent local circuits. */
export interface LocalHost {
  /** Run on the calling fiber in one draft. Nested transactions on this host join that draft. */
  readonly transaction: <A, E, R>(body: Effect.Effect<A, E, R>) => Effect.Effect<A, E, R>;
}

interface HostState {
  readonly enlist: MemoryBackend["enlist"];
  readonly backend: Backend;
  readonly disposeCircuits: Set<() => void>;
  nextNamespace: number;
}

interface DraftCallbacks {
  commit?: () => void;
  rollback?: () => void;
}

const localLayer = ViewBackend.layerMemory.pipe(
  Layer.provideMerge(MemoryStorage.layer(Streamsy.group())),
);

// Circuits and callers can outlive their scope without retaining the backend.
export const localHosts = new WeakMap<LocalHost, HostState>();

/** Acquire a fresh local memory host for this scope. */
export const localHost: Effect.Effect<LocalHost, never, Scope.Scope> = Effect.acquireRelease(
  Effect.gen(function* () {
    const context = yield* Layer.build(Layer.fresh(localLayer));
    const backend = yield* currentBackend.pipe(Effect.provideContext(context), Effect.orDie);
    const boundary = Context.get(context, StorageOwner);

    const host: LocalHost = {
      // SAFETY: Only a SQL owner can add StorageFault. This layer is always memory.
      // oxlint-disable-next-line typescript/no-unsafe-type-assertion -- The shared service type includes SQL hosts.
      transaction: boundary.withTransaction as LocalHost["transaction"],
    };

    localHosts.set(host, {
      enlist: memoryEnlist(boundary),
      backend,
      disposeCircuits: new Set(),
      nextNamespace: 0,
    });

    return host;
  }),
  (host) =>
    Effect.sync(() => {
      const state = localHosts.get(host);
      localHosts.delete(host);

      if (state === undefined) return;

      for (const dispose of state.disposeCircuits) dispose();
      state.disposeCircuits.clear();
    }),
);

const draftFault = (cause: MemoryEnlistFailure) =>
  new ViewFault({
    message: "Local Views require the active host transaction on this fiber",
    cause,
  });

export function withLocalDraft<A>(
  host: LocalHost,
  run: (
    state: HostState,
    callbacks: DraftCallbacks,
  ) => Effect.Effect<
    A,
    ViewFault | ViewDataFault | SqlEngineFault | Effect.Error<ReturnType<Backend["clear"]>>
  >,
): Effect.Effect<A, ViewFault | ViewDataFault> {
  return Effect.gen(function* () {
    const state = localHosts.get(host);

    if (state === undefined) return yield* new ViewFault({ message: "Local Views host is closed" });

    const callbacks: DraftCallbacks = {};
    yield* state
      .enlist({
        onCommit: () => {
          if (localHosts.has(host)) callbacks.commit?.();
        },
        onRollback: () => callbacks.rollback?.(),
      })
      .pipe(Effect.mapError(draftFault));

    // Keep the backend mark through output preparation, so a failed call can be
    // caught in the draft without committing any of the call's writes.
    return yield* state.backend.atomic(Effect.suspend(() => run(state, callbacks))).pipe(
      Effect.catchTags({
        MemoryEnlistFault: (cause) => Effect.fail(draftFault(cause)),
        SqlEngineFault: ({ cause }) => new ViewFault({ message: "Circuit operator failed", cause }),
        SqlError: (cause) => new ViewFault({ message: "Cannot update local circuit state", cause }),
      }),
      Effect.catchDefect(
        (cause) => new ViewFault({ message: "Cannot update local circuit", cause }),
      ),
    );
  }).pipe(Effect.uninterruptible);
}
