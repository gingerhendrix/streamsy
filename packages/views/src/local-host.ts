import { MemoryStorage, StorageOwner, Streamsy } from "@streamsy/core";
import type { MemoryBackend } from "@streamsy/core/internal";
import { memoryEnlist } from "./memory/enlist.ts";
import { Context, Effect, Layer, type Scope } from "effect";
import type { Backend } from "./backend.ts";
import type { ViewDataFault } from "./sql/data-fault.ts";
import type { SqlEngineFault } from "./sql/engine.ts";
import { ownerMemoryBackend } from "./owner-backend.ts";
import { ViewFault } from "./view-fault.ts";

/** A scoped memory host shared by independent local circuits. */
export interface LocalHost {
  /**
   * Run on the calling fiber in one draft. Nested transactions on this host join that draft, so
   * local calls inside it commit or roll back together. A local call outside it runs in its own.
   */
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

const localLayer = MemoryStorage.layer(Streamsy.group());

// Circuits and callers can outlive their scope without retaining the backend.
export const localHosts = new WeakMap<LocalHost, HostState>();

/** Acquire a fresh local memory host for this scope. */
export const localHost: Effect.Effect<LocalHost, never, Scope.Scope> = Effect.acquireRelease(
  Effect.gen(function* () {
    const context = yield* Layer.build(Layer.fresh(localLayer));
    const boundary = Context.get(context, StorageOwner);
    const backend = ownerMemoryBackend(boundary);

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

/**
 * Run one local call in the host's transaction. A call with no transaction open starts one and
 * commits it. A call inside `host.transaction` joins that draft.
 */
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

    return yield* host.transaction(
      Effect.gen(function* () {
        const callbacks: DraftCallbacks = {};

        // The host transaction is open on this fiber, so enlisting cannot fail.
        yield* state
          .enlist({
            onCommit: () => {
              if (localHosts.has(host)) callbacks.commit?.();
            },
            onRollback: () => callbacks.rollback?.(),
          })
          .pipe(Effect.orDie);

        // Keep the backend mark through output preparation, so a failed call can be
        // caught in the draft without committing any of the call's writes.
        return yield* state.backend.atomic(Effect.suspend(() => run(state, callbacks))).pipe(
          Effect.catchTags({
            MemoryEnlistFault: Effect.die,
            SqlEngineFault: ({ cause }) =>
              new ViewFault({ message: "Circuit operator failed", cause }),
            SqlError: (cause) =>
              new ViewFault({ message: "Cannot update local circuit state", cause }),
          }),
          Effect.catchDefect(
            (cause) => new ViewFault({ message: "Cannot update local circuit", cause }),
          ),
        );
      }),
    );
  }).pipe(Effect.uninterruptible);
}
