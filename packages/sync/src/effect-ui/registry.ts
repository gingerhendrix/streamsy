import { Query } from "@effect/ui";
import { Context, Duration, Effect, Layer, Option, Schedule, Semaphore, Stream } from "effect";
import { AsyncResult } from "effect/reactivity";
import { Engine } from "../engine.ts";
import type { Result } from "../query.ts";
import { Status } from "./status.ts";

export interface Watched {
  readonly key: string;
  readonly release: Effect.Effect<void>;
  readonly invalidate: Effect.Effect<void, never, Query.Cache>;
  readonly peek: Effect.Effect<AsyncResult.AsyncResult<unknown, unknown>, never, Query.Cache>;
  readonly current: Effect.Effect<Option.Option<Result<unknown>>>;
  read: Result<unknown> | undefined;
  dirty: boolean;
}

export class Registry extends Context.Service<
  Registry,
  {
    readonly add: (entry: Watched) => void;
    readonly lock: Semaphore.Semaphore;
  }
>()("@streamsy/sync/effect-ui/Registry") {
  static readonly layer = (sweep: Duration.Input) =>
    Layer.effect(
      Registry,
      Effect.gen(function* () {
        // Component.provide's type does not expose the cache supplied by the renderer.
        const cache = yield* Effect.serviceOption(Query.Cache);

        if (Option.isNone(cache))
          return yield* Effect.die(new Error("Provide Live under a mounted Effect UI root"));

        const engine = yield* Engine;
        const entries = new Set<Watched>();
        const lock = yield* Semaphore.make(1);
        const withCache = Effect.runSyncWith(Context.make(Query.Cache, cache.value));

        yield* engine.commits.pipe(
          Stream.runForEach((commit) =>
            Effect.sync(() => {
              const changed = new Set(commit.changed);

              for (const entry of entries) {
                if (!changed.has(entry.key)) continue;
                const current = withCache(entry.current);

                // The first fetch can already have returned this commit's result.
                if (Option.isSome(current) && current.value === entry.read) continue;
                const result = withCache(entry.peek);

                if (!AsyncResult.isInitial(result)) {
                  entry.dirty = false;
                  withCache(entry.invalidate);
                } else if (result.waiting && entry.read !== undefined) entry.dirty = true;
              }

              withCache(Status.invalidate());
            }),
          ),
          Effect.forkScoped,
        );

        const sweepOnce = lock.withPermit(
          Effect.gen(function* () {
            for (const entry of entries) {
              const result = withCache(entry.peek);

              if (AsyncResult.isInitial(result) && !result.waiting) {
                entries.delete(entry);
                yield* entry.release;
              } else if (entry.dirty && !AsyncResult.isInitial(result)) {
                entry.dirty = false;
                withCache(entry.invalidate);
              }
            }
          }),
        );

        yield* sweepOnce.pipe(Effect.repeat(Schedule.spaced(sweep)), Effect.forkScoped);

        return Registry.of({
          lock,
          add: (entry) => {
            entries.add(entry);
          },
        });
      }),
    );
}
