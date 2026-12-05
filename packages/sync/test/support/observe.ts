import { Offset } from "@streamsy/core";
import { Array, Effect, Option, Predicate, Stream, SubscriptionRef } from "effect";
import {
  // oxlint-disable-next-line anti-slop-effect/no-service-constructor-imports -- This fixture instruments the same engine as the public layer.
  makeEngine,
  type CommitDiagnostics as Commit,
  type Instrumentation,
  type Options,
  type TransitionStat,
} from "../../src/engine.ts";
import type { Query } from "../../src/query.ts";
import type { Token } from "../../src/confirm.ts";
import type { Streamsy } from "@streamsy/core";
import { Workspaces } from "./schema.ts";

export const observeEngine = Effect.fn("SyncTest.observeEngine")(function* <
  G extends Streamsy.Group,
>(options: Options<G>, hooks?: Instrumentation) {
  const runSync = Effect.runSyncWith(yield* Effect.context());
  const transitions: TransitionStat[] = [];
  const seeds: Array<Parameters<NonNullable<Instrumentation["onSeed"]>>[0]> = [];
  const notifications = yield* SubscriptionRef.make(Option.none<Commit>());

  const made = yield* makeEngine(options, {
    onTransition: (stat) => transitions.push(stat),
    onSeed: (seed) => seeds.push(seed),
    onCommit: (commit) => {
      hooks?.onCommit?.(commit);
      runSync(SubscriptionRef.set(notifications, Option.some(commit)));
    },
    follow: hooks?.follow,
  });

  const { service, ...internals } = made;
  const engine = { ...service, ...internals };

  const until = (predicate: (commit: Commit) => boolean) =>
    SubscriptionRef.changes(notifications).pipe(
      Stream.filter(Option.isSome),
      Stream.map((some) => some.value),
      Stream.filter(predicate),
      Stream.runHead,
      Effect.map(Option.getOrThrow),
    );

  const watch = <A extends Readonly<Record<string, unknown>>, B>(query: Query<A, B>, args: A) =>
    Effect.gen(function* () {
      const handle = yield* Effect.acquireRelease(
        engine.entry(query, args),
        (entry) => entry.release,
      );

      yield* Stream.runHead(handle.results);

      return { rows: () => Option.getOrThrow(runSync(handle.current)).rows };
    });

  const replica = (params: { readonly workspaceId: string }) =>
    engine.inspect(Workspaces.address(params).id)!;

  const frontierOf = (params: { readonly workspaceId: string }) => {
    const r = replica(params);
    const frontier = new Map<string, string>([[r.id, r.table.offset]]);

    if (r.frontier !== undefined)
      for (const [stream, row] of r.table.entries(r.frontier))
        if (Predicate.isString(row.offset)) frontier.set(stream, row.offset);

    return frontier;
  };

  const reached = (params: { readonly workspaceId: string }, token: Token) => {
    const offset = replica(params).frontierOffset(token.stream);

    return offset !== undefined && Offset.compare(offset, token.offset) >= 0;
  };

  const inspect = (params: { readonly workspaceId: string }) => {
    const r = replica(params);

    return {
      confirmed: new Map(
        Array.flatMap(r.table.list(), (row) =>
          row.collection === r.frontier
            ? []
            : [[`${row.collection}\u0000${row.key}`, row.value] as const],
        ),
      ),
      visible: new Map(Array.map([...r.visible], ([key, write]) => [key, write.row] as const)),
      overlay: new Map(Array.map([...r.overlay], ([key, write]) => [key, write.row] as const)),
      pending: engine.latest()?.pending ?? [],
      frontier: frontierOf(params),
      offset: r.table.offset,
    };
  };

  return {
    ...engine,
    until,
    watch,
    reached,
    inspect,
    frontierOf,
    stats: {
      transitions,
      seeds,
      get circuitRuns() {
        return Array.reduce(transitions, 0, (count, stat) => count + stat.circuitsRun);
      },
    },
  };
});
