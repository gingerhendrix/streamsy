import { Array, Context, Effect, Option, Order, Record } from "effect";
import { type AppendError, type RemoveError, StreamId, type StreamsFault } from "@streamsy/core";
import { CurrentOwner } from "@streamsy/core/internal";
import type { StreamRoute } from "@streamsy/core/protocol";
import { isUnlistable, type ProjectionKey, type RetirementStatus } from "./checkpoint-store.ts";
import { foreignOutput, type ResolvedOutput } from "./write/internal.ts";
import type { WritePath } from "./write/model.ts";
import { retire as retireBinding } from "./write/path.ts";
import { bindAtGeneration, type Declaration, type IsSingletonParams } from "./declaration.ts";
import { ProjectionFault, InvalidRecord, UnsupportedComposition, outputReason } from "./fault.ts";
import { boundOutputs, type BoundOutputs } from "./outputs.ts";
import { GenerationOutputs } from "./per-generation.ts";
import { RoutedOutputs, routeRecordsFor } from "./routed-outputs.ts";

export type StreamMode = "remove" | "close";

export interface RetiredStream {
  /** The declared output name, or "@streamsy/accepted". */
  readonly output: string;
  readonly id: string;
  readonly result: "removed" | "closed" | "absent" | "shared";
}

export interface Retired {
  readonly record: RetirementStatus;
  /** Every wrapped output stream, sorted by output name and then stream id. */
  readonly streams: ReadonlyArray<RetiredStream>;
}

export const streamOrder = Order.make<Pick<RetiredStream, "output" | "id">>(
  (left, right) => Order.String(left.output, right.output) || Order.String(left.id, right.id),
);

interface Retirable<R, Q> extends ProjectionKey, BoundOutputs<R> {
  readonly writePath: WritePath<Q>;
}

/** Remove or close one owned stream by id. A missing stream is `absent`. */
export const cleanStream = (
  id: string,
  contentType: string,
  wire: Pick<ResolvedOutput["service"]["wire"], "append" | "remove">,
  mode: StreamMode,
): Effect.Effect<RetiredStream["result"], ProjectionFault> => {
  const stream = StreamId.make(id);

  const operation: Effect.Effect<"removed" | "closed", AppendError | RemoveError | StreamsFault> =
    mode === "remove"
      ? wire.remove(stream).pipe(Effect.as("removed" as const))
      : wire.append(stream, { close: true, data: new Uint8Array(), contentType }).pipe(
          Effect.as("closed" as const),
          Effect.catchTag("StreamClosed", () => Effect.succeed("closed" as const)),
        );

  return operation.pipe(
    Effect.catchTags({
      StreamNotFound: () => Effect.succeed("absent" as const),
      StreamGone: () => Effect.succeed("absent" as const),
    }),
    Effect.mapError(
      (cause) =>
        new ProjectionFault({
          phase: "checkpoint",
          reason: outputReason(`Cannot ${mode} output ${id}`, cause),
        }),
    ),
  );
};

export interface RetireOptions {
  /** The generation to retire. */
  readonly generation: number;
  /** Remove (the default) or close each exclusively owned generation output. */
  readonly streams?: StreamMode;
}

/**
 * The arguments of `retire` after the declaration: `options` alone for a declaration without
 * params, and `params, options` otherwise.
 */
export type RetireArgs<C extends StreamRoute.ParamCodecs> =
  IsSingletonParams<C> extends true
    ? [options: RetireOptions]
    : [params: StreamRoute.Params<C>, options: RetireOptions];

const paramsAndOptions = <P>(
  args: readonly [RetireOptions] | readonly [P, RetireOptions],
): readonly [P, RetireOptions] =>
  args.length === 2
    ? args
    : // SAFETY: Only a declaration without params passes options alone. Its params record is empty.
      // oxlint-disable-next-line typescript/no-unsafe-type-assertion -- An empty record is the params of a singleton.
      [{} as P, args[0]];

/**
 * Retire one binding and clean up its exclusively owned generation outputs. A declaration
 * without params takes no params argument: `retire(declaration, { generation })`.
 */
export const retire = <C extends StreamRoute.ParamCodecs, R, Q, HE, HR>(
  declaration: Declaration<C, Retirable<R, Q>, HE, HR>,
  ...args: NoInfer<RetireArgs<C>>
): Effect.Effect<Retired, ProjectionFault, R | Q> => {
  const [params, options] = paramsAndOptions<StreamRoute.Params<C>>(args);
  const bound = bindAtGeneration<C, Retirable<R, Q>>(declaration, params, options.generation);
  const mode = options.streams ?? "remove";

  return Effect.gen(function* () {
    if (bound === undefined)
      return yield* new ProjectionFault({
        phase: "checkpoint",
        reason: new UnsupportedComposition({
          message: "Retirement requires a projection declaration",
        }),
      });

    const shared: RetiredStream[] = [];
    const owned: (ResolvedOutput & { readonly output: string })[] = [];
    const bindings = bound[GenerationOutputs];
    const routes = bound[RoutedOutputs];
    const context = yield* Effect.context<R>();

    for (const [output, address] of Record.toEntries(boundOutputs(bound))) {
      const binding = bindings?.get(output);

      if (binding === undefined) continue;

      if (binding.shared) {
        shared.push({ output, id: address.id, result: "shared" });
      } else {
        owned.push({ output, address, service: yield* address.stream });
      }
    }

    let streams: ReadonlyArray<RetiredStream> = shared;

    const record = yield* retireBinding(bound.writePath, {
      key: {
        id: bound.id,
        generation: bound.generation,
        params: bound.params,
      },
      cleanup: Effect.gen(function* () {
        const owner = yield* CurrentOwner;
        const results = [...shared];

        const clean = (
          output: string,
          address: ResolvedOutput["address"],
          service: ResolvedOutput["service"],
          id: string = address.id,
        ) => {
          if (owner !== undefined && service.owner !== owner)
            return Effect.die(foreignOutput(bound.id, id, owner, service.owner));

          return cleanStream(id, address.contentType, service.wire, mode).pipe(
            Effect.map((result): RetiredStream => ({ output, id, result })),
          );
        };

        // A binding that predates the owned-stream records has none: the declared address serves.
        for (const { output, address, service } of owned)
          results.push(yield* clean(output, address, service));

        const records = yield* routeRecordsFor(routes !== undefined);

        if (records !== undefined) {
          const cleaned = new Set<string>(Array.map(owned, ({ address }) => address.id));

          // Without a routed output, a store that cannot list its records falls back as well.
          const stored = yield* routes === undefined
            ? records.list(bound).pipe(Effect.catchIf(isUnlistable, () => Effect.succeed([])))
            : records.list(bound);

          const listed = Array.map(stored, ({ output, streamId }) => ({ output, id: streamId }));
          let kept = false;

          for (const { output, id } of Array.sort(listed, streamOrder)) {
            if (cleaned.has(id)) continue;

            const invalid = (cause?: unknown) =>
              new ProjectionFault({
                phase: "checkpoint",
                reason: new InvalidRecord({
                  message: `Cannot restore routed output ${output} at ${id}`,
                  cause,
                }),
              });

            // An owned output whose route changed since the stream was created.
            const declared = Array.findFirst(owned, (candidate) => candidate.output === output);

            if (Option.isSome(declared)) {
              results.push(
                yield* clean(output, declared.value.address, declared.value.service, id),
              );
              continue;
            }

            // A declaration without routed outputs leaves the streams of other records in place.
            if (routes === undefined) {
              kept = true;
              continue;
            }

            const definition = routes.get(output);

            const address = yield* Effect.try({
              try: () => definition?.restore(id),
              catch: invalid,
            });

            if (address === undefined) return yield* invalid();
            results.push(yield* clean(output, address, Context.get(context, address.stream)));
          }

          if (mode === "remove" && !kept && (routes !== undefined || listed.length > 0))
            yield* records.clear(bound);
        }

        streams = results;

        return yield* Effect.void;
      }),
    });

    return { record, streams: Array.sort(streams, streamOrder) };
  });
};
