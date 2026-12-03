import { Array, Context, Effect, Order, Record } from "effect";
import {
  type AppendError,
  type RemoveError,
  type StreamAddress,
  type StreamsFault,
} from "@streamsy/core";
import { CurrentOwner } from "@streamsy/core/internal";
import type { StreamRoute } from "@streamsy/core/protocol";
import type { ProjectionKey, RetirementStatus } from "./checkpoint-store.ts";
import { foreignOutput, type ResolvedOutput } from "./write/internal.ts";
import type { WritePath } from "./write/model.ts";
import { retire as retireBinding } from "./write/path.ts";
import { bindAtGeneration, type Declaration, type IsSingletonParams } from "./declaration.ts";
import { ProjectionFault, InvalidRecord, UnsupportedComposition, outputReason } from "./fault.ts";
import { boundOutputs, type BoundOutputs } from "./outputs.ts";
import { GenerationOutputs } from "./per-generation.ts";
import { currentRouteRecords, RoutedOutputs } from "./routed-outputs.ts";

type StreamMode = "remove" | "close";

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

const streamOrder = Order.make<Pick<RetiredStream, "output" | "id">>(
  (left, right) => Order.String(left.output, right.output) || Order.String(left.id, right.id),
);

interface Retirable<R, Q> extends ProjectionKey, BoundOutputs<R> {
  readonly writePath: WritePath<Q>;
}

const cleanStream = (
  address: StreamAddress.StreamAddress<unknown>,
  wire: ResolvedOutput["service"]["wire"],
  mode: StreamMode,
): Effect.Effect<RetiredStream["result"], ProjectionFault> => {
  const { id, contentType } = address;

  const operation: Effect.Effect<"removed" | "closed", AppendError | RemoveError | StreamsFault> =
    mode === "remove"
      ? wire.remove(id).pipe(Effect.as("removed" as const))
      : wire.append(id, { close: true, data: new Uint8Array(), contentType }).pipe(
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
        ) => {
          if (owner !== undefined && service.owner !== owner)
            return Effect.die(foreignOutput(bound.id, address.id, owner, service.owner));

          return cleanStream(address, service.wire, mode).pipe(
            Effect.map((result): RetiredStream => ({ output, id: address.id, result })),
          );
        };

        for (const { output, address, service } of owned)
          results.push(yield* clean(output, address, service));

        if (routes !== undefined) {
          const records = yield* currentRouteRecords;

          const listed = Array.map(yield* records.list(bound), ({ output, streamId }) => ({
            output,
            id: streamId,
          }));

          for (const { output, id } of Array.sort(listed, streamOrder)) {
            const definition = routes.get(output);

            const invalid = (cause?: unknown) =>
              new ProjectionFault({
                phase: "checkpoint",
                reason: new InvalidRecord({
                  message: `Cannot restore routed output ${output} at ${id}`,
                  cause,
                }),
              });

            const address = yield* Effect.try({
              try: () => definition?.restore(id),
              catch: invalid,
            });

            if (address === undefined) return yield* invalid();
            results.push(yield* clean(output, address, Context.get(context, address.stream)));
          }

          if (mode === "remove") yield* records.clear(bound);
        }

        streams = results;

        return yield* Effect.void;
      }),
    });

    return { record, streams: Array.sort(streams, streamOrder) };
  });
};
