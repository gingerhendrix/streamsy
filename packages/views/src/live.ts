import { type DurableState, MemoryStorage, Offset, StorageOwner, Streamsy } from "@streamsy/core";
import { memoryEnlist } from "./memory/enlist.ts";
import type { StreamRoute } from "@streamsy/core/protocol";
import { bindDeclaration, type Bindable } from "@streamsy/core/internal";
import { Commit, Projection, ProjectionRetry } from "@streamsy/projection";
import {
  Array,
  Cause,
  Context,
  Effect,
  Exit,
  Layer,
  Option,
  Record,
  type Schedule,
  type Scope,
  Stream,
} from "effect";
import { namespaceOf, type CircuitError, type InputOf } from "./circuit.ts";
import { circuitErrors, normalizeUnit } from "./circuit-engine.ts";
// oxlint-disable-next-line anti-slop-effect/no-service-constructor-imports -- Each scoped reader owns these private output relations.
import { makeLiveOutputs } from "./live-output.ts";
import { compilePlan } from "./relation.ts";
// oxlint-disable-next-line anti-slop-effect/no-service-constructor-imports -- makeEngine compiles an inert plan.
import { makeEngine } from "./sql/engine.ts";
import { ownerMemoryBackend } from "./owner-backend.ts";
import {
  assertInputParameters,
  resolveViews,
  type ViewDeclarations,
  type Views,
} from "./view-definition.ts";
import type { Input } from "./view.ts";
import type { AddressOf, InputCore } from "./bound-input.ts";

export type { Views } from "./view-definition.ts";

/** The services of an input address. */
type ServicesOf<A> = A extends Streamsy.Address<infer _A, infer R> ? R : never;

type InputServices<V extends Views> = ServicesOf<AddressOf<InputOf<V[keyof V]>>>;

type LiveInput<V extends Views> = InputCore &
  Bindable<
    Readonly<Record<string, unknown>>,
    Streamsy.Address<DurableState.CollectionsEvent<Input["collections"]>, InputServices<V>>
  >;

/** A scoped reader of the views for one set of params. */
type Reader<V extends Views> = Effect.Effect<
  LiveReader<V>,
  CircuitError,
  Scope.Scope | InputServices<V>
>;

/**
 * The readers of `View.live`. Without params, `singleton` is the reader. With params,
 * `at(params)` gives the reader for those params.
 */
export type LiveReaders<C extends StreamRoute.ParamCodecs, V extends Views> = [keyof C] extends [
  never,
]
  ? {
      /** The reader of these views. One cached Effect: each run opens its own reader. */
      readonly singleton: Reader<V>;
    }
  : { readonly at: (params: StreamRoute.Params<C>) => Reader<V> };

/** The rows of every view and the input offsets committed with them. */
export interface LiveSnapshot<V extends Views> {
  readonly rows: {
    readonly [K in keyof V]: ReadonlyArray<V[K] extends { readonly rowType?: infer A } ? A : never>;
  };
  /** Committed offsets indexed by the declared State input's key. */
  readonly offsets: Readonly<Record<string, Offset>>;
  /** Whether the reader has reached the input tails captured at startup. */
  readonly caughtUp: boolean;
}

/** A scoped reader's current snapshot and its stream of committed snapshots. */
export interface LiveReader<V extends Views> {
  readonly snapshot: Effect.Effect<LiveSnapshot<V>>;
  readonly snapshots: Stream.Stream<LiveSnapshot<V>, CircuitError>;
  readonly caughtUp: Effect.Effect<void, CircuitError>;
}

type LiveDefinition<C extends StreamRoute.ParamCodecs, V extends Views> = {
  readonly id: string;
  /** The param codecs. Omit them, or pass `{}`, for views without params. */
  readonly params?: C;
  readonly views: ViewDeclarations<C, V>;
  readonly maxAffectedKeys?: number;
  readonly retry?: Schedule.Schedule<unknown>;
};

const memoryHost = MemoryStorage.layer(Streamsy.group());

/** Run views in a scoped follower. Open the reader outside any transaction. */
export function live<C extends StreamRoute.ParamCodecs = {}, const V extends Views = Views>(
  definition: LiveDefinition<C, V>,
): LiveReaders<C, V> {
  const { views, id, maxAffectedKeys, retry } = definition;
  // SAFETY: an omitted record is the empty record. `live` defaults `C` to `{}` when `params`
  // is omitted, so the views have no params.
  // oxlint-disable-next-line typescript/no-unsafe-type-assertion -- SAFETY: `C` is `{}` when `params` is omitted.
  const params: C = definition.params ?? ({} as C);
  const { relations, parameters } = resolveViews<C, V>(views, params);
  const sources = new Map<string, { readonly state: Input; readonly collection: string }>();
  const names = Record.keys(relations);

  const plans = Record.fromEntries(
    Array.map(names, (name) => {
      const relation = relations[name]!;

      if (relation.routing !== undefined)
        throw new RangeError("View.routed requires a routed output");

      for (const [sourceId, input] of relation.inputs) sources.set(sourceId, input);

      return [name, compilePlan(name, relation.expression, parameters)] as const;
    }),
  );

  const inputs: Readonly<Record<string, Input | LiveInput<V>>> = Record.fromEntries(
    Array.map([...sources.values()], ({ state }) => [state.key, state] as const),
  );

  assertInputParameters(Record.values(inputs), params);

  const engine = Effect.runSync(makeEngine(plans, false, maxAffectedKeys));

  type ProjectionInputs = Parameters<
    typeof Projection.process<StreamRoute.ParamCodecs, Record<string, LiveInput<V>>>
  >[0]["inputs"];

  // SAFETY: the declaration checks input parameter types and the runtime walk checks their names.
  // oxlint-disable-next-line typescript/no-unsafe-type-assertion -- Restore the checked input map at the Projection boundary.
  const checkedInputs = inputs as ProjectionInputs;

  const at = (values: StreamRoute.Params<C>): Reader<V> =>
    Effect.gen(function* () {
      const host = yield* Layer.build(Layer.fresh(memoryHost));
      const owner = Context.get(host, StorageOwner);
      const backend = ownerMemoryBackend(owner);
      const enlist = memoryEnlist(owner);
      const outputs = yield* makeLiveOutputs<V>(names, Record.keys(inputs));

      // The codecs are widened, so the type has `at`. `bindDeclaration` also binds the
      // `singleton` that a declaration without params has at run time.
      const declaration = Projection.process<
        StreamRoute.ParamCodecs,
        Record<string, LiveInput<V>>,
        CircuitError,
        never,
        never,
        StorageOwner
      >({
        id,
        params,
        inputs: checkedInputs,
        commit: Commit.transaction,
        process: (batch, unit) =>
          Effect.gen(function* () {
            const { changes } = yield* normalizeUnit(
              engine,
              backend,
              Effect.succeed(namespace),
              sources,
              batch,
            );

            const updated = yield* engine.process(backend, namespace, changes, unit.params);
            const offsets = Record.map(batch, (slice) => Offset.make(slice.nextOffset));

            yield* enlist({
              onCommit: outputs.stage(updated, offsets),
              onRollback: () => {},
            });
          }).pipe(circuitErrors),
      });

      const binding = bindDeclaration(declaration, values);

      const namespace = namespaceOf(binding);

      const follow = Effect.gen(function* () {
        const schedule = retry ?? (yield* ProjectionRetry);

        const captureTails = Projection.tails(binding).pipe(
          Effect.retry({ while: (fault) => fault.isRetryable, schedule }),
          Effect.flatMap(outputs.captureTails),
        );

        yield* Effect.all(
          [Projection.follow(binding, { retry: schedule }).pipe(Stream.runDrain), captureTails],
          { concurrency: "unbounded", discard: true },
        );
      }).pipe(Effect.provideContext(host));

      yield* follow.pipe(
        Effect.onExit((exit) =>
          outputs.end(
            Exit.isFailure(exit) && Cause.hasInterruptsOnly(exit.cause) ? Exit.void : exit,
          ),
        ),
        Effect.exit,
        Effect.forkScoped({ startImmediately: true }),
      );

      const { snapshot, snapshots } = outputs;

      return {
        snapshot,
        snapshots,
        caughtUp: snapshots.pipe(
          Stream.filter((value) => value.caughtUp),
          Stream.runHead,
          Effect.flatMap((value) => (Option.isSome(value) ? Effect.void : Effect.interrupt)),
        ),
      };
    });

  const readers = Record.isEmptyRecord(params)
    ? // SAFETY: a codec record that names no param decodes to the empty record.
      // oxlint-disable-next-line typescript/no-unsafe-type-assertion -- SAFETY: the params of an empty codec record are `{}`.
      { singleton: at({} as StreamRoute.Params<C>) }
    : { at };

  // SAFETY: `readers` holds `singleton` exactly when the codec record names no param, which is
  // the case `LiveReaders` selects from the same record.
  // oxlint-disable-next-line typescript/no-unsafe-type-assertion -- The conditional readers follow the codec record, as stated above.
  return readers as LiveReaders<C, V>;
}
