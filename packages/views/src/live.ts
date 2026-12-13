import {
  type DurableState,
  type InputOffset,
  MemoryStorage,
  StorageOwner,
  Streamsy,
} from "@streamsy/core";
import { memoryEnlist } from "./memory/enlist.ts";
import type { StreamRoute } from "@streamsy/core/protocol";
import { bindDeclaration, type Bindable } from "@streamsy/core/internal";
import {
  HistoryUnavailable,
  Projection,
  ProjectionFault,
  ProjectionRetry,
} from "@streamsy/projection";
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
import { namespaceOf, type InputOf } from "./circuit.ts";
import type { ViewDataFault } from "./sql/data-fault.ts";
import { circuitErrors, normalizeUnit } from "./circuit-engine.ts";
// oxlint-disable-next-line anti-slop-effect/no-service-constructor-imports -- Each scoped reader owns these private output relations.
import { emptyInputs, makeLiveOutputs } from "./live-output.ts";
import { compilePlan, expressionOf, inputsOf, type RowOf } from "./relation.ts";
import { declarationMistake } from "./check.ts";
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

/** A live view stores no plan hash, so it never fails with `ViewPlanChanged`. */
export type LiveError = ViewDataFault | ProjectionFault;

/** A scoped reader of the views for one set of params. */
type Reader<V extends Views> = Effect.Effect<
  LiveReader<V>,
  LiveError,
  Scope.Scope | InputServices<V>
>;

/** The arguments of `open`: none without params, the params otherwise. */
type OpenArgs<C extends StreamRoute.ParamCodecs> = [keyof C] extends [never]
  ? []
  : [params: StreamRoute.Params<C>];

/**
 * The views of `View.live`. Call `open()`, or `open(params)` when the views have params, to get
 * a reader.
 */
export interface LiveReaders<C extends StreamRoute.ParamCodecs, V extends Views> {
  /**
   * Open a reader. Each run of the returned Effect starts its own scoped reader: a new follower
   * with its own copy of the view state, which stops when the scope closes. Two runs do not
   * share a reader.
   */
  readonly open: (...args: OpenArgs<C>) => Reader<V>;
}

/** The rows of every view and the input offsets committed with them. */
export interface LiveSnapshot<V extends Views> {
  readonly rows: {
    readonly [K in keyof V]: ReadonlyArray<RowOf<V[K]>>;
  };
  /** Committed offsets indexed by the declared State input's key. `"-1"` before the first read. */
  readonly offsets: Readonly<Record<string, InputOffset>>;
  /** Whether the reader has reached the input tails captured at startup. */
  readonly caughtUp: boolean;
}

/** A scoped reader's current snapshot and its stream of committed snapshots. */
export interface LiveReader<V extends Views> {
  readonly snapshot: Effect.Effect<LiveSnapshot<V>>;
  readonly snapshots: Stream.Stream<LiveSnapshot<V>, LiveError>;
  readonly caughtUp: Effect.Effect<void, LiveError>;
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

/**
 * Declare views that run in a scoped follower. Each run of `open` starts its own reader. Open the
 * reader outside any transaction.
 */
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
        declarationMistake({
          code: "routed-view-mismatch",
          view: name,
          path: "routing",
          message: "View.routed requires a routed output",
        });

      for (const [sourceId, input] of inputsOf(relation)) sources.set(sourceId, input);

      return [name, compilePlan(name, expressionOf(relation), parameters)] as const;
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

  const openAt = (values: StreamRoute.Params<C>): Reader<V> =>
    Effect.gen(function* () {
      const host = yield* Layer.build(Layer.fresh(memoryHost));
      const owner = Context.get(host, StorageOwner);
      const backend = ownerMemoryBackend(owner);
      const enlist = memoryEnlist(owner);
      const outputs = yield* makeLiveOutputs<V>(names, Record.keys(inputs));

      // The codecs are widened, so the type has `at`. Without params the declaration is a
      // singleton at run time, and `declare` gives it an `at` that returns the `singleton`, so
      // either member binds. `bindDeclaration` reads `singleton` first.
      const declaration = Projection.process<
        StreamRoute.ParamCodecs,
        Record<string, LiveInput<V>>,
        {},
        LiveError
      >({
        id,
        params,
        inputs: checkedInputs,
        transaction: true,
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
            const offsets = Record.map(batch, (slice) => slice.nextOffset);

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
          Effect.flatMap((target) =>
            emptyInputs(binding.inputs, target, outputs.offsets()).pipe(
              Effect.flatMap((empty) => outputs.captureTails(target, empty)),
            ),
          ),
        );

        yield* Effect.all(
          [Projection.follow(binding, { retry: schedule }).pipe(Stream.runDrain), captureTails],
          { concurrency: "unbounded", discard: true },
        );
      }).pipe(Effect.provideContext(host));

      // Set only when the follower ended by itself with a snapshot that is not caught up, which
      // only a lost input causes. A follower that ends because every input closed has read each
      // one to its end, so it is caught up and leaves the flag unset.
      let inputLost = false;

      const end = (exit: Exit.Exit<void, LiveError>) =>
        Exit.isSuccess(exit)
          ? outputs.snapshot.pipe(
              Effect.tap(({ caughtUp }) =>
                Effect.sync(() => {
                  inputLost = !caughtUp;
                }),
              ),
              Effect.andThen(outputs.end(exit)),
            )
          : // An interrupt-only failure is the reader's own scope closing.
            outputs.end(Cause.hasInterruptsOnly(exit.cause) ? Exit.void : exit);

      yield* follow.pipe(
        Effect.onExit(end),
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
          Effect.flatMap((value) => {
            if (Option.isSome(value)) return Effect.void;

            if (!inputLost) return Effect.interrupt;

            return Effect.fail(
              new ProjectionFault({
                phase: "load",
                reason: new HistoryUnavailable({
                  message: `Live reader of ${id} ended after an input was lost`,
                }),
              }),
            );
          }),
        ),
      };
    });

  return {
    // SAFETY: `OpenArgs` gives no argument exactly when the codec record names no param, and the
    // params of an empty codec record are `{}`.
    // oxlint-disable-next-line typescript/no-unsafe-type-assertion -- SAFETY: an omitted argument is the empty params record, as stated above.
    open: (...args: OpenArgs<C>) => openAt((args[0] ?? {}) as StreamRoute.Params<C>),
  };
}
