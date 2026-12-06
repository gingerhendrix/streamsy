import { Array, Effect, Order, Predicate, Record, Schema } from "effect";
import {
  DurableState,
  EncodeFault,
  StorageFault,
  StorageOwner,
  StreamBusy,
  isStreamsFault,
  type Streamsy,
  type Frontier,
} from "@streamsy/core";
import { Streams, StreamsWriter, type StreamRoute } from "@streamsy/core/protocol";
import {
  OutputRejected,
  Projection,
  ProjectionFault,
  TokenConflict,
  UnsupportedComposition,
  type ProjectionKey,
  type Declaration,
  type Slices,
  type Unit,
  type WakeAt,
} from "@streamsy/projection";
import {
  isFrontierCollection,
  unitFrontiers,
  validateFrontier,
} from "@streamsy/projection/internal";
import type { SqlError } from "effect/sql";
import { bindDeclaration, OwnerBackend, ownerParts } from "@streamsy/core/internal";
import {
  compilePlan,
  expressionOf,
  inputsOf,
  type HasRelationInternals,
  type RelationExpression,
  type RelationInputs,
  type RelationInternals,
} from "./relation.ts";
import {
  keyExpression,
  parameterReference,
  type AnyExpression,
  type ExpressionValue,
  type TypedExpression,
} from "./expression.ts";
import { circuitPlanHash, orderPlanFields } from "./plan.ts";
// oxlint-disable-next-line anti-slop-effect/no-service-constructor-imports -- makeEngine compiles an inert plan; it neither constructs nor acquires an Effect service.
import { makeEngine } from "./sql/engine.ts";
import type { Backend } from "./backend.ts";
import type { MemoryEnlistFailure } from "./store.ts";
import { migrateBackend } from "./sql/backend.ts";
import { currentBackend, memoryEnlistMessage } from "./owner-backend.ts";
import type { AddressOf } from "./bound-input.ts";
import type { Any, Input } from "./view.ts";
import { dataFault, TypeMismatch, UnroutableRow, ViewDataFault } from "./sql/data-fault.ts";
import { circuitErrors, normalizeUnit } from "./circuit-engine.ts";
import { encodeRowKey } from "./runtime/key.ts";
import { declarationMistake, issueLocation } from "./check.ts";
import {
  isJsonObject,
  type Expression,
  type JsonValue,
  type RelationPlan,
} from "./ir/contracts.ts";

interface CircuitView extends Any {
  readonly routing?: {
    readonly by: Readonly<Record<string, Expression>>;
    readonly row: Expression;
  };
}

type Views = Readonly<Record<string, CircuitView>>;

type Output = Projection.PerGeneration<Input, string, string>;

/** Internal: the outputs of a circuit, by output name. */
export type OutputMap = Readonly<Record<string, Output>>;

/** Internal: the views of a circuit, by output name and then by view name. */
export type ViewMap = Readonly<Record<string, Views>>;

export type InputOf<R> = R extends HasRelationInternals<unknown, infer I extends Input> ? I : never;

type ViewInputs<V> = V extends Views ? InputOf<V[keyof V]> : never;

type InputsOf<V extends ViewMap> = Readonly<Record<string, ViewInputs<V[keyof V]>>>;

type OutputState<O extends Output> =
  O extends Projection.PerGeneration<infer S, string, string> ? S : never;

type CollectionsOf<O extends Output> = OutputState<O>["collections"];

/*
 * A mistake in a circuit's views is a message type, not `never`: the compiler reports it at the
 * view's field as a missing property whose name says what is wrong. A view without a mistake maps
 * to `unknown`. The checks come before the views in each intersection, so the compiler prints the
 * message first and not two relation types that read the same.
 */

type RouteFits<V extends CircuitView, O extends Output> =
  O extends Projection.PerGeneration<infer S extends Input, string, infer By>
    ? string extends By
      ? unknown // `output` is not a PerGeneration, and the compiler reports it there.
      : [By] extends [never]
        ? V extends { readonly routing: object }
          ? { readonly "View.routed requires a routed output": true }
          : unknown
        : V extends { readonly routing: object; readonly routeType?: infer Fields }
          ? [keyof Fields, By] extends [By, keyof Fields]
            ? {
                [K in By]: K extends keyof Fields & keyof S["paramCodecs"]
                  ? ExpressionValue<Fields[K]> extends S["paramCodecs"][K]["Type"]
                    ? never
                    : K
                  : K;
              }[By] extends infer Mismatched
              ? [Mismatched] extends [never]
                ? unknown
                : {
                    readonly "route expression does not have the type of the route param": {
                      readonly param: Mismatched;
                    };
                  }
              : never
            : {
                readonly "View.routed by must name exactly the routeBy params": {
                  readonly routeBy: By;
                };
              }
          : { readonly "a routed output needs View.routed": { readonly routeBy: By } }
    : never;

type RequiredKeys<T> = {
  [K in keyof T]-?: {} extends Pick<T, K> ? never : K;
}[keyof T];

/** The fields the row lacks, and the fields whose type the collection does not accept. */
type RowMismatch<Row, Target> = {
  readonly missing: Exclude<RequiredKeys<Target>, keyof Row>;
  readonly wrongType: {
    [K in keyof Row & keyof Target]: [Row[K]] extends [Target[K]] ? never : K;
  }[keyof Row & keyof Target];
} extends { readonly missing: infer Missing; readonly wrongType: infer WrongType }
  ? [Missing] extends [never]
    ? [WrongType] extends [never]
      ? { readonly missing: Missing }
      : { readonly wrongType: WrongType }
    : [WrongType] extends [never]
      ? { readonly missing: Missing }
      : { readonly missing: Missing; readonly wrongType: WrongType }
  : never;

type Fits<V extends Views, O extends Output> = {
  readonly [K in keyof V]: K extends keyof CollectionsOf<O>
    ? V[K][typeof RelationInternals] extends { readonly rowType?: infer Row }
      ? [Row] extends [CollectionsOf<O>[K]["schema"]["Type"]]
        ? RouteFits<V[K], O>
        : {
            readonly "view row does not fit the output collection": RowMismatch<
              Row,
              CollectionsOf<O>[K]["schema"]["Type"]
            >;
          }
      : never
    : { readonly "output State has no collection with this name": K };
};

type InvalidStateParams<C extends LocalParams, I extends Input, Exempt extends string = never> = {
  [K in Exclude<keyof I["paramCodecs"], Exempt>]: K extends keyof C
    ? [StreamRoute.Params<I["paramCodecs"]>[K]] extends [C[K]["Type"]]
      ? [C[K]["Type"]] extends [StreamRoute.Params<I["paramCodecs"]>[K]]
        ? never
        : K
      : K
    : K;
}[Exclude<keyof I["paramCodecs"], Exempt>];

type InvalidParams<C extends LocalParams, I extends Input | Output> =
  I extends Projection.PerGeneration<infer S extends Input, infer N, infer By>
    ? Extract<N | By, keyof C> | InvalidStateParams<C, S, N | By>
    : I extends Input
      ? InvalidStateParams<C, I>
      : never;

export type ValidInputs<C extends LocalParams, V extends Views> = {
  readonly [K in keyof V]: V[K][typeof RelationInternals]["inputs"] extends RelationInputs<
    infer I extends Input
  >
    ? InvalidParams<C, I> extends never
      ? unknown
      : {
          readonly "view reads a State param that params lacks or types differently": {
            readonly param: InvalidParams<C, I>;
          };
        }
    : never;
};

/** The params that `ValidInputs` already reports at a view of `V`. */
type ViewsInvalidParams<C extends LocalParams, V extends Views> = {
  [K in keyof V]: V[K][typeof RelationInternals]["inputs"] extends RelationInputs<
    infer I extends Input
  >
    ? InvalidParams<C, I>
    : never;
}[keyof V];

/**
 * A mistake in the params an output needs, as a message type at `output`. A State param that a
 * view also reads is reported only at the view.
 */
type OutputParams<C extends LocalParams, O extends Output, Reported> =
  O extends Projection.PerGeneration<infer S extends Input, infer N, infer By>
    ? [Extract<N | By, keyof C>] extends [never]
      ? [Exclude<InvalidStateParams<C, S, N | By>, Reported>] extends [never]
        ? unknown
        : {
            readonly "output State reads a param that params lacks or types differently": {
              readonly param: Exclude<InvalidStateParams<C, S, N | By>, Reported>;
            };
          }
      : {
          readonly "params must not declare the generation or routeBy param of the output": {
            readonly param: Extract<N | By, keyof C>;
          };
        }
    : unknown;

/** A message in place of `never`, for `outputs` passed to `View.circuit`. */
type OutputsOnCircuit =
  "View.circuit takes one output. Use View.circuitOutputs for several outputs";

/** `views` is empty. */
type NoViews<V, O extends Output> = [keyof V] extends [never]
  ? {
      readonly "views needs a view for each output collection": {
        readonly missing: keyof CollectionsOf<O>;
      };
    }
  : unknown;

export type CircuitError = ViewPlanChanged | ViewDataFault | ProjectionFault;

export type ParameterExpressions<C extends StreamRoute.ParamCodecs> = {
  readonly [
    K in keyof C as C[K]["Type"] extends JsonValue | undefined ? K : never
  ]: TypedExpression<C[K]["Type"]>;
};

/**
 * The params of `View.local`: any schema record. Only each schema's `Type` is read, to type the
 * parameter expressions and the values passed to `open`. Nothing decodes or encodes them.
 */
export type LocalParams = Readonly<Record<string, Schema.Top>>;

/** The values of local params, typed by each schema's `Type`. */
export type LocalParamValues<C extends LocalParams> = { readonly [K in keyof C]: C[K]["Type"] };

/** `ParameterExpressions` over any schema record, for `View.local`. */
export type LocalParameterExpressions<C extends LocalParams> = {
  readonly [
    K in keyof C as C[K]["Type"] extends JsonValue | undefined ? K : never
  ]: TypedExpression<C[K]["Type"]>;
};

type WithParameters<C extends StreamRoute.ParamCodecs, V> =
  | V
  | ((params: ParameterExpressions<NoInfer<C>>) => V);

/** `true`, a frontier stream, or no frontier. */
type FrontierOption = Projection.FrontierOutput | true | undefined;

type Common<
  C extends StreamRoute.ParamCodecs,
  V extends ViewMap,
  O extends OutputMap,
  HE,
  HR,
  W extends FrontierOption = undefined,
> = {
  readonly id: string;
  readonly generation?: number;
  /** The param codecs. Omit them, or pass `{}`, for a circuit without params. */
  readonly params?: C;
  readonly bindingRetry?: CircuitDeclaration<C, V, O, HE, HR>["bindingRetry"];
  /**
   * Publish reflected input offsets as frontier rows. `true` appends them to each fixed State
   * output with a frontier collection; a frontier stream gets them as part of the unit.
   */
  readonly frontier?: W;
  /** Maximum distinct affected relation keys per unit, including intermediate changes. */
  readonly maxAffectedKeys?: number;
  /** Return a wake request after the unit, or void to clear the deadline. */
  readonly wakeAt?: (unit: Unit<StreamRoute.Params<NoInfer<C>>>) => void | WakeAt;
};

type SingleDefinition<
  C extends StreamRoute.ParamCodecs,
  V extends Views,
  O extends Output,
  HE,
  HR,
  W extends FrontierOption = undefined,
> = Common<C, { output: V }, { output: O }, HE, HR, W> & {
  readonly output: OutputParams<NoInfer<C>, O, ViewsInvalidParams<NoInfer<C>, V>> & O;
  readonly outputs?: OutputsOnCircuit;
  readonly views: WithParameters<
    C,
    NoViews<V, NoInfer<O>> & Fits<V, NoInfer<O>> & ValidInputs<NoInfer<C>, V> & V
  >;
};

type MultiDefinition<
  C extends StreamRoute.ParamCodecs,
  V extends ViewMap,
  O extends OutputMap,
  HE,
  HR,
  W extends FrontierOption = undefined,
> = Common<C, V, O, HE, HR, W> & {
  readonly output?: never;
  readonly outputs: {
    readonly [K in keyof O]: OutputParams<
      NoInfer<C>,
      O[K],
      K extends keyof V ? ViewsInvalidParams<NoInfer<C>, V[K]> : never
    > &
      O[K];
  } & O;
  readonly views: WithParameters<
    C,
    {
      readonly [K in keyof O]: K extends keyof V
        ? NoViews<V[K], NoInfer<O[K]>> &
            Fits<V[K], NoInfer<O[K]>> &
            ValidInputs<NoInfer<C>, V[K]> &
            V[K]
        : never;
    } & { readonly [K in Exclude<keyof V, keyof O>]: never } & V
  >;
};

/**
 * The circuit binding has stored a plan hash that differs from the declared one. Only a new
 * generation rebuilds it, so a retry fails the same way.
 */
export class ViewPlanChanged extends Schema.TaggedError<
  ViewPlanChanged,
  { readonly brand: unique symbol }
>()("ViewPlanChanged", {
  id: Schema.String,
  generation: Schema.Finite,
  /** The encoded binding params, as in the checkpoint. */
  params: Schema.Record(Schema.String, Schema.String),
  stored: Schema.String,
  requested: Schema.String,
}) {
  override get message(): string {
    return `View circuit ${this.id} generation ${this.generation} has a stored plan ${this.stored}, and this deploy declares ${this.requested}. Raise generation to rebuild.`;
  }

  /** A retry fails the same way. */
  get isRetryable(): boolean {
    return false;
  }
}

const rowReference = (...path: string[]): Expression => ({ kind: "reference", scope: "row", path });

const outputExpression = (
  planName: string,
  view: CircuitView,
  collectionKey: string,
  routeBy: readonly string[] | undefined,
): RelationExpression => {
  const { routing } = view;
  const expression = expressionOf(view);

  if (routeBy === undefined) {
    if (routing !== undefined)
      declarationMistake({
        code: "routed-view-mismatch",
        ...issueLocation(planName),
        path: "routing",
        message: "View.routed requires a routed output",
      });

    return { kind: "key", input: expression, key: keyExpression(collectionKey) };
  }

  if (
    routing === undefined ||
    Record.keys(routing.by).length !== routeBy.length ||
    !Array.every(routeBy, (name) => Record.has(routing.by, name))
  )
    return declarationMistake({
      code: "routed-view-mismatch",
      ...issueLocation(planName),
      path: "routing",
      message: `Each routed view must supply route expressions for ${Array.join(routeBy, ", ")}`,
    });

  const routedFields = Record.fromEntries(
    Array.map(Record.toEntries(routing.by), ([name, value]) => [`route:${name}`, value]),
  );

  // Keep the route expressions beside the projected row until the output key is assigned.
  return {
    kind: "key",
    input: { kind: "project", input: expression, fields: { ...routedFields, value: routing.row } },
    key: {
      kind: "variadic",
      operator: "key",
      operands: [
        ...Array.map(routeBy, (name) => rowReference(`route:${name}`)),
        rowReference("value", collectionKey),
      ],
    },
  };
};

interface HashedDeclaration {
  readonly id: string;
}

const circuitPlanHashes = new WeakMap<HashedDeclaration, string>();

/** Internal: the stored plan hash of a circuit declaration. The plan-hash golden test reads it. */
export const planHashOf = (declaration: HashedDeclaration): string | undefined =>
  circuitPlanHashes.get(declaration);

/** Internal: the output that one compiled plan of a circuit writes. */
export interface CircuitPlanTarget {
  /** The output name: a key of `outputs`, or `"output"` for `View.circuit`. */
  readonly route: string;
  /** The output collection the plan's rows go to. */
  readonly collection: string;
  /** The route parameters of a routed output, or `undefined` for a fixed output. */
  readonly routeBy: ReadonlyArray<string> | undefined;
}

/** Internal: one input source of a circuit, a collection of an input State. */
export interface CircuitPlanSource {
  /** The input State's key. */
  readonly state: string;
  readonly collection: string;
}

/**
 * Internal: the compiled operator DAG of a circuit declaration, as plain data. It is a copy:
 * the engine keeps its own objects.
 */
export interface CircuitPlan {
  /** `circuitPlanHash(plans)`, the hash that the stored circuit compares on every unit. */
  readonly hash: string;
  /** Each output plan by name, exactly as hashed. */
  readonly plans: Readonly<Record<string, RelationPlan>>;
  /** The output of each plan, by plan name. */
  readonly targets: Readonly<Record<string, CircuitPlanTarget>>;
  /** Each input source by source id. */
  readonly sources: Readonly<Record<string, CircuitPlanSource>>;
}

/*
 * A reader in another package, such as an architecture extractor, reads the plan under this
 * key: on a declaration, or on `binding.writePath.cleanup`, the declaration's own cleanup
 * function that every binding shares. The property is non-enumerable.
 */
const CircuitPlanKey = Symbol.for("@streamsy/views/internal/CircuitPlan");

// Declarations and their cleanup functions, so this package reads the plan without a cast.
const circuitPlans = new WeakMap<object, CircuitPlan>();

/** Internal: a circuit declaration, or a binding whose write path carries its cleanup. */
export type CircuitPlanHolder =
  | { readonly id: string }
  | { readonly writePath: { readonly cleanup?: unknown } };

/** Internal: the plan of a circuit declaration or binding, or `undefined` for anything else. */
export const circuitPlanOf = (value: CircuitPlanHolder): CircuitPlan | undefined => {
  const own = circuitPlans.get(value);

  if (own !== undefined || !("writePath" in value)) return own;

  const { writePath } = value;

  return Predicate.isObject(writePath) &&
    "cleanup" in writePath &&
    Predicate.isFunction(writePath.cleanup)
    ? circuitPlans.get(writePath.cleanup)
    : undefined;
};

const recordCircuitPlan = (plan: CircuitPlan, ...holders: ReadonlyArray<object>) => {
  for (const holder of holders) {
    circuitPlans.set(holder, plan);
    Object.defineProperty(holder, CircuitPlanKey, { value: plan });
  }
};

/** Same projection binding and generation, independent of the unit's ranges. */
export function namespaceOf(key: ProjectionKey) {
  const params = Record.fromEntries(
    Array.map(Array.sort(Record.keys(key.params), Order.String), (name) => [
      name,
      key.params[name],
    ]),
  );

  // Keep the numeric 1 so existing operator namespaces still resolve.
  const projectionKey = JSON.stringify([key.id, 1, params]);

  return JSON.stringify([projectionKey, key.generation]);
}

/**
 * Create operator tables on a SQL storage owner at host startup, like StateTable.migrate.
 * A memory owner needs none, so it does nothing.
 */
export const migrate: Effect.Effect<void, SqlError.SqlError | StorageFault, StorageOwner> =
  Effect.gen(function* () {
    const { backend } = ownerParts(yield* StorageOwner);

    if (OwnerBackend.$is("Sql")(backend)) yield* migrateBackend(backend.client);
  }).pipe(Effect.withSpan("View.migrate"));

const isUniqueViolation = (
  error: SqlError.SqlError | MemoryEnlistFailure,
): error is SqlError.SqlError =>
  Predicate.isTagged(error, "SqlError") && Predicate.isTagged(error.reason, "UniqueViolation");

/** Another host saved the first unit's plan hash first. A retry loads it and continues. */
const lostFirstUnit = (cause: SqlError.SqlError) =>
  Effect.fail(
    new ProjectionFault({
      phase: "checkpoint",
      reason: new TokenConflict({
        message: "Another host committed the first unit of this circuit",
        cause,
      }),
    }),
  );

const guard = Effect.fn("View.guard")(function* (
  backend: Backend,
  key: ProjectionKey,
  hash: string,
) {
  const namespace = namespaceOf(key);
  const state = backend.circuit(namespace);
  const previous = yield* state.load;

  if (previous === undefined)
    yield* state.save(hash).pipe(Effect.catchIf(isUniqueViolation, lostFirstUnit));
  else if (previous !== hash)
    return yield* new ViewPlanChanged({
      id: key.id,
      generation: key.generation,
      params: key.params,
      stored: previous,
      requested: hash,
    });

  return namespace;
});

/** `StreamBusy` and `EncodeFault` are their own reason, like a storage or transport fault. */
const isPassThrough = Schema.is(Schema.Union([StreamBusy, EncodeFault]));

/** Clear the circuit's rows in the owner's transaction on forget and retire. */
const cleanup = (key: ProjectionKey) =>
  currentBackend.pipe(
    Effect.flatMap((backend) => backend.clear(namespaceOf(key))),
    Effect.mapError(
      (cause) =>
        new ProjectionFault({
          phase: "checkpoint",
          reason: Predicate.isTagged(cause, "MemoryEnlistFault")
            ? new UnsupportedComposition({ message: memoryEnlistMessage, cause })
            : new StorageFault({
                operation: "views.clear",
                message: "Cannot clear circuit state",
                isRetryable: cause.isRetryable,
                cause,
              }),
        }),
    ),
  );

/** Internal: one output of a circuit, as `View.saved` reads it. */
export interface SavedOutput {
  /** A routed output writes one stream per route, so `View.saved` does not read it. */
  readonly routed: boolean;
  /** Each view name, which is an output collection name, and the collection's key. */
  readonly views: ReadonlyArray<{ readonly name: string; readonly key: DeclaredKey }>;
}

/** Internal: the outputs of a circuit declaration, and whether it came from `View.circuit`. */
export interface SavedOutputs {
  readonly single: boolean;
  readonly outputs: Readonly<Record<string, SavedOutput>>;
}

type DeclaredKey = Parameters<typeof keyExpression>[0];

/*
 * Each declaration passes its own cleanup function to Projection.process, which keeps it on the
 * write path that every binding of the declaration shares. The function is the key here, so a
 * binding finds its declaration's outputs without a field on the binding.
 */
const savedOutputsByCleanup = new WeakMap<object, SavedOutputs>();

/** Internal: the outputs of a circuit binding, or `undefined` when the binding is not a circuit. */
export const savedOutputsOf = (binding: {
  readonly writePath: { readonly cleanup?: unknown };
}): SavedOutputs | undefined => {
  const { cleanup: own } = binding.writePath;

  return Predicate.isFunction(own) ? savedOutputsByCleanup.get(own) : undefined;
};

type CircuitStreams<V extends ViewMap, O extends OutputMap> = ReturnType<
  ReturnType<typeof Projection.process<StreamRoute.ParamCodecs, InputsOf<V>, O>>["at"]
>["streams"];

/** The write path of a circuit binding: a `process` in the storage owner's transaction. */
type CircuitPath<V extends ViewMap, O extends OutputMap> = ReturnType<
  ReturnType<typeof Projection.process<StreamRoute.ParamCodecs, InputsOf<V>, O>>["at"]
>["writePath"];

type StreamServices<S> =
  S extends Readonly<Record<string, Streamsy.Address<unknown, infer R>>> ? R : never;

/**
 * The bound circuit that `declaration.at(params)` or `declaration.singleton` returns. `Single`
 * is `true` for a `View.circuit` binding and `false` for a `View.circuitOutputs` binding.
 */
export interface CircuitBinding<
  V extends ViewMap,
  O extends OutputMap,
  FR = never,
  Single extends boolean = false,
> extends ProjectionKey {
  /**
   * Type only, never set: `true` when the binding comes from `View.circuit`. `View.saved` reads
   * it to return the rows of the one output without an output level.
   */
  readonly singleOutput?: Single;
  readonly inputs: { readonly [name: string]: AddressOf<InputsOf<V>[string]> };
  readonly state: undefined;
  // Both carry the same services, so a runner infers the outputs and the frontier stream.
  readonly streams: Readonly<
    Record<string, Streamsy.Address<unknown, StreamServices<CircuitStreams<V, O>> | FR>>
  >;
  /** The frontier stream of `frontier: X`. */
  readonly accepted?: Streamsy.Address<Frontier.Event, StreamServices<CircuitStreams<V, O>> | FR>;
  readonly writePath: CircuitPath<V, O>;
  readonly process: (
    batch: Slices<CircuitBinding<V, O>["inputs"]>,
    unit: Unit,
    encoded?: string,
  ) => Effect.Effect<
    void | WakeAt,
    CircuitError,
    StorageOwner | OutputState<O[keyof O]>["Identifier"]
  >;
}

/**
 * A circuit declaration. A circuit without params has `singleton`, its bound circuit. One with
 * params has `at(params)` and `resolve(params)`.
 */
export type CircuitDeclaration<
  C extends StreamRoute.ParamCodecs,
  V extends ViewMap,
  O extends OutputMap,
  HE = never,
  HR = never,
  FR = never,
  Single extends boolean = false,
> = Declaration<C, CircuitBinding<V, O, FR, Single>, HE, HR>;

/**
 * A group of views is one transactional Projection.process declaration. Its views write the
 * collections of one output State. `View.circuitOutputs` writes several.
 */
export function circuit<
  C extends StreamRoute.ParamCodecs = {},
  const V extends Views = Views,
  O extends Output = Output,
  HE = never,
  HR = never,
  W extends FrontierOption = undefined,
>(
  definition: SingleDefinition<C, V, O, HE, HR, W>,
): CircuitDeclaration<
  C,
  { output: V },
  { output: O },
  HE,
  HR,
  Projection.FrontierServices<W>,
  true
> {
  return declare(definition);
}

/**
 * A circuit with several output States. `outputs` names each output, and `views` has one group of
 * views for each name.
 */
export function circuitOutputs<
  C extends StreamRoute.ParamCodecs = {},
  const V extends ViewMap = ViewMap,
  const O extends OutputMap = OutputMap,
  HE = never,
  HR = never,
  W extends FrontierOption = undefined,
>(
  definition: MultiDefinition<C, V, O, HE, HR, W>,
): CircuitDeclaration<C, V, O, HE, HR, Projection.FrontierServices<W>> {
  return declare(definition);
}

// The public functions check the definition. These overloads restore their result types.
function declare<
  C extends StreamRoute.ParamCodecs,
  V extends Views,
  O extends Output,
  HE,
  HR,
  W extends FrontierOption,
>(
  definition: SingleDefinition<C, V, O, HE, HR, W>,
): CircuitDeclaration<
  C,
  { output: V },
  { output: O },
  HE,
  HR,
  Projection.FrontierServices<W>,
  true
>;

function declare<
  C extends StreamRoute.ParamCodecs,
  V extends ViewMap,
  O extends OutputMap,
  HE,
  HR,
  W extends FrontierOption,
>(
  definition: MultiDefinition<C, V, O, HE, HR, W>,
): CircuitDeclaration<C, V, O, HE, HR, Projection.FrontierServices<W>>;

function declare<C extends StreamRoute.ParamCodecs, HE, HR>(
  definition: Common<C, ViewMap, OutputMap, HE, HR, FrontierOption> &
    (
      | {
          readonly output: Output;
          readonly views: WithParameters<C, Views>;
          readonly outputs?: OutputsOnCircuit;
        }
      | {
          readonly output?: never;
          readonly views: WithParameters<C, ViewMap>;
          readonly outputs: OutputMap;
        }
    ),
): CircuitDeclaration<C, ViewMap, OutputMap, HE, HR, unknown, boolean> {
  const parameterized = Predicate.isFunction(definition.views);
  // SAFETY: an omitted record is the empty record. The public overloads default `C` to `{}`
  // when `params` is omitted, so the circuit is a singleton.
  // oxlint-disable-next-line typescript/no-unsafe-type-assertion -- SAFETY: `C` is `{}` when `params` is omitted.
  const codecs: C = definition.params ?? ({} as C);

  const refs = Record.map(codecs, (_codec, name): AnyExpression => parameterReference(name));
  // SAFETY: each selector has the decoded type of the matching parameter codec.
  // oxlint-disable-next-line typescript/no-unsafe-type-assertion -- Record.map preserves the named keys; their expression types are phantom.
  const params = refs as ParameterExpressions<C>;

  const parameters = parameterized ? Array.sort(Record.keys(codecs), Order.String) : [];

  const { frontier, ...processDefinition } = definition;
  const { output: singleOutput } = definition;
  const routedOutputs = singleOutput === undefined ? definition.outputs : { output: singleOutput };

  // `true` is written by the circuit's own appends. Projection.process writes a frontier stream.
  const frontiers =
    frontier === true
      ? validateFrontier(true, { params: codecs, outputs: routedOutputs })
      : undefined;

  const frontierStream = frontier === true ? undefined : frontier;

  const resolveViews = <V extends Views | ViewMap>(value: WithParameters<C, V>): V =>
    Predicate.isFunction(value) ? value(params) : value;

  const views =
    singleOutput === undefined
      ? resolveViews(definition.views)
      : { output: resolveViews(definition.views) };

  const plans: Record<string, RelationPlan> = {};

  const targets = new Map<
    string,
    {
      readonly route: string;
      readonly collection: string;
      readonly routeBy: readonly string[] | undefined;
    }
  >();

  const sources = new Map<string, { readonly state: Input; readonly collection: string }>();

  const owned = new Set<string>();

  const savedOutputs: Record<string, SavedOutput> = {};

  const checkParams = (state: Input, generationParam?: string, routeBy?: readonly string[]) => {
    for (const name of Record.keys(state.paramCodecs))
      if (name !== generationParam && !routeBy?.includes(name) && !Record.has(codecs, name))
        declarationMistake({
          code: "missing-parameter",
          path: `params.${name}`,
          message: `Missing circuit parameter ${name}, which State ${state.key} needs`,
        });
  };

  // Paths name the definition field the mistake is in.
  const outputPath = (route: string) =>
    singleOutput === undefined ? `outputs.${route}` : "output";

  const viewsPath = (route: string) => (singleOutput === undefined ? `views.${route}` : "views");

  for (const route of Array.sort(Record.keys(routedOutputs), Order.String)) {
    const output = routedOutputs[route];

    if (output === undefined || !Projection.isPerGeneration(output))
      return declarationMistake({
        code: "unwrapped-output",
        path: outputPath(route),
        message: `Circuit output ${route} requires Projection.perGeneration`,
      });

    const { route: state, param, routeBy } = Projection.generationBinding(output);
    checkParams(state, param, routeBy);

    if (owned.has(state.key))
      declarationMistake({
        code: "duplicate-output-state",
        path: outputPath(route),
        message: `Duplicate output State class ${state.key}`,
      });
    owned.add(state.key);
    const relations = views[route];
    const frontierCollection = frontiers?.get(route);

    if (relations === undefined)
      return declarationMistake({
        code: "missing-output-view",
        path: viewsPath(route),
        message: `Missing views for output ${route}`,
      });

    for (const collection of Record.keys(state.collections))
      if (collection !== frontierCollection && !Record.has(relations, collection))
        declarationMistake({
          code: "missing-output-view",
          path: `${viewsPath(route)}.${collection}`,
          message: `Missing view for output collection ${state.key}/${collection}`,
        });

    savedOutputs[route] = {
      routed: routeBy !== undefined,
      views: Array.flatMap(Array.sort(Record.keys(relations), Order.String), (name: string) => {
        const collection = state.collections[name];

        return collection === undefined ? [] : [{ name, key: collection.key }];
      }),
    };

    for (const name of Array.sort(Record.keys(relations), Order.String)) {
      if (name === frontierCollection)
        declarationMistake({
          code: "frontier-collection-target",
          path: `${viewsPath(route)}.${name}`,
          message: `A view cannot target frontier collection ${state.key}/${name}`,
        });

      const relation = relations[name];

      if (relation === undefined)
        return declarationMistake({
          code: "missing-output-view",
          path: `${viewsPath(route)}.${name}`,
          message: `Missing view ${name}`,
        });
      const collection = state.collections[name];

      if (!Record.has(state.collections, name) || collection === undefined)
        return declarationMistake({
          code: "unknown-output-collection",
          path: `${viewsPath(route)}.${name}`,
          message: `Unknown output collection ${state.key}/${name}`,
        });

      const planName = JSON.stringify([route, name]);
      const expression = outputExpression(planName, relation, collection.key, routeBy);
      const plan = compilePlan(planName, expression, parameters);
      plans[planName] = orderPlanFields(
        routeBy === undefined ? plan : { ...plan, routeArity: routeBy.length },
      );
      targets.set(planName, { route, collection: name, routeBy });

      for (const [id, input] of inputsOf(relation)) sources.set(id, input);
    }
  }

  if (owned.size === 0)
    declarationMistake({
      code: "no-output",
      path: "outputs",
      message: "A circuit needs an output State class",
    });

  for (const route of Record.keys(views))
    if (!Record.has(routedOutputs, route))
      declarationMistake({
        code: "unknown-output",
        path: `views.${route}`,
        message: `Unknown circuit output ${route}`,
      });

  const inputs: Record<string, Input> = {};

  for (const { state } of sources.values()) inputs[state.key] = state;

  for (const state of Record.values(inputs)) checkParams(state);

  const relationSources =
    frontiers === undefined
      ? sources
      : new Map(
          Array.filter(
            [...sources],
            ([, { state, collection }]) => !isFrontierCollection(state.collections[collection]),
          ),
        );

  const engine = Effect.runSync(makeEngine(plans, true, definition.maxAffectedKeys));
  const hash = circuitPlanHash(plans);
  // This declaration's own cleanup, so `savedOutputsOf` can find its outputs from a binding.
  // oxlint-disable-next-line unicorn/consistent-function-scoping -- Each declaration needs its own function: it is the key of its outputs.
  const declaredCleanup = (key: ProjectionKey) => cleanup(key);
  savedOutputsByCleanup.set(declaredCleanup, {
    single: singleOutput !== undefined,
    outputs: savedOutputs,
  });

  type ProjectionRoutes = Parameters<
    typeof Projection.process<C, Record<string, Input>, OutputMap>
  >[0];

  // SAFETY: route parameters were checked by the public overloads and the runtime walk.
  // oxlint-disable-next-line typescript/no-unsafe-type-assertion -- Restore the checked input map at the Projection boundary.
  const checkedInputs = inputs as ProjectionRoutes["inputs"];
  // SAFETY: route parameters were checked by the public overloads and the runtime walk.
  // oxlint-disable-next-line typescript/no-unsafe-type-assertion -- Restore the checked output map at the Projection boundary.
  const checkedOutputs = routedOutputs as ProjectionRoutes["outputs"];
  // SAFETY: the public overloads checked the frontier stream's params and add its services to
  // the binding; Projection.process validates the stream at build and writes it in each unit.
  // oxlint-disable-next-line typescript/no-unsafe-type-assertion -- The inner declaration does not carry the stream's services; CircuitBinding does.
  const checkedFrontier = frontierStream as undefined;

  const declaration = Projection.process<
    C,
    Record<string, Input>,
    OutputMap,
    CircuitError,
    StorageOwner | Input["Identifier"],
    void,
    never,
    never,
    StorageOwner,
    undefined,
    HE,
    HR,
    void | WakeAt
  >({
    ...processDefinition,
    frontier: checkedFrontier,
    inputs: checkedInputs,
    outputs: checkedOutputs,
    transaction: true,
    cleanup: declaredCleanup,
    process: (batch, unit, { outputs }) =>
      Effect.gen(function* () {
        const backend = yield* currentBackend;

        // Unit params are decoded. Re-encode through the declaration to obtain the
        // exact checkpoint identity, including transformed parameter codecs. Source
        // validation still runs before encoding or reading/writing the plan hash.
        const prepareNamespace = Effect.gen(function* () {
          const boundParams: Record<string, string> = {};

          for (const [name, codec] of Record.toEntries(codecs))
            boundParams[name] = yield* Schema.encodeEffect(codec)(unit.params[name]);

          return yield* guard(
            backend,
            {
              id: unit.projectionId,
              generation: unit.generation,
              params: boundParams,
            },
            hash,
          );
        });

        const { namespace, changes } = yield* normalizeUnit(
          engine,
          backend,
          prepareNamespace,
          relationSources,
          batch,
        );

        const changesOut = yield* engine.process(backend, namespace, changes, unit.params);

        type HandlerOutput = (typeof outputs)[string];

        type Address = Exclude<HandlerOutput, { readonly open: unknown }>;

        const entriesByStream = new Map<
          string,
          {
            readonly route: string;
            readonly address: Address;
            readonly entries: DurableState.Entry<Input["collections"]>[];
          }
        >();

        const opened = new Map<string, Address>();

        for (const change of changesOut) {
          const target = targets.get(change.view);
          const plan = plans[change.view];

          if (target === undefined || plan === undefined)
            throw new Error(`Missing output for view ${change.view}`);
          const { collection, route, routeBy } = target;
          const output = outputs[route];
          let key = String(change.key);
          let value = change.kind === "upsert" ? change.value : undefined;
          let address: Address;

          if (output === undefined) throw new Error(`Missing circuit output ${route}`);

          if ("open" in output) {
            if (routeBy === undefined || !Array.isArray<typeof change.key>(change.key))
              throw new Error(`Missing route key for view ${change.view}`);

            const parts = change.key.slice(0, plan.routeArity);
            key = String(change.key[routeBy.length]);
            const identity = encodeRowKey([route, ...parts]);
            const known = opened.get(identity);

            if (known === undefined) {
              const values = Record.fromEntries(Array.zip(routeBy, parts));
              address = yield* output.open(values).pipe(
                Effect.catchReason("ProjectionFault", "InvalidStreamParams", (reason) =>
                  Effect.fail(
                    dataFault({ view: change.view, node: plan.output })(
                      key,
                      new UnroutableRow({
                        message: `Cannot route row ${key}. ${reason.message}`,
                      }),
                    ),
                  ),
                ),
              );
              opened.set(identity, address);
            } else address = known;

            if (value !== undefined) {
              const row = value.value;

              if (row === undefined || !isJsonObject(row))
                return yield* dataFault({ view: change.view, node: plan.output })(
                  key,
                  new TypeMismatch({ message: "row projection must produce a JSON object" }),
                );
              value = row;
            }
          } else address = output;

          const entry =
            value === undefined
              ? DurableState.remove(collection, key)
              : DurableState.upsert(collection, value);

          const pending = entriesByStream.get(address.id);

          if (pending === undefined)
            entriesByStream.set(address.id, { route, address, entries: [entry] });
          else pending.entries.push(entry);
        }

        if (frontiers !== undefined) {
          const addresses = Record.map(inputs, (state) => bindDeclaration(state, unit.params));
          const rows = unitFrontiers(addresses, unit, batch);

          if (rows.length > 0) {
            for (const [route, collection] of frontiers) {
              const address = outputs[route];

              if (address === undefined || "open" in address)
                throw new Error(`Missing fixed circuit output ${route}`);

              let pending = entriesByStream.get(address.id);

              if (pending === undefined) {
                pending = { route, address, entries: [] };
                entriesByStream.set(address.id, pending);
              }

              for (const row of rows) pending.entries.push(DurableState.upsert(collection, row));
            }
          }
        }

        // Keep declaration order for fixed outputs and group each routed stream once.
        const ordered = Array.groupBy(
          Array.fromIterable(entriesByStream.values()),
          ({ route }) => route,
        );

        for (const { address: output, entries } of Array.flatMap(
          Record.keys(outputs),
          (route) => ordered[route] ?? [],
        )) {
          if (!Array.isReadonlyArrayNonEmpty(entries)) continue;

          const service: Effect.Effect<
            Effect.Success<typeof output.stream>,
            never,
            Input["Identifier"]
          > = output.stream;

          const { wire } = yield* service;
          // Every change of the unit shares its idempotency key as txid.
          const events = DurableState.changes(output, entries, { txid: unit.idempotencyKey });

          yield* Streams.append(output, events).pipe(
            Effect.provideService(StreamsWriter, wire),
            Effect.mapError(
              (cause) =>
                new ProjectionFault({
                  phase: "handler",
                  reason:
                    isStreamsFault(cause) || isPassThrough(cause)
                      ? cause
                      : new OutputRejected({
                          message: `Cannot append circuit output ${output.id}`,
                          cause,
                        }),
                }),
            ),
          );
        }

        return definition.wakeAt?.(unit);
      }).pipe(circuitErrors),
  });

  circuitPlanHashes.set(declaration, hash);
  recordCircuitPlan(
    {
      hash,
      // A deep copy, so a reader cannot change the plans the engine runs.
      plans: structuredClone(plans),
      targets: Record.fromEntries(
        Array.map([...targets], ([name, { route, collection, routeBy }]) => [
          name,
          { route, collection, routeBy: routeBy === undefined ? undefined : [...routeBy] },
        ]),
      ),
      sources: Record.fromEntries(
        Array.map([...sources], ([id, { state, collection }]) => [
          id,
          { state: state.key, collection },
        ]),
      ),
    },
    declaration,
    declaredCleanup,
  );

  return declaration;
}
