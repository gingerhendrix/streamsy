/* oxlint-disable effecttsgo/any-unknown-in-error-context, anti-slop/no-unknown-parameters -- This internal binding implementation erases the handler and prepared-value types already checked by the constructor overloads. */
/* oxlint-disable typescript/no-explicit-any, anti-slop/no-unsafe-dictionary-type, typescript/no-unsafe-type-assertion, anti-slop/require-safety-comment-for-type-assertion -- Declarations are the checked bridge between stream declarations and their mapped projection inputs; each assertion is documented at its use. */
import { Array, Option, Record, Schema, type Effect, type Schedule } from "effect";
import { InvalidStreamParams, type OwnerId, type Streamsy } from "@streamsy/core";
import {
  bindDeclaration,
  resolveParams,
  throwInvalidStreamParams,
  type Bindable,
  type OwnedEach,
} from "@streamsy/core/internal";
import type { StreamRoute } from "@streamsy/core/protocol";
import { resolveOutputs, type RoutedMap, type Services } from "./outputs.ts";
import {
  FrontierOutputs,
  rejectAccepted,
  validateFrontier,
  type FrontierOutput,
} from "./frontier.ts";
import type { WakeAt } from "./wake-at.ts";
import type { Accumulated, Emitted, Folded, Kind, WritePath } from "./write/model.ts";
import { writePath } from "./write/path.ts";
import type { Executable } from "./executable.ts";
import type { RunnerFailure } from "./registry.ts";
import type { ProjectionFault } from "./fault.ts";
import type { CheckpointStore, ProjectionKey } from "./checkpoint-store.ts";
import type { StorageOwner } from "@streamsy/core";
import type { InputMap, OnOffsetGone, Slices } from "./batch.ts";
import { bindState, type StateDefinition, type BoundState } from "./state.ts";
import { adapt } from "./step.ts";
import { withParams, type Unit } from "./unit.ts";
import {
  GenerationOutputs,
  generationBinding,
  isPerGeneration,
  validateGenerationParam,
  type DeclaredParams,
  type GenerationOutputBindings,
  type PerGeneration,
} from "./per-generation.ts";
import { RoutedOutputs, type RoutedHandle, type RoutedOutputBindings } from "./routed-outputs.ts";

/**
 * A stream declaration. It is bound with the projection params through `address(params)`, which
 * ignores them on a singleton stream.
 */
export type StreamDeclaration = Omit<StreamRoute.StreamRoute<any, any>, "address"> &
  Streamsy.Any &
  Bindable<any, Streamsy.Address<any, any>>;

/** A stream declaration, or a fixed address that binding does not change. */
export type Input = StreamDeclaration | Streamsy.Address<any, any>;

export type Inputs = Readonly<Record<string, Input>>;

/** The value a declaration binds to: its `singleton`, or the result of `at` or `address`. */
export type BoundOf<D> = D extends { readonly singleton: infer B }
  ? B
  : D extends { readonly at: (...args: any) => infer B }
    ? B
    : D extends { readonly address: (...args: any) => infer B }
      ? B
      : never;

export type AddressOf<X> =
  X extends PerGeneration<infer D, string, string>
    ? BoundOf<D>
    : X extends StreamDeclaration
      ? BoundOf<X>
      : X extends Streamsy.Address<any, any>
        ? X
        : never;

export type Addresses<I extends RoutedMap> = { readonly [K in keyof I]: AddressOf<I[K]> };

type HandlerOutput<X> =
  X extends PerGeneration<infer D, string, infer By>
    ? [By] extends [never]
      ? AddressOf<X>
      : string extends By
        ? AddressOf<X> | RoutedHandle<AddressOf<X>, DecodedParams, D["Identifier"]>
        : RoutedHandle<
            AddressOf<X>,
            Pick<DeclaredParams<D>, By & keyof DeclaredParams<D>>,
            D["Identifier"]
          >
    : AddressOf<X>;

export type HandlerOutputs<O extends RoutedMap> = {
  readonly [K in keyof O]: HandlerOutput<O[K]>;
};

type Invalid<C extends StreamRoute.ParamCodecs, P> = {
  readonly [Name in keyof P]: Name extends keyof StreamRoute.Params<C>
    ? P[Name] extends StreamRoute.Params<C>[Name]
      ? StreamRoute.Params<C>[Name] extends P[Name]
        ? never
        : Name
      : Name
    : Name;
}[keyof P];

type InvalidInput<C extends StreamRoute.ParamCodecs, X> = X extends StreamDeclaration
  ? Invalid<C, DeclaredParams<X>>
  : never;

/** Every declaration's params must be projection params with the same type. */
export type Within<C extends StreamRoute.ParamCodecs, I extends Inputs> = {
  readonly [K in keyof I]: InvalidInput<C, I[K]> extends never ? I[K] : never;
};

export type OneWithin<C extends StreamRoute.ParamCodecs, X> =
  InvalidInput<C, X> extends never ? X : never;

type InvalidOutput<C extends StreamRoute.ParamCodecs, X> =
  X extends PerGeneration<infer D, infer N, infer By>
    ? Extract<N | By, keyof C> | Invalid<C, Omit<DeclaredParams<D>, N | By>>
    : InvalidInput<C, X>;

export type OneOutputWithin<C extends StreamRoute.ParamCodecs, X> =
  InvalidOutput<C, X> extends never ? X : never;

export type OutputsWithin<C extends StreamRoute.ParamCodecs, D extends RoutedMap> = {
  readonly [K in keyof D]: OneOutputWithin<C, D[K]>;
};

/** Internal access to the same binding at a chosen generation. */
const BindGeneration = Symbol.for("@streamsy/projection/internal/BindGeneration");

/**
 * True when a param codec record names no parameter: the declaration is a singleton. The type
 * reads the record's keys and the run time reads its entries, so a record typed wider than its
 * value, such as `const codecs: StreamRoute.ParamCodecs = {}`, gives `false` here but a singleton
 * at run time. `declare` gives such a singleton `at` and `resolve` too, so the typed members work.
 */
export type IsSingletonParams<Codecs> = [keyof Codecs] extends [never] ? true : false;

/**
 * The binding members of a declaration. A declaration without params has `singleton`, its bound
 * value. A declaration with params has `at(params)` and `resolve(params)`.
 *
 * At run time a declaration whose codec record is empty also has non-enumerable `at` and
 * `resolve`. They ignore their argument and give the `singleton` value, so a record typed wider
 * than its value, such as `const codecs: StreamRoute.ParamCodecs = {}`, still binds through the
 * `at` its type has. A record typed narrower than its value, such as `const codecs: {} = { id }`,
 * has the `singleton` type but only `at` and `resolve` at run time.
 */
export type DeclarationBindings<Codecs extends StreamRoute.ParamCodecs, Bound> =
  IsSingletonParams<Codecs> extends true
    ? {
        /** The bound value of this declaration without params. One cached object. */
        readonly singleton: Bound;
      }
    : {
        /**
         * Bind the params. Throws a `RangeError` when a param does not encode or cannot form an
         * input or output stream id; its `cause` is the `InvalidStreamParams`. Use `resolve` for
         * request values.
         */
        readonly at: (params: StreamRoute.Params<Codecs>) => Bound;
        /** Bind the params, or fail with `InvalidStreamParams`. Never throws. */
        readonly resolve: (
          params: StreamRoute.Params<Codecs>,
        ) => Effect.Effect<Bound, InvalidStreamParams>;
      };

/** The members of a declaration other than its binding. */
export interface DeclarationCore<Codecs extends StreamRoute.ParamCodecs, HE = never, HR = never> {
  /** Retry timing and budget for a failed binding under `Projection.attach`. */
  readonly bindingRetry?: BindingRetry<StreamRoute.Params<Codecs>, HE, HR> | undefined;
  readonly id: string;
  readonly generation: number;
  readonly params: Codecs;
  /** The declared inputs, before binding. */
  readonly inputs: Inputs;
  /** Tries declaration inputs in order. Shared inputs return only their declared subset. */
  readonly parse: (id: string) => Option.Option<Partial<StreamRoute.Params<Codecs>>>;
}

/**
 * Inert: `singleton`, or `at(params)` for a declaration with params, gives the bound value that
 * runners take.
 */
export type Declaration<
  Codecs extends StreamRoute.ParamCodecs,
  Bound,
  HE = never,
  HR = never,
> = DeclarationCore<Codecs, HE, HR> & DeclarationBindings<Codecs, Bound>;

/** A declared output and the effect that gives its stream service. */
export interface DeclaredOutput {
  readonly name: string;
  /** The output service is in the attach layer's requirements through its declaration. */
  readonly stream: Effect.Effect<{ readonly owner: OwnerId }>;
}

/** What `Projection.attach` reads from a declaration at layer build, before any binding. */
export interface Declared {
  /** The write path of every binding. */
  readonly writePath: WritePath<any>;
  /** Outputs that must share the transaction's storage owner, with `transaction: true`. */
  readonly ownedOutputs: ReadonlyArray<DeclaredOutput>;
}

const DeclaredKey = Symbol.for("@streamsy/projection/internal/Declared");

/** The write path and owned outputs that `declare` recorded, if it built this declaration. */
export const declaredOf = (declaration: { readonly id: string }): Declared | undefined =>
  DeclaredKey in declaration ? (declaration[DeclaredKey] as Declared) : undefined;

/** The stream service of a declared output, a stream class, an address or a per-generation route. */
export const outputService = (output: any): DeclaredOutput["stream"] =>
  // A stream class is the Context key of its service; an address carries its service effect.
  // The requirement is erased: the output's service is already in the binding's requirements.
  (isPerGeneration(output)
    ? generationBinding(output).route
    : isDeclaration(output)
      ? output
      : output.stream) as DeclaredOutput["stream"];

export const bindAtGeneration = <C extends StreamRoute.ParamCodecs, Bound>(
  declaration: Pick<DeclarationCore<C>, "params"> & {
    readonly [BindGeneration]?: (params: StreamRoute.Params<C>, generation: number) => Bound;
  },
  params: StreamRoute.Params<C>,
  generation: number,
): Bound | undefined => declaration[BindGeneration]?.(params, generation);

/** The services of a frontier stream. `frontier: true` and no frontier need none. */
export type FrontierServices<W> = W extends FrontierOutput ? Services<{ frontier: W }> : never;

/** A frontier stream adds an output batch, so the write path sees an output-writing result. */
export type FrontierResult<Result, W> = W extends FrontierOutput
  ? Result extends Folded<infer A>
    ? Accumulated<A, {}>
    : Result extends WakeAt
      ? Emitted<{}> & Pick<WakeAt, "wakeAt">
      : Emitted<{}>
  : Result;

/** Binding retry timing and budget, shared by both attach hosts. */
export interface BindingRetry<Params, E = never, R = never> {
  /**
   * Timing only: defaults to 1 s doubling to 1 hour. A fresh schedule replays the
   * failure count; input- or elapsed-time-dependent schedules are unsupported.
   * A schedule that ends exhausts the binding.
   */
  readonly schedule?: Schedule.Schedule<unknown>;
  /** Failed runs before stopping. Default: unlimited. */
  readonly maxAttempts?: number;
  /**
   * Runs at least once before exhaustion stops the binding; dedupe with unit.idempotencyKey.
   * Skipped and logged when no unit formed. Hook failures are logged and the binding
   * stops anyway. Non-retryable faults stop without calling the hook.
   */
  readonly onExhausted?: (unit: Unit<Params>, failure: RunnerFailure) => Effect.Effect<void, E, R>;
}

export interface Common<
  C extends StreamRoute.ParamCodecs,
  I extends Inputs,
  W = undefined,
  HE = never,
  HR = never,
> {
  /** Retry timing and budget for a failed binding under `Projection.attach`. */
  readonly bindingRetry?: BindingRetry<StreamRoute.Params<NoInfer<C>>, HE, HR>;
  readonly id: string;
  readonly generation?: number;
  /** The param codecs. Omit them, or pass `{}`, for a declaration without params. */
  readonly params?: C;
  readonly inputs: I & Within<C, I>;
  /**
   * What to do when a trim or a compact removed messages that this input has not read. A
   * compact of a State stream does that too, and an input on one keeps the default.
   *
   * - `"fail"`, the default: the binding stops with `ProjectionFault` and reason
   *   `HistoryUnavailable`. It keeps its checkpoint.
   * - `"restart"`: the binding reads the input from `"-1"` again. The unit has `from: "-1"` in the
   *   slice and in `unit.ranges`, and the messages that are left, which can be none. The state
   *   stays, and messages that the binding already read can come again.
   */
  readonly onOffsetGone?: { readonly [Name in keyof NoInfer<I>]?: OnOffsetGone };
  /**
   * Publish the input offsets each unit accepted as frontier rows. `true` appends them to each
   * fixed State output with a frontier collection; a frontier stream gets them as part of the
   * unit. `true` is only allowed on the emit kinds.
   */
  readonly frontier?: W & OneOutputWithin<C, W>;
}

/** Decoded params, keyed by name. */
export type DecodedParams = Readonly<Record<string, unknown>>;

/** A stream declaration, with or without params, as opposed to a fixed address. */
export const isDeclaration = (input: Input): input is StreamDeclaration => "template" in input;

const encodeParams = <C extends StreamRoute.ParamCodecs>(
  id: string,
  codecs: C,
  params: StreamRoute.Params<C>,
): Record<string, string> => {
  const values: Readonly<Record<string, unknown>> = params;

  return Record.fromEntries(
    Array.map(Record.toEntries(codecs), ([name, codec]) => {
      const encoded = Schema.encodeOption(codec)(values[name]);

      if (Option.isNone(encoded))
        return throwInvalidStreamParams(
          new InvalidStreamParams({
            stream: id,
            parameter: name,
            message: `Cannot encode projection ${id} parameter ${name}`,
          }),
        );

      return [name, encoded.value];
    }),
  );
};

export const addressesOf = <I extends Inputs>(inputs: I, params: DecodedParams): Addresses<I> => {
  const built: unknown = Record.fromEntries(
    Array.map(Record.toEntries(inputs), ([name, input]) => [
      name,
      isDeclaration(input) ? bindDeclaration(input, params) : input,
    ]),
  );

  // Each entry is resolved under its own key, so the record has the mapped shape.
  return built as Addresses<I>;
};

/**
 * Add `singleton` to a declaration without params. It binds on first read, so a binding that
 * throws still throws where the value is used, and then returns the same object every time.
 */
const withSingleton = <T extends object, Bound>(
  target: T,
  bind: () => Bound,
): T & { readonly singleton: Bound } => {
  let cached: { readonly value: Bound } | undefined;

  return Object.defineProperty(target, "singleton", {
    enumerable: true,
    get: () => (cached ??= { value: bind() }).value,
  }) as T & { readonly singleton: Bound };
};

/**
 * Add non-enumerable `at` and `resolve` to a singleton. Both ignore their argument and give the
 * `singleton` value. A codec record typed wider than its value, such as one annotated
 * `StreamRoute.ParamCodecs`, gives a declaration whose type has `at` but whose empty record makes
 * it a singleton at run time. Non-enumerable, so spreads and key lists see only `singleton`, and
 * every discriminator still tests `"singleton" in x` first.
 */
const withSingletonBindings = <T extends { readonly singleton: unknown }>(target: T): T =>
  Object.defineProperties(target, {
    at: { value: () => target.singleton },
    resolve: { value: () => resolveParams(() => target.singleton) },
  });

export const declare = <C extends StreamRoute.ParamCodecs, Bound, HE = never, HR = never>(
  definition: {
    readonly id: string;
    readonly generation?: number;
    readonly params?: C | undefined;
    readonly inputs: Inputs;
    readonly bindingRetry?: BindingRetry<StreamRoute.Params<C>, HE, HR>;
  },
  bind: (key: {
    readonly id: string;
    readonly generation: number;
    readonly params: Record<string, string>;
    readonly decoded: StreamRoute.Params<C>;
  }) => Bound,
  declared?: Declared,
): Declaration<C, Bound, HE, HR> => {
  // A JavaScript or unchecked caller can still pass the 0.17 field name.
  if ("retry" in definition && definition.retry !== undefined)
    throw new RangeError(`Projection ${definition.id}: retry was renamed to bindingRetry.`);

  const generation = definition.generation ?? 1;
  // An omitted record is the empty record: the declaration is a singleton.
  const codecs = definition.params ?? ({} as C);

  const atGeneration = (params: StreamRoute.Params<C>, selected: number) =>
    bind({
      id: definition.id,
      generation: selected,
      params: encodeParams(definition.id, codecs, params),
      decoded: params,
    });

  const core: DeclarationCore<C, HE, HR> = {
    bindingRetry: definition.bindingRetry,
    id: definition.id,
    generation,
    params: codecs,
    inputs: definition.inputs,
    parse: (id) => {
      for (const input of Record.values<string, Input>(definition.inputs)) {
        if (!isDeclaration(input)) continue;
        const parsed = input.parse(id);

        if (Option.isSome(parsed)) return Option.some(parsed.value);
      }

      return Option.none();
    },
  };

  // The codec record decides, as `DeclarationBindings` does from the same record: `singleton`
  // when it names no param, `at` and `resolve` otherwise. An empty record decodes to `{}`.
  const declaration: Declaration<C, Bound, HE, HR> = Record.isEmptyRecord(codecs)
    ? (withSingletonBindings(
        withSingleton(core, () => atGeneration({} as StreamRoute.Params<C>, generation)),
      ) as any)
    : (Object.assign(core, {
        at: (params: StreamRoute.Params<C>) => atGeneration(params, generation),
        resolve: (params: StreamRoute.Params<C>) =>
          resolveParams(() => atGeneration(params, generation)),
      }) as any);

  if (declared !== undefined) Object.defineProperty(declaration, DeclaredKey, { value: declared });

  return Object.defineProperty(declaration, BindGeneration, { value: atGeneration });
};

/** The `transaction` option of every constructor. */
export interface TransactionOption<T, CR = never> {
  /**
   * Land each unit in the storage owner's transaction, with the checkpoint. Only `true` is
   * accepted, so a host cannot switch the write path. The binding then requires `StorageOwner`.
   * Without it, it requires `CheckpointStore` and the constructor decides how a unit lands.
   *
   * A handler's SQL statements join the transaction when they use the storage owner's
   * SqlClient. On the same client the unit joins an outer transaction without a savepoint.
   * With two boundaries over one client, only the outer boundary's hooks and `committed`
   * subscribers see the commit. On another SQL client the unit opens its own transaction: it
   * commits first and survives an outer rollback. Use one client per database for nested work.
   * With two clients on one database, SQLite can wait until it reports a busy lock, and Postgres
   * or MySQL can wait for a row lock that the outer transaction holds. Durable Object clients
   * share the driver's transaction, so a second client joins the first. Using a second
   * object's storage on one fiber is unsupported.
   */
  readonly transaction?: T;
  /**
   * Clean up binding state in the owner's transaction on `forget` and `retire`. Only with
   * `transaction: true`. Its services join the binding's requirements.
   */
  readonly cleanup?: [T] extends [true]
    ? (key: ProjectionKey) => Effect.Effect<void, ProjectionFault, CR>
    : undefined;
}

/**
 * The services of a write path: the storage owner in a transaction, a checkpoint store otherwise.
 * In a transaction it also requires `Owned`, the `Streamsy.Owned` markers of the outputs.
 */
export type WriteRequirements<T, CR = never, Owned = never> = [T] extends [true]
  ? StorageOwner | CR | Owned
  : CheckpointStore;

/**
 * The `Streamsy.Owned` markers that a transactional unit requires: one for each output stream,
 * routed outputs included, and one for the frontier stream. A local storage layer gives them.
 */
export type OwnedOutputs<O extends RoutedMap, W = undefined> = OwnedEach<
  Services<O> | FrontierServices<W>
>;

/** The bound value of a running declaration. */
export type RunningBound<I extends Inputs, E, R, Result, Q, S = never, OR = never> = Omit<
  Executable<Addresses<I>, E | ProjectionFault, R, Q, Result, S, OR>,
  "process" | "prepare" | "state"
> & {
  readonly state: [S] extends [never] ? undefined : BoundState<S>;
  readonly process: (
    batch: Slices<Addresses<I>>,
    unit: Unit,
    encoded?: string,
  ) => Effect.Effect<Result, E | ProjectionFault, R>;
};

export type RunningDeclaration<
  C extends StreamRoute.ParamCodecs,
  I extends Inputs,
  E,
  R,
  Result,
  Q,
  S = never,
  OR = never,
  HE = never,
  HR = never,
> = Declaration<C, RunningBound<I, E, R, Result, Q, S, OR>, HE, HR>;

export type StatefulDeclaration<
  C extends StreamRoute.ParamCodecs,
  I extends Inputs,
  A,
  E,
  R,
  Result,
  Q,
  OR = never,
  HE = never,
  HR = never,
> = RunningDeclaration<C, I, E, R, Result, Q, A, OR, HE, HR>;

export type OutputDeclaration<
  C extends StreamRoute.ParamCodecs,
  I extends Inputs,
  O extends RoutedMap,
  E,
  R,
  Result,
  Q,
  A = never,
  OR = never,
  HE = never,
  HR = never,
> = Declaration<C, OutputBound<I, O, E, R, Result, Q, A, OR>, HE, HR>;

/** The bound value of a declaration with outputs: a running binding plus its output streams. */
export type OutputBound<
  I extends Inputs,
  O extends RoutedMap,
  E,
  R,
  Result,
  Q,
  A = never,
  OR = never,
> = RunningBound<I, E, R, Result, Q, A, Services<O> | OR> & {
  readonly streams: Readonly<Record<string, Streamsy.Address<unknown, Services<O> | OR>>>;
};

export type AccumulatingDeclaration<
  C extends StreamRoute.ParamCodecs,
  I extends Inputs,
  O extends RoutedMap,
  A,
  E,
  R,
  Q,
  OR = never,
  HE = never,
  HR = never,
> = OutputDeclaration<C, I, O, E, R, Accumulated<A, O>, Q, A, OR, HE, HR>;

/** @internal Reject legacy definitions passed from JavaScript or unchecked TypeScript. */
// oxlint-disable-next-line anti-slop/no-object-parameters -- The guard inspects an extra property on differently typed constructor arguments.
export const rejectProjectionVersion = (id: string, definition: object): void => {
  if (!("version" in definition) || definition.version === undefined) return;

  const advice =
    definition.version === 1
      ? "Remove version: 1 from the declaration."
      : "Raise generation above every generation the projection has used.";

  throw new RangeError(`Projection ${id}: version was removed. ${advice}`);
};

/**
 * @internal Check the write path options of a definition passed from JavaScript or unchecked
 * TypeScript, and answer whether it lands in the storage owner's transaction.
 */
// oxlint-disable-next-line anti-slop/no-object-parameters -- The guard inspects removed and typed properties on differently typed constructor arguments.
const rejectWritePathOptions = (definition: BuildDefinition): boolean => {
  const id = definition.id;

  if ("commit" in definition && definition.commit !== undefined)
    throw new RangeError(
      `Projection ${id}: commit was removed. Use transaction: true, or delete the field.`,
    );

  // Typed `true`, but a JavaScript caller can pass any value.
  const requested: unknown = definition.transaction;

  if (requested !== undefined && requested !== true)
    throw new RangeError(`Projection ${id}: transaction accepts only true.`);

  const transaction = definition.transaction === true;

  if (definition.cleanup !== undefined && !transaction)
    throw new RangeError(`Projection ${id}: cleanup requires transaction: true.`);

  if (definition.prepare !== undefined && !transaction)
    throw new RangeError(`Projection ${id}: prepare requires transaction: true.`);

  return transaction;
};

/** Public constructors check all mapped types before this shared binding boundary. */
export interface BuildDefinition extends Omit<
  Common<StreamRoute.ParamCodecs, Inputs, FrontierOutput | true | undefined, any, any>,
  "frontier"
> {
  readonly frontier?: true | FrontierOutput | undefined;
  readonly transaction?: true | undefined;
  readonly cleanup?:
    | ((key: ProjectionKey) => Effect.Effect<void, ProjectionFault, any>)
    | undefined;
  readonly state?: StateDefinition<any, any, any>;
  readonly outputs?: RoutedMap;
  readonly fold?: (...args: any[]) => any;
  readonly process?: (...args: any[]) => any;
  readonly emit?: (...args: any[]) => any;
  readonly mapAccum?: (...args: any[]) => any;
  readonly mapAccumBatch?: (...args: any[]) => any;
  readonly prepare?: (...args: any[]) => Effect.Effect<any, any, any>;
}

/** Check the names and values that JavaScript or unchecked TypeScript can pass. */
const checkOnOffsetGone = ({ id, inputs, onOffsetGone = {} }: BuildDefinition) => {
  for (const [name, value] of Record.toEntries<string, unknown>(onOffsetGone)) {
    if (!Record.has(inputs, name))
      throw new RangeError(`Projection ${id}: onOffsetGone names ${name}, which is not an input.`);

    if (value !== undefined && value !== "fail" && value !== "restart")
      throw new RangeError(`Projection ${id}: onOffsetGone accepts only "fail" or "restart".`);
  }
};

interface Built extends GenerationOutputBindings, RoutedOutputBindings<Streamsy.Any["Identifier"]> {
  readonly id: string;
  readonly generation: number;
  readonly params: Record<string, string>;
  readonly inputs: Addresses<Inputs>;
  readonly onOffsetGone?: Readonly<Record<string, OnOffsetGone | undefined>> | undefined;
  readonly state: BoundState<any> | undefined;
  readonly streams: Addresses<Inputs>;
  readonly accepted: Streamsy.Address<any, any> | undefined;
  readonly writePath: WritePath<any>;
  readonly prepare:
    | ((batch: Slices<InputMap>, unit: Unit) => Effect.Effect<any, any, any>)
    | undefined;
  readonly process: (
    batch: Slices<InputMap>,
    unit: Unit,
    encoded?: string,
    prepared?: unknown,
    attempt?: number,
  ) => Effect.Effect<any, any, any>;
}

export const build = (
  kind: Kind,
  definition: BuildDefinition,
): Declaration<StreamRoute.ParamCodecs, Built, any, any> => {
  rejectProjectionVersion(definition.id, definition);
  rejectAccepted(definition.id, definition);
  const transaction = rejectWritePathOptions(definition);
  checkOnOffsetGone(definition);

  const path = writePath(kind, transaction, {
    cleanup: definition.cleanup,
    frontierStream: definition.frontier !== undefined && definition.frontier !== true,
  });

  const outputs = definition.outputs ?? {};
  const stream = definition.frontier === true ? undefined : definition.frontier;
  const params = definition.params ?? {};

  const frontier = validateFrontier(definition.frontier, {
    params,
    outputs,
    inputTemplates: Array.map(
      Array.filter(Record.values(definition.inputs), isDeclaration),
      (input) => input.template,
    ),
  });

  if (frontier !== undefined && (kind === "fold" || kind === "process"))
    throw new RangeError(
      "frontier requires Projection.emit, Projection.mapAccum or Projection.mapAccumBatch",
    );

  for (const output of Record.values(outputs)) {
    validateGenerationParam(output, params);

    if (isPerGeneration(output) && generationBinding(output).routeBy !== undefined) {
      if (kind !== "process") throw new RangeError("Routed outputs require Projection.process");

      if (!transaction)
        throw new RangeError(
          `Projection ${definition.id}: routed outputs require transaction: true.`,
        );
    }
  }

  if (kind === "process" && !transaction && !Record.isEmptyRecord(outputs))
    throw new RangeError(`Projection ${definition.id}: process outputs require transaction: true.`);

  const declaration = declare(
    definition,
    ({ decoded, ...key }) => {
      const state =
        definition.state === undefined ? undefined : bindState(definition.state, decoded);

      const inputs = addressesOf(definition.inputs, decoded);

      const { streams, accepted, generationOutputs, routed, handlerOutputs } = resolveOutputs(
        outputs,
        stream,
        decoded,
        key,
        inputs,
      );

      const bound = {
        ...key,
        inputs,
        state,
        streams,
        accepted,
        writePath: path,
        prepare:
          definition.prepare === undefined
            ? undefined
            : (batch: Slices<InputMap>, unit: Unit) =>
                definition.prepare!(batch, withParams(unit, decoded), { outputs: handlerOutputs }),
        process: (
          batch: Slices<InputMap>,
          unit: Unit,
          encoded?: string,
          prepared?: unknown,
          attempt = 1,
        ) =>
          adapt(
            kind,
            key,
            state,
            streams,
            handlerOutputs,
            definition[kind]!,
            batch,
            withParams(unit, decoded),
            encoded,
            prepared,
            attempt,
          ),
      };

      if (definition.onOffsetGone !== undefined)
        Object.assign(bound, { onOffsetGone: definition.onOffsetGone });

      if (generationOutputs.size > 0)
        Object.assign(bound, { [GenerationOutputs]: generationOutputs });

      if (routed.size > 0) Object.assign(bound, { [RoutedOutputs]: routed });

      if (frontier !== undefined) Object.assign(bound, { [FrontierOutputs]: frontier });

      return bound;
    },
    {
      writePath: path,
      ownedOutputs: transaction
        ? [
            ...Array.map(Record.toEntries(outputs), ([name, output]) => ({
              name,
              stream: outputService(output),
            })),
            ...(stream === undefined ? [] : [{ name: "frontier", stream: outputService(stream) }]),
          ]
        : [],
    },
  );

  return declaration;
};
