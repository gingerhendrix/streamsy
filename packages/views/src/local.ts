import type { DurableState } from "@streamsy/core";
import { Array, Effect, Record } from "effect";
import type { LocalParams, LocalParamValues } from "./circuit.ts";
import type { JsonObject, RowKey } from "./ir/contracts.ts";
import { withLocalDraft, type LocalHost } from "./local-host.ts";
import { compileSeedFilter } from "./local-seed.ts";
import { groupEdits, OutputRelation } from "./output-relation.ts";
import { compilePlan, deepFreeze, expressionOf, inputsOf, type RowOf } from "./relation.ts";
import { declarationMistake } from "./check.ts";
import { encodeRowKey } from "./runtime/key.ts";
import type { ViewDataFault } from "./sql/data-fault.ts";
// oxlint-disable-next-line anti-slop-effect/no-service-constructor-imports -- makeEngine compiles an inert plan.
import { makeEngine, type StateChange } from "./sql/engine.ts";
import {
  assertInputParameters,
  resolveViews,
  type ViewDeclarations,
  type Views,
} from "./view-definition.ts";
import { ViewClosed } from "./view-closed.ts";
import type { Input } from "./view.ts";

/** A keyed change to the current rows of one State collection. */
export type LocalInputChange = {
  readonly state: string;
  readonly collection: string;
  readonly key: string;
} & (
  | { readonly kind: "upsert"; readonly value: JsonObject }
  | { readonly kind: "delete"; readonly value?: never }
);

/** A keyed change produced by a named view in a local circuit. */
export type LocalOutputChange = {
  readonly view: string;
  readonly key: RowKey;
} & (
  | { readonly kind: "upsert"; readonly value: JsonObject }
  | { readonly kind: "delete"; readonly value?: never }
);

/** The error of a local circuit call: `ViewClosed` after close, or a `ViewDataFault` of one row. */
export type LocalError = ViewClosed | ViewDataFault;

/** A current row of one State collection, as `open` takes it in its seed. Build one with `View.upsert`. */
export type LocalSeedRow = Extract<LocalInputChange, { readonly kind: "upsert" }>;

type LocalState = {
  readonly key: string;
  readonly collections: DurableState.Collections;
};

type EncodedRow<
  S extends LocalState,
  K extends keyof S["collections"],
> = S["collections"][K]["schema"]["Encoded"];

/**
 * An upsert of one row of a State collection. The value is the collection schema's encoded form,
 * as the engine evaluates JSON rows. Nothing encodes or validates it. The key is the value's key
 * field as a string.
 */
export function upsert<S extends LocalState, const K extends keyof S["collections"] & string>(
  state: S,
  collection: K,
  value: EncodedRow<S, K>,
): LocalSeedRow {
  const field: string = state.collections[collection]!.key;
  // SAFETY: An encoded Durable State row is a JSON object, and its key field is a string or number.
  // oxlint-disable-next-line typescript/no-unsafe-type-assertion -- The schema's Encoded type is JSON.
  const row = value as JsonObject & { readonly [name: string]: string | number };

  return { state: state.key, collection, kind: "upsert", key: String(row[field]), value: row };
}

/** A delete of one row of a State collection by its key. */
export function remove<S extends LocalState>(
  state: S,
  collection: keyof S["collections"] & string,
  key: string | number,
): LocalInputChange {
  return { state: state.key, collection, kind: "delete", key: String(key) };
}

type LocalOptions<C extends LocalParams, V extends Views> = {
  readonly id: string;
  /**
   * A schema for each param, used only for its `Type`. It types the parameter expressions and the
   * values passed to `open`. Nothing decodes or encodes the params: `open` takes the values as
   * they are.
   */
  readonly params?: C;
  readonly views: ViewDeclarations<C, V>;
};

export interface LocalOpenOptions {
  /** The current rows of the inputs. */
  readonly seed: Iterable<LocalSeedRow>;
}

/**
 * The arguments of `open` after the host: `options` alone for a definition without params, and
 * `params, options` otherwise.
 */
export type LocalOpenArgs<C extends LocalParams> = [keyof C] extends [never]
  ? [options: LocalOpenOptions]
  : [params: LocalParamValues<C>, options: LocalOpenOptions];

/** A compiled set of views. Open an independent circuit for each set of current rows. */
export interface LocalDefinition<C extends LocalParams, V extends Views> {
  readonly id: string;
  /** A definition without params takes no params argument: `open(host, { seed })`. */
  readonly open: (
    host: LocalHost,
    ...args: LocalOpenArgs<C>
  ) => Effect.Effect<LocalCircuit<V>, LocalError>;
}

const paramsAndOptions = <P>(
  args: readonly [LocalOpenOptions] | readonly [P, LocalOpenOptions],
): readonly [P | undefined, LocalOpenOptions] => (args.length === 2 ? args : [undefined, args[0]]);

type Rows<V extends Views> = {
  readonly [K in keyof V]: ReadonlyArray<RowOf<V[K]>>;
};

/** An independent instance of a local definition on its host. */
export interface LocalCircuit<V extends Views> {
  /** The output changes produced by open. The draft can still roll them back. */
  readonly seeded: readonly LocalOutputChange[];
  readonly apply: (
    changes: readonly LocalInputChange[],
  ) => Effect.Effect<readonly LocalOutputChange[], LocalError>;
  /** The latest committed rows of each view in row-key order. */
  readonly rows: () => Rows<V>;
  readonly close: Effect.Effect<void, LocalError>;
}

/**
 * Compile named views for direct, transactional updates in memory. `params` takes any schema
 * record and nothing decodes it: `open` takes param values of each schema's `Type` as they are.
 */
export function local<
  // oxlint-disable-next-line typescript/no-generated-empty-object-type -- Definitions can omit the params.
  C extends LocalParams = Record<never, never>,
  const V extends Views = Views,
>(definition: LocalOptions<C, V>): LocalDefinition<C, V> {
  return makeLocal(definition, "filtered");
}

/** Benchmarks and tests can run the same local circuit with seed filtering bypassed. */
export function makeLocal<C extends LocalParams, const V extends Views>(
  definition: LocalOptions<C, V>,
  seedMode: "filtered" | "unfiltered",
): LocalDefinition<C, V> {
  const { id, views, params } = definition;
  const { relations, parameters } = resolveViews<C, V>(views, params);
  const names = Record.keys(relations);
  const inputs = new Map<string, Input>();
  const sources = new Map<string, Map<string, Set<string>>>();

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

      for (const [sourceId, { state, collection }] of inputsOf(relation)) {
        inputs.set(state.key, state);
        const collections = sources.get(state.key) ?? new Map<string, Set<string>>();
        sources.set(state.key, collections);
        const sourceIds = collections.get(collection) ?? new Set<string>();
        collections.set(collection, sourceIds);
        sourceIds.add(sourceId);
      }

      return [name, compilePlan(name, expressionOf(relation), parameters)] as const;
    }),
  );

  assertInputParameters(inputs.values(), params ?? {});
  const engine = Effect.runSync(makeEngine(plans, false));

  const filterSeed =
    seedMode === "filtered" ? compileSeedFilter(engine.program, sources) : undefined;

  const toStateChanges = (changes: Iterable<LocalInputChange>): StateChange[] => {
    const input: StateChange[] = [];

    for (const change of changes) {
      const sourceIds = sources.get(change.state)?.get(change.collection);

      if (sourceIds === undefined) continue;

      for (const sourceId of sourceIds)
        input.push(
          change.kind === "delete"
            ? { sourceId, kind: "delete", key: change.key }
            : { sourceId, kind: "upsert", key: change.key, value: structuredClone(change.value) },
        );
    }

    return input;
  };

  const makeCircuit = (
    host: LocalHost,
    namespace: string,
    parameter: LocalParamValues<C> | undefined,
  ) => {
    const outputs = Record.fromEntries(
      Array.map(names, (name) => [name, new OutputRelation()] as const),
    );

    const prepare = (changes: readonly LocalOutputChange[]) => {
      const writes = groupEdits(
        Array.map(changes, (change) => ({
          relation: outputs[change.view]!,
          key: encodeRowKey(change.key),
          row: change.value,
        })),
      );

      return () => {
        for (const [relation, edits] of writes) relation.update(edits);
      };
    };

    let closed = false;

    const dispose = () => {
      closed = true;

      for (const relation of Record.values(outputs)) relation.clear();
    };

    const apply: LocalCircuit<V>["apply"] = (changes) =>
      withLocalDraft(host, id, ({ backend }, callbacks) =>
        Effect.gen(function* () {
          if (closed) return yield* new ViewClosed({ id });

          const input = toStateChanges(changes);

          if (input.length === 0) return [];
          const delta = yield* engine.process(backend, namespace, input, parameter);
          const output = deepFreeze(structuredClone(delta));
          callbacks.commit = prepare(output);

          return output;
        }),
      );

    const close = withLocalDraft(host, id, ({ backend, disposeCircuits }, callbacks) =>
      Effect.gen(function* () {
        if (closed) return;
        yield* backend.clear(namespace);
        closed = true;

        callbacks.commit = () => {
          dispose();
          disposeCircuits.delete(dispose);
        };

        callbacks.rollback = () => {
          closed = false;
        };
      }),
    );

    // SAFETY: Each output contains only the rows of the relation compiled for its name.
    // oxlint-disable-next-line typescript/no-unsafe-type-assertion -- The engine represents rows as JSON.
    const rows = () => Object.freeze(Record.map(outputs, (relation) => relation.array)) as Rows<V>;

    return { circuit: { apply, rows, close }, prepare, dispose };
  };

  const open: LocalDefinition<C, V>["open"] = (host, ...args) =>
    withLocalDraft(host, id, (state, callbacks) =>
      Effect.gen(function* () {
        const [values, { seed }] = paramsAndOptions<LocalParamValues<C>>(args);
        const namespace = `${id}#${++state.nextNamespace}`;

        const parameter =
          parameters.length === 0 || values === undefined
            ? undefined
            : Object.freeze({ ...values });

        const { circuit, prepare, dispose } = makeCircuit(host, namespace, parameter);
        const input = toStateChanges(filterSeed === undefined ? seed : filterSeed(seed, parameter));
        const delta = yield* engine.process(state.backend, namespace, input, parameter);
        const seeded = deepFreeze(structuredClone(delta));
        const commit = prepare(seeded);

        callbacks.commit = () => {
          state.disposeCircuits.add(dispose);
          commit();
        };

        callbacks.rollback = dispose;

        return { ...circuit, seeded };
      }),
    );

  return { id, open };
}
