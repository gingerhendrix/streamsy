import { Array, Record } from "effect";
import type { DurableState, StreamAddress, Streamsy } from "@streamsy/core";
import type { StreamRoute } from "@streamsy/core/protocol";
import type { Bindable } from "@streamsy/core/internal";
import type { InputCore } from "./bound-input.ts";
import {
  deepFreeze,
  expressionOf,
  inputsOf,
  RelationInternals,
  type HasRelationInternals,
  type RelationExpression,
  type RelationInputs,
} from "./relation.ts";
import { declarationMistake } from "./check.ts";
import {
  aggregate,
  conjoin,
  irOf,
  joinSelectors,
  keyExpression,
  selectors,
  type AggregateValue,
  type AnyExpression,
  type Selected,
  type TypedAggregateExpression,
  type TypedExpression,
  type ValueExpression,
} from "./expression.ts";
import type { Expression, JsonObject, JsonValue, RowKeyPart, SortTerm } from "./ir/contracts.ts";

/**
 * A State declaration, with the same structural contract as StateTable.define: a State stream
 * class bound with `address(params)`.
 */
export type State<
  Codecs extends StreamRoute.ParamCodecs,
  C extends DurableState.Collections,
  R,
> = Omit<
  StreamRoute.StreamRoute<StreamRoute.Params<Codecs>, DurableState.CollectionsEvent<C>>,
  "address"
> &
  Streamsy.Any & {
    readonly collections: C;
    readonly paramCodecs: Codecs;
  } & Bindable<
    StreamRoute.Params<Codecs>,
    StreamAddress.StateAddress<C, never, never> &
      Streamsy.Address<DurableState.CollectionsEvent<C>, R>
  >;

// The existential declaration boundary mirrors Streamsy's Inputs type. Exact
// declarations survive in Relation's Inputs parameter and the circuit signature.
/* oxlint-disable typescript/no-explicit-any -- Existential State classes retain exact param, collection, and service types at the generic boundary. */
export type Input = InputCore &
  Bindable<any, StreamAddress.StateAddress<any, never, never> & Streamsy.Address<any, any>>;
/* oxlint-enable typescript/no-explicit-any */

/** A join alias that names a field of the left row would replace that field. */
export type JoinAlias<Row, Alias extends string> = Alias extends keyof Row
  ? `join alias "${Alias}" is a field of the left row`
  : Alias;

/** A non-empty predicate list. `where` conjoins it into the node that `a.and(b)` builds. */
export type Predicates = readonly [TypedExpression<boolean>, ...TypedExpression<boolean>[]];

export interface Relation<Row, Inputs extends Input = Input> extends HasRelationInternals<
  Row,
  Inputs
> {
  /** Keep rows that match the predicate, or every predicate of a non-empty list. */
  readonly where: (
    predicate: (row: TypedExpression<Row>) => TypedExpression<boolean> | Predicates,
  ) => Relation<Row, Inputs>;
  readonly select: <F extends Readonly<Record<string, AnyExpression>>>(
    fields: (row: TypedExpression<Row>) => F,
  ) => Relation<Selected<F>, Inputs>;
  readonly selectRow: <Result extends JsonObject>(
    expression: (row: TypedExpression<Row>) => TypedExpression<Result>,
  ) => Relation<Result, Inputs>;
  readonly concat: <Other, OtherInputs extends Input>(
    other: Relation<Other, OtherInputs>,
  ) => Relation<Row | Other, Inputs | OtherInputs>;
  readonly closure: <Part extends JsonValue | undefined = undefined>(spec: {
    readonly parent: (row: TypedExpression<Row>) => ValueExpression<string | undefined>;
    readonly part?: (row: TypedExpression<Row>) => ValueExpression<Part>;
    readonly maxDepth: number;
  }) => Relation<
    {
      readonly node: string;
      readonly ancestor: string;
      readonly depth: number;
      readonly path?: readonly Exclude<Part, undefined>[];
    },
    Inputs
  >;
  readonly join: <Right, Other extends Input, const Alias extends string>(
    other: Relation<Right, Other>,
    spec: {
      readonly as: JoinAlias<Row, Alias>;
      readonly on: (
        left: TypedExpression<Row>,
        right: TypedExpression<Right>,
      ) => TypedExpression<boolean>;
    },
  ) => Relation<Row & Record<Alias, Right>, Inputs | Other>;
  readonly leftJoin: <Right, Other extends Input, const Alias extends string>(
    other: Relation<Right, Other>,
    spec: {
      readonly as: JoinAlias<Row, Alias>;
      readonly on: (
        left: TypedExpression<Row>,
        right: TypedExpression<Right>,
      ) => TypedExpression<boolean>;
    },
  ) => Relation<Row & Partial<Record<Alias, Right>>, Inputs | Other>;
  readonly groupBy: <F extends Readonly<Record<string, AnyExpression>>>(
    fields: (row: TypedExpression<Row>) => F,
  ) => {
    readonly aggregate: <A extends Readonly<Record<string, TypedAggregateExpression<unknown>>>>(
      aggregates: (row: TypedExpression<Row>) => A,
    ) => Relation<Selected<F> & { readonly [K in keyof A]: AggregateValue<A[K]> }, Inputs>;
  };
  readonly top: (spec: {
    readonly partitionBy?: (row: TypedExpression<Row>) => AnyExpression | readonly AnyExpression[];
    readonly by: (row: TypedExpression<Row>) => readonly SortTerm[];
    readonly limit: number;
  }) => Relation<Row, Inputs>;
}

type RouteFields = Readonly<Record<string, ValueExpression<RowKeyPart>>>;

/** A circuit view that supplies explicit route expressions and an optional wire row. */
export interface RoutedView<
  Row,
  Inputs extends Input,
  By extends RouteFields,
> extends HasRelationInternals<Row, Inputs> {
  /** Phantom route expression types. `routing` holds their plain IR. */
  readonly routeType?: By;
  readonly routing: {
    readonly by: Readonly<Record<string, Expression>>;
    readonly row: Expression;
  };
}

export function routed<Row, Inputs extends Input, const By extends RouteFields>(
  source: Relation<Row, Inputs>,
  spec: { readonly by: (row: TypedExpression<Row>) => By; readonly row?: never },
): RoutedView<Row, Inputs, By>;
export function routed<
  Row,
  Inputs extends Input,
  const By extends RouteFields,
  Result extends JsonObject,
>(
  source: Relation<Row, Inputs>,
  spec: {
    readonly by: (row: TypedExpression<Row>) => By;
    readonly row: (row: TypedExpression<Row>) => TypedExpression<Result>;
  },
): RoutedView<Result, Inputs, By>;
export function routed<Row, Inputs extends Input, By extends RouteFields>(
  source: Relation<Row, Inputs>,
  spec: {
    readonly by: (row: TypedExpression<Row>) => By;
    readonly row?: (row: TypedExpression<Row>) => AnyExpression;
  },
): RoutedView<unknown, Inputs, By> {
  const { row } = selectors<Row>();

  return {
    [RelationInternals]: source[RelationInternals],
    routing: deepFreeze({
      by: Record.map(spec.by(row), irOf),
      row: irOf(spec.row?.(row) ?? row),
    }),
  };
}

const predicateOf = (predicate: TypedExpression<boolean> | Predicates) =>
  Array.isArray<TypedExpression<boolean> | Predicates>(predicate)
    ? conjoin(predicate)
    : irOf(predicate);

function relation<Row, Inputs extends Input>(
  expression: RelationExpression<Row>,
  inputs: RelationInputs<Inputs>,
): Relation<Row, Inputs> {
  const row = selectors<Row>().row;

  const combineInputs = <Other extends Input>(other: RelationInputs<Other>) =>
    new Map<string, { readonly state: Inputs | Other; readonly collection: string }>([
      ...inputs,
      ...other,
    ]);

  const join = <Right, Other extends Input>(
    other: Relation<Right, Other>,
    spec: {
      readonly as: string;
      readonly on: (
        left: TypedExpression<Row>,
        right: TypedExpression<Right>,
      ) => TypedExpression<boolean>;
    },
  ) => {
    const refs = joinSelectors<Row, Right>();
    const on = irOf(spec.on(refs.left, refs.right));

    return {
      left: expression,
      right: expressionOf(other),
      rightAlias: spec.as,
      on,
      combined: combineInputs(inputsOf(other)),
    };
  };

  return {
    [RelationInternals]: { expression: deepFreeze(expression), inputs },
    where: (predicate) =>
      relation(
        { kind: "filter", input: expression, predicate: predicateOf(predicate(row)) },
        inputs,
      ),
    select: (fields) =>
      relation(
        { kind: "project", input: expression, fields: Record.map(fields(row), irOf) },
        inputs,
      ),
    selectRow: (project) =>
      relation({ kind: "project", input: expression, row: irOf(project(row)) }, inputs),
    concat: (other) =>
      relation(
        { kind: "concat", left: expression, right: expressionOf(other) },
        combineInputs(inputsOf(other)),
      ),
    closure: (spec) => {
      const node = {
        kind: "closure",
        input: expression,
        parent: irOf(spec.parent(row)),
        maxDepth: spec.maxDepth,
      } as const;

      return relation(
        spec.part === undefined ? node : { ...node, part: irOf(spec.part(row)) },
        inputs,
      );
    },
    join: (other, spec) => {
      const { combined, ...joined } = join(other, spec);

      return relation({ ...joined, kind: "inner-join" }, combined);
    },
    leftJoin: (other, spec) => {
      const { combined, ...joined } = join(other, spec);

      return relation({ ...joined, kind: "left-join" }, combined);
    },
    groupBy: (fields) => ({
      aggregate: (build) =>
        relation(
          {
            kind: "grouped-aggregate",
            input: expression,
            groupBy: Record.map(fields(row), irOf),
            aggregates: build(row),
          },
          inputs,
        ),
    }),
    top: (spec) => {
      const top = {
        kind: "top-n",
        input: expression,
        orderBy: spec.by(row),
        limit: spec.limit,
      } as const;

      if (spec.partitionBy === undefined) return relation(top, inputs);

      const partition = spec.partitionBy(row);

      const partitionBy = Array.map(
        Array.isArray<AnyExpression | readonly AnyExpression[]>(partition)
          ? partition
          : [partition],
        irOf,
      );

      return relation({ ...top, partitionBy }, inputs);
    },
  };
}

export function from<
  Codecs extends StreamRoute.ParamCodecs,
  C extends DurableState.Collections,
  R,
  K extends keyof C & string,
>(
  state: State<Codecs, C, R>,
  collection: K,
): Relation<C[K]["schema"]["Type"], State<Codecs, C, R>> {
  const entry = state.collections[collection];

  if (entry === undefined)
    return declarationMistake({
      code: "unknown-collection",
      path: `View.from(${state.key}, ${JSON.stringify(collection)})`,
      message: `State ${state.key} has no collection ${collection}`,
    });
  const id = JSON.stringify([state.key, collection]);

  return relation(
    { kind: "source", sourceId: id, key: keyExpression(entry.key), stateKey: true },
    new Map([[id, { state, collection }]]),
  );
}

/**
 * Any relation or routed view, whatever its row and inputs. Use it to accept the views that
 * `View.live`, `View.local` and `View.circuit` take.
 */
export type Any = HasRelationInternals<unknown, Input>;

/** The input map of a relation or routed view: each source id with its State and collection. */
export const inputs = <Inputs extends Input>(
  view: HasRelationInternals<unknown, Inputs>,
): RelationInputs<Inputs> => inputsOf(view);

export const { count, sum, min, max, list } = aggregate;

export { field, fn, literal } from "./expression.ts";

export type { RowOf as Row } from "./relation.ts";

const { key: compositeKey, keyRef } = selectors<never>();

export const key = Object.assign(compositeKey, {
  asc: (): SortTerm => ({ expression: irOf(keyRef), direction: "ascending" }),
});

export { circuit, circuitOutputs, describe, migrate } from "./circuit.ts";

export type { CircuitDeclaration, CircuitBinding } from "./circuit.ts";

export { saved } from "./saved.ts";

export type { Saved, SavedError, SavedRows, SavedServices } from "./saved.ts";

export { live } from "./live.ts";

export { local, remove, upsert } from "./local.ts";

export { localHost } from "./local-host.ts";
