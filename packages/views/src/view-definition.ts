import type { StreamRoute } from "@streamsy/core/protocol";
import { Array, Order, Predicate, Record } from "effect";
import type { ParameterExpressions, ValidInputs } from "./circuit.ts";
import { parameterReference, type AnyExpression } from "./expression.ts";
import type { Input, Relation } from "./view.ts";

type ReaderView = Pick<Relation<unknown>, "expression" | "inputs" | "rowType"> & {
  readonly routing?: never;
};

export type Views = Readonly<Record<string, ReaderView>>;

export type ViewDeclarations<C extends StreamRoute.ParamCodecs, V extends Views> =
  | (V & ValidInputs<NoInfer<C>, V>)
  | ((params: ParameterExpressions<NoInfer<C>>) => V & ValidInputs<NoInfer<C>, V>);

export function resolveViews<C extends StreamRoute.ParamCodecs, V extends Views>(
  views: ViewDeclarations<C, V>,
  params: C | undefined,
) {
  const refs = Record.map(params ?? {}, (_codec, name): AnyExpression => parameterReference(name));
  const parameterized = Predicate.isFunction(views);
  // SAFETY: Each selector's phantom type follows the decoded codec for its name.
  // oxlint-disable-next-line typescript/no-unsafe-type-assertion -- Record.map keeps the names.
  const relations = parameterized ? views(refs as ParameterExpressions<C>) : views;
  const parameters = parameterized ? Array.sort(Record.keys(params ?? {}), Order.String) : [];

  return { relations, parameters };
}

export function assertInputParameters(
  inputs: Iterable<Pick<Input, "paramCodecs">>,
  params: StreamRoute.ParamCodecs,
) {
  for (const state of inputs)
    for (const name of Record.keys(state.paramCodecs))
      if (!Record.has(params, name)) throw new RangeError(`Missing circuit parameter ${name}`);
}
