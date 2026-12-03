import { Array, Order, Predicate, Record } from "effect";
import type { LocalParameterExpressions, LocalParams, ValidInputs } from "./circuit.ts";
import { parameterReference, type AnyExpression } from "./expression.ts";
import type { Input, Relation } from "./view.ts";
import { declarationMistake } from "./check.ts";

type ReaderView = Pick<Relation<unknown>, "expression" | "inputs" | "rowType"> & {
  readonly routing?: never;
};

export type Views = Readonly<Record<string, ReaderView>>;

export type ViewDeclarations<C extends LocalParams, V extends Views> =
  | (V & ValidInputs<NoInfer<C>, V>)
  | ((params: LocalParameterExpressions<NoInfer<C>>) => V & ValidInputs<NoInfer<C>, V>);

export function resolveViews<C extends LocalParams, V extends Views>(
  views: ViewDeclarations<C, V>,
  params: C | undefined,
) {
  const refs = Record.map(params ?? {}, (_codec, name): AnyExpression => parameterReference(name));
  const parameterized = Predicate.isFunction(views);
  // SAFETY: Each selector's phantom type follows the schema Type for its name.
  // oxlint-disable-next-line typescript/no-unsafe-type-assertion -- Record.map keeps the names.
  const relations = parameterized ? views(refs as LocalParameterExpressions<C>) : views;
  const parameters = parameterized ? Array.sort(Record.keys(params ?? {}), Order.String) : [];

  return { relations, parameters };
}

export function assertInputParameters(
  inputs: Iterable<Pick<Input, "paramCodecs" | "key">>,
  params: LocalParams,
) {
  for (const state of inputs)
    for (const name of Record.keys(state.paramCodecs))
      if (!Record.has(params, name))
        declarationMistake({
          code: "missing-parameter",
          path: `params.${name}`,
          message: `Missing circuit parameter ${name}, which State ${state.key} needs`,
        });
}
