/** The types that public signatures name are importable from the package root. */
import type { Effect } from "effect";
import type {
  LocalCircuit,
  LocalError,
  Predicates,
  Relation,
  RelationInputs,
  TypedExpression,
  View,
  ViewClosed,
  ViewDataFault,
} from "../src/index.ts";

type Same<A, B> = [A] extends [B] ? ([B] extends [A] ? true : false) : false;

type Assert<T extends true> = T;

type Where<Row> = Parameters<Relation<Row>["where"]>[0];

type Close = LocalCircuit<Record<string, never>>["close"];

export type PublicNameChecks = [
  Assert<
    Same<
      Where<{ readonly id: string }>,
      (row: TypedExpression<{ readonly id: string }>) => TypedExpression<boolean> | Predicates
    >
  >,
  Assert<Same<Predicates, readonly [TypedExpression<boolean>, ...TypedExpression<boolean>[]]>>,
  Assert<Same<LocalError, ViewClosed | ViewDataFault>>,
  Assert<Same<Close, Effect.Effect<void, LocalError>>>,
  Assert<Same<ReturnType<typeof View.inputs>, RelationInputs<View.Input>>>,
];
