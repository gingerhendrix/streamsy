import { Invoke, isJsonObject, type Expression, type JsonValue } from "../ir/contracts.ts";
import { Array as Arr, Predicate, Record as Rec, Schema } from "effect";
import type { StreamRoute } from "@streamsy/core/protocol";
import {
  AbsentValue,
  DataReasonError,
  FunctionFailed,
  NumericOverflow,
  TypeMismatch,
} from "../sql/data-reason.ts";

/* oxlint-disable anti-slop/no-runtime-typeof, anti-slop/require-safety-comment-for-type-assertion, typescript/no-unsafe-type-assertion, typescript/consistent-return -- This module is the pure runtime parser for JSON expression results; its guards establish each operator's scalar contract, and assertions only recover array/object evidence erased by indexed JSON access. */

const Missing = Symbol("missing");

export type Evaluated = JsonValue | typeof Missing;

export function isMissing(value: Evaluated): value is typeof Missing {
  return value === Missing;
}

export interface ExpressionScopes {
  readonly row?: JsonValue;
  readonly left?: JsonValue;
  readonly right?: JsonValue;
  readonly key?: JsonValue;
  readonly parameter?: StreamRoute.Params<StreamRoute.ParamCodecs> | undefined;
}

const isJson = Schema.is(Schema.Json);

const absent = (message: string) => new DataReasonError(new AbsentValue({ message }));

const mismatch = (message: string) => new DataReasonError(new TypeMismatch({ message }));

const overflow = (message: string) => new DataReasonError(new NumericOverflow({ message }));

/** Run a `View.fn` implementation. What it throws is the cause of a `FunctionFailed` reason. */
function invoke(
  expression: Extract<Expression, { readonly kind: "call" }>,
  args: readonly (JsonValue | undefined)[],
): JsonValue | undefined {
  try {
    return expression[Invoke](args);
  } catch (cause) {
    const { name, version } = expression;
    const detail = cause instanceof Error ? cause.message : String(cause);

    throw new DataReasonError(
      new FunctionFailed({
        message: `View.fn ${name} version ${version} threw: ${detail}`,
        fn: name,
        version,
        cause,
      }),
    );
  }
}

export function evaluate(expression: Expression, scopes: ExpressionScopes): JsonValue {
  const value = evaluateOptional(expression, scopes);

  if (value === Missing) throw absent("expression result is absent");

  return value;
}

export function evaluateOptional(expression: Expression, scopes: ExpressionScopes): Evaluated {
  switch (expression.kind) {
    case "literal":
      return expression.value;
    case "reference":
      return reference(expression, scopes);
    case "field": {
      const object = evaluateOptional(expression.object, scopes);

      if (object === Missing || !isJsonObject(object) || !Rec.has(object, expression.field))
        return Missing;

      const value = object[expression.field];

      return value === undefined ? Missing : value;
    }

    case "call": {
      const args = Arr.map(expression.operands, (operand) => {
        const value = evaluateOptional(operand, scopes);

        return value === Missing ? undefined : value;
      });

      const result = invoke(expression, args);

      if (result === undefined) return Missing;

      if (!isJson(result)) throw mismatch("View.fn must return JSON or undefined");

      return result;
    }

    case "unary": {
      const operand = evaluateOptional(expression.operand, scopes);

      if (expression.operator === "is-present") return operand !== Missing;

      if (expression.operator === "unwrap") {
        if (operand === Missing) throw absent("cannot unwrap an absent value");

        return operand;
      }

      if (operand === Missing || typeof operand !== "boolean")
        throw mismatch("not requires a present Boolean");

      return !operand;
    }

    case "binary":
      return binary(expression, scopes);
    case "variadic":
      return variadic(expression, scopes);
  }
}

function reference(
  expression: Extract<Expression, { readonly kind: "reference" }>,
  scopes: ExpressionScopes,
): Evaluated {
  let current: unknown = scopes[expression.scope];

  for (const segment of expression.path) {
    if (!Predicate.hasProperty(current, segment) || !Rec.has(current, segment)) return Missing;
    current = current[segment];
  }

  if (current === undefined) return Missing;

  if (expression.scope === "parameter" && !isJson(current))
    throw mismatch("a referenced circuit parameter must be JSON");

  // Row scopes are already JSON. Parameter leaves were checked above.
  return current as JsonValue;
}

function binary(
  expression: Extract<Expression, { readonly kind: "binary" }>,
  scopes: ExpressionScopes,
): Evaluated {
  const left = evaluateOptional(expression.left, scopes);

  if (expression.operator === "or-else")
    return left === Missing ? evaluateOptional(expression.right, scopes) : left;
  const right = evaluateOptional(expression.right, scopes);

  if (left === Missing || right === Missing) {
    if (expression.operator === "equal") return false;

    if (expression.operator === "not-equal") return true;

    return Missing;
  }

  switch (expression.operator) {
    case "equal":
      return equal(left, right);
    case "not-equal":
      return !equal(left, right);
    case "greater-than":
      return compareScalar(left, right) > 0;
    case "greater-than-or-equal":
      return compareScalar(left, right) >= 0;
    case "less-than":
      return compareScalar(left, right) < 0;
    case "less-than-or-equal":
      return compareScalar(left, right) <= 0;
    case "add":
      if (typeof left !== "number" || typeof right !== "number")
        throw mismatch("add requires finite numbers");

      if (!Number.isFinite(left + right)) throw overflow("add produced a non-finite number");

      return left + right;
  }
}

function variadic(
  expression: Extract<Expression, { readonly kind: "variadic" }>,
  scopes: ExpressionScopes,
): Evaluated {
  const operands = Arr.map(expression.operands, (operand) => evaluateOptional(operand, scopes));

  if (expression.operator === "key") {
    if (Arr.some(operands, (value) => value === Missing)) return Missing;

    return operands as JsonValue[];
  }

  if (expression.operator === "in") {
    const [subject, ...candidates] = operands;

    return (
      subject !== undefined &&
      subject !== Missing &&
      Arr.some(candidates, (candidate) => candidate !== Missing && equal(subject, candidate))
    );
  }

  if (Arr.some(operands, (value) => value === Missing || typeof value !== "boolean"))
    throw mismatch(`${expression.operator} requires present Booleans`);

  return expression.operator === "and" ? Arr.every(operands, Boolean) : Arr.some(operands, Boolean);
}

function equal(left: JsonValue, right: JsonValue): boolean {
  if (left === right) return true;

  if (left === null || right === null || typeof left !== "object" || typeof right !== "object")
    return false;

  if (Arr.isArray<typeof left>(left) || Arr.isArray<typeof right>(right)) {
    return (
      Arr.isArray<typeof left>(left) &&
      Arr.isArray<typeof right>(right) &&
      left.length === right.length &&
      Arr.every(left, (value, index) => equal(value, right[index] as JsonValue))
    );
  }

  const leftEntries = Rec.toEntries(left);
  const rightEntries = Rec.toEntries(right);

  return (
    leftEntries.length === rightEntries.length &&
    isJsonObject(right) &&
    Arr.every(leftEntries, ([key, value]) => key in right && equal(value, right[key] as JsonValue))
  );
}

function compareScalar(left: JsonValue, right: JsonValue): number {
  if (typeof left === "number" && typeof right === "number") {
    if (!Number.isFinite(left) || !Number.isFinite(right))
      throw mismatch("comparison requires finite numbers");

    return left - right;
  }

  if (typeof left === "string" && typeof right === "string")
    return left < right ? -1 : left > right ? 1 : 0;

  if (typeof left === "boolean" && typeof right === "boolean") return Number(left) - Number(right);
  throw mismatch("values are not comparable scalars of one type");
}
