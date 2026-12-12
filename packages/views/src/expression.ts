import { Array as Arr } from "effect";
import { Invoke } from "./ir/contracts.ts";
import { declarationMistake } from "./check.ts";

import type {
  AggregateExpression,
  BinaryOperator,
  Expression,
  JsonValue,
  ReferenceScope,
  SortTerm,
  UnaryOperator,
  VariadicOperator,
} from "./ir/contracts.ts";

declare const ExpressionType: unique symbol;

declare const AggregateType: unique symbol;

type Present<T> = Exclude<T, undefined>;

type LiteralOperand<T> =
  Present<T> extends JsonValue
    ? Present<T> | TypedExpression<Present<T>>
    : TypedExpression<Present<T>>;

type Ordered = number | string;

/** The 16 fluent operation names. A row field with one of these names needs `View.field`. */
type OperationName =
  | "eq"
  | "ne"
  | "in"
  | "gt"
  | "gte"
  | "lt"
  | "lte"
  | "and"
  | "or"
  | "not"
  | "add"
  | "isPresent"
  | "unwrap"
  | "orElse"
  | "asc"
  | "desc";

type ObjectFields<T, P = Present<T>> = P extends object
  ? {
      readonly [K in Exclude<keyof P & string, OperationName>]-?: TypedExpression<
        P[K] | Extract<T, undefined>
      >;
    }
  : unknown;

/**
 * A marker on an operation whose name is also a row field, such as `row.in` on a row with an
 * `in` field. It adds no value. It puts `View.field` into the compiler error when the operation
 * is used as the field, as in `row.in.gte(1)`.
 */
type UseViewFieldToRead<K extends string> = {
  readonly [
    Hint in `the row field ${K} is shadowed by an operation: read it with View.field(row, "${K}")`
  ]?: never;
};

type ShadowedFields<T, P = Present<T>> = P extends object
  ? { readonly [K in Extract<keyof P & string, OperationName>]-?: UseViewFieldToRead<K> }
  : unknown;

interface CommonOperations<T> {
  readonly [ExpressionType]: T;
  readonly eq: (right: LiteralOperand<T>) => TypedExpression<boolean>;
  readonly ne: (right: LiteralOperand<T>) => TypedExpression<boolean>;
  readonly in: (...values: readonly LiteralOperand<T>[]) => TypedExpression<boolean>;
}

type SortOperations<T> = undefined extends T
  ? unknown
  : Present<T> extends Ordered
    ? { readonly asc: () => SortTerm; readonly desc: () => SortTerm }
    : unknown;

type OrderedOperations<T> =
  Present<T> extends Ordered
    ? {
        readonly gt: (right: LiteralOperand<T>) => TypedExpression<boolean | Extract<T, undefined>>;
        readonly gte: (
          right: LiteralOperand<T>,
        ) => TypedExpression<boolean | Extract<T, undefined>>;
        readonly lt: (right: LiteralOperand<T>) => TypedExpression<boolean | Extract<T, undefined>>;
        readonly lte: (
          right: LiteralOperand<T>,
        ) => TypedExpression<boolean | Extract<T, undefined>>;
      }
    : unknown;

type BooleanOperations<T> =
  Present<T> extends boolean
    ? {
        readonly and: (...right: readonly TypedExpression<boolean>[]) => TypedExpression<boolean>;
        readonly or: (...right: readonly TypedExpression<boolean>[]) => TypedExpression<boolean>;
        readonly not: () => TypedExpression<boolean>;
      }
    : unknown;

type NumberOperations<T> =
  Present<T> extends number
    ? {
        readonly add: (right: LiteralOperand<T>) => TypedExpression<number | Extract<T, undefined>>;
      }
    : unknown;

type OptionalOperations<T> = undefined extends T
  ? {
      readonly isPresent: () => TypedExpression<boolean>;
      readonly unwrap: () => TypedExpression<Present<T>>;
      readonly orElse: (fallback: LiteralOperand<T>) => TypedExpression<Present<T>>;
    }
  : unknown;

/**
 * A typed facade over a frozen, JSON-only expression tree. Every other property name is a row
 * field, so a field named `kind`, `path` or `scope` reads the field.
 */
export type TypedExpression<T> = CommonOperations<T> &
  OrderedOperations<T> &
  BooleanOperations<T> &
  NumberOperations<T> &
  SortOperations<T> &
  OptionalOperations<T> &
  ObjectFields<T> &
  ShadowedFields<T>;

export type ExpressionValue<E> = E extends { readonly [ExpressionType]: infer Value }
  ? Value
  : never;

/** Any typed expression, whatever its value type. */
export interface AnyExpression {
  readonly [ExpressionType]: unknown;
}

export type Selected<F extends Readonly<Record<string, AnyExpression>>> = {
  readonly [K in keyof F as undefined extends ExpressionValue<F[K]> ? never : K]: ExpressionValue<
    F[K]
  >;
} & {
  readonly [K in keyof F as undefined extends ExpressionValue<F[K]> ? K : never]?: Exclude<
    ExpressionValue<F[K]>,
    undefined
  >;
};

export type TypedAggregateExpression<T> = AggregateExpression & { readonly [AggregateType]?: T };

export type AggregateValue<E> = E extends { readonly [AggregateType]?: infer Value }
  ? Value
  : never;

export type ValueExpression<T> = { readonly [ExpressionType]: T };

const unary = <T>(operator: UnaryOperator, operand: Expression): TypedExpression<T> =>
  decorate<T>(Object.freeze({ kind: "unary", operator, operand }));

const binary = <T>(
  operator: BinaryOperator,
  left: Expression,
  right: Expression,
): TypedExpression<T> => decorate<T>(Object.freeze({ kind: "binary", operator, left, right }));

const variadicNode = (operator: VariadicOperator, operands: readonly Expression[]): Expression =>
  Object.freeze({ kind: "variadic", operator, operands: Object.freeze(operands) });

const variadic = <T>(
  operator: VariadicOperator,
  operands: readonly Expression[],
): TypedExpression<T> => decorate<T>(variadicNode(operator, operands));

const sort = (expression: Expression, direction: SortTerm["direction"]): SortTerm =>
  Object.freeze({ expression, direction });

const operations: ReadonlySet<string> = new Set<OperationName>([
  "eq",
  "ne",
  "in",
  "gt",
  "gte",
  "lt",
  "lte",
  "and",
  "or",
  "not",
  "add",
  "isPresent",
  "unwrap",
  "orElse",
  "asc",
  "desc",
]);

/** Module-private key of the plain IR node inside an expression facade. */
const IR = Symbol("@streamsy/views/expression-ir");

// The IR key is not enumerable, so spreading a facade does not copy it.
class Holder {
  declare readonly [IR]: Expression;

  constructor(node: Expression) {
    Object.defineProperty(this, IR, { value: node });
    Object.freeze(this);
  }
}

/* oxlint-disable anti-slop/no-runtime-typeof, anti-slop/no-unknown-parameters, anti-slop/no-reflect-get, anti-slop/require-safety-comment-for-type-assertion, anti-slop/no-chained-type-assertions, anti-slop/no-unknown-returns, anti-slop/no-known-value-widening -- Proxies are the intentional typed authoring boundary: the target is a frozen holder of a closed Expression, and the compile-time facade is covered by expression.test.ts and type-fixtures.ts. */
function isHolder(value: unknown): value is Holder {
  return typeof value === "object" && value !== null && IR in value;
}

function isFacade(value: JsonValue | AnyExpression): value is AnyExpression {
  return isHolder(value);
}

function isNode(value: unknown): value is Expression {
  return (
    typeof value === "object" && value !== null && "kind" in value && typeof value.kind === "string"
  );
}

/**
 * The plain IR of a typed expression. Every builder that takes a user expression calls this, so
 * plans hold plain IR and never a facade. A plain IR node passes through unchanged.
 */
export function irOf(expression: AnyExpression | Expression): Expression {
  if (isHolder(expression)) return expression[IR];

  if (isNode(expression)) return expression;
  throw new TypeError("expected a views expression");
}

/** A comparison operand: a typed expression, or a JSON value that becomes a literal node. */
function operandOf<T>(value: LiteralOperand<T>): Expression {
  const checked: JsonValue | AnyExpression = value;

  return isFacade(checked) ? irOf(checked) : Object.freeze({ kind: "literal", value: checked });
}

// The target is a frozen holder, not the IR node. A Proxy must report a frozen target's own
// properties unchanged, so an IR node target could not answer `row.kind` with a row field.
function decorate<T>(node: Expression): TypedExpression<T> {
  const proxy = new Proxy(new Holder(node), {
    get(target, property): unknown {
      if (typeof property !== "string") return Reflect.get(target, property) as unknown;

      if (!operations.has(property)) return nestedReference<T>(node, property);

      switch (property) {
        case "eq":
          return (right: LiteralOperand<T>) => binary<boolean>("equal", node, operandOf(right));
        case "ne":
          return (right: LiteralOperand<T>) => binary<boolean>("not-equal", node, operandOf(right));
        case "in":
          return (...values: readonly LiteralOperand<T>[]) =>
            variadic<boolean>("in", [node, ...Arr.map(values, operandOf)]);
        case "gt":
          return (right: LiteralOperand<T>) =>
            binary<boolean>("greater-than", node, operandOf(right));
        case "gte":
          return (right: LiteralOperand<T>) =>
            binary<boolean>("greater-than-or-equal", node, operandOf(right));
        case "lt":
          return (right: LiteralOperand<T>) => binary<boolean>("less-than", node, operandOf(right));
        case "lte":
          return (right: LiteralOperand<T>) =>
            binary<boolean>("less-than-or-equal", node, operandOf(right));
        case "and":
          return (...right: readonly TypedExpression<boolean>[]) =>
            variadic<boolean>("and", [node, ...Arr.map(right, irOf)]);
        case "or":
          return (...right: readonly TypedExpression<boolean>[]) =>
            variadic<boolean>("or", [node, ...Arr.map(right, irOf)]);
        case "not":
          return () => unary<boolean>("not", node);
        case "add":
          return (right: LiteralOperand<T>) => binary<number>("add", node, operandOf(right));
        case "isPresent":
          return () => unary<boolean>("is-present", node);
        case "unwrap":
          return () => unary<Present<T>>("unwrap", node);
        case "orElse":
          return (right: LiteralOperand<T>) =>
            binary<Present<T>>("or-else", node, operandOf(right));
        case "asc":
          return () => sort(node, "ascending");
        case "desc":
          return () => sort(node, "descending");
        default:
          throw new TypeError(`unknown expression operation ${property}`);
      }
    },
  });

  if (!isTypedExpression<T>(proxy)) throw new TypeError("expression facades hold an IR node");

  return proxy;
}

function isTypedExpression<T>(value: Holder | AnyExpression): value is TypedExpression<T> {
  return isHolder(value);
}

function nestedReference<T>(target: Expression, property: string): TypedExpression<T> {
  return target.kind === "reference"
    ? reference<T>(target.scope, [...target.path, property])
    : decorate<T>(Object.freeze({ kind: "field", object: target, field: property }));
}

/** Select a field whose name is one of the 16 fluent operation names, such as `in` or `not`. */
export function field<T, K extends keyof Present<T> & string>(
  expression: ValueExpression<T>,
  name: K,
): TypedExpression<Present<T>[K] | Extract<T, undefined>> {
  return nestedReference(irOf(expression), name);
}
/* oxlint-enable anti-slop/no-runtime-typeof, anti-slop/no-unknown-parameters, anti-slop/no-reflect-get, anti-slop/require-safety-comment-for-type-assertion, anti-slop/no-chained-type-assertions, anti-slop/no-unknown-returns, anti-slop/no-known-value-widening */

/** Conjoin a predicate list into the same `and` node that `a.and(b)` builds. */
export const conjoin = (
  predicates: readonly [AnyExpression, ...(readonly AnyExpression[])],
): Expression => {
  const [first, ...rest] = predicates;

  return rest.length === 0 ? irOf(first) : variadicNode("and", Arr.map(predicates, irOf));
};

const reference = <T>(scope: ReferenceScope, path: readonly string[]): TypedExpression<T> =>
  decorate<T>(Object.freeze({ kind: "reference", scope, path: Object.freeze(path) }));

export const literal = <T extends JsonValue>(value: T): TypedExpression<T> =>
  decorate<T>(Object.freeze({ kind: "literal", value }));

const facades = (operands: readonly AnyExpression[]): readonly AnyExpression[] => operands;

/** Declare a named, versioned, deterministic synchronous expression function. */
export function fn<
  Args extends readonly (JsonValue | undefined)[],
  Result extends JsonValue | undefined,
>(
  name: string,
  version: number,
  implementation: (...args: Args) => Result,
): (
  ...operands: { readonly [K in keyof Args]: ValueExpression<Args[K]> }
) => TypedExpression<Result> {
  if (name.trim().length === 0 || !Number.isSafeInteger(version) || version < 1)
    return declarationMistake({
      code: "invalid-option",
      path: `View.fn(${JSON.stringify(name)}, ${version})`,
      message: "View.fn requires a name and a positive integer version",
    });

  return (...operands) =>
    decorate<Result>(
      Object.freeze({
        kind: "call",
        name,
        version,
        operands: Object.freeze(Arr.map(facades(operands), irOf)),
        // SAFETY: the returned expression builder checks each operand against the corresponding argument.
        // oxlint-disable-next-line typescript/no-unsafe-type-assertion -- Restore the tuple whose values came from the checked operands.
        [Invoke]: (args: readonly (JsonValue | undefined)[]) => implementation(...(args as Args)),
      }),
    );
}

export interface Selectors<Row, Right> {
  readonly row: TypedExpression<Row>;
  readonly left: TypedExpression<Row>;
  readonly right: TypedExpression<Right>;
  readonly keyRef: TypedExpression<unknown>;
  readonly key: (
    ...parts: readonly (
      | TypedExpression<boolean>
      | TypedExpression<number>
      | TypedExpression<string>
    )[]
  ) => TypedExpression<readonly RowKeyValue[]>;
}

type RowKeyValue = boolean | number | string;

export const selectors = <Row, Right = Row>(): Selectors<Row, Right> =>
  Object.freeze({
    row: reference<Row>("row", []),
    left: reference<Row>("left", []),
    right: reference<Right>("right", []),
    keyRef: reference<unknown>("key", []),
    key: (
      ...parts: readonly (
        | TypedExpression<boolean>
        | TypedExpression<number>
        | TypedExpression<string>
      )[]
    ) => variadic<readonly RowKeyValue[]>("key", Arr.map(parts, irOf)),
  });

export const joinSelectors = <Left, Right>(): {
  readonly left: TypedExpression<Left>;
  readonly right: TypedExpression<Right>;
} => {
  const roots = selectors<Left, Right>();

  return Object.freeze({ left: roots.left, right: roots.right });
};

export const parameterReference = <T>(name: string): TypedExpression<T> =>
  reference<T>("parameter", [name]);

/**
 * A declared row key: one field name, or an ordered tuple of field names.
 *
 * Declarations name key fields instead of building key expressions, so one
 * declaration can drive the plan key expression, a catalog's primary-key
 * metadata, and a sink's public collection metadata at once.
 */
export type DeclaredKey = string | readonly string[];

/**
 * Lower a declared key to its canonical row-scoped expression.
 *
 * One field lowers to the field reference. An ordered tuple lowers to the
 * composite `key` operator, preserving the declared field order.
 */
export const keyExpression = (declared: DeclaredKey): Expression => {
  const fields = [declared].flat();

  return Arr.isArray(declared)
    ? variadicNode(
        "key",
        Arr.map(fields, (name) => irOf(reference<RowKeyValue>("row", [name]))),
      )
    : irOf(reference<unknown>("row", fields));
};

export const aggregate = Object.freeze({
  count: (): TypedAggregateExpression<number> =>
    Object.freeze({ kind: "aggregate", function: "count" }),
  sum: (expression: TypedExpression<number>): TypedAggregateExpression<number> =>
    Object.freeze({ kind: "aggregate", function: "sum", expression: irOf(expression) }),
  min: <T extends Ordered>(expression: TypedExpression<T>): TypedAggregateExpression<T> =>
    Object.freeze({ kind: "aggregate", function: "min", expression: irOf(expression) }),
  max: <T extends Ordered>(expression: TypedExpression<T>): TypedAggregateExpression<T> =>
    Object.freeze({ kind: "aggregate", function: "max", expression: irOf(expression) }),
  list: <T extends Ordered>(
    expression: TypedExpression<T>,
  ): TypedAggregateExpression<readonly T[]> =>
    Object.freeze({ kind: "aggregate", function: "list", expression: irOf(expression) }),
});
