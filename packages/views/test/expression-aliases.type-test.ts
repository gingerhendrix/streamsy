/** The package exports `TypedExpression`, not the `Reference` and `BooleanExpression` aliases. */
import type { TypedExpression } from "../src/index.ts";
// @ts-expect-error use TypedExpression<T>
import type { Reference } from "../src/index.ts";
// @ts-expect-error use TypedExpression<boolean>
import type { BooleanExpression } from "../src/index.ts";

export type Row = TypedExpression<{ readonly id: string }>;

export type Predicate = TypedExpression<boolean>;

export type Removed = [Reference<unknown>, BooleanExpression];
