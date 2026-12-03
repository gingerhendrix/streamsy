import { Schema } from "effect";

/*
 * Why a row failed in a view. Each reason is a tagged error with a message, so a caller narrows it
 * with `Effect.catchReason("ViewDataFault", tag, ...)` and never reads text.
 */

const reasonFields = { message: Schema.String };

/** An expression needed a value the row does not have, as `unwrap` of an absent field. */
export class AbsentValue extends Schema.TaggedError<
  AbsentValue,
  { readonly brand: unique symbol }
>()("AbsentValue", reasonFields) {}

/** A value has the wrong JSON type for its operator, as a filter predicate that is not Boolean. */
export class TypeMismatch extends Schema.TaggedError<
  TypeMismatch,
  { readonly brand: unique symbol }
>()("TypeMismatch", reasonFields) {}

/** A sum or an addition produced a number that is not finite. */
export class NumericOverflow extends Schema.TaggedError<
  NumericOverflow,
  { readonly brand: unique symbol }
>()("NumericOverflow", reasonFields) {}

/** An input key disagrees with the key its row gives under the source key expression. */
export class KeyMismatch extends Schema.TaggedError<
  KeyMismatch,
  { readonly brand: unique symbol }
>()("KeyMismatch", reasonFields) {}

/** A key that a State output or the operator store cannot hold. */
export class InvalidKey extends Schema.TaggedError<InvalidKey, { readonly brand: unique symbol }>()(
  "InvalidKey",
  reasonFields,
) {}

/** Two rows of one view have the same output key. */
export class DuplicateOutputKey extends Schema.TaggedError<
  DuplicateOutputKey,
  { readonly brand: unique symbol }
>()("DuplicateOutputKey", reasonFields) {}

/** A unit changed more relation keys than `maxAffectedKeys`. */
export class AffectedKeysExceeded extends Schema.TaggedError<
  AffectedKeysExceeded,
  { readonly brand: unique symbol }
>()("AffectedKeysExceeded", { ...reasonFields, limit: Schema.Finite }) {}

/** A routed row's route values do not make a valid output stream address. */
export class UnroutableRow extends Schema.TaggedError<
  UnroutableRow,
  { readonly brand: unique symbol }
>()("UnroutableRow", reasonFields) {}

/** A `View.fn` implementation threw. `cause` is what it threw. */
export class FunctionFailed extends Schema.TaggedError<
  FunctionFailed,
  { readonly brand: unique symbol }
>()("FunctionFailed", {
  ...reasonFields,
  // The plan names this field `name`. String(reason) then starts with the View.fn name.
  // oxlint-disable-next-line effecttsgo/error-payload-shadows-name -- The field is the View.fn name, as the plan specifies.
  name: Schema.String,
  version: Schema.Finite,
  cause: Schema.Defect(),
}) {}

/** A join alias names a field of the left row, which the joined value would replace. */
export class AliasShadowsField extends Schema.TaggedError<
  AliasShadowsField,
  { readonly brand: unique symbol }
>()("AliasShadowsField", { ...reasonFields, alias: Schema.String }) {}

export const ViewDataReason = Schema.Union([
  AbsentValue,
  TypeMismatch,
  NumericOverflow,
  KeyMismatch,
  InvalidKey,
  DuplicateOutputKey,
  AffectedKeysExceeded,
  UnroutableRow,
  FunctionFailed,
  AliasShadowsField,
]);

export type ViewDataReason = typeof ViewDataReason.Type;

/**
 * A `TypeError` that carries the reason a row failed. Expression evaluation throws it, and
 * `checkData` turns it into a `ViewDataFault` at the operator that evaluated the row.
 */
export class DataReasonError extends TypeError {
  constructor(readonly reason: ViewDataReason) {
    super(reason.message);
    this.name = "DataReasonError";
  }
}
