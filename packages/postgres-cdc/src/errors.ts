import type { Streams } from "@streamsy/core/protocol";
import { Predicate, Schema } from "effect";

/** The connector step that met a Postgres failure. */
export const Operation = Schema.Literals([
  "inspect",
  "drop-slot",
  "export-snapshot",
  "copy",
  "connect",
  "stream",
  "acknowledge",
]);

export type Operation = typeof Operation.Type;

/**
 * A Postgres or driver failure. `isRetryable` is set where the failure is classified.
 * `sqlState` is the Postgres SQLSTATE when the server reported one.
 */
export class PostgresFault extends Schema.TaggedError<
  PostgresFault,
  { readonly brand: unique symbol }
>()("PostgresFault", {
  operation: Operation,
  message: Schema.String,
  isRetryable: Schema.Boolean,
  sqlState: Schema.optionalKey(Schema.String),
  cause: Schema.optionalKey(Schema.Defect()),
}) {}

/** The publication does not match the declaration, or it filters rows, columns or operations. */
export class PublicationMismatch extends Schema.TaggedError<
  PublicationMismatch,
  { readonly brand: unique symbol }
>()("PublicationMismatch", { message: Schema.String }) {}

/** A table key the connector cannot map to one State key. */
export class UnsupportedKey extends Schema.TaggedError<
  UnsupportedKey,
  { readonly brand: unique symbol }
>()("UnsupportedKey", { table: Schema.String, message: Schema.String }) {}

/** A relation message no longer matches the table that the connector inspected. */
export class RelationChanged extends Schema.TaggedError<
  RelationChanged,
  { readonly brand: unique symbol }
>()("RelationChanged", { table: Schema.String, message: Schema.String }) {}

/** An update omitted an unchanged TOAST value that DEFAULT replica identity cannot supply. */
export class UnchangedToast extends Schema.TaggedError<
  UnchangedToast,
  { readonly brand: unique symbol }
>()("UnchangedToast", { table: Schema.String, column: Schema.String, message: Schema.String }) {}

/** A transaction has more changes than `maxTransactionChanges`. */
export class TransactionTooLarge extends Schema.TaggedError<
  TransactionTooLarge,
  { readonly brand: unique symbol }
>()("TransactionTooLarge", { txid: Schema.String, limit: Schema.Int, message: Schema.String }) {}

/** A row value is not JSON, `map` threw, or the collection schema rejected the row. */
export class RowDecodeFailed extends Schema.TaggedError<
  RowDecodeFailed,
  { readonly brand: unique symbol }
>()("RowDecodeFailed", {
  table: Schema.String,
  column: Schema.optionalKey(Schema.String),
  message: Schema.String,
  cause: Schema.optionalKey(Schema.Defect()),
}) {}

export type PostgresCdcError =
  | PostgresFault
  | PublicationMismatch
  | UnsupportedKey
  | RelationChanged
  | UnchangedToast
  | TransactionTooLarge
  | RowDecodeFailed
  | Streams.AppendFailure
  | Streams.CreateFailure
  | Streams.ReadFailure;

export const unchangedToast = (table: string, column: string) =>
  new UnchangedToast({
    table,
    column,
    message: `Unchanged TOAST value in ${table}.${column}. Use REPLICA IDENTITY FULL and re-snapshot`,
  });

export const transactionTooLarge = (txid: string, limit: number) =>
  new TransactionTooLarge({
    txid,
    limit,
    message: `Transaction ${txid} exceeds maxTransactionChanges (${limit})`,
  });

const sqlState = /^[0-9A-Z]{5}$/;

/** Retryable SQLSTATE classes: connection, rollback, resources, object in use, shutdown. */
const retryableClasses = new Set(["08", "40", "53", "55", "57"]);

/** Find the SQLSTATE in a driver error or in the causes it wraps, such as an `SqlError`. */
export const findSqlState = (cause: unknown): string | undefined => {
  let current = cause;

  for (let depth = 0; depth < 5 && Predicate.isObject(current); depth++) {
    // A Postgres server error has a severity. Node socket errors have codes such as EPIPE.
    if (Predicate.hasProperty(current, "code") && Predicate.hasProperty(current, "severity")) {
      const code = current.code;

      if (Predicate.isString(code) && sqlState.test(code)) return code;
    }

    current = Predicate.hasProperty(current, "reason")
      ? current.reason
      : Predicate.hasProperty(current, "cause")
        ? current.cause
        : undefined;
  }

  return undefined;
};

/** A failure without a SQLSTATE is a socket or connection failure, and is retried. */
export const isRetryableCause = (cause: unknown) => {
  const code = findSqlState(cause);

  return code === undefined || retryableClasses.has(code.slice(0, 2));
};

const describe = (cause: unknown) => {
  if (Predicate.isString(cause)) return cause;

  if (Predicate.hasProperty(cause, "message") && Predicate.isString(cause.message))
    return cause.message;

  return "Unknown failure";
};

/** Classify a driver failure at the point where the connector meets it. */
export const postgresFault = (operation: Operation, cause: unknown) => {
  const code = findSqlState(cause);

  if (code === undefined)
    return new PostgresFault({
      operation,
      message: describe(cause),
      isRetryable: isRetryableCause(cause),
      cause,
    });

  return new PostgresFault({
    operation,
    message: `${describe(cause)} (SQLSTATE ${code})`,
    isRetryable: isRetryableCause(cause),
    sqlState: code,
    cause,
  });
};

/** A result that does not decode is not retried. */
export const malformedResult = (operation: Operation, cause: unknown) =>
  new PostgresFault({
    operation,
    message: `Postgres returned an unexpected ${operation} result: ${describe(cause)}`,
    isRetryable: false,
    cause,
  });
