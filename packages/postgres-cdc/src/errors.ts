import { Schema } from "effect";

export class PostgresUnavailable extends Schema.TaggedError<
  PostgresUnavailable,
  { readonly brand: unique symbol }
>()("PostgresUnavailable", { cause: Schema.Defect() }) {}

export class ReplicationDisconnected extends Schema.TaggedError<
  ReplicationDisconnected,
  { readonly brand: unique symbol }
>()("ReplicationDisconnected", { cause: Schema.Defect() }) {}

export class UnsupportedKey extends Schema.TaggedError<
  UnsupportedKey,
  { readonly brand: unique symbol }
>()("UnsupportedKey", { table: Schema.String, detail: Schema.String }) {}

export class DecodePoison extends Schema.TaggedError<
  DecodePoison,
  { readonly brand: unique symbol }
>()("DecodePoison", { table: Schema.String, column: Schema.String, cause: Schema.Defect() }) {}

export class PublicationMismatch extends Schema.TaggedError<
  PublicationMismatch,
  { readonly brand: unique symbol }
>()("PublicationMismatch", { detail: Schema.String }) {}

export class RelationChanged extends Schema.TaggedError<
  RelationChanged,
  { readonly brand: unique symbol }
>()("RelationChanged", { table: Schema.String }) {}

export class UnchangedToast extends Schema.TaggedError<
  UnchangedToast,
  { readonly brand: unique symbol }
>()("UnchangedToast", {
  table: Schema.String,
  column: Schema.String,
}) {
  override get message() {
    return `Unchanged TOAST value in ${this.table}.${this.column}; use REPLICA IDENTITY FULL and re-snapshot`;
  }
}

export class TransactionTooLarge extends Schema.TaggedError<
  TransactionTooLarge,
  { readonly brand: unique symbol }
>()("TransactionTooLarge", {
  txid: Schema.String,
  limit: Schema.Int,
}) {
  override get message() {
    return `Transaction ${this.txid} exceeds maxTransactionChanges (${this.limit})`;
  }
}
