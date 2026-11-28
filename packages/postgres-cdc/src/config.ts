import { Schema } from "effect";

export const ConnectionConfig = Schema.Struct({
  url: Schema.NonEmptyString,
  publication: Schema.String.check(Schema.isPattern(/^[a-z_][a-z0-9_]*$/)),
  slot: Schema.String.check(Schema.isPattern(/^[a-z_][a-z0-9_]*$/)),
  prefix: Schema.optionalKey(Schema.NonEmptyString),
  layout: Schema.optionalKey(Schema.Literals(["publication", "table"])),
  maxTransactionChanges: Schema.optionalKey(Schema.Int.check(Schema.isGreaterThan(0))),
  pageSize: Schema.optionalKey(Schema.Int.check(Schema.isBetween({ minimum: 1, maximum: 100000 }))),
});

export interface ConnectionConfig extends Schema.Schema.Type<typeof ConnectionConfig> {}

export type Json = Schema.Json;

export type Row = Readonly<Record<string, Json>>;

export const PgRow = Schema.Record(Schema.String, Schema.Unknown);

export type PgRow = typeof PgRow.Type;

export interface TableConfig {
  readonly schema?: string;
  readonly name: string;
  readonly map?: (row: PgRow) => Row;
  readonly valueSchema?: Schema.Codec<Row>;
}

export const CdcConfig = Schema.Struct({
  ...ConnectionConfig.fields,
  tables: Schema.NonEmptyArray(
    Schema.Struct({
      schema: Schema.optionalKey(Schema.NonEmptyString),
      name: Schema.NonEmptyString,
    }),
  ),
});

export interface CdcConfig extends ConnectionConfig {
  readonly tables: ReadonlyArray<TableConfig>;
}

export interface Table extends TableConfig {
  readonly schema: string;
  readonly key: string;
  readonly oid: number;
  readonly keyTypeOid: number;
}

export const tableName = (table: { readonly schema?: string; readonly name: string }) =>
  `${table.schema ?? "public"}.${table.name}`;

export const collectionName = (table: { readonly schema?: string; readonly name: string }) =>
  (table.schema ?? "public") === "public" ? table.name : tableName(table);

export const streamId = (config: CdcConfig) => `${config.prefix ?? "pg"}.${config.publication}`;

export const tableStreamId = (config: CdcConfig, table: TableConfig) =>
  `${config.prefix ?? "pg"}.${tableName(table)}`;

export const quoteIdentifier = (name: string) => `"${name.replaceAll('"', '""')}"`;
