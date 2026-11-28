import { DurableState } from "@streamsy/core";
import { Array, Effect, Option, Predicate, Record, Schema } from "effect";
import type { Message } from "./replication.ts";
import {
  tableName,
  type Collections,
  type Json,
  type PgRow,
  type Row,
  type Table,
} from "./options.ts";
import { RelationChanged, RowDecodeFailed, unchangedToast, UnsupportedKey } from "./errors.ts";

/** A pending change for one of the output's collections. */
export type Change = DurableState.Change<Collections>;

const decodeJson = Schema.decodeUnknownEffect(Schema.Json);

/** Turn one driver value into JSON. Today's value conversion, unchanged. */
const json = (row: PgRow, column: string) => {
  const value = row[column];

  if (value instanceof Date) return Effect.succeed(value.toISOString());

  if (Buffer.isBuffer(value)) return Effect.succeed(value.toString("base64"));

  if (Predicate.isBigInt(value)) return Effect.succeed(value.toString());

  return decodeJson(value);
};

/** One row as JSON: one field for each column. */
export const jsonRow = Effect.fnUntraced(function* (table: Table, row: PgRow) {
  const mapped: Record<string, Json> = {};

  for (const column of Record.keys(row)) {
    mapped[column] = yield* json(row, column).pipe(
      Effect.mapError(
        (error) =>
          new RowDecodeFailed({
            table: tableName(table),
            column,
            message: `Column ${column} of ${tableName(table)} is not JSON: ${error.message}`,
            cause: error,
          }),
      ),
    );
  }

  return mapped;
});

/** Apply `map`, then decode with the collection schema. */
export const decodeRow = Effect.fnUntraced(function* (table: Table, row: Row) {
  const mapper = table.map;

  const mapped = mapper
    ? yield* Effect.try({
        try: () => mapper(row),
        catch: (cause) =>
          new RowDecodeFailed({
            table: tableName(table),
            message: `map for ${tableName(table)} threw: ${globalThis.String(cause)}`,
            cause,
          }),
      })
    : row;

  return yield* table.decode(mapped).pipe(
    Effect.mapError(
      (error) =>
        new RowDecodeFailed({
          table: tableName(table),
          message: `Collection ${table.collection} rejected a row of ${tableName(table)}: ${error.message}`,
          cause: error,
        }),
    ),
  );
});

/** The primary-key value of a JSON row. It must be a non-empty string or a finite number. */
export const rowKey = (table: Table, row: Readonly<Record<string, unknown>>) => {
  const value = row[table.key];

  return (Predicate.isString(value) && value.length > 0) ||
    (Predicate.isNumber(value) && Number.isFinite(value))
    ? Effect.succeed(value)
    : Effect.fail(
        new UnsupportedKey({
          table: tableName(table),
          message: `Key ${table.key} of ${tableName(table)} must be a non-empty string or a finite number`,
        }),
      );
};

export interface Decoded {
  readonly key: string | number;
  readonly value: object;
}

/** A driver row as a collection value, with its primary key. */
export const mapRow = Effect.fnUntraced(function* (table: Table, row: PgRow) {
  const values = yield* jsonRow(table, row);
  const key = yield* rowKey(table, values);
  const value = yield* decodeRow(table, values);
  const field = Predicate.hasProperty(value, table.keyField) ? value[table.keyField] : undefined;

  // The decoded row's key field must give the same State key as the primary key.
  if (
    !(Predicate.isString(field) || Predicate.isNumber(field)) ||
    globalThis.String(field) !== globalThis.String(key)
  )
    return yield* new UnsupportedKey({
      table: tableName(table),
      message: `Collection ${table.collection} key ${table.keyField} must equal the primary key ${table.key} of ${tableName(table)} (${globalThis.String(key)})`,
    });

  return { key, value } satisfies Decoded;
});

const keyOnly = Effect.fnUntraced(function* (table: Table, row: PgRow) {
  return yield* rowKey(table, yield* jsonRow(table, row));
});

export const mapChange = Effect.fnUntraced(function* (
  tables: ReadonlyArray<Table>,
  message: Message,
) {
  if (
    message.tag !== "insert" &&
    message.tag !== "update" &&
    message.tag !== "delete" &&
    message.tag !== "relation"
  )
    return [];
  const oid = message.tag === "relation" ? message.relationOid : message.relation.relationOid;

  const table = Option.getOrUndefined(
    Array.findFirst(tables, (candidate) => candidate.oid === oid),
  );

  // Relation messages name their OID directly. Row messages carry the relation object.
  if (table === undefined)
    return yield* new RelationChanged({
      table: "unknown relation",
      message: `Relation ${oid} is not one of the inspected tables`,
    });
  const relation = message.tag === "relation" ? message : message.relation;

  if (
    relation.schema !== table.schema ||
    relation.name !== table.name ||
    (relation.replicaIdentity !== "default" && relation.replicaIdentity !== "full") ||
    (relation.replicaIdentity === "default" && relation.keyColumns.length !== 1) ||
    !Array.some(
      relation.columns,
      (column) => column.name === table.key && column.typeOid === table.keyTypeOid,
    ) ||
    !Array.contains(relation.keyColumns, table.key)
  )
    return yield* new RelationChanged({
      table: tableName(table),
      message: `The name, replica identity or primary key of ${tableName(table)} changed. Re-snapshot`,
    });

  if (message.tag === "relation") return [];
  const type = table.collection;
  const output: Change[] = [];

  const remove = (key: string | number, old: Decoded | undefined) =>
    old === undefined
      ? DurableState.remove(type, key)
      : DurableState.remove(type, key, { oldValue: old.value });

  if (message.tag === "delete") {
    if (message.old) {
      const old = yield* mapRow(table, message.old);
      output.push(remove(old.key, old));
    } else if (message.key) {
      output.push(remove(yield* keyOnly(table, message.key), undefined));
    } else
      return yield* new UnsupportedKey({
        table: tableName(table),
        message: `A delete from ${tableName(table)} has no key`,
      });

    return output;
  }

  // pg-logical-replication 2.6 decodes an unchanged TOAST datum as undefined.
  // Its FULL parser already fills it from old. Keep the same fallback for test feeds.
  const source: Record<string, unknown> = { ...message.new };

  if (message.tag === "update") {
    for (const [column, value] of Record.toEntries(source)) {
      if (value !== undefined) continue;

      if (relation.replicaIdentity !== "full" || message.old?.[column] === undefined)
        return yield* unchangedToast(tableName(table), column);
      source[column] = message.old[column];
    }
  }

  const row = yield* mapRow(table, source);

  if (message.tag === "update") {
    const old = message.old ? yield* mapRow(table, message.old) : undefined;
    const oldKey = old?.key ?? (message.key ? yield* keyOnly(table, message.key) : undefined);

    // A primary-key change is a delete of the old key, then an upsert.
    if (oldKey !== undefined && oldKey !== row.key) output.push(remove(oldKey, old));
  }

  output.push(DurableState.upsert(type, row.value));

  return output;
});
