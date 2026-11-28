import { PgTypes } from "@effect/sql-pg";
import { DurableState } from "@streamsy/core";
import { Array, Effect, Option, Predicate, Record, Result, Schema } from "effect";
import { Base64 } from "effect/encoding";
import type { Pgoutput } from "pg-logical-replication";
import type { Message } from "./replication.ts";
import {
  tableName,
  type Collections,
  type ColumnTypes,
  type Json,
  type PgRow,
  type Row,
  type Table,
} from "./options.ts";
import { RelationChanged, RowDecodeFailed, unchangedToast, UnsupportedKey } from "./errors.ts";

/** A pending change for one of the output's collections. */
export type Change = DurableState.Change<Collections>;

const decodeJson = Schema.decodeUnknownResult(Schema.Json);

const OID = { time: 1083, interval: 1186 } as const;

const MICROS_PER_SECOND = 1_000_000n;

const pad = (value: bigint, width = 2) => value.toString().padStart(width, "0");

/** The fraction of a second, without trailing zeros, or "" when it is zero. */
const fraction = (micros: bigint) => (micros === 0n ? "" : `.${pad(micros, 6).replace(/0+$/, "")}`);

/** `time` as `HH:MM:SS`, with up to 6 fractional digits when they are not zero. */
const formatTime = (micros: bigint) => {
  const seconds = micros / MICROS_PER_SECOND;

  return `${pad(seconds / 3600n)}:${pad((seconds / 60n) % 60n)}:${pad(seconds % 60n)}${fraction(micros % MICROS_PER_SECOND)}`;
};

const INT32_MAX = 2147483647;

const INT64_MAX = 9223372036854775807n;

const abs = (value: bigint) => (value < 0n ? -value : value);

const part = (value: bigint | number, unit: string) =>
  value === 0 || value === 0n ? "" : `${value}${unit}`;

/**
 * `interval` as an ISO 8601 duration, in the form Postgres prints with
 * `IntervalStyle = iso_8601`: each part carries its own sign, for example `P1Y-2M3DT-4H`.
 * Postgres accepts this form as input.
 */
const formatInterval = (months: number, days: number, micros: bigint) => {
  if (months === INT32_MAX && days === INT32_MAX && micros === INT64_MAX) return "infinity";

  if (months === -INT32_MAX - 1 && days === -INT32_MAX - 1 && micros === -INT64_MAX - 1n)
    return "-infinity";

  if (months === 0 && days === 0 && micros === 0n) return "PT0S";

  const hours = micros / 3600_000_000n;
  const minutes = (micros / 60_000_000n) % 60n;
  const seconds = (micros / MICROS_PER_SECOND) % 60n;
  const fractional = micros % MICROS_PER_SECOND;
  const date = `P${part(Math.trunc(months / 12), "Y")}${part(months % 12, "M")}${part(days, "D")}`;

  if (micros === 0n) return date;

  const second =
    seconds === 0n && fractional === 0n
      ? ""
      : `${seconds < 0n || fractional < 0n ? "-" : ""}${abs(seconds)}${fraction(abs(fractional))}S`;

  return `${date}T${part(hours, "H")}${part(minutes, "M")}${second}`;
};

const isInterval = (
  value: unknown,
): value is { readonly months: number; readonly days: number; readonly microseconds: bigint } =>
  Predicate.hasProperty(value, "months") &&
  Predicate.hasProperty(value, "days") &&
  Predicate.hasProperty(value, "microseconds") &&
  Predicate.isNumber(value.months) &&
  Predicate.isNumber(value.days) &&
  Predicate.isBigInt(value.microseconds);

/**
 * One column value as JSON, for the snapshot and the live path alike. The value is
 * what `PgTypes` decodes, or what pgoutput sent as text for a type without a binary
 * form. `date` stays `YYYY-MM-DD`, `time` becomes `HH:MM:SS[.ffffff]`, `interval` an
 * ISO 8601 duration, `bytea` base64, a timestamp ISO text and any other bigint decimal
 * text. Any other value must already be JSON.
 */
// oxlint-disable-next-line anti-slop/no-unknown-parameters -- Driver boundary: the value is checked here before it enters JSON.
export const encodeValue = (typeOid: number, value: unknown): Result.Result<Json, string> => {
  if (value === null) return Result.succeed(null);

  if (value instanceof Uint8Array) return Result.succeed(Base64.encode(value));

  if (value instanceof Date)
    return Number.isNaN(value.getTime())
      ? Result.fail("an infinite timestamp has no JSON form")
      : Result.succeed(value.toISOString());

  if (Predicate.isBigInt(value))
    return Result.succeed(typeOid === OID.time ? formatTime(value) : value.toString());

  if (typeOid === OID.interval && isInterval(value))
    return Result.succeed(formatInterval(value.months, value.days, value.microseconds));

  return Result.mapError(decodeJson(value), (error) => error.message);
};

/** One row as JSON: one field for each column. */
export const jsonRow = Effect.fnUntraced(function* (table: Table, row: PgRow, types: ColumnTypes) {
  const mapped: Record<string, Json> = {};

  for (const column of Record.keys(row)) {
    const encoded = encodeValue(types[column] ?? 0, row[column]);

    if (Result.isFailure(encoded))
      return yield* new RowDecodeFailed({
        table: tableName(table),
        column,
        message: `Column ${column} of ${tableName(table)} is not JSON: ${encoded.failure}`,
      });
    mapped[column] = encoded.success;
  }

  return mapped;
});

/**
 * Decode a pgoutput tuple. Binary values arrive as raw bytes and `PgTypes` decodes
 * them by type OID. A value pgoutput sent as text stays as the library parsed it.
 * `undefined`, an unchanged TOAST value, stays `undefined`.
 */
export const decodeTuple = Effect.fnUntraced(function* (
  table: Table,
  relation: Pgoutput.MessageRelation,
  tuple: PgRow,
) {
  const decoded: Record<string, unknown> = {};
  const types = relationTypes(relation);

  // A key tuple holds only the key columns, so walk the tuple, not the relation.
  for (const name of Record.keys(tuple)) {
    const value = tuple[name];
    const typeOid = types[name] ?? 0;

    if (!(value instanceof Uint8Array)) {
      decoded[name] = value;
      continue;
    }

    const result = PgTypes.decode(value, typeOid, 1);

    if (Result.isFailure(result))
      return yield* new RowDecodeFailed({
        table: tableName(table),
        column: name,
        message: `Column ${name} of ${tableName(table)} (type OID ${typeOid}) does not decode: ${result.failure.message}`,
        cause: result.failure,
      });
    decoded[name] = result.success;
  }

  return decoded;
});

/** Column name to type OID of a relation message. */
export const relationTypes = (relation: Pgoutput.MessageRelation): ColumnTypes =>
  Record.fromEntries(Array.map(relation.columns, (column) => [column.name, column.typeOid]));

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

/** A decoded row as a collection value, with its primary key. */
export const mapRow = Effect.fnUntraced(function* (table: Table, row: PgRow, types: ColumnTypes) {
  const values = yield* jsonRow(table, row, types);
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

const keyOnly = Effect.fnUntraced(function* (table: Table, row: PgRow, types: ColumnTypes) {
  return yield* rowKey(table, yield* jsonRow(table, row, types));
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
  const types = relationTypes(relation);
  const decode = (tuple: PgRow) => decodeTuple(table, relation, tuple);
  const output: Change[] = [];

  const remove = (key: string | number, old: Decoded | undefined) =>
    old === undefined
      ? DurableState.remove(type, key)
      : DurableState.remove(type, key, { oldValue: old.value });

  if (message.tag === "delete") {
    if (message.old) {
      const old = yield* mapRow(table, yield* decode(message.old), types);
      output.push(remove(old.key, old));
    } else if (message.key) {
      output.push(remove(yield* keyOnly(table, yield* decode(message.key), types), undefined));
    } else
      return yield* new UnsupportedKey({
        table: tableName(table),
        message: `A delete from ${tableName(table)} has no key`,
      });

    return output;
  }

  // pg-logical-replication 2.6 decodes an unchanged TOAST datum as undefined.
  // Its FULL parser already fills it from old. Keep the same fallback for test feeds.
  const source: Record<string, unknown> = { ...(yield* decode(message.new)) };
  const old = message.tag === "update" && message.old ? yield* decode(message.old) : undefined;

  if (message.tag === "update") {
    for (const [column, value] of Record.toEntries(source)) {
      if (value !== undefined) continue;

      if (relation.replicaIdentity !== "full" || old?.[column] === undefined)
        return yield* unchangedToast(tableName(table), column);
      source[column] = old[column];
    }
  }

  const row = yield* mapRow(table, source, types);

  if (message.tag === "update") {
    const oldRow = old ? yield* mapRow(table, old, types) : undefined;

    const oldKey =
      oldRow?.key ??
      (message.key ? yield* keyOnly(table, yield* decode(message.key), types) : undefined);

    // A primary-key change is a delete of the old key, then an upsert.
    if (oldKey !== undefined && oldKey !== row.key) output.push(remove(oldKey, oldRow));
  }

  output.push(DurableState.upsert(type, row.value));

  return output;
});
