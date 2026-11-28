import { DurableState, StreamAddress, Streamsy } from "@streamsy/core";
import { Array, Effect, Option, Predicate, Record, Schema } from "effect";
import type { Message } from "./replication.ts";

import {
  collectionName,
  tableName,
  type Json,
  type PgRow,
  type Row,
  type Table,
} from "./options.ts";
import { DecodePoison, RelationChanged, UnchangedToast, UnsupportedKey } from "./errors.ts";

// oxlint-disable-next-line anti-slop/no-unknown-parameters -- pg-types boundary: validate each decoded value before it enters JSON output.
const json = (value: unknown): Json => {
  if (value instanceof Date) return value.toISOString();

  if (Buffer.isBuffer(value)) return value.toString("base64");

  if (Predicate.isBigInt(value)) return value.toString();

  return Schema.decodeUnknownSync(Schema.Json)(value);
};

export const mapRow = Effect.fn("Cdc.mapRow")(function* (table: Table, row: PgRow) {
  const mapped: Record<string, Json> = {};
  const mapper = table.map;

  if (mapper) {
    return yield* Effect.try({
      try: () => mapper(row),
      catch: (cause) => new DecodePoison({ table: tableName(table), column: "*", cause }),
    }).pipe(
      Effect.flatMap((value) =>
        // oxlint-disable-next-line effecttsgo/prefer-typed-schema-decoder -- Imported unchanged; the row decoder is redesigned later.
        Schema.decodeUnknownEffect(table.valueSchema ?? Schema.Record(Schema.String, Schema.Json))(
          value,
        ),
      ),
      Effect.mapError((cause) => new DecodePoison({ table: tableName(table), column: "*", cause })),
    );
  }

  for (const [column, value] of Record.toEntries(row)) {
    mapped[column] = yield* Effect.try({
      try: () => json(value),
      catch: (cause) => new DecodePoison({ table: tableName(table), column, cause }),
    });
  }

  // oxlint-disable-next-line effecttsgo/prefer-typed-schema-decoder -- Imported unchanged; the row decoder is redesigned later.
  return yield* Schema.decodeUnknownEffect(
    table.valueSchema ?? Schema.Record(Schema.String, Schema.Json),
  )(mapped).pipe(
    Effect.mapError((cause) => new DecodePoison({ table: tableName(table), column: "*", cause })),
  );
});

export const rowKey = (table: Table, row: Row | PgRow) => {
  const value = row[table.key];

  return (Predicate.isString(value) && value.length > 0) ||
    (Predicate.isNumber(value) && Number.isFinite(value))
    ? Effect.succeed(value)
    : Effect.fail(
        new UnsupportedKey({
          table: tableName(table),
          detail: `Key ${table.key} must map to a non-empty string or finite number`,
        }),
      );
};

export type Collections = Record<
  string,
  { readonly schema: Schema.Codec<Row>; readonly key: never }
>;

export type Event = StreamAddress.CollectionsEvent<Collections>;

export type Entry = DurableState.Entry<Collections>;

export interface Pending {
  readonly entry: DurableState.Change<Collections>;
  readonly operation: "insert" | "update" | "delete";
}

export const dataAddress = (id: string, tables: ReadonlyArray<Table>) => {
  const collections: Collections = {};

  for (const table of tables) {
    // SAFETY: StateKey cannot express a runtime-discovered column in a JSON dictionary. rowKey validates it before every append.
    collections[collectionName(table)] = {
      schema: table.valueSchema ?? Schema.Record(Schema.String, Schema.Json),
      // oxlint-disable-next-line typescript/no-unsafe-type-assertion -- See the SAFETY comment above.
      key: table.key as never,
    };
  }

  const Declaration = StreamsyState(id, collections);

  return Declaration.address({});
};

// A distinct declaration per connector keeps dynamic collections on the owning State address.
const StreamsyState = (id: string, collections: Collections) =>
  Streamsy.state()("PostgresCdc", id, { params: {}, collections });

export const mapChange = Effect.fn("Cdc.mapChange")(function* (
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

  // Relation messages name their OID directly; row messages retain the relation object.
  if (table === undefined) return yield* new RelationChanged({ table: "unknown relation" });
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
    return yield* new RelationChanged({ table: tableName(table) });

  if (message.tag === "relation") return [];
  const type = collectionName(table);
  const output: Pending[] = [];

  if (message.tag === "delete") {
    const source = message.old ?? message.key;

    if (!source)
      return yield* new UnsupportedKey({ table: tableName(table), detail: "Delete has no key" });
    const old = message.old ? yield* mapRow(table, message.old) : undefined;
    const key = yield* rowKey(table, old ?? source);
    output.push({
      entry: DurableState.remove<string, Row>(
        type,
        key,
        old === undefined ? undefined : { oldValue: old },
      ),
      operation: "delete",
    });
  } else {
    // pg-logical-replication 2.6 decodes an unchanged TOAST datum as undefined;
    // its FULL parser already fills it from old. Keep the same fallback for test feeds.
    const source: Record<string, unknown> = { ...message.new };

    if (message.tag === "update") {
      for (const [column, value] of Record.toEntries(source)) {
        if (value !== undefined) continue;

        if (relation.replicaIdentity !== "full" || message.old?.[column] === undefined)
          return yield* new UnchangedToast({ table: tableName(table), column });
        source[column] = message.old[column];
      }
    }

    const value = yield* mapRow(table, source);
    const key = yield* rowKey(table, value);

    if (message.tag === "update") {
      const oldSource = message.old ?? message.key;

      if (oldSource) {
        const old = message.old ? yield* mapRow(table, message.old) : undefined;
        const oldKey = yield* rowKey(table, old ?? oldSource);

        if (oldKey !== key)
          output.push({
            entry: DurableState.remove<string, Row>(
              type,
              oldKey,
              old === undefined ? undefined : { oldValue: old },
            ),
            operation: "delete",
          });
      }
    }

    output.push({ entry: DurableState.upsert(type, value), operation: message.tag });
  }

  return output;
});
