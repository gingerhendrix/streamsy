import { DurableState, MemoryStorage, StreamAddress, Streamsy } from "@streamsy/core";
import { Streams, StreamsReader } from "@streamsy/core/protocol";
import { Array, Effect, Layer, Option, Redacted, Schema } from "effect";
import type { Pgoutput } from "pg-logical-replication";
import { resolve, type Options, type Table, type TableSpec } from "../../src/options.ts";
import { outputLayer, Slots } from "../../src/output.ts";

/** The test tables' rows. Undeclared columns are dropped by the schema. */
export const Row = Schema.Struct({
  id: Schema.Union([Schema.Finite, Schema.String]),
  name: Schema.optionalKey(Schema.NullOr(Schema.String)),
  extra: Schema.optionalKey(Schema.NullOr(Schema.String)),
});

export type Row = typeof Row.Type;

export class TestDb extends Streamsy.state<TestDb>()("PostgresCdcTest/Db", "pg/changes", {
  collections: {
    projects: { schema: Row, key: "id" },
    labels: { schema: Row, key: "id" },
  },
}) {}

export const output = TestDb.singleton;

export const options = {
  url: Redacted.make("postgres://unused"),
  publication: "changes",
  slot: "changes_slot",
  output,
} satisfies Options<TestDb, typeof TestDb.collections>;

export const resolved = resolve(options);

const spec = (collection: string): TableSpec =>
  Option.getOrThrow(Array.findFirst(resolved.tables, (table) => table.collection === collection));

/** The fixture tables' column types: `id int4`, `name text`, `extra text`. */
export const types = { id: 23, name: 25, extra: 25 };

export const projects: Table = { ...spec("projects"), key: "id", oid: 1, keyTypeOid: 23, types };

export const labels: Table = { ...spec("labels"), key: "id", oid: 2, keyTypeOid: 23, types };

/** Memory storage with the test declaration and the slot record stream bound. */
export const storage = MemoryStorage.layer(Streamsy.group(TestDb, Slots));

/** The connector output over memory storage. The bound services stay exposed. */
export const memoryOutput = Layer.unwrap(
  Effect.gen(function* () {
    return outputLayer(resolved, (yield* TestDb).singleton, yield* Slots);
  }),
).pipe(Layer.provideMerge(storage));

/** The output stream's decoded events. */
export const events = Effect.gen(function* () {
  return (yield* (yield* TestDb).singleton.collect()).items;
});

/** The output stream's items as stored JSON. */
export const wire = Effect.gen(function* () {
  const db = (yield* TestDb).singleton;

  return (yield* Streams.collect(StreamAddress.json(output.id, { schema: Schema.Json })).pipe(
    Effect.provideService(StreamsReader, db.wire),
  )).items;
});

export const materialize = (
  items: ReadonlyArray<DurableState.CollectionsEvent<typeof TestDb.collections>>,
) => DurableState.materialize(DurableState.materialized(output), items);

/** The slot record stream's items. */
export const slotRecords = Effect.gen(function* () {
  return (yield* (yield* Slots).at({ slot: options.slot }).collect()).items;
});

export const relation = (table: Table, full = false): Pgoutput.MessageRelation => ({
  tag: "relation",
  relationOid: table.oid,
  schema: table.schema,
  name: table.name,
  replicaIdentity: full ? "full" : "default",
  keyColumns: [table.key],
  columns: [
    {
      name: table.key,
      flags: 1,
      typeOid: 23,
      typeMod: -1,
      typeSchema: null,
      typeName: null,
      parser: (value) => value,
    },
    {
      name: "name",
      flags: 0,
      typeOid: 25,
      typeMod: -1,
      typeSchema: null,
      typeName: null,
      parser: (value) => value,
    },
  ],
});

export const begin: Pgoutput.MessageBegin = {
  tag: "begin",
  xid: 41,
  commitLsn: "0/100",
  commitTime: 1700000000000000n,
};

export const commit: Pgoutput.MessageCommit = {
  tag: "commit",
  flags: 0,
  commitLsn: "0/100",
  commitEndLsn: "0/120",
  commitTime: 1700000000000000n,
};
