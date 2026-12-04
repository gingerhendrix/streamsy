import { type DurableState, type StreamAddress, Streamsy, Frontier } from "@streamsy/core";
import { Array, type Effect, Predicate, Record, type Redacted, Schema } from "effect";

export type Json = Schema.Json;

/** A row as JSON: one field for each column. */
export type Row = Readonly<Record<string, Json>>;

/** A row as the driver decoded it, before it becomes JSON. */
export type PgRow = Readonly<Record<string, unknown>>;

/** The output declaration's collections. Their schemas need no services. */
export type Collections = Readonly<
  Record<string, DurableState.Collection<any, any, never, never, any>>
>;

/**
 * A State address from a declaration whose schemas need no decoding or encoding
 * services, for example `AppDb.address()`.
 */
export type Output<Self, C extends Collections> = StreamAddress.StateAddress<C, never, never> &
  Streamsy.Address<DurableState.CollectionsEvent<C>, Self>;

export interface TableOptions {
  /** `"name"` or `"schema.name"`. Default: `public.<collection>`. */
  readonly table?: string;
  /** Runs on the JSON row before the collection schema decodes it. Returns JSON. */
  readonly map?: (row: Row) => Json;
}

export interface Options<Self, C extends Collections> {
  readonly url: Redacted.Redacted;
  /** Must match `/^[a-z_][a-z0-9_]*$/`. */
  readonly publication: string;
  /** Must match `/^[a-z_][a-z0-9_]*$/`. Also the key of the slot record. */
  readonly slot: string;
  /** The State stream that receives every published table, for example `AppDb.address()`. */
  readonly output: Output<Self, C>;
  /** Keyed by collection. A collection with no entry maps to the table `public.<collection>`. */
  readonly tables?: { readonly [K in keyof C]?: TableOptions };
  /** The `stream` value of the frontier row. Default: the slot name. */
  readonly source?: string;
  /** Rows per snapshot page. Default 1000, from 1 to 100000. */
  readonly pageSize?: number;
  /** Changes per transaction before the connector stops. Default 100000. */
  readonly maxTransactionChanges?: number;
  /**
   * Create the slot with `FAILOVER true`, so a standby can take it over. Needs Postgres 17
   * or later. PlanetScale Postgres requires failover slots. Default false.
   */
  readonly failover?: boolean;
}

/** One table of the publication, from the declaration and the options. */
export interface TableSpec {
  /** The collection that receives this table's rows. */
  readonly collection: string;
  readonly schema: string;
  readonly name: string;
  /** The declared key field of the collection. */
  readonly keyField: string;
  /** Decodes a JSON row with the collection schema. */
  readonly decode: (row: Json) => Effect.Effect<object, Schema.SchemaError>;
  readonly map?: (row: Row) => Json;
}

/** Column name to type OID, from `pg_attribute` or from a relation message. */
export type ColumnTypes = Readonly<Record<string, number>>;

/** A table after inspection, with its primary key, relation OID and column types. */
export interface Table extends TableSpec {
  /** The primary-key column. */
  readonly key: string;
  readonly oid: number;
  readonly keyTypeOid: number;
  /** Each column's type OID, from `pg_attribute`. The snapshot copy encodes values with it. */
  readonly types: ColumnTypes;
}

/** The options with every default applied. */
export interface Resolved {
  readonly url: Redacted.Redacted;
  readonly publication: string;
  readonly slot: string;
  readonly output: StreamAddress.StateAddress<Collections, never, never>;
  readonly tables: Array.NonEmptyReadonlyArray<TableSpec>;
  /** The collection declared with `Frontier.collection`, if any. */
  readonly frontier: string | undefined;
  readonly source: string;
  readonly pageSize: number;
  readonly maxTransactionChanges: number;
  readonly failover: boolean;
}

const identifier = /^[a-z_][a-z0-9_]*$/;

const positiveInteger = (name: string, value: number, maximum = Number.MAX_SAFE_INTEGER) => {
  if (!Number.isSafeInteger(value) || value < 1 || value > maximum)
    throw new RangeError(`${name} must be an integer from 1 to ${maximum}`);

  return value;
};

const parseTable = (collection: string, table: string | undefined) => {
  const parts = (table ?? collection).split(".");
  const [first, second] = parts;

  if (parts.length > 2 || Array.some(parts, (part) => part.length === 0) || first === undefined)
    throw new RangeError(`tables.${collection}.table must be "name" or "schema.name"`);

  return second === undefined ? { schema: "public", name: first } : { schema: first, name: second };
};

export const tableName = (table: { readonly schema: string; readonly name: string }) =>
  `${table.schema}.${table.name}`;

export const quoteIdentifier = (name: string) => `"${name.replaceAll('"', '""')}"`;

/** Resolve the options once. A bad value is a defect, so this throws `RangeError`. */
export const resolve = <Self, C extends Collections>(options: Options<Self, C>): Resolved => {
  if (!identifier.test(options.publication))
    throw new RangeError("publication must match /^[a-z_][a-z0-9_]*$/");

  if (!identifier.test(options.slot)) throw new RangeError("slot must match /^[a-z_][a-z0-9_]*$/");

  const source = options.source ?? options.slot;

  if (source.length === 0) throw new RangeError("source must not be empty");

  const collections: Collections = options.output.collections;
  const configured: Readonly<Record<string, TableOptions | undefined>> = options.tables ?? {};

  for (const name of Record.keys(configured))
    if (!Record.has(collections, name))
      throw new RangeError(`tables.${name} names no collection of the output declaration`);

  let frontier: string | undefined = undefined;
  const tables: TableSpec[] = [];

  for (const [collection, declared] of Record.toEntries(collections)) {
    if (declared.schema === Frontier.Row) {
      if (frontier !== undefined)
        throw new RangeError(
          `Only one collection may use Frontier.Row: ${frontier} and ${collection}`,
        );

      if (declared.key !== "stream")
        throw new RangeError(`Frontier collection ${collection} must use the key "stream"`);

      if (configured[collection] !== undefined)
        throw new RangeError(`tables.${collection} names the frontier collection`);
      frontier = collection;
      continue;
    }

    const table = configured[collection];
    const key: unknown = declared.key;

    if (!Predicate.isString(key))
      throw new RangeError(`Collection ${collection} must use a string key field`);
    const { schema, name } = parseTable(collection, table?.table);
    // Rows arrive as JSON, so decode them as a reader decodes the wire.
    const decode = Schema.decodeUnknownEffect(Schema.toCodecJson(declared.schema));
    const map = table?.map;

    tables.push(
      map === undefined
        ? { collection, schema, name, keyField: key, decode }
        : { collection, schema, name, keyField: key, decode, map },
    );
  }

  if (!Array.isArrayNonEmpty(tables))
    throw new RangeError("The output declaration must have a collection for at least one table");

  const names = Array.map(tables, tableName);

  for (const [index, name] of names.entries())
    if (names.indexOf(name) !== index)
      throw new RangeError(`Two collections map to the table ${name}`);

  return {
    url: options.url,
    publication: options.publication,
    slot: options.slot,
    output: options.output,
    tables,
    frontier,
    source,
    pageSize: positiveInteger("pageSize", options.pageSize ?? 1000, 100000),
    maxTransactionChanges: positiveInteger(
      "maxTransactionChanges",
      options.maxTransactionChanges ?? 100000,
    ),
    failover: options.failover ?? false,
  };
};
