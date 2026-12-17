// The accepted storage contract explicitly names StorageShape.
/* oxlint-disable anti-slop/no-shape-in-symbol-names */
import {
  MAX_PRODUCER_ID_LENGTH,
  OWNER_RECORDS_LIST_UNSUPPORTED,
  fitKey,
  buildStorageOwner,
  OwnerBackend,
  hasReplacedPrefix,
  headOffset,
  isPrefixReplaced,
  type OwnerRecordsApi,
  ZERO_OFFSET,
} from "@streamsy/core/internal";
import {
  Array,
  Context,
  Effect,
  Layer,
  Option,
  Order,
  Predicate,
  Schema,
  type Scope,
  type Stream,
} from "effect";
import {
  type Streamsy,
  ChangeSnapshot,
  type MessageWindow,
  StreamsyOffset,
  ProducerState,
  StorageFault,
  StorageOwner,
  type StorageShape,
  StoredMessage,
  StreamId,
  StreamRecord,
  type HeadMessage,
  HeadMessages,
  type Mutation,
  type MutationApplied,
  MutationRejected,
  Mutations,
  type Operation,
  OperationResults,
  type OperationResult,
  type RecordPatch,
} from "@streamsy/core";
import { Protocol, type StreamsReader, type StreamsWriter } from "@streamsy/core/protocol";
import { Reactivity } from "effect/reactivity";
import { SqlClient, SqlError } from "effect/sql";
import {
  BoundaryRuntimeService,
  boundaryLayer,
  sharedSqlClientLayer,
  type BoundaryTestProbe,
  type BoundaryRuntime,
} from "./boundary.ts";
import { migrate } from "./migrations.ts";
import { sqlProjectionMarks } from "./projection-marks.ts";
import { MYSQL_OWNER_KEY_LENGTH } from "./schema.ts";
import {
  DEFAULT_TRANSACTION_RETRY_ATTEMPTS,
  DEFAULT_TRANSACTION_RETRY_DELAY_MS,
  transactionRetryPolicy,
} from "./transaction-retry.ts";

export const DEFAULT_REPAIR_INTERVAL_MS = 1_000;

export { DEFAULT_TRANSACTION_RETRY_ATTEMPTS, DEFAULT_TRANSACTION_RETRY_DELAY_MS };

const STORAGE_KEY = "streamsy:storage";

export interface SqlStorageOptions {
  /** Cross-process and post-commit-interruption staleness bound. */
  readonly repairIntervalMs?: number;
  /** Total attempts for a standalone storage-owned transaction. */
  readonly transactionRetryAttempts?: number;
  /** Yield between retryable, known-rolled-back transaction attempts. */
  readonly transactionRetryDelayMs?: number;
}

const RecordRow = Schema.Struct({
  stream_id: StreamId,
  content_type: Schema.String,
  ttl_seconds: Schema.NullOr(Schema.Finite),
  expires_at: Schema.NullOr(Schema.String),
  created_at: Schema.Finite,
  current_offset: StreamsyOffset,
  last_seq: Schema.NullOr(Schema.String),
  closed: Schema.Literals([0, 1]),
  closed_at: Schema.NullOr(Schema.Finite),
  forked_from: Schema.NullOr(StreamId),
  fork_offset: Schema.NullOr(StreamsyOffset),
  fork_sub_offset: Schema.NullOr(Schema.Finite),
  soft_deleted: Schema.Literals([0, 1]),
  expires_at_ms: Schema.NullOr(Schema.Finite),
  horizon: Schema.NullOr(StreamsyOffset),
});

const ProducerRow = Schema.Struct({ epoch: Schema.Finite, last_seq: Schema.Finite });

const ExpiryRow = Schema.Struct({ at: Schema.Finite, stream_id: StreamId });

// `CASE` gives a `number` on every dialect today. Postgres gives `boolean` for a bare
// `EXISTS` and `bigint` for an int8 result, so accept those shapes too.
const DependentsRow = Schema.Struct({ present: Schema.Literals([0, 1, 0n, 1n, false, true]) });

const SnapshotRow = Schema.Struct({
  current_offset: Schema.NullOr(StreamsyOffset),
  closed: Schema.NullOr(Schema.Literals([0, 1])),
  soft_deleted: Schema.NullOr(Schema.Literals([0, 1])),
});

type RecordRow = typeof RecordRow.Type;

type RecordDatabaseRow = typeof RecordRow.Encoded;

type ProducerDatabaseRow = typeof ProducerRow.Encoded;

type ExpiryDatabaseRow = typeof ExpiryRow.Encoded;

type SnapshotDatabaseRow = typeof SnapshotRow.Encoded;

type DependentsDatabaseRow = typeof DependentsRow.Encoded;

/** A corrupt row is stored data, so it is a typed fault that a retry cannot fix. */
const corruptRow = (operation: string, table: string) => (cause: Schema.SchemaError) =>
  new StorageFault({
    operation,
    message: `Corrupt persisted ${table} row`,
    isRetryable: false,
    cause,
  });

const decodeRecordRow = (operation: string, row: RecordDatabaseRow) =>
  Schema.decodeEffect(RecordRow)(row).pipe(
    Effect.mapError(corruptRow(operation, "streamsy_streams")),
  );

const decodeProducerRow = (operation: string, row: ProducerDatabaseRow) =>
  Schema.decodeEffect(ProducerRow)(row).pipe(
    Effect.mapError(corruptRow(operation, "streamsy_producers")),
  );

const decodeExpiryRow = (operation: string, row: ExpiryDatabaseRow) =>
  Schema.decodeEffect(ExpiryRow)(row).pipe(
    Effect.mapError(corruptRow(operation, "streamsy_streams")),
  );

const decodeSnapshotRow = (operation: string, row: SnapshotDatabaseRow) =>
  Schema.decodeEffect(SnapshotRow)(row).pipe(
    Effect.mapError(corruptRow(operation, "streamsy_streams")),
  );

const decodeDependentsRow = (operation: string, row: DependentsDatabaseRow) =>
  Schema.decodeEffect(DependentsRow)(row).pipe(
    Effect.mapError(corruptRow(operation, "streamsy_streams")),
  );

interface MutableConfig {
  contentType: string;
  createdAt: number;
  ttlSeconds?: number;
  expiresAt?: string;
}

interface MutableLifecycle {
  closed: boolean;
  softDeleted: boolean;
  lastSeq?: string;
  closedAt?: number;
  forkedFrom?: StreamId;
  forkOffset?: StreamsyOffset;
  forkSubOffset?: number;
  expiresAtMs?: number;
}

/** The record with another trim point, or with none. */
const withHorizon = (
  { horizon: _horizon, ...record }: StreamRecord,
  horizon: StreamsyOffset | undefined,
): StreamRecord => (horizon === undefined ? record : { ...record, horizon });

const toRecord = (row: RecordRow): StreamRecord => {
  const config: MutableConfig = {
    contentType: row.content_type,
    createdAt: row.created_at,
  };

  if (row.ttl_seconds !== null) config.ttlSeconds = row.ttl_seconds;

  if (row.expires_at !== null) config.expiresAt = row.expires_at;

  const lifecycle: MutableLifecycle = {
    closed: row.closed === 1,
    softDeleted: row.soft_deleted === 1,
  };

  if (row.last_seq !== null) lifecycle.lastSeq = row.last_seq;

  if (row.closed_at !== null) lifecycle.closedAt = row.closed_at;

  if (row.forked_from !== null) lifecycle.forkedFrom = row.forked_from;

  if (row.fork_offset !== null) lifecycle.forkOffset = row.fork_offset;

  if (row.fork_sub_offset !== null) lifecycle.forkSubOffset = row.fork_sub_offset;

  if (row.expires_at_ms !== null) lifecycle.expiresAtMs = row.expires_at_ms;

  return withHorizon(
    { id: row.stream_id, config, lifecycle, currentOffset: row.current_offset },
    row.horizon ?? undefined,
  );
};

const patchRecord = (record: StreamRecord, patch: RecordPatch): StreamRecord => {
  const config = { ...record.config, ...patch.config };
  const lifecycle = { ...record.lifecycle, ...patch.lifecycle };

  for (const field of patch.clear ?? []) {
    if (field === "ttlSeconds") delete config.ttlSeconds;

    if (field === "expiresAt") delete config.expiresAt;

    if (field === "expiresAtMs") delete lifecycle.expiresAtMs;

    if (field === "lastSeq") delete lifecycle.lastSeq;
  }

  return withHorizon(
    {
      id: record.id,
      config,
      lifecycle,
      currentOffset: patch.currentOffset ?? record.currentOffset,
    },
    record.horizon,
  );
};

const copyRecord = (record: StreamRecord): StreamRecord =>
  withHorizon(
    {
      id: record.id,
      currentOffset: record.currentOffset,
      config: { ...record.config },
      lifecycle: { ...record.lifecycle },
    },
    record.horizon,
  );

const sqlFault = (operation: string, error: SqlError.SqlError): StorageFault =>
  new StorageFault({
    operation,
    message: error.message,
    isRetryable: error.isRetryable,
    cause: error,
  });

// A concurrent create of the same id has no row to lock, so the loser meets the
// primary key. Retrying runs preflight again, which then rejects with `exists`.
const createFault = (error: SqlError.SqlError): StorageFault =>
  Predicate.isTagged(error.reason, "UniqueViolation")
    ? new StorageFault({
        operation: "mutate.create-record",
        message: error.message,
        isRetryable: true,
        cause: error,
      })
    : sqlFault("mutate.create-record", error);

const attempt = <A>(operation: string, effect: Effect.Effect<A, SqlError.SqlError>) =>
  effect.pipe(Effect.mapError((error) => sqlFault(operation, error)));

const execute = (operation: string, statement: Effect.Effect<unknown, SqlError.SqlError>) =>
  attempt(operation, statement).pipe(Effect.asVoid);

/** MySQL keys hold at most this many characters, so every dialect enforces it. */
export const MAX_STREAM_ID_LENGTH = 512;

/** The MySQL producer key holds a stream id and at most this many producer id characters. */
export { MAX_PRODUCER_ID_LENGTH };

const tooLong = (
  operation: string,
  label: string,
  value: string,
  limit: number,
): Option.Option<StorageFault> => {
  // MySQL VARCHAR counts code points, which is what the spread yields.
  // oxlint-disable-next-line typescript/no-misused-spread -- code points are the intended unit
  const length = [...value].length;

  return length > limit
    ? Option.some(
        new StorageFault({
          operation,
          message: `${label} has ${length} characters; the limit is ${limit}`,
          isRetryable: false,
        }),
      )
    : Option.none();
};

const oversizedKey = (mutation: Mutation): Option.Option<StorageFault> => {
  for (const operation of mutation.operations) {
    const fault = Predicate.isTagged(operation, "Create")
      ? tooLong("mutate.stream-id", "Stream id", operation.record.id, MAX_STREAM_ID_LENGTH)
      : Predicate.isTagged(operation, "Append") && operation.producer !== undefined
        ? tooLong(
            "mutate.producer-id",
            "Producer id",
            operation.producer.producerId,
            MAX_PRODUCER_ID_LENGTH,
          )
        : Option.none();

    if (Option.isSome(fault)) return fault;
  }

  return Option.none();
};

/**
 * Serialise writers on the stream rows. This is the first statement of a
 * mutation transaction. On MySQL, the reads after it are locking reads, so they
 * see commits made while it waited, even when the caller read first.
 * Sorted ids give every writer one lock order. SQLite already has one writer.
 */
const lockStreams = (sql: SqlClient.SqlClient, ids: ReadonlyArray<StreamId>) => {
  const sorted = Array.sort(new Set(ids), Order.String);

  return sql.onDialectOrElse({
    sqlite: () => Effect.void,
    orElse: () =>
      execute(
        "mutate.lock",
        sql`SELECT stream_id FROM streamsy_streams WHERE stream_id IN ${sql.in(sorted)}
 ORDER BY stream_id FOR UPDATE`,
      ),
  });
};

/** The row lock a mutation read takes on MySQL. */
type RowLock = "share" | "update";

/**
 * A mutation reads with a row lock on MySQL to see the latest committed row,
 * including when a caller has selected REPEATABLE READ. SQLite has one writer,
 * and Postgres at READ COMMITTED takes a fresh snapshot for each statement,
 * so both keep plain reads.
 */
const lockingRead = (sql: SqlClient.SqlClient, lock: RowLock | undefined) =>
  sql.onDialectOrElse({
    mysql: () =>
      sql.literal(lock === undefined ? "" : lock === "update" ? " FOR UPDATE" : " FOR SHARE"),
    orElse: () => sql.literal(""),
  });

/**
 * The lock for a read the protocol plans a mutation from. Inside an open
 * transaction on this client, such as a fused commit, it is `update` on MySQL.
 * The lock keeps the tail stable from planning through commit and reads the
 * latest row even at a caller-selected REPEATABLE READ. Outside a transaction
 * the read stays plain and takes no lock.
 */
const planningLock = (sql: SqlClient.SqlClient) =>
  Effect.map(Effect.serviceOption(sql.transactionService), (open) =>
    Option.isSome(open) ? ("update" as const) : undefined,
  );

const lockIds = (mutation: Mutation): ReadonlyArray<StreamId> =>
  Array.flatMap(mutation.operations, (operation) =>
    Predicate.isTagged(operation, "Create")
      ? operation.forkSource === undefined
        ? [operation.record.id]
        : [operation.record.id, operation.forkSource.id]
      : [operation.streamId],
  );

const recordColumns = (sql: SqlClient.SqlClient) =>
  sql.literal(
    "stream_id,content_type,ttl_seconds,expires_at,created_at,current_offset,last_seq," +
      "closed,closed_at,forked_from,fork_offset,fork_sub_offset,soft_deleted,expires_at_ms,horizon",
  );

const readRecord = (sql: SqlClient.SqlClient, id: StreamId, lock?: RowLock) =>
  attempt(
    "record",
    sql<RecordDatabaseRow>`SELECT ${recordColumns(sql)} FROM streamsy_streams WHERE stream_id = ${id}${lockingRead(sql, lock)}`,
  ).pipe(
    Effect.flatMap((rows) => {
      const row = rows[0];

      return row === undefined
        ? Effect.succeed(Option.none<StreamRecord>())
        : decodeRecordRow("record", row).pipe(
            Effect.map((decoded) => Option.some(toRecord(decoded))),
          );
    }),
  );

const recordValues = (record: StreamRecord) => ({
  content_type: record.config.contentType,
  ttl_seconds: record.config.ttlSeconds ?? null,
  expires_at: record.config.expiresAt ?? null,
  created_at: record.config.createdAt,
  current_offset: record.currentOffset,
  last_seq: record.lifecycle.lastSeq ?? null,
  closed: record.lifecycle.closed ? 1 : 0,
  closed_at: record.lifecycle.closedAt ?? null,
  forked_from: record.lifecycle.forkedFrom ?? null,
  fork_offset: record.lifecycle.forkOffset ?? null,
  fork_sub_offset: record.lifecycle.forkSubOffset ?? null,
  soft_deleted: record.lifecycle.softDeleted ? 1 : 0,
  expires_at_ms: record.lifecycle.expiresAtMs ?? null,
  horizon: record.horizon ?? null,
});

const insertRecord = (sql: SqlClient.SqlClient, record: StreamRecord) =>
  sql`INSERT INTO streamsy_streams ${sql.insert({ stream_id: record.id, ...recordValues(record) })}`.pipe(
    Effect.mapError(createFault),
    Effect.asVoid,
  );

const updateRecord = (sql: SqlClient.SqlClient, record: StreamRecord) =>
  execute(
    "mutate.update-record",
    sql`UPDATE streamsy_streams SET ${sql.update(recordValues(record))} WHERE stream_id = ${record.id}`,
  );

/**
 * Durable Object SQL accepts at most 100 bound parameters in one statement, and a
 * message row binds four. The other dialects allow more, so one chunk size fits all.
 */
const MESSAGE_CHUNK = 25;

/** One multi-row `INSERT` for each chunk of messages. */
const insertMessages = (
  sql: SqlClient.SqlClient,
  operation: string,
  id: StreamId,
  messages: ReadonlyArray<StoredMessage>,
) =>
  Effect.forEach(
    Array.chunksOf(messages, MESSAGE_CHUNK),
    (chunk) =>
      execute(
        operation,
        sql`INSERT INTO streamsy_messages ${sql.insert(
          Array.map(chunk, (message) => ({
            stream_id: id,
            msg_offset: message.offset,
            timestamp: message.timestamp,
            data: new Uint8Array(message.data),
          })),
        )}`,
      ),
    { discard: true },
  );

type ReplacePrefix = Extract<Operation, { _tag: "ReplacePrefix" }>;

/** The most offsets in the JSON array of one copy statement. */
const COPY_CHUNK = 1000;

/** `COUNT(*)` is a bigint on Postgres and a number elsewhere. */
interface CountDatabaseRow {
  readonly count: number | bigint | string;
}

const countOf = (rows: ReadonlyArray<CountDatabaseRow>) => Number(rows[0]?.count ?? 0);

/**
 * The stored messages at `offsets`, as `m`, joined to the place `j` of each in the list.
 * The offsets go in as one JSON array, because a statement can bind few parameters. The
 * messages themselves are never parsed: Postgres refuses `\u0000` in JSON text and MySQL
 * refuses a lone surrogate, and a stored message can hold both.
 */
const copySource = (
  sql: SqlClient.SqlClient,
  id: StreamId,
  offsets: ReadonlyArray<StreamsyOffset>,
) => {
  const list = JSON.stringify(offsets);

  return sql.onDialectOrElse({
    pg: () =>
      sql`json_array_elements_text(${list}::text::json) WITH ORDINALITY AS j(o, i)
 JOIN streamsy_messages AS m ON m.stream_id = ${id} AND m.msg_offset = j.o`,
    mysql: () =>
      sql`JSON_TABLE(${list}, '$[*]' COLUMNS (
 i FOR ORDINALITY, o VARCHAR(33) CHARACTER SET ascii COLLATE ascii_bin PATH '$')) AS j
 JOIN streamsy_messages AS m ON m.stream_id = ${id} AND m.msg_offset = j.o`,
    // CROSS JOIN makes SQLite read the list first and look up each offset by key. With a plain
    // JOIN it can scan the whole stream for each offset: 54 s in place of 0.1 s on 16 MiB.
    orElse: () =>
      sql`json_each(${list}) AS j
 CROSS JOIN streamsy_messages AS m ON m.stream_id = ${id} AND m.msg_offset = j.value`,
  });
};

/** Copy the messages at `offsets` to the places `first` onward of the head. */
const copyMessages = (
  sql: SqlClient.SqlClient,
  { streamId, through }: ReplacePrefix,
  timestamp: number,
  first: number,
  offsets: ReadonlyArray<StreamsyOffset>,
) => {
  // The sequence and its separator. The place in the head is the sub-offset after it.
  const sequence = headOffset(through, 0).slice(0, 17);
  const source = copySource(sql, streamId, offsets);

  return execute(
    "mutate.copy-message",
    sql.onDialectOrElse({
      pg: () =>
        sql`INSERT INTO streamsy_messages (stream_id, msg_offset, timestamp, data)
 SELECT m.stream_id, ${sequence}::text || lpad((j.i - 1 + ${first}::int)::text, 16, '0'),
 ${timestamp}::float8, m.data FROM ${source}`,
      mysql: () =>
        sql`INSERT INTO streamsy_messages (stream_id, msg_offset, timestamp, data)
 SELECT m.stream_id, CONCAT(${sequence}, LPAD(CAST(j.i - 1 + ${first} AS UNSIGNED), 16, '0')),
 ${timestamp}, m.data FROM ${source}`,
      orElse: () =>
        sql`INSERT INTO streamsy_messages (stream_id, msg_offset, timestamp, data)
 SELECT m.stream_id, ${sequence} || printf('%016d', j.key + ${first}),
 ${timestamp}, m.data FROM ${source}`,
    }),
  );
};

/** What preflight found at and below `through`. No entry means that nothing is to be removed. */
interface PrefixFacts {
  readonly removed: number;
  /** The append time of the message at `through`. */
  readonly timestamp: number;
}

/** The oldest message of the stream itself, without what a fork inherits. */
const oldestOffset = (sql: SqlClient.SqlClient, operation: string, id: StreamId) =>
  attempt(
    operation,
    sql<{ readonly msg_offset: string }>`SELECT msg_offset FROM streamsy_messages
 WHERE stream_id = ${id} ORDER BY msg_offset LIMIT 1${lockingRead(sql, "share")}`,
  ).pipe(
    Effect.flatMap((rows) =>
      rows[0] === undefined
        ? Effect.undefined
        : Schema.decodeEffect(StreamsyOffset)(rows[0].msg_offset).pipe(
            Effect.mapError(corruptRow(operation, "streamsy_messages")),
          ),
    ),
  );

/**
 * Check a `ReplacePrefix` before any write. Every copy must find its message here, because a
 * rejection after the first write would leave it behind in a transaction that the caller owns.
 * The lock on the stream keeps the answer true until the commit.
 */
const preflightReplace = (
  sql: SqlClient.SqlClient,
  operation: ReplacePrefix,
  record: StreamRecord,
): Effect.Effect<Option.Option<PrefixFacts>, MutationRejected["reason"] | StorageFault> =>
  Effect.gen(function* () {
    const { streamId: id, through } = operation;

    if (record.config.createdAt !== operation.expectedCreatedAt)
      return yield* Effect.fail("changed" as const);

    if (record.lifecycle.forkedFrom !== undefined || (yield* hasDependents(sql, id)))
      return yield* Effect.fail("forked" as const);

    const oldest = yield* oldestOffset(sql, "mutate.preflight-prefix", id);

    if (isPrefixReplaced({ oldest, horizon: record.horizon }, through)) return Option.none();

    if (oldest !== operation.expectedOldest || record.horizon !== operation.expectedHorizon)
      return yield* Effect.fail("changed" as const);

    const [last] = yield* attempt(
      "mutate.preflight-prefix",
      sql<{ readonly timestamp: number }>`SELECT timestamp FROM streamsy_messages
 WHERE stream_id = ${id} AND msg_offset = ${through}${lockingRead(sql, "update")}`,
    );

    if (last === undefined) return yield* Effect.fail("unknown-offset" as const);

    const copies = Array.flatMap(operation.head, (message) =>
      HeadMessages.$is("Copy")(message) ? [message.offset] : [],
    );

    // MySQL cannot lock the JSON table, so this names the one to lock.
    const shareMessages = sql.onDialectOrElse({
      mysql: () => sql.literal(" FOR SHARE OF m"),
      orElse: () => sql.literal(""),
    });

    for (const offsets of Array.chunksOf(copies, COPY_CHUNK)) {
      const found = yield* attempt(
        "mutate.preflight-copy",
        sql<CountDatabaseRow>`SELECT COUNT(*) AS count FROM ${copySource(sql, id, offsets)}${shareMessages}`,
      );

      if (countOf(found) !== offsets.length) return yield* Effect.fail("changed" as const);
    }

    const removed = yield* attempt(
      "mutate.preflight-prefix",
      sql<CountDatabaseRow>`SELECT COUNT(*) AS count FROM streamsy_messages
 WHERE stream_id = ${id} AND msg_offset <= ${through}${lockingRead(sql, "update")}`,
    );

    return Option.some({ removed: countOf(removed), timestamp: last.timestamp });
  });

/** Runs of the same kind, with the place of the first message of each. */
const headRuns = (head: ReadonlyArray<HeadMessage>) => {
  const runs: globalThis.Array<{
    readonly first: number;
    readonly messages: globalThis.Array<HeadMessage>;
  }> = [];

  for (const [index, message] of head.entries()) {
    const run = runs.at(-1);

    if (run?.messages[0]?._tag === message._tag) run.messages.push(message);
    else runs.push({ first: index + 1, messages: [message] });
  }

  return runs;
};

/**
 * Store the head, then delete the messages that it replaces. The places of the head are free:
 * an append uses sub-offset 0, and an earlier head has a lower sequence. The last message moves
 * to `through` at the end, after the message there is gone.
 */
const replacePrefix = (
  sql: SqlClient.SqlClient,
  operation: ReplacePrefix,
  { timestamp }: PrefixFacts,
) =>
  Effect.gen(function* () {
    const { head, streamId: id, through } = operation;

    for (const { first, messages } of headRuns(head)) {
      const copies = Array.flatMap(messages, (message) =>
        HeadMessages.$is("Copy")(message) ? [message.offset] : [],
      );

      for (const [index, offsets] of Array.chunksOf(copies, COPY_CHUNK).entries())
        yield* copyMessages(sql, operation, timestamp, first + index * COPY_CHUNK, offsets);

      yield* insertMessages(
        sql,
        "mutate.head-message",
        id,
        Array.flatMap(messages, (message, index) =>
          HeadMessages.$is("Write")(message)
            ? [{ offset: headOffset(through, first + index), timestamp, data: message.data }]
            : [],
        ),
      );
    }

    yield* execute(
      "mutate.delete-prefix",
      sql`DELETE FROM streamsy_messages
 WHERE stream_id = ${id} AND msg_offset <= ${headOffset(through, 0)}`,
    );
    yield* execute(
      "mutate.delete-prefix",
      sql`DELETE FROM streamsy_messages WHERE stream_id = ${id} AND msg_offset = ${through}`,
    );

    if (head.length > 0)
      yield* execute(
        "mutate.head-message",
        sql`UPDATE streamsy_messages SET msg_offset = ${through}
 WHERE stream_id = ${id} AND msg_offset = ${headOffset(through, head.length)}`,
      );
  });

const readProducer = (
  sql: SqlClient.SqlClient,
  operation: string,
  id: StreamId,
  producerId: string,
  lock?: RowLock,
) =>
  attempt(
    operation,
    sql<ProducerDatabaseRow>`SELECT epoch, last_seq FROM streamsy_producers
 WHERE stream_id = ${id} AND producer_id = ${producerId}${lockingRead(sql, lock)}`,
  ).pipe(
    Effect.flatMap((rows) =>
      rows[0] === undefined
        ? Effect.succeed(Option.none<ProducerState>())
        : decodeProducerRow(operation, rows[0]).pipe(
            Effect.map(({ epoch, last_seq: lastSeq }) => Option.some({ epoch, lastSeq })),
          ),
    ),
  );

const upsertProducer = (
  sql: SqlClient.SqlClient,
  id: StreamId,
  producerId: string,
  next: ProducerState,
) => {
  const row = sql.insert({
    stream_id: id,
    producer_id: producerId,
    epoch: next.epoch,
    last_seq: next.lastSeq,
  });

  return execute(
    "mutate.producer",
    sql.onDialectOrElse({
      mysql: () =>
        sql`INSERT INTO streamsy_producers ${row}
 ON DUPLICATE KEY UPDATE epoch = VALUES(epoch), last_seq = VALUES(last_seq)`,
      orElse: () =>
        sql`INSERT INTO streamsy_producers ${row}
 ON CONFLICT (stream_id, producer_id) DO UPDATE SET epoch = excluded.epoch, last_seq = excluded.last_seq`,
    }),
  );
};

const preflight = (
  sql: SqlClient.SqlClient,
  mutation: Mutation,
): Effect.Effect<ReadonlyMap<StreamId, PrefixFacts>, MutationRejected | StorageFault> =>
  Effect.gen(function* () {
    const prefixes = new Map<StreamId, PrefixFacts>();

    for (const [index, operation] of mutation.operations.entries()) {
      const id = Predicate.isTagged(operation, "Create") ? operation.record.id : operation.streamId;
      const current = yield* readRecord(sql, id, "update");

      if (Predicate.isTagged(operation, "Create")) {
        if (Option.isSome(current))
          return yield* new MutationRejected({ index, reason: "exists", record: current });

        if (operation.forkSource !== undefined) {
          const source = yield* readRecord(sql, operation.forkSource.id, "share");

          if (
            Option.isNone(source) ||
            source.value.lifecycle.softDeleted ||
            source.value.currentOffset < operation.forkSource.liveAtOffset
          )
            return yield* new MutationRejected({
              index,
              reason: "fork-source-gone",
              record: Option.none(),
            });

          const oldest = yield* oldestOffset(
            sql,
            "mutate.preflight-fork-source",
            operation.forkSource.id,
          );

          if (hasReplacedPrefix({ oldest, horizon: source.value.horizon }))
            return yield* new MutationRejected({ index, reason: "forked", record: Option.none() });
        }

        continue;
      }

      if (Option.isNone(current))
        return yield* new MutationRejected({ index, reason: "not-found", record: Option.none() });
      const record = current.value;

      if (record.lifecycle.softDeleted)
        return yield* new MutationRejected({ index, reason: "gone", record: current });

      if (Predicate.isTagged(operation, "Delete")) {
        if (
          operation.reason === "expiry" &&
          (operation.expectedExpiresAtMs === undefined ||
            operation.expectedExpiresAtMs !== record.lifecycle.expiresAtMs)
        )
          return yield* new MutationRejected({ index, reason: "expiry-mismatch", record: current });
        continue;
      }

      if (Predicate.isTagged(operation, "ReplacePrefix")) {
        const facts = yield* preflightReplace(sql, operation, record).pipe(
          Effect.mapError((error) =>
            Predicate.isString(error)
              ? new MutationRejected({ index, reason: error, record: current })
              : error,
          ),
        );

        if (Option.isSome(facts)) prefixes.set(id, facts.value);
        continue;
      }

      if (
        operation.expectedOffset !== undefined &&
        operation.expectedOffset !== record.currentOffset
      )
        return yield* new MutationRejected({ index, reason: "offset", record: current });

      if (
        operation.expectedClosed !== undefined &&
        operation.expectedClosed !== record.lifecycle.closed
      )
        return yield* new MutationRejected({ index, reason: "closed", record: current });

      if (operation.producer !== undefined) {
        const actual = yield* readProducer(
          sql,
          "mutate.preflight-producer",
          id,
          operation.producer.producerId,
          "update",
        );

        const expected = operation.producer.expected;

        if (
          Option.isSome(actual) !== Option.isSome(expected) ||
          (Option.isSome(actual) &&
            Option.isSome(expected) &&
            (actual.value.epoch !== expected.value.epoch ||
              actual.value.lastSeq !== expected.value.lastSeq))
        )
          return yield* new MutationRejected({ index, reason: "producer", record: current });
      }
    }

    return prefixes;
  });

const hasDependents = (sql: SqlClient.SqlClient, id: StreamId) =>
  attempt(
    "mutate.dependents",
    sql<DependentsDatabaseRow>`SELECT CASE WHEN EXISTS(
 SELECT 1 FROM streamsy_streams WHERE forked_from = ${id}${lockingRead(sql, "share")}
) THEN 1 ELSE 0 END AS present`,
  ).pipe(
    Effect.flatMap((rows) => decodeDependentsRow("mutate.dependents", rows[0] ?? { present: 0 })),
    Effect.map(({ present }) => present === 1 || present === 1n || present === true),
  );

const purge = (sql: SqlClient.SqlClient, start: StreamRecord) =>
  Effect.gen(function* () {
    let current: StreamRecord | undefined = start;

    while (current !== undefined) {
      const parentId: StreamId | undefined = current.lifecycle.forkedFrom;
      // Keep cleanup explicit instead of depending on a host connection PRAGMA.
      yield* execute(
        "mutate.purge-messages",
        sql`DELETE FROM streamsy_messages WHERE stream_id = ${current.id}`,
      );
      yield* execute(
        "mutate.purge-producers",
        sql`DELETE FROM streamsy_producers WHERE stream_id = ${current.id}`,
      );
      yield* execute(
        "mutate.purge",
        sql`DELETE FROM streamsy_streams WHERE stream_id = ${current.id}`,
      );

      if (parentId === undefined) return;
      // Two children of one soft-deleted parent can purge at once. Each waits here
      // for the other, so the last one sees no dependents and removes the parent.
      yield* lockStreams(sql, [parentId]);
      const parent: Option.Option<StreamRecord> = yield* readRecord(sql, parentId, "update");

      if (
        Option.isNone(parent) ||
        !parent.value.lifecycle.softDeleted ||
        (yield* hasDependents(sql, parentId))
      )
        return;
      current = parent.value;
    }
  });

const applyMutation = (
  sql: SqlClient.SqlClient,
  mutation: Mutation,
): Effect.Effect<MutationApplied, MutationRejected | StorageFault> =>
  Effect.gen(function* () {
    yield* lockStreams(sql, lockIds(mutation));
    const prefixes = yield* preflight(sql, mutation);
    const records = new Map<StreamId, StreamRecord>();
    const results: globalThis.Array<OperationResult> = [];

    // Creation first preserves a fork edge when source deletion appears first.
    for (const operation of mutation.operations) {
      if (!Predicate.isTagged(operation, "Create")) continue;
      yield* insertRecord(sql, operation.record);
      yield* insertMessages(
        sql,
        "mutate.create-message",
        operation.record.id,
        operation.initialMessages,
      );
      records.set(operation.record.id, operation.record);
    }

    for (const operation of mutation.operations) {
      const id = Predicate.isTagged(operation, "Create") ? operation.record.id : operation.streamId;
      const current = records.get(id) ?? Option.getOrThrow(yield* readRecord(sql, id, "update"));

      if (Predicate.isTagged(operation, "Create")) {
        results.push(OperationResults.Created({ record: copyRecord(current) }));
        continue;
      }

      if (Predicate.isTagged(operation, "Append")) {
        yield* insertMessages(sql, "mutate.append-message", id, operation.messages);
        const next = patchRecord(current, operation.patch);
        yield* updateRecord(sql, next);

        if (operation.producer !== undefined)
          yield* upsertProducer(sql, id, operation.producer.producerId, operation.producer.next);
        records.set(id, next);
        results.push(OperationResults.Appended({ record: next }));
        continue;
      }

      if (Predicate.isTagged(operation, "ReplacePrefix")) {
        const facts = prefixes.get(id);

        if (facts === undefined) {
          results.push(OperationResults.PrefixReplaced({ record: current, removed: 0 }));
          continue;
        }

        yield* replacePrefix(sql, operation, facts);
        const next = withHorizon(current, operation.horizon);

        if (next.horizon !== current.horizon) yield* updateRecord(sql, next);
        records.set(id, next);
        results.push(OperationResults.PrefixReplaced({ record: next, removed: facts.removed }));
        continue;
      }

      if (yield* hasDependents(sql, id)) {
        const next = patchRecord(current, { lifecycle: { softDeleted: true } });
        yield* updateRecord(sql, next);
        results.push(OperationResults.SoftDeleted({ record: next }));
      } else {
        results.push(OperationResults.Purged({ record: current }));
        yield* purge(sql, current);
      }
    }

    const [first, ...rest] = results;

    if (first === undefined) return yield* Effect.die(new Error("Empty mutation"));

    return Mutations.Applied({ results: [first, ...rest] });
  });

interface MessageDatabaseRow {
  readonly msg_offset: unknown;
  readonly timestamp: unknown;
  readonly data: unknown;
}

const directMessage = (row: MessageDatabaseRow): StoredMessage => {
  if (
    !Predicate.isString(row.msg_offset) ||
    !/^\d{16}_\d{16}$/.test(row.msg_offset) ||
    !Predicate.isNumber(row.timestamp) ||
    !Number.isFinite(row.timestamp) ||
    !Predicate.isUint8Array(row.data)
  )
    throw new Error("Corrupt persisted message row");

  return {
    offset: StreamsyOffset.make(row.msg_offset),
    timestamp: row.timestamp,
    data: new Uint8Array(row.data),
  };
};

const readMessages = (sql: SqlClient.SqlClient, id: StreamId, window: MessageWindow) =>
  Effect.gen(function* () {
    let remaining = window.limit === undefined ? undefined : Math.max(0, Math.trunc(window.limit));

    if (remaining === 0) return [];
    const visited = new Set<StreamId>();
    const chain: globalThis.Array<{ readonly id: StreamId; readonly until?: StreamsyOffset }> = [];
    let cursor: StreamId | undefined = id;
    let until: StreamsyOffset | undefined;

    while (cursor !== undefined) {
      if (visited.has(cursor))
        return yield* new StorageFault({
          operation: "messages",
          message: "Corrupt cyclic stream lineage",
          isRetryable: false,
        });
      visited.add(cursor);
      chain.push(until === undefined ? { id: cursor } : { id: cursor, until });
      const record: Option.Option<StreamRecord> = yield* readRecord(sql, cursor);

      if (Option.isNone(record)) break;
      cursor = record.value.lifecycle.forkedFrom;
      until = record.value.lifecycle.forkOffset;
    }

    const messages: globalThis.Array<StoredMessage> = [];

    for (const segment of Array.reverse(chain)) {
      if (remaining === 0) break;

      const upper =
        segment.until === undefined
          ? window.until
          : window.until === undefined || segment.until < window.until
            ? segment.until
            : window.until;

      const predicates = [sql`stream_id = ${segment.id}`];

      if (window.after !== undefined) predicates.push(sql`msg_offset > ${window.after}`);

      if (upper !== undefined) predicates.push(sql`msg_offset <= ${upper}`);

      const rows = yield* attempt(
        "messages",
        sql<MessageDatabaseRow>`SELECT msg_offset, timestamp, data FROM streamsy_messages
 WHERE ${sql.and(predicates)} ORDER BY msg_offset${
   remaining === undefined ? sql.literal("") : sql` LIMIT ${remaining}`
 }`,
      );

      // A corrupt row is stored data, so it is a typed fault that a retry cannot fix.
      for (const row of rows)
        messages.push(
          yield* Effect.try({
            try: () => directMessage(row),
            catch: (cause) =>
              new StorageFault({
                operation: "messages",
                message: "Corrupt persisted message row",
                isRetryable: false,
                cause,
              }),
          }),
        );

      if (remaining !== undefined) remaining -= rows.length;
    }

    return messages;
  });

const snapshot = (sql: SqlClient.SqlClient, id: StreamId) =>
  attempt(
    "changes",
    sql<SnapshotDatabaseRow>`SELECT current_offset, closed, soft_deleted FROM streamsy_streams
 WHERE stream_id = ${id}`,
  ).pipe(
    Effect.flatMap((rows) =>
      decodeSnapshotRow(
        "changes",
        rows[0] ?? { current_offset: null, closed: null, soft_deleted: null },
      ),
    ),
    Effect.map((row): ChangeSnapshot => ({
      present: row.current_offset !== null,
      currentOffset: row.current_offset ?? ZERO_OFFSET,
      closed: row.closed === 1,
      softDeleted: row.soft_deleted === 1,
    })),
  );

/**
 * The row decoders expect integers as numbers. A caller that sets `SafeIntegers` for
 * its own queries must not change how storage reads its rows.
 */
const numberIntegers = <A, E, R>(effect: Effect.Effect<A, E, R>) =>
  Effect.provideService(effect, SqlClient.SafeIntegers, false);

const makeStorage = (sql: SqlClient.SqlClient, boundary: BoundaryRuntime): StorageShape => ({
  capabilities: { fork: "chain", atomicScope: "store", wake: "push", expiryIndex: "indexed" },
  record: Effect.fn("SqlStorage.record")(
    (id) => Effect.flatMap(planningLock(sql), (lock) => readRecord(sql, id, lock)),
    numberIntegers,
  ),
  messages: Effect.fn("SqlStorage.messages")(
    (id, window) => readMessages(sql, id, window),
    numberIntegers,
  ),
  producer: Effect.fn("SqlStorage.producer")(
    (id, producerId) =>
      Effect.flatMap(planningLock(sql), (lock) =>
        readProducer(sql, "producer", id, producerId, lock),
      ),
    numberIntegers,
  ),
  mutate: Effect.fn("SqlStorage.mutate")((mutation) => {
    const ids = Array.map(mutation.operations, (operation) =>
      Predicate.isTagged(operation, "Create") ? operation.record.id : operation.streamId,
    );

    if (ids.length === 0 || new Set(ids).size !== ids.length)
      return Effect.die(new Error("Mutation requires distinct streams within atomicScope"));
    const oversized = oversizedKey(mutation);

    if (Option.isSome(oversized)) return Effect.fail(oversized.value);

    return boundary
      .mutation({
        keys: [STORAGE_KEY],
        // A replaced prefix leaves the tail as it is, so `committed` does not report it.
        ids: Array.getSomes(
          Array.map(mutation.operations, (operation, index) =>
            Predicate.isTagged(operation, "ReplacePrefix")
              ? Option.none()
              : Option.fromUndefinedOr(ids[index]),
          ),
        ),
        effect: applyMutation(sql, mutation),
        retryable: (error) => Predicate.isTagged(error, "StorageFault") && error.isRetryable,
      })
      .pipe(
        Effect.catchIf(SqlError.isSqlError, (error) =>
          Effect.fail(sqlFault("mutate.transaction", error)),
        ),
      );
  }, numberIntegers),
  changes: (id): Stream.Stream<ChangeSnapshot, StorageFault> =>
    boundary.changes({ keys: [STORAGE_KEY], read: numberIntegers(snapshot(sql, id)) }),
  committed: boundary.committed,
  nextExpiry: attempt(
    "nextExpiry",
    sql<ExpiryDatabaseRow>`SELECT expires_at_ms AS at, stream_id FROM streamsy_streams
 WHERE expires_at_ms IS NOT NULL AND soft_deleted = 0
 ORDER BY expires_at_ms, stream_id LIMIT 1`,
  ).pipe(
    Effect.flatMap((rows) =>
      rows[0] === undefined
        ? Effect.succeed(Option.none<{ readonly at: number; readonly streamId: StreamId }>())
        : decodeExpiryRow("nextExpiry", rows[0]).pipe(
            Effect.map(({ at, stream_id: streamId }) => Option.some({ at, streamId })),
          ),
    ),
    numberIntegers,
  ),
});

/**
 * The fault operation of an owner record write that lost a first-write race.
 * `CheckpointStore.layer` in `@streamsy/projection` reports it as a token conflict.
 */
const OWNER_RECORD_CONFLICT = "records.conflict";

// fitKey reserves one '#' and 64 SHA-256 hex digits in the stored key.
const MYSQL_OWNER_KEY_PREFIX_LENGTH = MYSQL_OWNER_KEY_LENGTH - 65;

const HASHED_OWNER_KEY_SUFFIX = /#[0-9a-f]{64}$/u;

const upperBound = (prefix: string): string | undefined => {
  const points = Array.fromIterable(prefix);

  for (let i = points.length - 1; i >= 0; i--) {
    const point = points[i]?.codePointAt(0);

    if (point === undefined || point === 0x10ffff) continue;

    const next = point === 0xd7ff ? 0xe000 : point + 1;

    return Array.join(Array.take(points, i), "") + String.fromCodePoint(next);
  }

  return undefined;
};

interface OwnerRecordRow {
  readonly owner_key: string;
  readonly owner_value: string;
}

interface MysqlOwnerRecordRow extends OwnerRecordRow {
  readonly full_key: string | null;
}

/**
 * Encoded owner records; statements join the boundary transaction when one is open.
 *
 * The checkpoint store reads a record, compares its token and writes it back in one
 * transaction. Inside a transaction, a found record is read again with
 * `FOR UPDATE` on Postgres and MySQL, so a concurrent save waits and then sees the
 * new token. An absent key has no row to lock. At REPEATABLE READ a locking read
 * of that key on MySQL can take a gap lock and deadlock concurrent first saves.
 * The first read stays plain at every level. The transaction remembers the absent
 * key and uses a plain insert, so the primary key detects a concurrent first save.
 */
const makeOwnerRecords = (sql: SqlClient.SqlClient) => {
  // Each transaction or savepoint has its own connection tuple in Effect SQL.
  const absentKeys = new WeakMap<object, Set<string>>();

  // A MySQL owner key holds 512 characters. A longer key, such as the checkpoint key of a
  // projection with long params, is hashed to fit, so its write does not fail with
  // ER_DATA_TOO_LONG. The other dialects store keys as TEXT and keep every key as it
  // is, so the records they already hold under long keys stay readable.
  const storedKey = (key: string) =>
    sql.onDialectOrElse({
      mysql: () => fitKey(key, MYSQL_OWNER_KEY_LENGTH),
      orElse: () => Effect.succeed(key),
    });

  const select = (key: string, forUpdate: boolean) =>
    attempt(
      "records.read",
      sql<{
        readonly owner_value: string;
      }>`SELECT owner_value FROM streamsy_owner_records WHERE owner_key = ${key}${sql.literal(forUpdate ? " FOR UPDATE" : "")}`,
    ).pipe(Effect.map((rows) => Option.fromUndefinedOr(rows[0]?.owner_value)));

  // SQLite has one writer and no FOR UPDATE.
  const lockFound = (key: string, found: Option.Option<string>) =>
    Option.isNone(found)
      ? Effect.succeed(found)
      : sql.onDialectOrElse({
          sqlite: () => Effect.succeed(found),
          orElse: () => select(key, true),
        });

  const ownerRow = (key: string, requested: string, encoded: string) => {
    const row = { owner_key: key, owner_value: encoded };

    return sql.onDialectOrElse({
      mysql: () => sql.insert({ ...row, full_key: requested }),
      orElse: () => sql.insert(row),
    });
  };

  const upsert = (key: string, requested: string, encoded: string) => {
    const row = ownerRow(key, requested, encoded);

    return execute(
      "records.write",
      sql.onDialectOrElse({
        mysql: () =>
          sql`INSERT INTO streamsy_owner_records ${row}
 ON DUPLICATE KEY UPDATE owner_value = VALUES(owner_value), full_key = VALUES(full_key)`,
        orElse: () =>
          sql`INSERT INTO streamsy_owner_records ${row}
 ON CONFLICT (owner_key) DO UPDATE SET owner_value = excluded.owner_value`,
      }),
    );
  };

  const insert = (key: string, requested: string, encoded: string) =>
    sql`INSERT INTO streamsy_owner_records ${ownerRow(key, requested, encoded)}`.pipe(
      Effect.mapError((error) =>
        Predicate.isTagged(error.reason, "UniqueViolation")
          ? new StorageFault({
              operation: OWNER_RECORD_CONFLICT,
              message: `Owner record ${key} was created by a concurrent writer`,
              isRetryable: false,
              cause: error,
            })
          : sqlFault("records.write", error),
      ),
      Effect.asVoid,
    );

  const records: OwnerRecordsApi = {
    read: Effect.fn("SqlStorage.records.read")(function* (requested: string) {
      const key = yield* storedKey(requested);
      const transaction = yield* Effect.serviceOption(sql.transactionService);

      if (Option.isNone(transaction)) return yield* select(key, false);
      const found = yield* Effect.flatMap(select(key, false), (first) => lockFound(key, first));
      const absent = absentKeys.get(transaction.value) ?? new Set<string>();
      absentKeys.set(transaction.value, absent);

      if (Option.isNone(found)) absent.add(key);
      else absent.delete(key);

      return found;
    }),
    list: Effect.fn("SqlStorage.records.list")(function* (
      prefix: string,
      options?: { readonly lock?: boolean },
    ) {
      if (!prefix.isWellFormed())
        return yield* new StorageFault({
          operation: "records.list",
          message: "Owner record prefix must be well-formed UTF-16",
          isRetryable: false,
        });

      const range = (lower: string) => {
        const upper = upperBound(lower);

        return sql`owner_key >= ${lower}${upper === undefined ? sql`` : sql` AND owner_key < ${upper}`}`;
      };

      return yield* sql.onDialectOrElse({
        mysql: () =>
          Effect.gen(function* () {
            const lower = Array.join(
              Array.take(Array.fromIterable(prefix), MYSQL_OWNER_KEY_PREFIX_LENGTH),
              "",
            );

            const transaction = yield* Effect.serviceOption(sql.transactionService);

            // Forget and retire rewrite the rows they list, and shared locks would deadlock them.
            // `lock: false` reads the range without locks. InnoDB would also lock the row just
            // past it, so a caller that locks only the rows it rewrites opts out.
            const lock = lockingRead(
              sql,
              Option.isSome(transaction) && options?.lock !== false ? "update" : undefined,
            );

            const rows = yield* attempt(
              "records.list",
              sql<MysqlOwnerRecordRow>`SELECT owner_key, full_key, owner_value FROM streamsy_owner_records WHERE ${range(lower)}${lock}`,
            );

            const entries: Array<readonly [string, string]> = [];
            let unlistable = 0;

            for (const { owner_key, full_key, owner_value } of rows) {
              if (
                full_key === null &&
                Array.fromIterable(owner_key).length === MYSQL_OWNER_KEY_LENGTH &&
                HASHED_OWNER_KEY_SUFFIX.test(owner_key)
              ) {
                unlistable++;
                continue;
              }

              const key = full_key ?? owner_key;

              if (key.startsWith(prefix)) entries.push([key, owner_value]);
            }

            if (unlistable > 0)
              return yield* new StorageFault({
                operation: OWNER_RECORDS_LIST_UNSUPPORTED,
                message: `MySQL owner record range contains ${unlistable} legacy hashed keys without full keys. Writing the original keys restores listing.`,
                isRetryable: false,
              });

            return entries;
          }),
        orElse: () =>
          attempt(
            "records.list",
            sql<OwnerRecordRow>`SELECT owner_key, owner_value FROM streamsy_owner_records WHERE ${range(prefix)}`,
          ).pipe(
            // A column with another collation can put other keys in the range.
            Effect.map((rows) =>
              Array.map(
                Array.filter(rows, ({ owner_key }) => owner_key.startsWith(prefix)),
                ({ owner_key, owner_value }) => [owner_key, owner_value] as const,
              ),
            ),
          ),
      });
    }),
    write: Effect.fn("SqlStorage.records.write")(function* (requested: string, encoded: string) {
      const key = yield* storedKey(requested);
      const transaction = yield* Effect.serviceOption(sql.transactionService);
      const absent = Option.isSome(transaction) ? absentKeys.get(transaction.value) : undefined;

      if (absent?.has(key) === true) {
        yield* insert(key, requested, encoded);
        absent.delete(key);
      } else yield* upsert(key, requested, encoded);
    }),
    remove: Effect.fn("SqlStorage.records.remove")(function* (requested: string) {
      const key = yield* storedKey(requested);
      yield* execute(
        "records.remove",
        sql`DELETE FROM streamsy_owner_records WHERE owner_key = ${key}`,
      );
    }),
  };

  return records;
};

const makeLayer = (
  options: SqlStorageOptions,
  probe?: BoundaryTestProbe,
  transactionMaxOpsBeforeYield?: number,
) => {
  const transactionRetry = transactionRetryPolicy(options);

  const services = Layer.effect(
    StorageOwner,
    Effect.gen(function* () {
      // The app's client may transform names for its own tables. Streamsy's tables use
      // its own column names. withoutTransforms() keeps the transaction service, so
      // these statements still join the app's transactions.
      const sql = (yield* SqlClient.SqlClient).withoutTransforms();
      yield* migrate(
        sql,
        {
          onTransactionAttempt:
            probe === undefined
              ? undefined
              : () => {
                  probe.migrationAttempts += 1;
                },
        },
        transactionRetry,
      );
      const boundary = yield* BoundaryRuntimeService;

      return buildStorageOwner({
        label: "sql",
        storage: makeStorage(sql, boundary),
        records: makeOwnerRecords(sql),
        hooks: { beforeCommit: boundary.beforeCommit },
        marks: sqlProjectionMarks(sql),
        backend: OwnerBackend.Sql({ client: sql }),
        withTransaction: (body) =>
          boundary.withTransaction(body).pipe(
            // Map each SQL failure once, keeping its own retry flag.
            Effect.catchIf(SqlError.isSqlError, (cause) =>
              Effect.fail(
                new StorageFault({
                  operation: "transaction",
                  message: cause.message,
                  isRetryable: cause.isRetryable,
                  cause,
                }),
              ),
            ),
          ),
      });
    }),
  );

  return services.pipe(
    Layer.provide(
      boundaryLayer(
        options.repairIntervalMs ?? DEFAULT_REPAIR_INTERVAL_MS,
        transactionRetry,
        probe,
        transactionMaxOpsBeforeYield,
      ),
    ),
  );
};

/** Generic SQL owner layer. Hosts supply one matching SqlClient/Reactivity graph. */
export const storageLayer = (
  options: SqlStorageOptions = {},
): Layer.Layer<StorageOwner, StorageFault, SqlClient.SqlClient | Reactivity.Reactivity> =>
  makeLayer(options);

/** Internal host seam for the official Durable Object transaction boundary. */
export const layerWithDurableObjectTransactions = (options: SqlStorageOptions) =>
  makeLayer(options, undefined, Number.MAX_SAFE_INTEGER);

/** Internal test seam; deliberately absent from the package export map. */
export const layerWithTestProbe = (options: SqlStorageOptions, probe: BoundaryTestProbe) =>
  makeLayer(options, probe);

/**
 * The owner over the client graph, with the client in the output and its `Reactivity`
 * hidden. The client and the owner share that one `Reactivity`.
 */
export const ownedClient = <E1, E2, R>(
  owner: Layer.Layer<StorageOwner, E1, SqlClient.SqlClient | Reactivity.Reactivity>,
  client: Layer.Layer<SqlClient.SqlClient | Reactivity.Reactivity, E2, R>,
): Layer.Layer<StorageOwner | SqlClient.SqlClient, E1 | E2, R> =>
  owner.pipe(
    Layer.provideMerge(client),
    Layer.flatMap((context) => Layer.succeedContext(Context.omit(Reactivity.Reactivity)(context))),
  );

/** The protocol wires over an owner, beside the owner's own output. */
export const protocolOver = <A, E, R>(
  owner: Layer.Layer<A | StorageOwner, E, R>,
  options: Protocol.ProtocolOptions,
) => Protocol.layer(options).pipe(Layer.provideMerge(owner));

/** A host: the group's streams bound to the owner's wires, beside the owner's own output. */
export const hostOver = <A, E, R, const Keys extends ReadonlyArray<Streamsy.Any>>(
  owner: Layer.Layer<A | StorageOwner, E, R>,
  options: Protocol.ProtocolOptions,
  group: Streamsy.Group<Keys>,
): Layer.Layer<A | StorageOwner | Streamsy.Host<Streamsy.Group<Keys>>, E, R> =>
  Protocol.bindOwned(protocolOver(owner, options), group).pipe(Layer.provideMerge(owner));

/** Options for `layer` and `layerProtocol`. */
export interface Options<E = never> extends SqlStorageOptions, Protocol.ProtocolOptions {
  /**
   * Builds the host's client, such as `PgClient.make({ url })`. The host gives it the
   * `Reactivity` that the owner uses, and closes it with the layer.
   */
  readonly client: Effect.Effect<SqlClient.SqlClient, E, Scope.Scope | Reactivity.Reactivity>;
}

const sqlOwner = <E>(options: Options<E>) =>
  ownedClient(storageLayer(options), Layer.effectContext(sharedSqlClientLayer(options.client)));

/** Protocol over SQL storage, with the owner and its client. */
export const layerProtocol = <E = never>(
  options: Options<E>,
): Layer.Layer<
  StreamsReader | StreamsWriter | StorageOwner | SqlClient.SqlClient,
  StorageFault | E
> => protocolOver(sqlOwner(options), options);

/** SQL host for a group: its streams, the owner and the client. */
export const layer = <const Keys extends ReadonlyArray<Streamsy.Any>, E = never>(
  group: Streamsy.Group<Keys>,
  options: Options<E>,
): Layer.Layer<
  Streamsy.Host<Streamsy.Group<Keys>> | StorageOwner | SqlClient.SqlClient,
  StorageFault | E
> => hostOver(sqlOwner(options), options, group);
