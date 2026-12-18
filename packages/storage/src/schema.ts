import type { DialectSql } from "./dialect.ts";

export const STORAGE_SCHEMA_VERSION: DialectSql<number> = { sqlite: 4, pg: 4, mysql: 5 };

export const STORAGE_VERSION_TABLE = "streamsy_schema";

/** Version tables of earlier formats. A database that holds one must not be migrated. */
export const LEGACY_VERSION_TABLES = [
  "streamsy_schema_version",
  "streamsy_storage_schema_version",
] as const;

export const STORAGE_TABLES = [
  "streamsy_streams",
  "streamsy_messages",
  "streamsy_producers",
  "streamsy_owner_records",
  "streamsy_projection_pending",
] as const;

export const STORAGE_VERSION_TABLE_DDL: DialectSql<string> = {
  sqlite: `CREATE TABLE ${STORAGE_VERSION_TABLE} (version INTEGER PRIMARY KEY, applied_at_ms INTEGER NOT NULL)`,
  pg: `CREATE TABLE ${STORAGE_VERSION_TABLE} (version INTEGER PRIMARY KEY, applied_at_ms BIGINT NOT NULL)`,
  mysql: `CREATE TABLE IF NOT EXISTS ${STORAGE_VERSION_TABLE} (version INT PRIMARY KEY, applied_at_ms BIGINT NOT NULL) ENGINE=InnoDB`,
};

// MySQL keys need a bounded VARCHAR. Stream ids are capped at 512 characters by storage.
// `utf8mb4_0900_bin` compares bytes and does not pad, so "x" and "x " are different ids.
const MYSQL_STREAM_ID = "VARCHAR(512) CHARACTER SET utf8mb4 COLLATE utf8mb4_0900_bin";

// InnoDB limits an index key to 3072 bytes. The producer key holds a stream id
// (2048 bytes) and a producer id, so the producer id gets 255 characters (1020 bytes).
const MYSQL_PRODUCER_ID = "VARCHAR(255) CHARACTER SET utf8mb4 COLLATE utf8mb4_0900_bin";

const MYSQL_OFFSET = "VARCHAR(33) CHARACTER SET ascii COLLATE ascii_bin";

/** MySQL holds at most this many owner key characters. Storage hashes a longer key to fit. */
export const MYSQL_OWNER_KEY_LENGTH = 512;

// Owner record keys are encoded projection keys, bounded like stream ids and compared as bytes.
const MYSQL_OWNER_KEY = `VARCHAR(${MYSQL_OWNER_KEY_LENGTH}) CHARACTER SET utf8mb4 COLLATE utf8mb4_0900_bin`;

// A pending mark key holds a projection id and canonical params. InnoDB limits a
// key to 3072 bytes, so the projection id gets 255 characters and the params 512.
export const MYSQL_PROJECTION_ID_LENGTH = 255;

const MYSQL_PROJECTION_ID = `VARCHAR(${MYSQL_PROJECTION_ID_LENGTH}) CHARACTER SET utf8mb4 COLLATE utf8mb4_0900_bin`;

export const MYSQL_PROJECTION_PARAMS_LENGTH = 512;

const MYSQL_PROJECTION_PARAMS = `VARCHAR(${MYSQL_PROJECTION_PARAMS_LENGTH}) CHARACTER SET utf8mb4 COLLATE utf8mb4_0900_bin`;

/**
 * Migration versions in order. Version `n` is entry `n - 1`. SQLite and
 * Postgres run one version inside the migration transaction. MySQL commits
 * each DDL statement by itself, so every MySQL statement must be safe to run
 * twice, either on its own or through a guard in the migration runner.
 */
export const STORAGE_MIGRATIONS: ReadonlyArray<DialectSql<ReadonlyArray<string>>> = [
  {
    sqlite: [
      `CREATE TABLE streamsy_streams (
 stream_id TEXT PRIMARY KEY, content_type TEXT NOT NULL, ttl_seconds REAL, expires_at TEXT,
 created_at REAL NOT NULL, current_offset TEXT NOT NULL, last_seq TEXT, closed INTEGER NOT NULL,
 closed_at REAL, forked_from TEXT, fork_offset TEXT, fork_sub_offset REAL,
 soft_deleted INTEGER NOT NULL, expires_at_ms REAL
)`,
      `CREATE TABLE streamsy_messages (
 stream_id TEXT NOT NULL, msg_offset TEXT NOT NULL, timestamp REAL NOT NULL, data BLOB NOT NULL,
 PRIMARY KEY(stream_id, msg_offset),
 FOREIGN KEY(stream_id) REFERENCES streamsy_streams(stream_id) ON DELETE CASCADE
)`,
      `CREATE TABLE streamsy_producers (
 stream_id TEXT NOT NULL, producer_id TEXT NOT NULL, epoch REAL NOT NULL, last_seq REAL NOT NULL,
 PRIMARY KEY(stream_id, producer_id),
 FOREIGN KEY(stream_id) REFERENCES streamsy_streams(stream_id) ON DELETE CASCADE
)`,
      `CREATE INDEX idx_streamsy_streams_forked_from ON streamsy_streams(forked_from)
 WHERE forked_from IS NOT NULL`,
      `CREATE INDEX idx_streamsy_streams_expiry ON streamsy_streams(expires_at_ms, stream_id)
 WHERE expires_at_ms IS NOT NULL AND soft_deleted = 0`,
      `CREATE TABLE streamsy_owner_records (owner_key TEXT PRIMARY KEY, owner_value TEXT NOT NULL)`,
    ],
    pg: [
      `CREATE TABLE streamsy_streams (
 stream_id TEXT COLLATE "C" PRIMARY KEY, content_type TEXT NOT NULL,
 ttl_seconds DOUBLE PRECISION, expires_at TEXT, created_at DOUBLE PRECISION NOT NULL,
 current_offset TEXT COLLATE "C" NOT NULL, last_seq TEXT, closed SMALLINT NOT NULL,
 closed_at DOUBLE PRECISION, forked_from TEXT COLLATE "C", fork_offset TEXT COLLATE "C",
 fork_sub_offset DOUBLE PRECISION, soft_deleted SMALLINT NOT NULL, expires_at_ms DOUBLE PRECISION
)`,
      `CREATE TABLE streamsy_messages (
 stream_id TEXT COLLATE "C" NOT NULL, msg_offset TEXT COLLATE "C" NOT NULL,
 timestamp DOUBLE PRECISION NOT NULL, data BYTEA NOT NULL,
 PRIMARY KEY(stream_id, msg_offset),
 FOREIGN KEY(stream_id) REFERENCES streamsy_streams(stream_id) ON DELETE CASCADE
)`,
      `CREATE TABLE streamsy_producers (
 stream_id TEXT COLLATE "C" NOT NULL, producer_id TEXT COLLATE "C" NOT NULL,
 epoch DOUBLE PRECISION NOT NULL, last_seq DOUBLE PRECISION NOT NULL,
 PRIMARY KEY(stream_id, producer_id),
 FOREIGN KEY(stream_id) REFERENCES streamsy_streams(stream_id) ON DELETE CASCADE
)`,
      `CREATE INDEX idx_streamsy_streams_forked_from ON streamsy_streams(forked_from)
 WHERE forked_from IS NOT NULL`,
      `CREATE INDEX idx_streamsy_streams_expiry ON streamsy_streams(expires_at_ms, stream_id)
 WHERE expires_at_ms IS NOT NULL AND soft_deleted = 0`,
      `CREATE TABLE streamsy_owner_records (
 owner_key TEXT COLLATE "C" PRIMARY KEY, owner_value TEXT NOT NULL
)`,
    ],
    // MySQL has no CREATE INDEX IF NOT EXISTS, so the indexes live in CREATE TABLE.
    mysql: [
      `CREATE TABLE IF NOT EXISTS streamsy_streams (
 stream_id ${MYSQL_STREAM_ID} PRIMARY KEY, content_type TEXT NOT NULL, ttl_seconds DOUBLE,
 expires_at TEXT, created_at DOUBLE NOT NULL, current_offset ${MYSQL_OFFSET} NOT NULL,
 last_seq TEXT, closed TINYINT NOT NULL, closed_at DOUBLE, forked_from ${MYSQL_STREAM_ID},
 fork_offset ${MYSQL_OFFSET}, fork_sub_offset DOUBLE, soft_deleted TINYINT NOT NULL,
 expires_at_ms DOUBLE,
 INDEX idx_streamsy_streams_forked_from (forked_from),
 INDEX idx_streamsy_streams_expiry (expires_at_ms, stream_id)
) ENGINE=InnoDB`,
      `CREATE TABLE IF NOT EXISTS streamsy_messages (
 stream_id ${MYSQL_STREAM_ID} NOT NULL, msg_offset ${MYSQL_OFFSET} NOT NULL,
 timestamp DOUBLE NOT NULL, data LONGBLOB NOT NULL,
 PRIMARY KEY(stream_id, msg_offset),
 FOREIGN KEY(stream_id) REFERENCES streamsy_streams(stream_id) ON DELETE CASCADE
) ENGINE=InnoDB`,
      `CREATE TABLE IF NOT EXISTS streamsy_producers (
 stream_id ${MYSQL_STREAM_ID} NOT NULL, producer_id ${MYSQL_PRODUCER_ID} NOT NULL,
 epoch DOUBLE NOT NULL, last_seq DOUBLE NOT NULL,
 PRIMARY KEY(stream_id, producer_id),
 FOREIGN KEY(stream_id) REFERENCES streamsy_streams(stream_id) ON DELETE CASCADE
) ENGINE=InnoDB`,
      `CREATE TABLE IF NOT EXISTS streamsy_owner_records (
 owner_key ${MYSQL_OWNER_KEY} PRIMARY KEY, owner_value LONGTEXT NOT NULL
) ENGINE=InnoDB`,
    ],
  },
  // 2: durable pending marks for attached projections. `due_at` is epoch ms, 0 means now.
  {
    sqlite: [
      `CREATE TABLE streamsy_projection_pending (
 projection TEXT NOT NULL, params TEXT NOT NULL, seq INTEGER NOT NULL,
 attempts INTEGER NOT NULL DEFAULT 0, due_at INTEGER NOT NULL DEFAULT 0,
 PRIMARY KEY(projection, params)
)`,
      `CREATE INDEX idx_streamsy_projection_pending_due ON streamsy_projection_pending(projection, due_at)`,
    ],
    pg: [
      `CREATE TABLE streamsy_projection_pending (
 projection TEXT COLLATE "C" NOT NULL, params TEXT COLLATE "C" NOT NULL, seq BIGINT NOT NULL,
 attempts INTEGER NOT NULL DEFAULT 0, due_at BIGINT NOT NULL DEFAULT 0,
 PRIMARY KEY(projection, params)
)`,
      `CREATE INDEX idx_streamsy_projection_pending_due ON streamsy_projection_pending(projection, due_at)`,
    ],
    mysql: [
      `CREATE TABLE IF NOT EXISTS streamsy_projection_pending (
 projection ${MYSQL_PROJECTION_ID} NOT NULL, params ${MYSQL_PROJECTION_PARAMS} NOT NULL,
 seq BIGINT NOT NULL, attempts INT NOT NULL DEFAULT 0, due_at BIGINT NOT NULL DEFAULT 0,
 PRIMARY KEY(projection, params),
 INDEX idx_streamsy_projection_pending_due (projection, due_at)
) ENGINE=InnoDB`,
    ],
  },
  // 3: explicit stops, the last binding failure and recorded process wakes. MySQL additions are guarded
  // by information_schema.columns in the migration runner under its named lock.
  {
    sqlite: [
      `ALTER TABLE streamsy_projection_pending ADD COLUMN stopped SMALLINT NOT NULL DEFAULT 0`,
      `ALTER TABLE streamsy_projection_pending ADD COLUMN failed_at BIGINT`,
      `ALTER TABLE streamsy_projection_pending ADD COLUMN failure_reason TEXT`,
      `ALTER TABLE streamsy_projection_pending ADD COLUMN failure_message TEXT`,
      `ALTER TABLE streamsy_projection_pending ADD COLUMN wake_at BIGINT`,
    ],
    pg: [
      `ALTER TABLE streamsy_projection_pending ADD COLUMN stopped SMALLINT NOT NULL DEFAULT 0`,
      `ALTER TABLE streamsy_projection_pending ADD COLUMN failed_at BIGINT`,
      `ALTER TABLE streamsy_projection_pending ADD COLUMN failure_reason TEXT`,
      `ALTER TABLE streamsy_projection_pending ADD COLUMN failure_message TEXT`,
      `ALTER TABLE streamsy_projection_pending ADD COLUMN wake_at BIGINT`,
    ],
    mysql: [
      `ALTER TABLE streamsy_projection_pending ADD COLUMN stopped SMALLINT NOT NULL DEFAULT 0`,
      `ALTER TABLE streamsy_projection_pending ADD COLUMN failed_at BIGINT`,
      `ALTER TABLE streamsy_projection_pending ADD COLUMN failure_reason TEXT`,
      `ALTER TABLE streamsy_projection_pending ADD COLUMN failure_message TEXT`,
      `ALTER TABLE streamsy_projection_pending ADD COLUMN wake_at BIGINT`,
    ],
  },
  // 4: complete owner keys and pending params beside the existing bounded keys on MySQL. The
  // other dialects have no such keys, so their version 4 is the trim point of a stream.
  {
    sqlite: [`ALTER TABLE streamsy_streams ADD COLUMN horizon TEXT`],
    pg: [`ALTER TABLE streamsy_streams ADD COLUMN horizon TEXT COLLATE "C"`],
    mysql: [
      `ALTER TABLE streamsy_owner_records ADD COLUMN full_key LONGTEXT CHARACTER SET utf8mb4 COLLATE utf8mb4_0900_bin NULL`,
      `ALTER TABLE streamsy_projection_pending ADD COLUMN full_params LONGTEXT CHARACTER SET utf8mb4 COLLATE utf8mb4_0900_bin NULL`,
    ],
  },
  // 5: the trim point of a stream on MySQL.
  {
    sqlite: [],
    pg: [],
    mysql: [`ALTER TABLE streamsy_streams ADD COLUMN horizon ${MYSQL_OFFSET} NULL`],
  },
];
