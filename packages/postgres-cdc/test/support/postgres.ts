/* oxlint-disable effecttsgo/process-env -- The test runner's environment selects the database. */
/* oxlint-disable effecttsgo/node-builtin-import -- Scratch paths for the Bun SQLite fixture. */
import { join } from "node:path";

/** The logical-WAL Postgres from the root compose service `postgres-logical`. Unset skips the Postgres tests. */
export const logicalUrl = process.env.STREAMSY_PG_LOGICAL_URL;

/** Tests that restart the `postgres-logical` container run only when this is `1`. Local only. */
export const restartEnabled = process.env.STREAMSY_PG_LOGICAL_RESTART === "1";

/** Directory for temporary SQLite databases. Default: the package `.test-data/`. */
export const scratch =
  process.env.STREAMSY_PG_LOGICAL_SCRATCH ?? join(import.meta.dirname, "../../.test-data");

/** The repository root, where `compose.yaml` defines `postgres-logical`. */
export const repoRoot = join(import.meta.dirname, "../../../..");

/** Refuses every database except the compose service on 127.0.0.1:54339/streamsy. */
export const assertLogicalUrl = (url: URL) => {
  if (url.hostname !== "127.0.0.1" || url.port !== "54339" || url.pathname !== "/streamsy")
    throw new Error("Only package Postgres on 127.0.0.1:54339/streamsy is allowed");
};
