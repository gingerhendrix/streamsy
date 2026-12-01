import { Effect, Redacted, Schedule } from "effect";
import { Client } from "pg";
import { postgresFault, type PostgresFault } from "./errors.ts";

/** Drops the slot named by `$1`. `PgAdmin.dropSlot` runs it too. */
export const dropSlotStatement = "SELECT pg_drop_replication_slot($1)";

/** SQLSTATE `undefined_object`: Postgres has no slot with this name. */
const undefinedObject = "42704";

const attempt = Effect.fnUntraced(function* (url: Redacted.Redacted, slot: string) {
  const client = yield* Effect.acquireRelease(
    Effect.sync(() => new Client({ connectionString: Redacted.value(url) })),
    (resource) => Effect.promise(() => resource.end()).pipe(Effect.ignore),
  );

  // pg reports asynchronous socket failures on the client. The query reports them too.
  client.on("error", () => {});
  yield* Effect.tryPromise({
    try: () => client.connect(),
    catch: (cause) => postgresFault("connect", cause),
  });

  return yield* Effect.tryPromise({
    try: () => client.query(dropSlotStatement, [slot]),
    catch: (cause) => postgresFault("drop-slot", cause),
  }).pipe(
    Effect.as("dropped" as const),
    Effect.catchIf(
      (fault) => fault.sqlState === undefinedObject,
      () => Effect.succeed("absent" as const),
    ),
  );
}, Effect.scoped);

/**
 * Postgres refuses the drop with SQLSTATE 55006 while a walsender still holds the slot.
 * The walsender can outlive the closed replication socket for a moment, so the drop
 * tries up to 11 times, 500 ms apart.
 */
const whileHeld = { schedule: Schedule.spaced("500 millis"), times: 10 };

/**
 * Drop the replication slot on a new connection. `absent` when Postgres has no slot
 * with this name. Stop the connector first: Postgres does not drop an active slot.
 */
export const dropSlot = (
  url: Redacted.Redacted,
  slot: string,
): Effect.Effect<"dropped" | "absent", PostgresFault> =>
  attempt(url, slot).pipe(
    Effect.retry({ ...whileHeld, while: (fault) => fault.isRetryable }),
    Effect.withSpan("PostgresCdc.dropSlot"),
  );
