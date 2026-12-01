import { Effect } from "effect";
import { SqlError } from "effect/sql";
import { StorageFault, type StorageOwnerApi } from "@streamsy/core";
import { ProjectionFault } from "./fault.ts";

/** Preserve SQL retryability at the runner's storage boundary. */
export const storageFault = (operation: string) => (cause: SqlError.SqlError) =>
  new StorageFault({ operation, message: cause.message, isRetryable: cause.isRetryable, cause });

/** A body failure, kept apart from the owner's own `StorageFault`. */
class BodyFailure<E> {
  constructor(readonly error: E) {}
}

/**
 * Run `body` in the owner's transaction. A SQL failure, in the body or in the owner,
 * becomes a `ProjectionFault` in the checkpoint phase that keeps the SQL retry flag.
 * Other body failures pass through unchanged.
 */
export const inOwnerTransaction =
  (owner: Pick<StorageOwnerApi, "withTransaction">) =>
  <A, E, R>(body: Effect.Effect<A, E, R>): Effect.Effect<A, E | ProjectionFault, R> =>
    owner
      .withTransaction(
        body.pipe(
          Effect.mapError((error) => (SqlError.isSqlError(error) ? error : new BodyFailure(error))),
        ),
      )
      .pipe(
        Effect.catch((error): Effect.Effect<never, E | ProjectionFault> => {
          if (error instanceof BodyFailure) return Effect.fail(error.error);

          return Effect.fail(
            new ProjectionFault({
              phase: "checkpoint",
              reason: SqlError.isSqlError(error) ? storageFault("transaction")(error) : error,
            }),
          );
        }),
      );
