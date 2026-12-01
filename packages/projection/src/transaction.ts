import { Context, Effect, Layer } from "effect";
import { SqlError } from "effect/sql";
import { CommitBoundary } from "@streamsy/core";
import { ownerOf } from "@streamsy/core/internal";
import { ProjectionFault } from "./fault.ts";
import { storageFault } from "./storage-fault.ts";

/** The storage owner's transaction, used by Commit.transaction. */
export class Transaction extends Context.Service<
  Transaction,
  {
    readonly owner: object;
    readonly withTransaction: <A, E, R>(
      body: Effect.Effect<A, E, R>,
    ) => Effect.Effect<A, E | ProjectionFault, R>;
  }
>()("@streamsy/projection/Transaction") {
  /** Join the commit boundary on a memory or SQL storage host. */
  static readonly layer: Layer.Layer<Transaction, never, CommitBoundary> = Layer.effect(
    this,
    Effect.map(CommitBoundary, (boundary) => ({
      owner: ownerOf(boundary),
      withTransaction: (body) =>
        boundary.withTransaction(body).pipe(
          // A SQL failure keeps its own retry flag instead of counting as retryable.
          Effect.catchIf(SqlError.isSqlError, (cause) =>
            Effect.fail(
              new ProjectionFault({
                phase: "checkpoint",
                reason: storageFault("transaction")(cause),
              }),
            ),
          ),
        ),
    })),
  );
}
