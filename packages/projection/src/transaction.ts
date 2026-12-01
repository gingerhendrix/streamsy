import { Context, Effect, Layer } from "effect";
import { type OwnerId, StorageOwner } from "@streamsy/core";
import type { ProjectionFault } from "./fault.ts";
import { inOwnerTransaction } from "./storage-fault.ts";

/** The storage owner's transaction, used by Commit.transaction. */
export class Transaction extends Context.Service<
  Transaction,
  {
    readonly owner: OwnerId;
    readonly withTransaction: <A, E, R>(
      body: Effect.Effect<A, E, R>,
    ) => Effect.Effect<A, E | ProjectionFault, R>;
  }
>()("@streamsy/projection/Transaction") {
  /**
   * Join the transaction of the storage owner. Bridge until `Commit.transaction`
   * requires `StorageOwner` itself.
   */
  static readonly layer: Layer.Layer<Transaction, never, StorageOwner> = Layer.effect(
    this,
    Effect.map(StorageOwner, (owner) => ({
      owner: owner.id,
      withTransaction: inOwnerTransaction(owner),
    })),
  );
}
