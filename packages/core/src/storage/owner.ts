import { Context, type Brand, type Effect, type PubSub, type Scope } from "effect";
import type { StorageFault } from "../fault.ts";
import type { StreamId } from "../schema/index.ts";
import type { StorageCapabilities } from "./capabilities.ts";

/**
 * The identity of one storage owner. A stream service bound to the owner carries the
 * same value in its `owner` field, so `stream.owner === owner.id` tests ownership.
 */
export type OwnerId = Brand.Branded<string, "@streamsy/core/OwnerId">;

export interface StorageOwnerApi {
  /** Identity. A stream service bound to this owner carries the same value in `owner`. */
  readonly id: OwnerId;
  readonly capabilities: StorageCapabilities;
  /**
   * Run `body` in the owner's transaction. Nested calls on the same owner join
   * without savepoints, so a failure must escape the outer body to roll back.
   * Same-owner stream writes and records commit with application SQL on that client.
   * With two owners over one SQL client, only the outer owner's hooks and
   * `committed` subscribers see the commit.
   *
   * A nested call on another SQL client opens its own transaction, as does a lone
   * stream write on that client. Its commit comes first and survives an outer
   * rollback. Use one client per database for nested work. With two clients on
   * one database, SQLite can wait until it reports a busy lock. Postgres or MySQL
   * can wait for a row lock that the outer transaction holds.
   *
   * Durable Object clients share the driver's transaction, so a second client
   * joins the first. Using a second object's storage on one fiber is unsupported.
   * `MemoryStorage` dies when work enters another `MemoryStorage` owner.
   *
   * Keep the body on the calling fiber, and do not wait in it for wakes that only
   * its own commit publishes. A SQL host fails with `StorageFault` when the
   * transaction or a SQL statement in it fails, with `isRetryable` from the SQL error.
   */
  readonly withTransaction: <A, E, R>(
    body: Effect.Effect<A, E, R>,
  ) => Effect.Effect<A, E | StorageFault, R>;
  /**
   * Subscribe to the stream ids of later local commits. The subscription exists when
   * this effect returns. Each item holds the ids that one commit created, appended to
   * or deleted. In process and best effort. The scope releases the subscription.
   */
  readonly committed: Effect.Effect<
    PubSub.Subscription<ReadonlyArray<StreamId>>,
    never,
    Scope.Scope
  >;
}

/** The storage owner of a local host: its identity, its transaction and its commits. */
export class StorageOwner extends Context.Service<StorageOwner, StorageOwnerApi>()(
  "@streamsy/core/StorageOwner",
) {}
