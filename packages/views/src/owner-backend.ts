import { StorageOwner } from "@streamsy/core";
import { memoryEnlist, OwnerBackend, OwnerSlot, ownerParts } from "@streamsy/core/internal";
import { Effect, Option } from "effect";
import type { SqlClient } from "effect/sql";
import type { Backend } from "./backend.ts";
// oxlint-disable-next-line anti-slop-effect/no-service-constructor-imports -- The owner's slot allocates the private memory store here.
import { makeMemoryBackend } from "./memory/backend.ts";
import { backendFactoryFor } from "./sql/backend.ts";
import { nonRetryableViewFault, type ViewFault } from "./view-fault.ts";

export const memoryEnlistFault = (): ViewFault =>
  nonRetryableViewFault(
    "Views memory state requires the active memory owner transaction on this fiber",
  );

/**
 * The one memory operator store of each owner, so that every circuit over the owner
 * shares its state. A SQL owner never reads it.
 */
const memorySlot = new OwnerSlot(({ backend }) => makeMemoryBackend(memoryEnlist(backend)));

/** The memory operator store of a memory owner. */
export const ownerMemoryBackend = (owner: typeof StorageOwner.Service): Backend =>
  ownerParts(owner).slot(memorySlot);

// Statements outside the owner's transaction would outlive a rolled-back unit.
const sqlBackend = (sql: SqlClient.SqlClient) =>
  Effect.flatMap(backendFactoryFor(sql), (create) =>
    Effect.flatMap(Effect.serviceOption(sql.transactionService), (transaction) =>
      Option.isSome(transaction)
        ? // A server backend caches namespace digests for this operation alone.
          Effect.sync(create)
        : Effect.fail(
            nonRetryableViewFault(
              "The Views SQL client is outside the storage owner's transaction",
            ),
          ),
    ),
  );

/** The operator store of the storage owner in context: its SQL client, or its heap. */
export const currentBackend: Effect.Effect<Backend, ViewFault, StorageOwner> = Effect.flatMap(
  StorageOwner,
  (owner) =>
    OwnerBackend.$match(ownerParts(owner).backend, {
      Sql: ({ client }) => sqlBackend(client),
      Memory: () => Effect.succeed(ownerMemoryBackend(owner)),
    }),
);
