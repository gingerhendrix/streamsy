import { StorageOwner } from "@streamsy/core";
import { ownerParts } from "@streamsy/core/internal";
import { Context, Effect, Layer } from "effect";
import { SqlClient } from "effect/sql";
import { memoryStore } from "./state-table-memory.ts";
import { sqlStore } from "./state-table-sql.ts";
import type { Store } from "./state-table-store.ts";

const BackendTypeId = Symbol("@streamsy/projection/StateTableBackend");

interface Opaque {
  readonly [BackendTypeId]: true;
}

/** Private: tests read a memory store's committed rows through it. */
const BackendStore = Symbol.for("@streamsy/projection/internal/StateTableStore");

class BackendService implements Opaque {
  readonly [BackendTypeId] = true;
  readonly [BackendStore]: Store;

  constructor(store: Store) {
    this[BackendStore] = store;
  }
}

/** Host-selected row storage for StateTable and FoldByKey. */
export class StateTableBackend extends Context.Service<StateTableBackend, Opaque>()(
  "@streamsy/projection/StateTableBackend",
) {
  /** Keep rows in the host database. Run StateTable.migrate with the same client. */
  static readonly layerSql: Layer.Layer<StateTableBackend, never, SqlClient.SqlClient> =
    Layer.effect(
      this,
      Effect.map(SqlClient.SqlClient, (sql) => new BackendService(sqlStore(sql))),
    );

  /**
   * Keep rows in the heap and join the memory owner's transaction. Every layer over one
   * owner shares its rows. A read outside a unit, or on a fiber that the unit forked,
   * sees committed rows only.
   */
  static readonly layerMemory: Layer.Layer<StateTableBackend, never, StorageOwner> = Layer.effect(
    this,
    // Bridge for batch C: the owner's memory backend and slot.
    Effect.map(StorageOwner, (owner) => new BackendService(memoryStore(ownerParts(owner)))),
  );
}

/** The store of the host's backend. */
export const currentStore = Effect.flatMap(StateTableBackend, (service) =>
  service instanceof BackendService
    ? Effect.succeed(service[BackendStore])
    : Effect.die(new TypeError("Expected a StateTable backend service")),
);
