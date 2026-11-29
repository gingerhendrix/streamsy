import { Context, Effect, Layer } from "effect";
import { SqlClient } from "effect/sql";
import { sqlStore } from "./state-table-sql.ts";
import type { Store } from "./state-table-store.ts";

const BackendTypeId = Symbol("@streamsy/projection/StateTableBackend");

interface Opaque {
  readonly [BackendTypeId]: true;
}

const BackendStore = Symbol("@streamsy/projection/StateTableBackend/store");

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
}

/** The store of the host's backend. */
export const currentStore = Effect.flatMap(StateTableBackend, (service) =>
  service instanceof BackendService
    ? Effect.succeed(service[BackendStore])
    : Effect.die(new TypeError("Expected a StateTable backend service")),
);
