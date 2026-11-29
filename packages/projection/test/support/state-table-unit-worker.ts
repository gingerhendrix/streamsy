import type { DurableObjectState } from "@cloudflare/workers-types";
import { Array, Effect, Layer, Stream } from "effect";
import { SqlClient } from "effect/sql";
import { Streamsy } from "@streamsy/core";
import { Protocol } from "@streamsy/core/protocol";
import { DurableObjectStorage } from "@streamsy/storage/durable-object";
import {
  CheckpointStore,
  Projection,
  StateTable,
  StateTableBackend,
  Transaction,
} from "@streamsy/projection";
import { Notes, Ops, Table, notes } from "./state-table-unit.ts";

interface Env {
  readonly UNIT: {
    readonly idFromName: (name: string) => DurableObjectId;
    readonly get: (id: DurableObjectId) => { readonly fetch: (input: string) => Promise<Response> };
  };
}

export default {
  fetch(request: Request, env: Env): Promise<Response> {
    return env.UNIT.get(env.UNIT.idFromName("unit-proof")).fetch(request.url);
  },
};

export class UnitObject {
  readonly #ctx: DurableObjectState;
  constructor(ctx: DurableObjectState) {
    this.#ctx = ctx;
  }

  fetch(): Promise<Response> {
    const local = Layer.mergeAll(
      CheckpointStore.layer,
      Transaction.layer,
      StateTableBackend.layerSql,
    ).pipe(
      Layer.provideMerge(
        DurableObjectStorage.layerProtocol({
          client: { storage: this.#ctx.storage },
          readLimit: 200,
        }),
      ),
    );

    const host = Protocol.bind(local, Streamsy.group(Ops, Notes)).pipe(Layer.provideMerge(local));

    return Effect.runPromise(
      Effect.scoped(
        Effect.gen(function* () {
          const services = yield* Layer.build(host);

          return yield* Effect.gen(function* () {
            const sql = yield* SqlClient.SqlClient;
            yield* StateTable.migrate(sql);
            const values = { workspace: "workerd" };
            const ops = yield* Ops;
            yield* ops.create(values);
            const keys = Array.makeBy(113, (index) => String(index).padStart(3, "0"));
            yield* ops.append(
              values,
              Array.map(keys, (id) => ({ txid: "t1", op: "set" as const, id, n: 1 })),
            );
            const binding = notes().at(values);
            yield* Projection.run(binding);
            // A second unit loads the previous rows in three chunks: 50, 50 and 13 keys.
            yield* ops.append(
              values,
              Array.map(keys, (id) => ({ txid: "t2", op: "add" as const, id, n: 1 })),
            );
            yield* Projection.run(binding);
            yield* Projection.run(Table.at(values));
            const rows = (yield* Table.at(values).list("note")).rows;
            const output = yield* (yield* Notes).read(values).pipe(Stream.runCollect);

            return Response.json({
              rows: Array.map(rows, (row) => ({ id: row.value.id, count: row.value.count })),
              outputCount: Array.reduce(output, 0, (n, batch) => n + batch.items.length),
            });
          }).pipe(Effect.provideContext(services));
        }),
      ),
    );
  }
}
