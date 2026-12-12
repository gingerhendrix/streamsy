/**
 * The streams of the sync objects in `live-worker.ts`, shared with
 * `test/workerd.sync.test.ts`: one State stream per workspace, and the body of
 * the write endpoint that answers a `Frontier.token`. The projected object adds
 * a source stream of writes and a projection that derives a State stream from it
 * with `frontier: true`.
 */
import { Schema } from "effect";
import { DurableState, Frontier, Streamsy } from "@streamsy/core";
import { Projection } from "@streamsy/projection";

export const SyncItem = Schema.Struct({ id: Schema.String, total: Schema.Finite });

export class SyncItems extends Streamsy.state<SyncItems>()(
  "WorkerdSync/Items",
  "items/:workspace",
  {
    params: { workspace: Schema.String },
    collections: { item: { schema: SyncItem, key: "id" } },
  },
) {}

export const syncStreams = Streamsy.group(SyncItems);

/** `POST /sync/write/:workspace`: upsert one item with the mutation's txid, and close the stream when asked. */
export const SyncWrite = Schema.Struct({
  id: Schema.String,
  total: Schema.Finite,
  txid: Schema.optionalKey(Schema.String),
  close: Schema.optionalKey(Schema.Boolean),
});

/** The projected object's source: one write per item, with the mutation's txid. */
export class SyncWrites extends Streamsy.json<SyncWrites>()(
  "WorkerdSync/Writes",
  "writes/:workspace",
  {
    params: { workspace: Schema.String },
    schema: SyncWrite,
  },
) {}

/** The projected object's State stream: the items, and the frontier rows of `writes/:workspace`. */
export class SyncProjected extends Streamsy.state<SyncProjected>()(
  "WorkerdSync/Projected",
  "projected/:workspace",
  {
    params: { workspace: Schema.String },
    collections: { item: { schema: SyncItem, key: "id" }, frontier: Frontier.collection },
  },
) {}

export const projectedStreams = Streamsy.group(SyncWrites, SyncProjected);

/**
 * `writes/:workspace` to `projected/:workspace`. Each unit appends its rows and
 * then a frontier row for the writes stream, so a client that reads only the
 * projected stream confirms a token on the writes stream.
 */
export const syncProjection = Projection.emit({
  id: "workerd-sync-projected",
  params: SyncProjected.paramCodecs,
  inputs: { writes: SyncWrites },
  outputs: { rows: SyncProjected },
  transaction: true,
  frontier: true,
  emit: ({ item }) => ({
    rows: [
      DurableState.upsert(
        "item",
        { id: item.id, total: item.total },
        item.txid === undefined ? undefined : { headers: { txid: item.txid } },
      ),
    ],
  }),
});
