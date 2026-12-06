/**
 * The streams of the sync object in `live-worker.ts`, shared with
 * `test/workerd.sync.test.ts`: one State stream per workspace, and the body of
 * the write endpoint that answers a `Frontier.token`.
 */
import { Schema } from "effect";
import { Streamsy } from "@streamsy/core";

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
