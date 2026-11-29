import { CheckpointStore, StateTableBackend, Transaction } from "@streamsy/projection";
import { Layer } from "effect";
import { BunStorage } from "@streamsy/storage/bun";

export const layerSqlite = (readLimit = 1000) =>
  Layer.mergeAll(CheckpointStore.layer, Transaction.layer, StateTableBackend.layerSql).pipe(
    Layer.provideMerge(BunStorage.layerProtocol({ client: { filename: ":memory:" }, readLimit })),
  );
