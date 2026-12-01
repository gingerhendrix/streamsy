import { CheckpointStore } from "@streamsy/projection";
import { Layer } from "effect";
import { BunStorage } from "@streamsy/storage/bun";

export const layerSqlite = (readLimit = 1000) =>
  CheckpointStore.layer.pipe(
    Layer.provideMerge(BunStorage.layerProtocol({ client: { filename: ":memory:" }, readLimit })),
  );
