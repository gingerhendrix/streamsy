import { CheckpointStore } from "@streamsy/projection";
import { Layer } from "effect";
import { BunStorage } from "@streamsy/storage/bun";
import { noJitter } from "./no-jitter.ts";

/** Retry jitter is fixed at 1, as in `memoryHost`. */
export const layerSqlite = (readLimit = 1000) =>
  CheckpointStore.layer.pipe(
    Layer.provideMerge(BunStorage.layerProtocol({ client: { filename: ":memory:" }, readLimit })),
    Layer.provideMerge(noJitter),
  );
