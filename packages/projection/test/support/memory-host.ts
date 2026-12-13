import { Layer } from "effect";
import { MemoryStorage } from "@streamsy/core";
import { CheckpointStore } from "@streamsy/projection";
import { noJitter } from "./no-jitter.ts";

/** One memory owner for the protocol streams and the checkpoints. Retry jitter is fixed at 1. */
export const memoryHost = (options: Parameters<typeof MemoryStorage.layerProtocol>[0] = {}) =>
  CheckpointStore.layer.pipe(
    Layer.provideMerge(MemoryStorage.layerProtocol(options)),
    Layer.provideMerge(noJitter),
  );
