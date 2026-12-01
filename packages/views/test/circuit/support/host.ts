import { Layer } from "effect";
import { BunStorage } from "@streamsy/storage/bun";
import { CheckpointStore } from "@streamsy/projection";
import { group } from "./shop.ts";

export const host = CheckpointStore.layer.pipe(
  Layer.provideMerge(BunStorage.layer(group, { client: { filename: ":memory:" }, readLimit: 200 })),
);
