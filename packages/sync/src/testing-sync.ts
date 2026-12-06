import { MemoryStorage, type Streamsy } from "@streamsy/core";
import { Effect, Layer } from "effect";
import { layerForMemory, MemoryHost, type Engine, type Options } from "./engine.ts";

export * from "./sync.ts";

export { MemoryHost } from "./engine.ts";

/** Provide the engine and its stream services on the same in-process memory host. */
export const layerMemory = <const Keys extends ReadonlyArray<Streamsy.Any>>(
  options: Options<Streamsy.Group<Keys>>,
): Layer.Layer<Engine | MemoryHost | Streamsy.Services<Streamsy.Group<Keys>>> =>
  layerForMemory(options).pipe(Layer.provideMerge(MemoryStorage.layer(options.streams)));

/**
 * Completes when no transition is queued or running, every replica has applied its stream up to
 * the memory host's tail, and every open entry whose streams are caught up has published a
 * result or a failure.
 */
export const settled: Effect.Effect<void, never, MemoryHost> = MemoryHost.use(
  (host) => host.settled,
);
