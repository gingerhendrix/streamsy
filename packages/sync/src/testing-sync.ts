import { MemoryStorage, type Streamsy } from "@streamsy/core";
import { Layer } from "effect";
import { layer, type Engine, type Options } from "./engine.ts";

export * from "./sync.ts";

/** Provide the engine and its stream services on the same in-process memory host. */
export const layerMemory = <const Keys extends ReadonlyArray<Streamsy.Any>>(
  options: Options<Streamsy.Group<Keys>>,
): Layer.Layer<Engine | Streamsy.Services<Streamsy.Group<Keys>>> =>
  layer(options).pipe(Layer.provideMerge(MemoryStorage.layer(options.streams)));
