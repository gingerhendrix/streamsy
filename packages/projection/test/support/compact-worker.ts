import type { DurableObjectState } from "@cloudflare/workers-types";
import { Effect, Layer } from "effect";
import { DurableObjectStorage } from "@streamsy/storage/durable-object";
import { CheckpointStore } from "@streamsy/projection";
import { compactScenario, withWorkspace } from "./compact.ts";

interface Env {
  readonly COMPACT: {
    readonly idFromName: (name: string) => DurableObjectId;
    readonly get: (id: DurableObjectId) => { readonly fetch: (input: string) => Promise<Response> };
  };
}

export default {
  fetch(request: Request, env: Env): Promise<Response> {
    return env.COMPACT.get(env.COMPACT.idFromName("compact-proof")).fetch(request.url);
  },
};

export class CompactObject {
  readonly #ctx: DurableObjectState;
  constructor(ctx: DurableObjectState) {
    this.#ctx = ctx;
  }

  fetch(): Promise<Response> {
    const host = withWorkspace(
      CheckpointStore.layer.pipe(
        Layer.provideMerge(
          DurableObjectStorage.layerProtocol({
            client: { storage: this.#ctx.storage },
            readLimit: 3,
          }),
        ),
      ),
    );

    return compactScenario(12).pipe(
      // oxlint-disable-next-line effecttsgo/strict-effect-provide -- This fetch is the entry point of the object.
      Effect.provide(host),
      Effect.map((stats) => Response.json(stats)),
      Effect.runPromise,
    );
  }
}
