import { routes as protocolRoutes } from "@streamsy/core/protocol";
import * as Cloudflare from "@alchemy.run/cloudflare";
import type { HttpEffect } from "alchemy/Http";
import { Effect, Layer } from "effect";
import { HttpServerRequest, HttpServerResponse } from "effect/http";
import { DurableObjectStorage } from "@streamsy/storage/durable-object";
import { Placement, alarmSlotLayer } from "@streamsy/cloudflare";
import * as Host from "@streamsy/alchemy/cloudflare";

/** Only the runtime phase reads raw storage. No stack is executed by this fixture. */
export class StreamsObject extends Cloudflare.DurableObject<StreamsObject>()(
  "Streams",
  Effect.map(Cloudflare.DurableObjectState, (state) =>
    Effect.suspend(() =>
      Host.objectHandlers({
        app: protocolRoutes({ prefix: "/streams" }),
        layer: Layer.mergeAll(
          DurableObjectStorage.layerProtocol({ client: { storage: state.raw.storage } }),
          alarmSlotLayer(state.raw.storage),
        ),
      }),
    ),
  ),
) {}

export const worker = Effect.gen(function* () {
  const objects = yield* StreamsObject;

  const routed: HttpEffect = Host.router({
    objects,
    prefix: "/streams",
    placement: Placement.byStream(),
  });

  return {
    fetch: Effect.gen(function* () {
      const request = yield* HttpServerRequest.HttpServerRequest;

      if (request.headers.authorization !== "Bearer fixture") {
        return HttpServerResponse.text("Unauthorized", { status: 401 });
      }

      return yield* routed;
    }),
  };
});
