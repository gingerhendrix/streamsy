import { routes as protocolRoutes } from "@streamsy/http/adapter";
import * as Cloudflare from "@alchemy.run/cloudflare";
import type { HttpEffect } from "alchemy/Http";
import { Effect } from "effect";
import { HttpServerRequest, HttpServerResponse } from "effect/http";
import { DurableObjectStorage } from "@streamsy/storage/durable-object";
import * as Alchemy from "alchemy";
import { AlarmSlot, Placement } from "@streamsy/cloudflare/portable";
import * as Host from "@streamsy/alchemy/cloudflare";

/**
 * Shared mode: the host books its alarm through an Alchemy callback, so the
 * app can register its own. Only the runtime phase reads raw storage. No
 * stack is executed by this fixture.
 */
export class StreamsObject extends Cloudflare.DurableObject<StreamsObject>()(
  "Streams",
  Effect.map(Cloudflare.DurableObjectState, (state) =>
    Effect.gen(function* () {
      yield* Alchemy.makeCallback("app/reminder", (reminder: { readonly id: string }) =>
        Effect.log(reminder.id),
      );

      return yield* Host.objectHandlers({
        app: protocolRoutes({ prefix: "/streams" }),
        layer: DurableObjectStorage.layerProtocol({ client: { storage: state.raw.storage } }),
      });
    }),
  ),
) {}

/** Exclusive mode: the Wakeups own the native alarm, and no callback exists. */
export class ExclusiveObject extends Cloudflare.DurableObject<ExclusiveObject>()(
  "Exclusive",
  Effect.map(Cloudflare.DurableObjectState, (state) =>
    Effect.suspend(() =>
      Host.objectHandlers({
        app: protocolRoutes({ prefix: "/streams" }),
        layer: DurableObjectStorage.layerProtocol({ client: { storage: state.raw.storage } }),
        alarm: AlarmSlot.native(state.raw.storage),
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
