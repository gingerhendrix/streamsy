import type { StorageFault, StorageOwner } from "@streamsy/core";
// Types only: the root entry loads `cloudflare:workers`, which Alchemy's
// deploy and plan phases cannot load in Node.
import type { LinkClient, ObjectFetch, WakeupSource } from "@streamsy/cloudflare";
import {
  acquireObject,
  isReserved,
  objectTransportError,
  Placement,
  providedApp,
  resolvePlacement,
  unavailable,
  withLinks,
  type AlarmSlot,
  type ObjectApp,
} from "@streamsy/cloudflare/host";
import type { DurableObject } from "@alchemy.run/cloudflare";
import { Effect, Option, type Layer, type Scope } from "effect";
import {
  HttpRouter,
  type HttpServerError,
  HttpServerRequest,
  HttpServerRespondable,
  HttpServerResponse,
} from "effect/http";
import { securityHeaders, streamPath as protocolPath } from "@streamsy/http/adapter";

/** An Alchemy HttpEffect; authenticate before evaluating this router. */
export const router = (options: {
  readonly objects: Pick<DurableObject, "getByName">;
  readonly prefix?: `/${string}`;
  readonly placement?: Placement;
}): Effect.Effect<
  HttpServerResponse.HttpServerResponse,
  HttpServerError.HttpServerError,
  HttpServerRequest.HttpServerRequest
> => {
  const path = protocolPath(options.prefix);
  const placement = options.placement ?? Placement.byStream();

  return Effect.gen(function* () {
    const request = yield* HttpServerRequest.HttpServerRequest;
    const pathname = new URL(request.url, "https://streamsy.internal").pathname;

    if (isReserved(pathname))
      return HttpServerResponse.empty({ status: 404, headers: securityHeaders });

    const streamPath = path.strip(pathname);

    if (!streamPath || streamPath === pathname) {
      return HttpServerResponse.text(`Stream path required: ${path.requiredPathPattern()}`, {
        status: 400,
        headers: securityHeaders,
      });
    }

    const child = resolvePlacement(placement, streamPath);

    if (!child.ok) {
      return HttpServerResponse.fromWeb(child.response);
    }

    return yield* options.objects.getByName(child.name).fetch(request);
  });
};

/**
 * An `ObjectFetch` over an Alchemy Durable Object binding, for
 * `ObjectStreams.layer` and `ObjectLink.client`.
 */
export const objectFetch = (objects: Pick<DurableObject, "getByName">): ObjectFetch =>
  Effect.fn("Alchemy.objectFetch")(function* (name, request) {
    const response = yield* objects
      .getByName(name)
      .fetch(HttpServerRequest.fromWeb(request))
      .pipe(Effect.mapError((cause) => objectTransportError(request, cause)));

    return HttpServerResponse.toWeb(response);
  });

export type ObjectHandlers = {
  readonly fetch: Effect.Effect<
    HttpServerResponse.HttpServerResponse,
    never,
    HttpServerRequest.HttpServerRequest
  >;
  readonly alarm: () => Effect.Effect<void>;
};

export function objectHandlers<R = never, L = never>(options: {
  readonly app: ObjectApp<R | L>;
  readonly layer: Layer.Layer<StorageOwner | AlarmSlot | R, StorageFault, L>;
  readonly wakeups?: ReadonlyArray<WakeupSource<StorageOwner | R | L>>;
  /** Streams that live on other objects, through `link.client(objectFetch(binding))`. */
  readonly links?: ReadonlyArray<LinkClient<L>>;
}): Effect.Effect<ObjectHandlers, never, Scope.Scope> {
  return Effect.gen(function* () {
    const get = yield* acquireObject(
      withLinks(options.layer, options.links),
      (context, alarm) =>
        Effect.gen(function* () {
          const fetch = yield* HttpRouter.toHttpEffect(providedApp(options.app, context));

          return {
            fetch: fetch.pipe(Effect.scoped, Effect.catch(HttpServerRespondable.toResponse)),
            alarm: alarm.pipe(Effect.provide(context)),
          };
        }),
      options.wakeups,
    );

    return {
      fetch: Effect.flatMap(
        get.pipe(
          Effect.asSome,
          Effect.catch(() => Effect.succeedNone),
          Effect.catchDefect(() => Effect.succeedNone),
        ),
        (compiled) =>
          Option.isSome(compiled) ? compiled.value.fetch : Effect.succeed(unavailable()),
      ),
      alarm: () =>
        // Acquisition failed, so no reconcile ran. Platform retry is the only re-arm.
        Effect.flatMap(get, (compiled) => compiled.alarm).pipe(Effect.orDie),
    };
  });
}
