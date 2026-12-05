import type { StorageFault, StorageOwner } from "@streamsy/core";
import type { LinkClient, ObjectFetch, WakeupSource } from "@streamsy/cloudflare/portable";
import {
  acquireObject,
  AlarmSlot,
  isReserved,
  objectTransportError,
  Placement,
  providedApp,
  resolvePlacement,
  unavailable,
  withLinks,
  type ObjectApp,
} from "@streamsy/cloudflare/host";
import type { DurableObject } from "@alchemy.run/cloudflare";
import { makeCallback, type Callback, type CallbackError } from "alchemy/Callback";
import type { RuntimeContext } from "alchemy/RuntimeContext";
import { type Context, Effect, Layer, Option, type Scope } from "effect";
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

/**
 * The Alchemy callback that books the Wakeups alarm in shared mode. The name
 * is stored with each pending job, so it must never change.
 */
const wakeupsCallback = "streamsy/wakeups";

/** The one job of `wakeupsCallback`. Stored with the job, like the name. */
const wakeupsJob = "next";

/**
 * Shared mode's `AlarmSlot`: one job of the `streamsy/wakeups` callback. The
 * callback only books the time. Alchemy's bridge calls the object's `alarm`
 * handler after it dispatches callbacks, and that handler runs the Wakeups
 * pass outside any callback invocation. So every `arm` is an external
 * schedule with a fresh retry budget, and a fiber forked inside a pass can
 * still arm after the pass ends.
 */
const callbackSlot = (
  job: Callback<null>,
  runtime: Context.Context<RuntimeContext>,
): Layer.Layer<AlarmSlot> => {
  const run = <A>(effect: Effect.Effect<A, CallbackError, RuntimeContext>) =>
    effect.pipe(Effect.provide(runtime), Effect.orDie);

  return Layer.succeed(AlarmSlot, {
    current: run(
      job
        .getStatus(wakeupsJob)
        .pipe(
          Effect.map((status) =>
            status === undefined
              ? Option.none<number>()
              : Option.some(Math.max(status.scheduledAt, status.retryAt ?? 0)),
          ),
        ),
    ),
    arm: (at) => run(job.schedule(wakeupsJob, { at, payload: null })),
    clear: run(job.cancel(wakeupsJob)),
  });
};

/** Registers the callback in the per-instance Effect, which supplies `RuntimeContext`. */
const sharedSlot = Effect.gen(function* () {
  // The job only books the time. The object's `alarm` handler runs the pass.
  const job = yield* makeCallback<null, never, never>(wakeupsCallback, () => Effect.void);

  return callbackSlot(job, yield* Effect.context<RuntimeContext>());
});

/**
 * Rejects a `layer` that provides `AlarmSlot`. In 0.17 the slot went in `layer`; now it is the
 * `alarm` option, and a slot in `layer` would leave the object in shared mode without notice.
 */
type AlarmSlotInLayer<R> = [AlarmSlot] extends [R]
  ? { readonly "Pass AlarmSlot as the alarm option, not in layer": never }
  : unknown;

/**
 * The fetch and alarm handlers of an Alchemy Durable Object. Call it in the
 * object's per-instance Effect.
 *
 * With no `alarm` option the object runs in shared mode: the host registers
 * the `streamsy/wakeups` callback and books the Wakeups alarm through it, so
 * the app may register its own callbacks with `Alchemy.makeCallback`. Pass
 * `alarm`, for example `AlarmSlot.native(state.raw.storage)`, for exclusive
 * mode, where the Wakeups own the native alarm and no callback may exist.
 * In both modes `alarm` runs the Wakeups pass.
 */
export function objectHandlers<R = never, L = never>(options: {
  readonly app: ObjectApp<R | L>;
  readonly layer: Layer.Layer<StorageOwner | R, StorageFault, L> & AlarmSlotInLayer<R>;
  readonly wakeups?: ReadonlyArray<WakeupSource<StorageOwner | R | L>>;
  /** Streams that live on other objects, through `link.client(objectFetch(binding))`. */
  readonly links?: ReadonlyArray<LinkClient<L>>;
  /**
   * Exclusive mode: the slot that owns the native alarm, for example
   * `AlarmSlot.native(state.raw.storage)`. The host registers no callback,
   * and the object must not call `Alchemy.makeCallback` or `scheduleEvent`.
   * Omit it for shared mode.
   */
  readonly alarm?: Layer.Layer<AlarmSlot>;
}): Effect.Effect<ObjectHandlers, never, Scope.Scope | RuntimeContext> {
  return Effect.gen(function* () {
    const slot = options.alarm ?? (yield* sharedSlot);

    const get = yield* acquireObject(
      withLinks(Layer.merge(options.layer, slot), options.links),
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
      // Both modes run the Wakeups pass here. In shared mode the bridge calls this
      // after it dispatches callbacks, and the pass also re-arms an object that
      // still holds a native alarm from exclusive mode.
      alarm: () =>
        // Acquisition failed, so no reconcile ran. Platform retry is the only re-arm.
        Effect.flatMap(get, (compiled) => compiled.alarm).pipe(Effect.orDie),
    };
  });
}
