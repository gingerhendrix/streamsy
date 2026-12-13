import { Cause, Context, Effect, Exit, Layer, Option, Scope } from "effect";
import {
  HttpRouter,
  HttpServerRequest,
  HttpServerResponse,
  type HttpServerRespondable,
} from "effect/http";
import { Http } from "@streamsy/http";
import { type StorageFault, StorageOwner } from "@streamsy/core";
import { ownerParts } from "@streamsy/core/internal";
import { Protocol } from "@streamsy/core/protocol";
import { AlarmSlot } from "./alarm.ts";
// oxlint-disable-next-line anti-slop-effect/no-service-constructor-imports -- This private composition root acquires the scheduler with the object context before compiling either host.
import { Wakeup, Wakeups, RequestTouch, runWakeups, type WakeupSource } from "./wakeup.ts";
import { withMutationReconciliation } from "./host-program.ts";

/** The built-in wakeup of every object host: delete streams whose expiry has passed. */
export const expiry: Wakeup<StorageOwner> = Wakeup.make({
  name: "streamsy/expiry",
  next: StorageOwner.use((owner) => ownerParts(owner).storage.nextExpiry).pipe(
    Effect.map(Option.map((deadline) => deadline.at)),
  ),
  run: Protocol.expireDue().pipe(Effect.asVoid),
});

/** The object host's scheduler: `expiry` first, then the app's wakeups. */
export const makeWakeups = <R>(
  context: Context.Context<StorageOwner | AlarmSlot | R>,
  definitions: ReadonlyArray<WakeupSource<StorageOwner | R>> = [],
) => runWakeups(context, [expiry, ...definitions]);

export type ObjectServices<R = never> = StorageOwner | Wakeups | R;

export type ObjectApp<R = never> = Layer.Layer<
  never,
  never,
  | HttpRouter.HttpRouter
  | HttpRouter.Request.From<"Requires", ObjectServices<R>>
  | HttpRouter.Request.From<"Error", HttpServerRespondable.Respondable>
>;

/** Both object hosts install this middleware, including around user routes. */
function objectApp<R>(app: ObjectApp<R>, context: Context.Context<ObjectServices<R>>) {
  const middleware = HttpRouter.middleware(
    (handler) =>
      Effect.gen(function* () {
        const request = yield* HttpServerRequest.HttpServerRequest;

        const marker = { touched: false };
        const wakeups = Context.get(context, Wakeups);

        const guarded = withMutationReconciliation(
          handler,
          Effect.suspend(() =>
            ["PUT", "POST", "PATCH", "DELETE"].includes(request.method) || marker.touched
              ? wakeups.reconcile
              : Effect.void,
          ),
        );

        return yield* guarded.pipe(
          // The log keeps the defect. The response does not show it to the client.
          Effect.catchDefect((defect) =>
            Effect.logError("Durable Object route defect", Cause.die(defect)).pipe(
              Effect.as(
                HttpServerResponse.text("Internal server error", {
                  status: 500,
                  headers: Http.securityHeaders,
                }),
              ),
            ),
          ),
          Effect.provideService(RequestTouch, marker),
        );
      }).pipe(Effect.provide(context)),
    { global: true },
  );

  return Layer.merge(app, middleware);
}

export const unavailable = () =>
  HttpServerResponse.text("Storage unavailable", {
    status: 503,
    headers: { ...Http.securityHeaders, "retry-after": "1" },
  });

/** One lazy successful acquisition per object owner. Failed attempts close before retry. */
export function acquireObject<A, R>(
  layer: Layer.Layer<StorageOwner | AlarmSlot | R, StorageFault>,
  compile: (
    context: Context.Context<ObjectServices<R>>,
    alarm: Effect.Effect<void>,
  ) => Effect.Effect<A, never, Scope.Scope>,
  wakeups?: ReadonlyArray<WakeupSource<StorageOwner | R>>,
): Effect.Effect<Effect.Effect<A, StorageFault>, never, Scope.Scope> {
  return Effect.gen(function* () {
    const owner = yield* Scope.Scope;

    return yield* Effect.gen(function* () {
      const attempt = yield* Scope.fork(owner);

      return yield* Effect.gen(function* () {
        const context = yield* Layer.buildWithScope(layer, attempt);

        const scheduler = yield* makeWakeups(context, wakeups).pipe(
          Effect.provideService(Scope.Scope, attempt),
        );

        return yield* compile(scheduler.context, scheduler.alarm).pipe(
          Effect.provideService(Scope.Scope, attempt),
        );
      }).pipe(
        // Callers answer a failed attempt with a 503 or a rejected alarm, so log the cause here.
        Effect.tapCause((cause) =>
          Cause.hasInterruptsOnly(cause)
            ? Effect.void
            : Effect.logError("Durable Object startup failed", cause),
        ),
        Effect.onExit((exit) => (Exit.isFailure(exit) ? Scope.close(attempt, exit) : Effect.void)),
      );
    }).pipe(Effect.cachedWithTTL((exit) => (Exit.isSuccess(exit) ? "Infinity" : 0)));
  });
}

/** Request markers are all supplied by this exact object context. */
export function providedApp<R>(
  app: ObjectApp<R>,
  context: Context.Context<ObjectServices<R>>,
): Layer.Layer<
  never,
  never,
  HttpRouter.HttpRouter | HttpRouter.Request.From<"Error", HttpServerRespondable.Respondable>
> {
  const provided = objectApp(app, context).pipe(
    HttpRouter.provideRequest(Layer.succeedContext(context)),
  );

  // SAFETY: ObjectApp only requires the services carried by ObjectServices<R>;
  // provideRequest supplies that complete context. The assertion resolves generic conditional request markers.
  // oxlint-disable-next-line effecttsgo/unsafe-effect-type-assertion, typescript/no-unsafe-type-assertion -- provideRequest supplies every service that the generic request markers name; see SAFETY.
  return provided as Layer.Layer<
    never,
    never,
    HttpRouter.HttpRouter | HttpRouter.Request.From<"Error", HttpServerRespondable.Respondable>
  >;
}
