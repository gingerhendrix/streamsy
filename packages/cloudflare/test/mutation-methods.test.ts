import { expect, it } from "@effect/vitest";
import { Effect, Layer, Option, Schema } from "effect";
import { HttpRouter, HttpServerRequest, HttpServerResponse } from "effect/http";
import { MemoryStorage, Streamsy } from "@streamsy/core";
import { AlarmSlot } from "../src/alarm.ts";
import { makeWakeups, providedApp } from "../src/object-runtime.ts";
import { Wakeup } from "../src/wakeup.ts";

class Notes extends Streamsy.json<Notes>()("MutationMethods/Notes", "notes", {
  schema: Schema.String,
}) {}

const notes = Streamsy.group(Notes);

for (const method of ["PUT", "POST", "PATCH", "DELETE"] as const) {
  it.effect(`a ${method} route that moves a wakeup deadline arms the alarm`, () =>
    Effect.gen(function* () {
      let arms = 0;
      let deadline = Option.none<number>();

      const context = yield* Layer.build(
        Layer.mergeAll(
          MemoryStorage.layer(notes),
          Layer.succeed(AlarmSlot, {
            current: Effect.succeedNone,
            arm: () =>
              Effect.sync(() => {
                arms += 1;
              }),
            clear: Effect.void,
          }),
        ),
      );

      const scheduler = yield* makeWakeups(context, [
        Wakeup.make({
          name: "app/work",
          next: Effect.sync(() => deadline),
          run: Effect.void,
        }),
      ]);

      // A custom route that changes the wakeup's deadline without calling Wakeups.touch.
      const route = HttpRouter.add(
        method,
        "/item",
        Effect.sync(() => {
          deadline = Option.some(60_000);

          return HttpServerResponse.empty({ status: 204 });
        }),
      );

      const handler = yield* HttpRouter.toHttpEffect(providedApp(route, scheduler.context));
      const before = arms;

      const response = yield* handler.pipe(
        Effect.provideService(
          HttpServerRequest.HttpServerRequest,
          HttpServerRequest.fromWeb(new Request("https://test.internal/item", { method })),
        ),
      );

      expect(response.status).toBe(204);
      expect(arms - before).toBe(1);
    }).pipe(Effect.scoped),
  );
}
