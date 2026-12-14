import { expect, it } from "@effect/vitest";
import { Array, Cause, Effect, Exit, Layer, Logger, Option, References, Schema } from "effect";
import { TestClock } from "effect/testing";
import { HttpRouter, HttpServerRequest, HttpServerResponse } from "effect/http";
import { MemoryStorage, StorageFault, type StorageOwner, Streamsy } from "@streamsy/core";
import { AlarmSlot } from "../src/alarm.ts";
import { withLinks } from "../src/links.ts";
import { ObjectLink } from "../src/object-link.ts";
import { acquireObject, providedApp, type ObjectApp } from "../src/object-runtime.ts";
import { Placement } from "../src/placement.ts";

class Notes extends Streamsy.json<Notes>()("ObjectHostLogs/Notes", "notes", {
  schema: Schema.String,
}) {}

const notes = Streamsy.group(Notes);

const alarm = Layer.succeed(AlarmSlot, {
  current: Effect.succeedNone,
  arm: () => Effect.void,
  clear: Effect.void,
});

interface Entry {
  readonly level: string;
  readonly message: string;
  readonly cause: string;
  readonly repeats: Option.Option<unknown>;
}

/** Runs `effect` with one logger that keeps each entry, and returns the entries. */
const logged = <A, E>(effect: Effect.Effect<A, E>) => {
  const entries: Array<Entry> = [];

  const logger = Logger.make(({ logLevel, message, cause, fiber }) => {
    entries.push({
      level: logLevel,
      message: Array.join(Array.map([message].flat(), String), " "),
      cause: Cause.pretty(cause),
      repeats: Option.fromUndefinedOr(fiber.getRef(References.CurrentLogAnnotations)["repeats"]),
    });
  });

  return effect.pipe(
    Effect.exit,
    Effect.provideService(Logger.CurrentLoggers, new Set([logger])),
    Effect.map((exit) => ({ exit, entries })),
  );
};

/**
 * The object host as `StreamsyObject` and `objectHandlers` build it: one lazy acquisition
 * over the layer, then the app with the object middleware.
 */
const host = (app: ObjectApp, layer: Layer.Layer<StorageOwner, StorageFault>) =>
  acquireObject(Layer.merge(layer, alarm), (context) =>
    HttpRouter.toHttpEffect(providedApp(app, context)),
  );

it.effect("a failed object startup logs its cause at ERROR", () =>
  Effect.gen(function* () {
    const link = ObjectLink.make({
      group: notes,
      prefix: "/__notes",
      placement: Placement.byKey(() => "owner"),
      access: "read",
    });

    // The own layer also provides the linked stream, so the object cannot start.
    const clashing = withLinks(MemoryStorage.layer(notes), [
      link.client(() => Effect.succeed(new Response(null, { status: 404 }))),
    ]);

    const get = yield* host(Layer.empty, clashing);
    const { exit, entries } = yield* logged(get);

    expect(Exit.isFailure(exit)).toBe(true);
    expect(entries).toHaveLength(1);
    expect(entries[0]?.level).toBe("Error");
    expect(entries[0]?.message).toBe("Durable Object startup failed");
    expect(entries[0]?.cause).toContain("ObjectHostLogs/Notes is linked to another object");
  }).pipe(Effect.scoped),
);

it.effect("a repeated startup failure logs once a minute for each cause", () =>
  Effect.gen(function* () {
    // `none` lets the object start. A message makes every build fail with it.
    const fault = { message: Option.some("disk unavailable") };

    const layer = Layer.unwrap(
      Effect.suspend(() =>
        Option.match(fault.message, {
          onNone: () => Effect.succeed(MemoryStorage.layer(notes)),
          onSome: (message) =>
            Effect.fail(new StorageFault({ operation: "open", message, isRetryable: true })),
        }),
      ),
    );

    const get = yield* host(Layer.empty, layer);

    const attempts = (count: number) =>
      logged(Effect.forEach(Array.range(1, count), () => Effect.exit(get))).pipe(
        Effect.map(({ exit, entries }) => ({
          failed: Array.filter(Option.getOrThrow(Exit.getSuccess(exit)), Exit.isFailure).length,
          entries,
        })),
      );

    // The same fault five times in a row writes one log.
    const burst = yield* attempts(5);
    expect(burst.failed).toBe(5);
    expect(burst.entries).toHaveLength(1);
    expect(burst.entries[0]?.message).toBe("Durable Object startup failed");
    expect(burst.entries[0]?.cause).toContain("disk unavailable");
    expect(burst.entries[0]?.repeats).toEqual(Option.none());

    // After the window the next failure logs again and counts the four it skipped.
    yield* TestClock.adjust("60 seconds");
    const later = yield* attempts(1);
    expect(later.failed).toBe(1);
    expect(later.entries).toHaveLength(1);
    expect(later.entries[0]?.repeats).toEqual(Option.some(4));

    // Another cause logs at once.
    fault.message = Option.some("disk full");
    const other = yield* attempts(2);
    expect(other.failed).toBe(2);
    expect(other.entries).toHaveLength(1);
    expect(other.entries[0]?.cause).toContain("disk full");
    expect(other.entries[0]?.repeats).toEqual(Option.none());

    // A success writes nothing. The object keeps it, so no later attempt follows.
    fault.message = Option.none();
    const started = yield* attempts(1);
    expect(started.failed).toBe(0);
    expect(started.entries).toHaveLength(0);
  }).pipe(Effect.scoped),
);

it.effect("a route defect logs its cause at ERROR and keeps the 500 body generic", () =>
  Effect.gen(function* () {
    const app = HttpRouter.add("GET", "/boom", Effect.die(new Error("secret crash")));
    const handler = yield* yield* host(app, MemoryStorage.layer(notes));

    const { exit, entries } = yield* logged(
      handler.pipe(
        Effect.provideService(
          HttpServerRequest.HttpServerRequest,
          HttpServerRequest.fromWeb(new Request("https://object/boom")),
        ),
        Effect.scoped,
      ),
    );

    const response = Option.getOrThrow(Exit.getSuccess(exit));
    const web = HttpServerResponse.toWeb(response);
    expect(web.status).toBe(500);
    expect(yield* Effect.promise(() => web.text())).toBe("Internal server error");

    const errors = Array.filter(entries, (entry) => entry.level === "Error");
    expect(errors).toHaveLength(1);
    expect(errors[0]?.message).toBe("Durable Object route defect");
    expect(errors[0]?.cause).toContain("secret crash");
  }).pipe(Effect.scoped),
);
