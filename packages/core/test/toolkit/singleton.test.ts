import { expect, it as baseIt, layer } from "@effect/vitest";
import { Array, Effect, Schema, Stream } from "effect";
import { MemoryStorage, Streamsy } from "../../src/index.ts";
import { bindDeclaration, isSingletonRoute } from "../../src/internal/index.ts";

class Events extends Streamsy.json<Events>()("Singleton/Events", "events", {
  schema: Schema.String,
}) {}

class Blob extends Streamsy.bytes<Blob>()("Singleton/Blob", "blob") {}

class Journal extends Streamsy.json<Journal>()("Singleton/Journal", "journal/:user", {
  params: { user: Schema.String },
  schema: Schema.Finite,
}) {}

baseIt("singleton is one cached address per declaration", () => {
  expect(Events.address()).toBe(Events.address());
  expect(Events.address().id).toBe("events");
  expect(Events.address().stream.key).toBe(Events.key);
  expect(Blob.address().contentType).toBe("application/octet-stream");
  expect("at" in Events).toBe(false);
  expect("resolve" in Events).toBe(false);
  expect("singleton" in Journal).toBe(false);
  expect(Journal.address({ user: "ada" }).id).toBe("journal/ada");
});

baseIt("the runtime picks singleton from the compiled template", () => {
  expect(isSingletonRoute(Events)).toBe(true);
  expect(isSingletonRoute(Journal)).toBe(false);
  expect(isSingletonRoute(Streamsy.Wildcard)).toBe(false);
  expect(bindDeclaration(Events, { user: "ignored" })).toBe(Events.address());
  expect(bindDeclaration(Journal, { user: "ada" }).id).toBe("journal/ada");
});

layer(MemoryStorage.layer(Streamsy.group(Events, Blob, Journal)))((it) => {
  it.effect("the singleton service holds the handle as singleton", () =>
    Effect.gen(function* () {
      const service = yield* Events;

      expect(service).not.toHaveProperty("append");
      expect(service).not.toHaveProperty("create");
      expect(service.singleton.owner).toBe(service.owner);
      expect(service.singleton.wire).toBe(service.wire);
      expect((yield* service.singleton.address).id).toBe("events");
    }),
  );

  it.effect("a singleton handle takes no params argument", () =>
    Effect.gen(function* () {
      const events = (yield* Events).singleton;

      yield* events.create();
      yield* events.append(["hello", "world"]);

      const batches = yield* events.read().pipe(Stream.runCollect);
      expect(Array.flatMap(batches, (batch) => batch.items)).toEqual(["hello", "world"]);
      expect((yield* events.collect()).items).toEqual(["hello", "world"]);
      expect(yield* events.address).toBe(Events.address());
      expect((yield* events.head()).closed).toBe(false);
    }),
  );

  it.effect("at(params) gives a handle of one stream, which can fork", () =>
    Effect.gen(function* () {
      const journal = yield* Journal;
      const ada = journal.at({ user: "ada" });

      yield* ada.create();
      yield* ada.append([1, 2]);
      expect((yield* ada.collect()).items).toEqual([1, 2]);
      expect((yield* ada.address).id).toBe("journal/ada");

      const bob = journal.at({ user: "bob" });
      yield* bob.fork({ user: "ada" });
      expect((yield* bob.collect()).items).toEqual([1, 2]);
    }),
  );

  it.effect("at(params) with a bad param fails with InvalidStreamParams and never throws", () =>
    Effect.gen(function* () {
      const journal = yield* Journal;
      const bad = journal.at({ user: "" });

      const created = yield* Effect.flip(bad.create());
      expect(created).toMatchObject({
        _tag: "InvalidStreamParams",
        stream: "journal/:user",
        parameter: "user",
      });
      expect((yield* Effect.flip(bad.address))._tag).toBe("InvalidStreamParams");
      expect((yield* Effect.flip(bad.read().pipe(Stream.runCollect)))._tag).toBe(
        "InvalidStreamParams",
      );
      expect((yield* Effect.flip(journal.at({ user: "ada" }).fork({ user: "" })))._tag).toBe(
        "InvalidStreamParams",
      );
    }),
  );
});
