import { Protocol } from "@streamsy/core/protocol";
import { expect, it as baseIt, layer } from "@effect/vitest";
import { StreamsReader, StreamsWriter } from "../../src/protocol/index.ts";
import { ForeignOwner, isForeignOwner } from "../../src/internal/owner.ts";
import { Array, Cause, Context, Effect, Exit, Layer, Option, Schema, Stream } from "effect";
import {
  InvalidStreamParams,
  Streamsy,
  StreamId,
  StreamAddress,
  MemoryStorage,
} from "../../src/index.ts";
import { expiryValidationCases, invalidJson } from "../fixtures/create-validation.ts";

class Notes extends Streamsy.json<Notes>()("Notes", "notes/:user", {
  params: { user: Schema.String },
  schema: Schema.Struct({ text: Schema.String }),
}) {}

layer(MemoryStorage.layer(Streamsy.group(Notes)))((it) => {
  it.effect("JSON stream service create preserves validation failures", () =>
    Effect.gen(function* () {
      const notes = yield* Notes;

      for (const fixture of expiryValidationCases) {
        expect(yield* Effect.flip(notes.at({ user: "ann" }).create(fixture.options))).toMatchObject(
          {
            _tag: "InvalidCreateRequest",
            id: "notes/ann",
            message: fixture.message,
          },
        );
      }

      expect(
        yield* Effect.flip(notes.at({ user: "ann" }).create({ initialData: invalidJson })),
      ).toMatchObject({
        _tag: "InvalidCreateRequest",
        id: "notes/ann",
        message: "Invalid JSON",
      });
    }),
  );
});

class Copies extends Streamsy.json<Copies>()("Copies", "notes/:user", {
  params: { user: Schema.String },
  schema: Schema.String,
}) {}

class Counts extends Streamsy.state<Counts>()("Counts", "counts/:id", {
  params: { id: Schema.FiniteFromString },
  collections: {
    count: { schema: Schema.Struct({ id: Schema.String, count: Schema.Finite }), key: "id" },
  },
}) {}

layer(Protocol.bind(MemoryStorage.layerProtocol(), Streamsy.group(Notes, Counts)))((it) => {
  it.effect("stream statics retain their route and typed service over a protocol graph", () =>
    Effect.gen(function* () {
      expect(Notes.template).toBe("notes/:user");
      expect(Notes.address({ user: "ann" }).stream.key).toBe(Notes.key);
      expect(Notes).not.toHaveProperty("route");
      expect(Notes).not.toHaveProperty("family");
      expect(Notes).not.toHaveProperty("make");
      expect(Option.getOrThrow(Counts.parse("counts/4"))).toEqual({ id: 4 });

      const notes = yield* Notes;
      yield* notes.at({ user: "ann" }).create();
      yield* notes.at({ user: "ann" }).append([{ text: "hello" }]);
      yield* notes.at({ user: "copy" }).fork({ user: "ann" });
      const batches = yield* Stream.runCollect(notes.at({ user: "copy" }).read());
      expect(Array.flatMap(batches, (batch) => batch.items)).toEqual([{ text: "hello" }]);
      expect((yield* notes.at({ user: "ann" }).head()).contentType).toBe("application/json");
      const counts = yield* Counts;
      yield* counts.at({ id: 4 }).create();
      yield* counts.at({ id: 4 }).append([
        {
          type: "count",
          key: "a",
          value: { id: "a", count: 3 },
          headers: { operation: "upsert" },
        },
      ]);
      expect((yield* Stream.runCollect(counts.at({ id: 4 }).read()))[0]?.items[0]).toMatchObject({
        value: { count: 3 },
      });
    }),
  );
});

layer(Protocol.bind(MemoryStorage.layerProtocol(), Streamsy.group(Notes)))((it) => {
  it.effect("every wire operation rejects foreign ids including both fork forms", () =>
    Effect.gen(function* () {
      const { wire } = yield* Notes;
      const own = StreamId.make("notes/ann");
      const foreign = StreamId.make("private/secret");

      const attempts: ReadonlyArray<
        Effect.Effect<
          unknown,
          import("../../src/index.ts").StreamsFault | import("../../src/index.ts").ProtocolError
        >
      > = [
        wire.head(foreign),
        wire.read(foreign),
        wire.readNext(foreign, { offset: "-1" }),
        wire.create(foreign),
        wire.append(foreign, { data: new Uint8Array(), contentType: "application/octet-stream" }),
        wire.remove(foreign),

        wire.fork(foreign, own),
      ];

      for (const attempt of [wire.fork(own, foreign), wire.create(own, { forkedFrom: foreign })]) {
        const result = yield* Effect.result(attempt);
        expect(result._tag).toBe("Failure");

        if (result._tag === "Failure") expect(result.failure._tag).toBe("ForkSourceNotFound");
      }

      for (const attempt of attempts) {
        const exit = yield* Effect.exit(attempt);
        expect(Exit.isFailure(exit) && Cause.hasDies(exit.cause)).toBe(true);
      }
    }),
  );
});

// These are compiled, never executed: params and items cannot widen at the stream boundary.
const typeChecks = (notes: Notes["Service"]) => {
  // @ts-expect-error stream params are decoded and named
  const invalidParams = notes.at({ other: "ann" }).append([{ text: "hello" }]);
  // @ts-expect-error item codec fixes the application type
  const invalidItem = notes.at({ user: "ann" }).append([42]);
  void invalidParams;
  void invalidItem;
  const template: "notes/:user" = Notes.template;

  return template;
};

void typeChecks;

const missingFamily = Layer.effectDiscard(
  Effect.gen(function* () {
    yield* Notes;
    yield* Counts;
  }),
).pipe(Layer.provide(Protocol.bind(MemoryStorage.layerProtocol(), Streamsy.group(Notes))));

// oxlint-disable effecttsgo/missing-layer-context -- This negative type test deliberately omits Counts.
// @ts-expect-error providing Notes must leave Counts in the requirement
const missing: Layer.Layer<never> = missingFamily;

void missing;
// oxlint-enable effecttsgo/missing-layer-context

class Drafts extends Streamsy.json<Drafts>()("Drafts", "drafts/:user", {
  params: { user: Schema.String },
  schema: Schema.Struct({ text: Schema.String }),
}) {}

const distinctFamilies: Notes extends Drafts ? false : true = true;

void distinctFamilies;

const sharedGraph = MemoryStorage.layerProtocol();

layer(
  Layer.mergeAll(
    Protocol.bind(sharedGraph, Streamsy.group(Notes)),
    Protocol.bind(sharedGraph, Streamsy.group(Copies)),
  ),
)((it) => {
  it.effect("separate providers cannot alias classes declared with the same template", () =>
    Effect.gen(function* () {
      expect(Notes.key).not.toBe(Copies.key);

      const notes = yield* Notes;
      const copies = yield* Copies;
      // The address of each handle carries its own class key.
      expect(yield* notes.at({ user: "ann" }).address).toMatchObject({
        stream: expect.objectContaining({ key: Notes.key }),
      });
      expect(yield* copies.at({ user: "ann" }).address).toMatchObject({
        stream: expect.objectContaining({ key: Copies.key }),
      });
    }),
  );
});

class SameName extends Streamsy.bytes<SameName>()("Notes", "other/:user", {
  params: { user: Schema.String },
}) {}

class CustomA extends Streamsy.custom<CustomA>()("CustomA", {
  parse: (id: string) => (id.startsWith("custom-a/") ? Option.some({ id }) : Option.none()),
  address: ({ id }: { readonly id: string }) => StreamAddress.bytes(id),
}) {}

class CustomB extends Streamsy.custom<CustomB>()("CustomB", {
  parse: (id: string) => (id.startsWith("custom-b/") ? Option.some({ id }) : Option.none()),
  address: ({ id }: { readonly id: string }) => StreamAddress.bytes(id),
}) {}

baseIt("stable names define service identity and duplicate names are refused", () => {
  expect(Notes.key).toBe("@streamsy/core/Stream/Notes");
  expect(SameName.key).toBe(Notes.key);
  expect(() =>
    Protocol.bind(MemoryStorage.layerProtocol(), Streamsy.group(Notes, SameName)),
  ).toThrow("duplicate stream name");
  expect(() =>
    Protocol.bind(MemoryStorage.layerProtocol(), Streamsy.group(CustomA, CustomB)),
  ).not.toThrow();
  expect(() =>
    Protocol.bind(MemoryStorage.layerProtocol(), Streamsy.group(CustomA, Streamsy.Wildcard)),
  ).not.toThrow();
  expect(Notes.address({ user: "ann" }).stream.key).toBe(Notes.key);
  expect(Notes.address({ user: "ann" }).id).toBe(Notes.address({ user: "ann" }).id);
});

baseIt("Streamsy.Wildcard ordering follows stable identity across class aliases", () => {
  class AnyAgain extends Streamsy.Wildcard {}

  expect(() =>
    Protocol.bind(MemoryStorage.layerProtocol(), Streamsy.group(AnyAgain, Notes)),
  ).toThrow("Wildcard must be last");
});

const protocol = Layer.effectContext(
  Effect.context<
    | import("../../src/protocol/index.ts").StreamsReader
    | import("../../src/protocol/index.ts").StreamsWriter
  >().pipe(Effect.map(Context.pick(StreamsReader, StreamsWriter))),
).pipe(Layer.provide(MemoryStorage.layerProtocol()));

layer(Protocol.bind(protocol, Streamsy.group(Notes)))((it) => {
  it.effect("binds streams when the graph hides the StorageOwner", () =>
    Effect.gen(function* () {
      yield* (yield* Notes).at({ user: "ann" }).create();
    }),
  );
});

baseIt("the private guard sentinel is recognized by its stable brand", () => {
  const foreignCopy = new ForeignOwner("notes/ann", true);
  Object.setPrototypeOf(foreignCopy, Error.prototype);
  expect(ForeignOwner.prototype.isPrototypeOf(foreignCopy)).toBe(false);
  expect(isForeignOwner(foreignCopy)).toBe(true);
  expect(isForeignOwner(new Error("unrelated"))).toBe(false);
});

layer(MemoryStorage.layer(Streamsy.group(Notes)))((it) => {
  it.effect("a param that cannot form a stream id fails with InvalidStreamParams", () =>
    Effect.gen(function* () {
      const notes = yield* Notes;
      const bad = { user: "a/b" };

      // Building each call must not throw; every failure is in the Effect or Stream.
      const calls: ReadonlyArray<Effect.Effect<void, { readonly _tag: string }>> = Array.map(
        [
          notes.at(bad).address,
          notes.at(bad).create(),
          notes.at(bad).append([{ text: "x" }]),
          Stream.runDrain(notes.at(bad).read()),
          notes.at(bad).fold(
            () => 0,
            (count) => count + 1,
          ),
          notes.at(bad).collect(),
          notes.at(bad).decide({
            initial: () => 0,
            fold: (count) => count,
            decide: () => Effect.succeed({ items: [], value: undefined }),
          }),
          Stream.runDrain(notes.at(bad).follow()),
          notes.at(bad).readNext({ offset: "-1" }),
          notes.at(bad).head(),
          notes.at(bad).remove(),
          notes.at(bad).fork({ user: "ann" }),
          notes.at({ user: "ann" }).fork(bad),
        ],
        (call: Effect.Effect<unknown, { readonly _tag: string }>) => Effect.asVoid(call),
      );

      for (const call of calls) {
        const error = yield* Effect.flip(call);
        expect(error).toBeInstanceOf(InvalidStreamParams);
        expect(error).toMatchObject({
          _tag: "InvalidStreamParams",
          stream: "notes/:user",
          parameter: "user",
        });
      }

      const caught = yield* notes
        .at(bad)
        .append([{ text: "x" }])
        .pipe(Effect.catchTag("InvalidStreamParams", (error) => Effect.succeed(error.parameter)));

      expect(caught).toBe("user");
    }),
  );
});

baseIt("address returns the keyed address, and throws a RangeError on bad params", () => {
  const address = Notes.address({ user: "ann" });
  expect(address.id).toBe("notes/ann");
  expect(address.stream.key).toBe(Notes.key);
  expect("at" in Notes).toBe(false);
  expect("resolve" in Notes).toBe(false);

  expect(() => Notes.address({ user: "" })).toThrow(
    expect.objectContaining({
      name: "RangeError",
      cause: new InvalidStreamParams({
        stream: "notes/:user",
        parameter: "user",
        message: "stream route notes/:user parameter user is not a canonical id segment: ",
      }),
    }),
  );

  expect(() => Notes.address({ user: "a/b" })).toThrow(RangeError);
  expect(() => Notes.address({ user: "a/b" })).toThrow("is not a canonical id segment: a/b");
});
