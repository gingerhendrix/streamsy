import { expect, it as baseIt } from "@effect/vitest";
import { Array, Context, Effect, Layer, Option, Schema, Stream } from "effect";
import { FetchHttpClient, HttpClient, HttpRouter } from "effect/http";
import { DecodeFault, DurableState, Http, MemoryStorage, Streamsy } from "@streamsy/core";
import { StreamsReader, StreamsWriter } from "../../src/protocol/index.ts";
import { RemoteStreams } from "@streamsy/core/remote";

class Notes extends Streamsy.json<Notes>()("FetchFamilies/Notes", "notes/:user", {
  params: { user: Schema.String },
  schema: Schema.String,
}) {}

const group = Streamsy.group(Notes);

const program = Effect.gen(function* () {
  const notes = yield* Notes;
  const params = { user: "ann" };
  yield* notes.create(params);
  yield* notes.append(params, ["hello", "world"]);
  const batches = yield* Stream.runCollect(notes.read(params));
  yield* notes.remove(params);

  return Array.flatMap(batches, (batch) => batch.items);
});

baseIt.live("one application program runs unchanged on memory and remote streams", () =>
  Effect.gen(function* () {
    const local = yield* program.pipe(
      Effect.provideContext(yield* Layer.build(MemoryStorage.layer(group))),
    );

    const edge = yield* Effect.acquireRelease(
      Effect.sync(() =>
        HttpRouter.toWebHandler(
          Http.routes(group, { prefix: "/streams", access: "full" }).pipe(
            Layer.provideMerge(MemoryStorage.layer(group)),
          ),
          { disableLogger: true },
        ),
      ),
      (acquired) => Effect.promise(() => acquired.dispose()),
    );

    const server = yield* Effect.acquireRelease(
      Effect.sync(() => Bun.serve({ port: 0, fetch: (request) => edge.handler(request) })),
      (acquired) => Effect.promise(() => acquired.stop(true)),
    );

    for (const host of [
      RemoteStreams.layer(group, { baseUrl: `${server.url.href}streams` }),
      RemoteStreams.layer(Streamsy.group(Notes), { baseUrl: `${server.url.href}streams` }),
    ]) {
      const remote = host.pipe(Layer.provide(FetchHttpClient.layer));

      const inspected = Effect.gen(function* () {
        const context = yield* Effect.context<Notes>();
        expect(Option.isNone(Context.getOption(context, StreamsReader))).toBe(true);
        expect(Option.isNone(Context.getOption(context, StreamsWriter))).toBe(true);

        return yield* program;
      });

      expect(yield* inspected.pipe(Effect.provideContext(yield* Layer.build(remote)))).toEqual(
        local,
      );
    }

    expect(local).toEqual(["hello", "world"]);
    const client = yield* Layer.build(FetchHttpClient.layer);

    const response = yield* HttpClient.put(`${server.url.href}streams/private/secret`).pipe(
      Effect.provideContext(client),
    );

    expect(response.status).toBe(404);
  }),
);

const note = { schema: Schema.Struct({ id: Schema.String }), key: "id" } as const;

class StateWriter extends Streamsy.state<StateWriter>()("FetchState/Writer", "notes/state", {
  params: {},
  collections: { note, reflected: Streamsy.frontier },
}) {}

class StateReader extends Streamsy.state<StateReader>()("FetchState/Reader", "notes/state", {
  params: {},
  collections: { note },
}) {}

class StrictReader extends Streamsy.state<StrictReader>()("FetchState/Strict", "notes/state", {
  params: {},
  collections: { note },
  strict: true,
}) {}

baseIt.live("typed remote State reads skip undeclared changes and deliver their offset", () =>
  Effect.gen(function* () {
    const stateGroup = Streamsy.group(StateWriter);

    const edge = yield* Effect.acquireRelease(
      Effect.sync(() =>
        HttpRouter.toWebHandler(
          Http.routes(stateGroup, { prefix: "/streams", access: "full" }).pipe(
            Layer.provideMerge(MemoryStorage.layer(stateGroup)),
          ),
          { disableLogger: true },
        ),
      ),
      (acquired) => Effect.promise(() => acquired.dispose()),
    );

    const server = yield* Effect.acquireRelease(
      Effect.sync(() => Bun.serve({ port: 0, fetch: (request) => edge.handler(request) })),
      (acquired) => Effect.promise(() => acquired.stop(true)),
    );

    const options = { baseUrl: `${server.url.href}streams` };

    const remote = Layer.mergeAll(
      RemoteStreams.layer(stateGroup, options),
      RemoteStreams.layer(Streamsy.group(StateReader), options),
      RemoteStreams.layer(Streamsy.group(StrictReader), options),
    ).pipe(Layer.provide(FetchHttpClient.layer));

    yield* Effect.gen(function* () {
      const writer = yield* StateWriter;
      const reader = yield* StateReader;
      const strict = yield* StrictReader;
      yield* writer.create({});

      const [visible] = DurableState.changes(StateWriter.at({}), {}, [
        DurableState.upsert("note", { id: "n1" }),
      ]);

      const [hidden] = DurableState.changes(StateWriter.at({}), {}, [
        DurableState.upsert("reflected", { stream: "upstream", offset: "0000000000000001" }),
      ]);

      const before = yield* writer.append({}, [visible]);
      const after = yield* writer.append({}, [hidden]);

      expect(yield* reader.collect({})).toEqual({ items: [visible], offset: after.offset });

      const batch = yield* reader
        .follow({}, { offset: before.offset })
        .pipe(Stream.take(1), Stream.runCollect);

      expect(batch).toMatchObject([{ items: [], nextOffset: after.offset }]);
      expect(Schema.is(DecodeFault)(yield* strict.collect({}).pipe(Effect.flip))).toBe(true);
    }).pipe(Effect.provideContext(yield* Layer.build(remote)));
  }),
);
