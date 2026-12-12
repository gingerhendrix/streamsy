import { Protocol } from "../../src/protocol/index.ts";
import { expect, layer } from "@effect/vitest";
import { Array, Effect, Layer, Schema, Stream } from "effect";
import { Streamsy, MemoryStorage } from "../../src/index.ts";

class Drafts extends Streamsy.json<Drafts>()("Bindings/Drafts", "drafts/:user", {
  params: { user: Schema.String },
  schema: Schema.String,
}) {}

class Journal extends Streamsy.json<Journal>()("Bindings/Journal", "journal/:user", {
  params: { user: Schema.String },
  schema: Schema.String,
}) {}

layer(MemoryStorage.layer(Streamsy.group(Drafts, Journal, Streamsy.Wildcard)))((it) => {
  it.effect(
    "declared streams and Streamsy.Wildcard share one store for declared and arbitrary ids",
    () =>
      Effect.gen(function* () {
        const drafts = yield* Drafts;
        const journal = yield* Journal;
        const any = yield* Streamsy.Wildcard;
        yield* drafts.at({ user: "ann" }).create();
        yield* drafts.at({ user: "ann" }).append(["draft"]);
        yield* journal.at({ user: "ann" }).create();
        yield* journal.at({ user: "ann" }).append(["entry"]);
        yield* journal.at({ user: "copy" }).fork({ user: "ann" });
        expect(
          Array.flatMap(
            yield* Stream.runCollect(journal.at({ user: "copy" }).read()),
            (b) => b.items,
          ),
        ).toEqual(["entry"]);
        expect(
          Array.flatMap(
            yield* Stream.runCollect(drafts.at({ user: "ann" }).read()),
            (b) => b.items,
          ),
        ).toEqual(["draft"]);
        expect(yield* any.at({ id: Drafts.address({ user: "ann" }).id }).head()).toEqual(
          yield* drafts.at({ user: "ann" }).head(),
        );
        yield* any.at({ id: "arbitrary/path" }).create();
        expect((yield* any.at({ id: "arbitrary/path" }).head()).contentType).toBe(
          "application/octet-stream",
        );
        yield* any.at({ id: "arbitrary/path" }).append([new TextEncoder().encode("hello")]);
        expect(
          Array.flatMap(
            yield* Stream.runCollect(any.at({ id: "arbitrary/path" }).read()),
            (b) => b.items,
          ),
        ).toEqual([new TextEncoder().encode("hello")]);
      }),
  );
});

for (const familyFirst of [true, false]) {
  const protocol = MemoryStorage.layerProtocol();
  const graph = Protocol.bind(protocol, Streamsy.group(Drafts));
  const sibling = Protocol.bind(protocol, Streamsy.group(Streamsy.Wildcard));
  const host = familyFirst ? Layer.merge(graph, sibling) : Layer.merge(sibling, graph);
  layer(host)((it) => {
    it.effect(
      `stream binding shares one storage graph with siblings (family first: ${familyFirst})`,
      () =>
        Effect.gen(function* () {
          const drafts = yield* Drafts;
          yield* drafts.at({ user: "ann" }).create();
          yield* drafts.at({ user: "ann" }).append(["draft"]);
          const any = yield* Streamsy.Wildcard;

          const batches = yield* Stream.runCollect(
            any.at({ id: Drafts.address({ user: "ann" }).id }).read(),
          );

          return Array.map(
            Array.flatMap(batches, (batch) => batch.items),
            (item) => new TextDecoder().decode(item),
          );
        }).pipe(
          Effect.map((values) => {
            expect(values).toEqual(['"draft"']);
          }),
        ),
    );
  });
}
