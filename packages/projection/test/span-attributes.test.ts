import { layer } from "@effect/vitest";
import { expect } from "vitest";
import { Array, Effect, Fiber, Record, Schema, Scheduler, Tracer } from "effect";
import { Streamsy } from "@streamsy/core";
import { Streams } from "@streamsy/core/protocol";
import { Projection } from "@streamsy/projection";
import * as FamilyFixture from "./support/families.ts";
import { memoryHost } from "./support/memory-host.ts";

const a = FamilyFixture.json("spans-a", { schema: Schema.Finite });

const b = FamilyFixture.json("spans-b", { schema: Schema.Finite });

const out = FamilyFixture.json("spans-out", { schema: Schema.Finite });

class Events extends Streamsy.json<Events>()("Spans/Events", "spans/events/:bucket", {
  params: { bucket: Schema.FiniteFromString },
  schema: Schema.Finite,
}) {}

/** Distinctive item values, so a test can assert that no attribute carries one. */
const PAYLOAD = 7_654_321;

const recording = () => {
  const spans: globalThis.Array<Tracer.NativeSpan> = [];

  const tracer = Tracer.make({
    span: (options) => {
      const span = new Tracer.NativeSpan(options);
      spans.push(span);

      return span;
    },
  });

  const named = (name: string) => Array.filter(spans, (span) => span.name === name);

  return { spans, tracer, named };
};

const attributesOf = (span: Tracer.NativeSpan | undefined) =>
  Record.fromEntries([...(span?.attributes ?? [])]);

const carriesPayload = (spans: ReadonlyArray<Tracer.NativeSpan>) =>
  Array.some(spans, (span) =>
    Array.some([...span.attributes.values()], (value) => String(value).includes(String(PAYLOAD))),
  );

layer(FamilyFixture.withFamilies(memoryHost({ readLimit: 1000 }), Events))((it) => {
  it.effect("a single-input pass carries the projection and binding ids", () =>
    Effect.gen(function* () {
      const events = yield* Events;
      yield* events.at({ bucket: 4 }).create();
      yield* events.at({ bucket: 4 }).append([PAYLOAD]);
      yield* Streams.create(out);

      const declaration = Projection.process({
        id: "spans-single",
        generation: 3,
        params: { bucket: Schema.FiniteFromString },
        inputs: { events: Events },
        process: (batch) =>
          Effect.gen(function* () {
            yield* Effect.void.pipe(Effect.withSpan("handler.child"));

            if (Array.isReadonlyArrayNonEmpty(batch.events.items))
              yield* Streams.append(out, batch.events.items);
          }),
      });

      const binding = declaration.at({ bucket: 4 });
      const { tracer, named, spans } = recording();
      yield* Projection.run(binding).pipe(Effect.withTracer(tracer));

      const passes = named("Projection.pass");
      expect(passes.length).toBeGreaterThan(0);
      const committed = attributesOf(passes[0]);
      const inputId = Events.address({ bucket: 4 }).id;

      expect(committed).toEqual({
        "streamsy.projection.id": "spans-single",
        "streamsy.projection.inputs": [inputId],
        "streamsy.projection.generation": 3,
        "streamsy.projection.params": '{"bucket":"4"}',
      });

      // Spans made inside the pass carry the projection id, but not the other pass attributes.
      const child = attributesOf(named("handler.child")[0]);
      expect(child["streamsy.projection.id"]).toBe("spans-single");
      expect(child["streamsy.stream.id"]).toBeUndefined();
      expect(child["streamsy.projection.inputs"]).toBeUndefined();
      expect(child["streamsy.projection.generation"]).toBeUndefined();

      // A read inside the pass joins the projection to the stream it reads.
      const reads = Array.filter(
        spans,
        (span) =>
          span.name.startsWith("Protocol.read") &&
          span.attributes.get("streamsy.stream.id") === inputId,
      );

      expect(reads.length).toBeGreaterThan(0);
      expect(attributesOf(reads[0])).toEqual({
        "streamsy.projection.id": "spans-single",
        "streamsy.stream.id": inputId,
      });

      const appends = Array.filter(
        named("Protocol.append"),
        (span) => span.attributes.get("streamsy.stream.id") === out.id,
      );

      expect(appends).toHaveLength(1);
      expect(attributesOf(appends[0])).toMatchObject({
        "streamsy.projection.id": "spans-single",
        "streamsy.stream.id": out.id,
      });

      expect(carriesPayload(spans)).toBe(false);
    }),
  );

  it.effect("a multi-input pass lists its inputs and sets no stream id", () =>
    Effect.gen(function* () {
      yield* Streams.create(a);
      yield* Streams.create(b);
      yield* Streams.append(a, [PAYLOAD]);
      yield* Streams.append(b, [PAYLOAD]);

      const projection = Projection.process({
        id: "spans-multi",
        inputs: { a, b },
        process: () => Effect.void,
      }).singleton;

      const { tracer, named, spans } = recording();
      yield* Projection.pass(projection).pipe(Effect.withTracer(tracer));

      const attributes = attributesOf(named("Projection.pass")[0]);
      expect(attributes).toEqual({
        "streamsy.projection.id": "spans-multi",
        "streamsy.projection.inputs": [a.id, b.id],
        "streamsy.projection.generation": 1,
      });
      expect(carriesPayload(spans)).toBe(false);
    }),
  );

  it.effect("a caught-up pass carries the same attributes as a committed one", () =>
    Effect.gen(function* () {
      const projection = Projection.process({
        id: "spans-idle",
        inputs: { a },
        process: () => Effect.void,
      }).singleton;

      yield* Projection.pass(projection);
      const { tracer, named } = recording();
      const result = yield* Projection.pass(projection).pipe(Effect.withTracer(tracer));
      expect(result.status).toBe("caught-up");
      expect(attributesOf(named("Projection.pass")[0])).toEqual({
        "streamsy.projection.id": "spans-idle",
        "streamsy.projection.inputs": [a.id],
        "streamsy.projection.generation": 1,
      });
    }),
  );

  it.effect("a pass interrupted at its first yield still carries its attributes", () =>
    Effect.gen(function* () {
      yield* Streams.create(a);
      yield* Streams.append(a, [PAYLOAD]);

      const projection = Projection.process({
        id: "spans-interrupted",
        inputs: { a },
        process: () => Effect.void,
      }).singleton;

      const passes: globalThis.Array<string> = [];
      const missing: globalThis.Array<string> = [];

      // The review measured the loss at budgets 6 to 8: the interrupt lands before the
      // annotation step of the pass body.
      for (let budget = 4; budget <= 9; budget++) {
        const { tracer, spans } = recording();

        const fiber = yield* Projection.pass(projection).pipe(
          Effect.withTracer(tracer),
          Effect.provideService(Scheduler.MaxOpsBeforeYield, budget),
          Effect.forkDetach({ startImmediately: true }),
        );

        yield* Fiber.interrupt(fiber);

        for (const span of spans) {
          const attributes = attributesOf(span);

          if (span.name === "Projection.pass") {
            passes.push(span.name);

            if (
              attributes["streamsy.projection.id"] !== "spans-interrupted" ||
              attributes["streamsy.projection.generation"] !== 1 ||
              !Array.isArray(attributes["streamsy.projection.inputs"])
            )
              missing.push(`${budget} ${span.name}`);
          } else if (
            span.name.startsWith("Protocol.") &&
            span.name !== "Protocol.readRecord" &&
            span.name !== "Protocol.touch" &&
            attributes["streamsy.stream.id"] === undefined
          )
            missing.push(`${budget} ${span.name}`);
        }
      }

      expect(passes.length).toBeGreaterThan(0);
      expect(missing).toEqual([]);
    }),
  );
});
