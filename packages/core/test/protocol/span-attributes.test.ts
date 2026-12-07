import { layer } from "@effect/vitest";
import { expect } from "vitest";
import { Array, Effect, Layer, Record, Tracer } from "effect";
import { TestClock } from "effect/testing";
import { ZERO_OFFSET } from "../../src/offset/index.ts";
import { StreamsReader, StreamsWriter } from "../../src/protocol/tags.ts";
import { StreamId } from "../../src/schema/index.ts";
import { layerTest } from "../../src/testing/streams-test.ts";

layer(Layer.mergeAll(layerTest({ readLimit: 1000 }), TestClock.layer()))((it) => {
  it.effect("Protocol.append carries the stream id and no message data", () =>
    Effect.gen(function* () {
      const id = StreamId.make("spans/append");
      const payload = "payload-7654321";
      const spans: globalThis.Array<Tracer.NativeSpan> = [];

      const tracer = Tracer.make({
        span: (options) => {
          const span = new Tracer.NativeSpan(options);
          spans.push(span);

          return span;
        },
      });

      const writer = yield* StreamsWriter;
      yield* writer.create(id, { contentType: "text/plain" });
      yield* writer
        .append(id, { data: new TextEncoder().encode(payload), contentType: "text/plain" })
        .pipe(Effect.withTracer(tracer));

      const appends = Array.filter(spans, (span) => span.name === "Protocol.append");
      expect(appends).toHaveLength(1);
      const attributes = Record.fromEntries([...(appends[0]?.attributes ?? [])]);
      expect(attributes).toEqual({ "streamsy.stream.id": id });
      expect(
        Array.some(Record.values(attributes), (value) => String(value).includes(payload)),
      ).toBe(false);
    }),
  );

  it.effect("every protocol operation on a stream carries that stream id", () =>
    Effect.gen(function* () {
      const id = StreamId.make("spans/operations");
      const spans: globalThis.Array<Tracer.NativeSpan> = [];

      const tracer = Tracer.make({
        span: (options) => {
          const span = new Tracer.NativeSpan(options);
          spans.push(span);

          return span;
        },
      });

      const writer = yield* StreamsWriter;
      const reader = yield* StreamsReader;

      yield* Effect.gen(function* () {
        yield* writer.create(id, { contentType: "text/plain" });
        yield* writer.append(id, {
          data: new TextEncoder().encode("x"),
          contentType: "text/plain",
        });
        yield* reader.head(id);
        yield* reader.read(id);
        yield* reader.readNext(id, { offset: ZERO_OFFSET });
      }).pipe(Effect.withTracer(tracer));

      for (const name of [
        "Protocol.create",
        "Protocol.append",
        "Protocol.head",
        "Protocol.read",
        "Protocol.readNext",
        "Protocol.expireIfNeeded",
      ]) {
        const named = Array.filter(spans, (span) => span.name === name);
        expect(named.length, name).toBeGreaterThan(0);

        for (const span of named)
          expect(Record.fromEntries([...span.attributes]), name).toEqual({
            "streamsy.stream.id": id,
          });
      }
    }),
  );
});
