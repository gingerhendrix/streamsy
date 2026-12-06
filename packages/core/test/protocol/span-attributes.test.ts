import { layer } from "@effect/vitest";
import { expect } from "vitest";
import { Array, Effect, Layer, Record, Tracer } from "effect";
import { TestClock } from "effect/testing";
import { StreamsWriter } from "../../src/protocol/tags.ts";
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
});
