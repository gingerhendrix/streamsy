import { layer } from "@effect/vitest";
import { expect } from "vitest";
import { Array, Effect, Fiber, Layer, Record, Scheduler, Tracer } from "effect";
import { TestClock } from "effect/testing";
import type { StorageFault } from "../../src/fault.ts";
import { ownerParts } from "../../src/internal/index.ts";
import { ZERO_OFFSET } from "../../src/offset/index.ts";
import { append } from "../../src/protocol/append.ts";
import type { ProtocolError } from "../../src/protocol/errors.ts";
import { create } from "../../src/protocol/create.ts";
import { expireIfNeeded } from "../../src/protocol/expiry.ts";
import { head, read, readNext } from "../../src/protocol/read.ts";
import { layer as memoryOwner } from "../../src/storage/memory/layer.ts";
import { StorageOwner } from "../../src/storage/owner.ts";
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

layer(memoryOwner())((it) => {
  it.effect("a protocol span interrupted at its first yield still carries the stream id", () =>
    Effect.gen(function* () {
      const id = StreamId.make("spans/interrupted");
      // A storage whose record lookup never returns, so every operation parks inside its span.
      const storage = { ...ownerParts(yield* StorageOwner).storage, record: () => Effect.never };

      const operations: ReadonlyArray<Effect.Effect<unknown, ProtocolError | StorageFault>> = [
        append(storage, id, { data: new TextEncoder().encode("x"), contentType: "text/plain" }),
        head(storage, id),
        read(storage, id),
        readNext(storage, id, { offset: ZERO_OFFSET }, 10),
        create(storage, id),
        expireIfNeeded(storage, id),
      ];

      const ended: globalThis.Array<string> = [];
      const missing: globalThis.Array<string> = [];

      // The review measured the loss at budgets 4 to 8: the interrupt lands before the
      // annotation step of the body.
      for (let budget = 4; budget <= 9; budget++)
        for (const operation of operations) {
          const spans: globalThis.Array<Tracer.NativeSpan> = [];

          const tracer = Tracer.make({
            span: (options) => {
              const span = new Tracer.NativeSpan(options);
              spans.push(span);

              return span;
            },
          });

          const fiber = yield* operation.pipe(
            Effect.withTracer(tracer),
            Effect.provideService(Scheduler.MaxOpsBeforeYield, budget),
            Effect.forkDetach({ startImmediately: true }),
          );

          yield* Fiber.interrupt(fiber);

          for (const span of spans)
            if (span.name.startsWith("Protocol.")) {
              ended.push(span.name);

              if (span.attributes.get("streamsy.stream.id") !== id)
                missing.push(`${budget} ${span.name}`);
            }
        }

      expect(ended.length).toBeGreaterThan(0);
      expect(missing).toEqual([]);
    }),
  );
});
