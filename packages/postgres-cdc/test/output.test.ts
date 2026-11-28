import { expect, test } from "bun:test";
import { DurableState, MemoryStorage, StreamAddress } from "@streamsy/core";
import { Streams } from "@streamsy/core/protocol";
import { Effect, Layer, Schema } from "effect";
import { CdcOutput, isSequenceConflict, outputLayer, SlotStatus } from "../src/output.ts";
import { config, projects } from "./fixtures.ts";

test("output preserves pg operations on the wire while normal State readers materialize them", async () => {
  await Effect.runPromise(
    Effect.gen(function* () {
      const output = yield* CdcOutput;
      const data = yield* output.open([projects]);

      const entries = DurableState.changes(data.address, { offset: "pos" }, [
        DurableState.upsert("projects", { id: 1, name: "wire" }),
      ]);

      yield* data.append("pos", entries, ["insert"]);

      const wire = yield* Streams.collect(
        StreamAddress.json(data.address.id, { schema: Schema.Json }),
      );

      expect(wire.items).toMatchObject([{ headers: { operation: "insert", offset: "pos" } }]);
      const decoded = yield* Streams.collect(data.address);
      expect(decoded.items).toMatchObject([{ headers: { operation: "upsert" } }]);
      expect(
        DurableState.materialize(
          DurableState.materialized(data.address),
          decoded.items,
        ).rows.projects?.get("1"),
      ).toEqual({ id: 1, name: "wire" });
      yield* output.writeStatus({
        slot: config.slot,
        generation: 1,
        consistentPoint: "0/10",
        phase: "snapshotting",
        tables: ["public.projects"],
      });
      yield* output.writeStatus({
        slot: config.slot,
        generation: 1,
        consistentPoint: "0/10",
        phase: "streaming",
        tables: ["public.projects"],
      });
      expect(yield* output.readStatus()).toMatchObject({
        phase: "streaming",
        generation: 1,
        tables: ["public.projects"],
      });
    }).pipe(
      Effect.provide(outputLayer(config).pipe(Layer.provideMerge(MemoryStorage.layerProtocol()))),
    ),
  );
});

test("only the pinned sequence-conflict message authorizes duplicate handling", () => {
  expect(isSequenceConflict("Sequence conflict")).toBe(true);
  expect(isSequenceConflict("Content type conflict")).toBe(false);
  expect(isSequenceConflict("Sequence conflict: other cause")).toBe(false);
});

test("intent, exported point and streaming statuses stay ordered and idempotent", async () => {
  await Effect.runPromise(
    Effect.gen(function* () {
      const output = yield* CdcOutput;

      const previous = {
        slot: config.slot,
        generation: 1,
        consistentPoint: "0/FFF",
        phase: "streaming",
        tables: ["public.projects"],
      } satisfies SlotStatus;

      const intent = {
        ...previous,
        generation: 2,
        phase: "snapshotting",
        consistentPoint: "",
      } satisfies SlotStatus;

      // The lowest possible exported LSN must still sort above intent.
      const exported = { ...intent, consistentPoint: "0/0" } satisfies SlotStatus;
      const streaming = { ...exported, phase: "streaming" } satisfies SlotStatus;

      for (const saved of [previous, intent, exported, streaming]) {
        yield* output.writeStatus(saved);
        yield* output.writeStatus(saved); // Retry after an accepted append with a lost reply.
        expect(yield* output.readStatus()).toEqual({ ...saved, layout: "publication" });
      }

      yield* output.writeStatus(intent);
      expect(yield* output.readStatus()).toEqual({ ...streaming, layout: "publication" });

      const statusAddress = StreamAddress.state("pg.changes.__cdc", {
        collections: { slot: { schema: SlotStatus, key: "slot" } },
      });

      const items = (yield* Streams.collect(statusAddress)).items;
      expect(items).toHaveLength(4);
      expect(items).toMatchObject([
        { headers: { offset: "000001-0000000000000fff-1-00000000" } },
        { headers: { offset: "000002-0000000000000000-0-00000000" } },
        { headers: { offset: "000002-0000000000000000-0-00000001" } },
        { headers: { offset: "000002-0000000000000000-1-00000000" } },
      ]);
    }).pipe(
      Effect.provide(outputLayer(config).pipe(Layer.provideMerge(MemoryStorage.layerProtocol()))),
    ),
  );
});
