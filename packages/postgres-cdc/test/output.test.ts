/* oxlint-disable effecttsgo/strict-effect-provide -- Each test provides its own memory host. */
import { expect, it } from "@effect/vitest";
import { AppendConflict, DurableState, Offset, StreamId } from "@streamsy/core";
import { Effect, Option } from "effect";
import { CdcOutput, isSequenceConflict, Slots, type SlotRecord } from "../src/output.ts";
import { events, memoryOutput, options, slotRecords, wire } from "./support/fixtures.ts";

it.effect("the output writes upserts through the declaration's bound service", () =>
  Effect.gen(function* () {
    const data = yield* (yield* CdcOutput).open;

    const items = DurableState.changes(
      data.address,
      [DurableState.upsert("projects", { id: 1, name: "wire" })],
      { offset: Offset.make("pos") },
    );

    expect(yield* data.append("pos", items)).toBe("appended");
    expect(yield* wire).toMatchObject([{ headers: { operation: "upsert", offset: "pos" } }]);
    expect(yield* events).toMatchObject([{ value: { id: 1, name: "wire" } }]);
  }).pipe(Effect.provide(memoryOutput)),
);

it.effect("a repeated Stream-Seq is a duplicate because the conflict reason is sequence", () =>
  Effect.gen(function* () {
    const data = yield* (yield* CdcOutput).open;

    const items = DurableState.changes(
      data.address,
      [DurableState.upsert("projects", { id: 1, name: "wire" })],
      { offset: Offset.make("pos") },
    );

    expect(yield* data.append("pos", items)).toBe("appended");
    expect(yield* data.append("pos", items)).toBe("duplicate");
    expect(yield* events).toHaveLength(1);
  }).pipe(Effect.provide(memoryOutput)),
);

it("only an AppendConflict with reason sequence is a duplicate", () => {
  const id = StreamId.make("pg/changes");
  const message = "Sequence conflict";
  expect(isSequenceConflict(new AppendConflict({ id, reason: "sequence", message }))).toBe(true);
  expect(isSequenceConflict(new AppendConflict({ id, reason: "content-type", message }))).toBe(
    false,
  );
  // A server that does not send stream-conflict-reason gives no reason. That stops the connector.
  expect(isSequenceConflict(new AppendConflict({ id, message }))).toBe(false);
});

it("the slot record stream is the fixed template postgres-cdc/slots/:slot", () => {
  expect(Slots.template).toBe("postgres-cdc/slots/:slot");
  expect(Slots.address({ slot: options.slot }).id).toBe("postgres-cdc/slots/changes_slot");
});

it.effect("intent, exported point and streaming records stay ordered and idempotent", () =>
  Effect.gen(function* () {
    const output = yield* CdcOutput;
    expect(Option.isNone(yield* output.readRecord)).toBe(true);

    const previous = {
      slot: options.slot,
      generation: 1,
      consistentPoint: "0/FFF",
      phase: "streaming",
      tables: ["public.projects"],
    } satisfies SlotRecord;

    const intent = {
      ...previous,
      generation: 2,
      phase: "snapshotting",
      consistentPoint: "",
    } satisfies SlotRecord;

    // The lowest possible exported LSN must still sort above intent.
    const exported = { ...intent, consistentPoint: "0/0" } satisfies SlotRecord;
    const streaming = { ...exported, phase: "streaming" } satisfies SlotRecord;

    for (const saved of [previous, intent, exported, streaming]) {
      yield* output.writeRecord(saved);
      yield* output.writeRecord(saved); // Retry after an accepted append with a lost reply.
      expect(Option.getOrThrow(yield* output.readRecord)).toEqual(saved);
    }

    yield* output.writeRecord(intent);
    expect(Option.getOrThrow(yield* output.readRecord)).toEqual(streaming);

    const items = yield* slotRecords;
    expect(items).toHaveLength(4);
    expect(items).toMatchObject([
      { key: "changes_slot", headers: { offset: "000001-0000000000000fff-1-00000000" } },
      { headers: { offset: "000002-0000000000000000-0-00000000" } },
      { headers: { offset: "000002-0000000000000000-0-00000001" } },
      { headers: { offset: "000002-0000000000000000-1-00000000" } },
    ]);
  }).pipe(Effect.provide(memoryOutput)),
);
