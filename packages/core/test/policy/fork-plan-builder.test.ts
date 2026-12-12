import { Array, Predicate } from "effect";
import { describe, expect, it } from "vitest";
import type { CreateOptions } from "../../src/policy/options.ts";
import {
  StreamsyOffset,
  StreamId,
  type StoredMessage,
  type StreamRecord,
} from "../../src/schema/index.ts";
import { ForkPlanBuilder } from "../../src/policy/fork-plan-builder.ts";
import { ZERO_OFFSET } from "../../src/offset/index.ts";
import { computeExpiresAtMs } from "../../src/policy/expiry-policy.ts";

const formatCounter = (n: number) =>
  StreamsyOffset.make(`${String(n).padStart(16, "0")}_${"0".repeat(16)}`);

const clock = { now: () => 1_000 };

const enc = (value: string) => new TextEncoder().encode(value);

const dec = (value: Uint8Array) => new TextDecoder().decode(value);

function tailMessages(items: string[]): StoredMessage[] {
  return Array.map(items, (value, i) => ({
    data: enc(value),
    offset: formatCounter(i + 1),
    timestamp: 1,
  }));
}

function source(overrides: Partial<StreamRecord> = {}): StreamRecord {
  return {
    id: StreamId.make("source"),
    config: { contentType: "text/plain", createdAt: 1, ttlSeconds: 20 },
    lifecycle: { closed: false, softDeleted: false, expiresAtMs: 21_000 },
    currentOffset: formatCounter(2),
    ...overrides,
  };
}

function newRecord(
  streamId: StreamId,
  contentType: string,
  options: CreateOptions,
  fork: { forkedFrom: StreamId; forkOffset: StreamsyOffset; forkSubOffset?: number },
): StreamRecord {
  const lifecycle: StreamRecord["lifecycle"] = {
    closed: false,
    softDeleted: false,
    forkedFrom: fork.forkedFrom,
    forkOffset: fork.forkOffset,
    expiresAtMs: computeExpiresAtMs(options, clock.now()),
  };

  if (fork.forkSubOffset !== undefined && fork.forkSubOffset > 0) {
    return {
      id: streamId,
      config: { contentType, createdAt: 1_000 },
      lifecycle: { ...lifecycle, forkSubOffset: fork.forkSubOffset },
      currentOffset: fork.forkOffset,
    };
  }

  return {
    id: streamId,
    config: {
      contentType,
      ttlSeconds: options.ttlSeconds,
      expiresAt: options.expiresAt,
      createdAt: 1_000,
    },
    lifecycle,
    currentOffset: fork.forkOffset,
  };
}

describe("ForkPlanBuilder", () => {
  it("builds a fork plan with inherited expiry, source liveness precondition, and initial messages", () => {
    const builder = new ForkPlanBuilder({ clock, newRecord });

    const decision = builder.build(StreamId.make("child"), StreamId.make("source"), source(), {
      initialData: new TextEncoder().encode("child"),
    });

    if (!Predicate.isTagged(decision, "Fork")) throw new Error("expected fork plan");

    expect(decision.plan.forkSource?.id).toBe(StreamId.make("source"));
    expect(decision.plan.forkSource).toEqual({
      id: StreamId.make("source"),
      liveAtOffset: formatCounter(2),
    });
    expect(decision.plan.record.id).toBe(StreamId.make("child"));
    expect(decision.plan.record.lifecycle.forkedFrom).toBe(StreamId.make("source"));
    expect(Array.map(decision.plan.initialMessages ?? [], (m) => m.offset)).toEqual([
      formatCounter(3),
    ]);
    // The source has a 20 second TTL and the clock reads 1_000.
    expect(decision.plan.record.config.ttlSeconds).toBe(20);
    expect(decision.plan.record.lifecycle.expiresAtMs).toBe(21_000);
  });

  it("inherits an absolute expiry from a source that has no TTL", () => {
    const builder = new ForkPlanBuilder({ clock, newRecord });
    const expiresAt = "2030-01-01T00:00:00Z";
    const config = { contentType: "text/plain", createdAt: 1, expiresAt };

    const decision = builder.build(
      StreamId.make("child"),
      StreamId.make("source"),
      source({ config }),
      {},
    );

    if (!Predicate.isTagged(decision, "Fork")) throw new Error("expected fork plan");
    expect(decision.plan.record.config).toMatchObject({ expiresAt, ttlSeconds: undefined });
  });

  describe("sub-offset materialization", () => {
    const builder = new ForkPlanBuilder({ clock, newRecord });

    it("materializes a binary sub-offset prefix as the child's own first message", () => {
      const decision = builder.build(
        StreamId.make("child"),
        StreamId.make("source"),
        source(),
        { contentType: "text/plain", forkOffset: ZERO_OFFSET, forkSubOffset: 3 },
        tailMessages(["hello"]),
      );

      if (!Predicate.isTagged(decision, "Fork")) throw new Error("expected fork plan");
      expect(Array.map(decision.plan.initialMessages ?? [], (m) => dec(m.data))).toEqual(["hel"]);
      expect(decision.plan.record.lifecycle.forkSubOffset).toBe(3);
      expect(Array.map(decision.plan.initialMessages ?? [], (m) => m.offset)).toEqual([
        formatCounter(1),
      ]);
    });

    it("materializes whole JSON messages by flattened count", () => {
      const decision = builder.build(
        StreamId.make("child"),
        StreamId.make("source"),
        source({ config: { contentType: "application/json", createdAt: 1 } }),
        { contentType: "application/json", forkOffset: ZERO_OFFSET, forkSubOffset: 2 },
        tailMessages(['{"a":1}', '{"b":2}', '{"c":3}']),
      );

      if (!Predicate.isTagged(decision, "Fork")) throw new Error("expected fork plan");
      expect(Array.map(decision.plan.initialMessages ?? [], (m) => dec(m.data))).toEqual([
        '{"a":1}',
        '{"b":2}',
      ]);
    });

    it("frames the initial body after the materialized prefix", () => {
      const decision = builder.build(
        StreamId.make("child"),
        StreamId.make("source"),
        source(),
        {
          contentType: "text/plain",
          forkOffset: ZERO_OFFSET,
          forkSubOffset: 3,
          initialData: enc("XY"),
        },
        tailMessages(["hello"]),
      );

      if (!Predicate.isTagged(decision, "Fork")) throw new Error("expected fork plan");
      expect(Array.map(decision.plan.initialMessages ?? [], (m) => dec(m.data))).toEqual([
        "hel",
        "XY",
      ]);
    });

    it("treats sub-offset 0 as absent (no prefix, not recorded)", () => {
      const decision = builder.build(
        StreamId.make("child"),
        StreamId.make("source"),
        source(),
        { contentType: "text/plain", forkOffset: ZERO_OFFSET, forkSubOffset: 0 },
        undefined,
      );

      if (!Predicate.isTagged(decision, "Fork")) throw new Error("expected fork plan");
      expect(decision.plan.initialMessages ?? []).toEqual([]);
      expect(decision.plan.record.lifecycle.forkSubOffset).toBeUndefined();
    });

    it("rejects a binary sub-offset that overshoots the message length", () => {
      expect(
        builder.build(
          StreamId.make("child"),
          StreamId.make("source"),
          source(),
          { contentType: "text/plain", forkOffset: ZERO_OFFSET, forkSubOffset: 5 },
          tailMessages(["hi"]),
        ),
      ).toMatchObject({ _tag: "Rejected", error: { _tag: "InvalidForkRequest" } });
    });

    it("rejects a JSON sub-offset that overshoots the message count", () => {
      expect(
        builder.build(
          StreamId.make("child"),
          StreamId.make("source"),
          source({ config: { contentType: "application/json", createdAt: 1 } }),
          { contentType: "application/json", forkOffset: ZERO_OFFSET, forkSubOffset: 4 },
          tailMessages(['{"a":1}', '{"b":2}', '{"c":3}']),
        ),
      ).toMatchObject({ _tag: "Rejected", error: { _tag: "InvalidForkRequest" } });
    });

    it("rejects a positive sub-offset with no source message to fork", () => {
      expect(
        builder.build(
          StreamId.make("child"),
          StreamId.make("source"),
          source(),
          { contentType: "text/plain", forkOffset: ZERO_OFFSET, forkSubOffset: 1 },
          [],
        ),
      ).toMatchObject({ _tag: "Rejected", error: { _tag: "InvalidForkRequest" } });
    });

    it("accepts a binary sub-offset equal to the message length", () => {
      const decision = builder.build(
        StreamId.make("child"),
        StreamId.make("source"),
        source(),
        { contentType: "text/plain", forkOffset: ZERO_OFFSET, forkSubOffset: 5 },
        tailMessages(["hello"]),
      );

      if (!Predicate.isTagged(decision, "Fork")) throw new Error("expected fork plan");
      expect(Array.map(decision.plan.initialMessages ?? [], (m) => dec(m.data))).toEqual(["hello"]);
    });
  });
});
