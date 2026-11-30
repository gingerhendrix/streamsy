import { expect, it as baseIt, layer } from "@effect/vitest";
import { Effect, Schema } from "effect";
import {
  AppendResult,
  DurableState,
  MemoryStorage,
  Offset,
  StreamId,
  Streamsy,
} from "../../src/index.ts";

const stream = StreamId.make("source/events");

const offset = Offset.make("0000000000000001_0000000000000000");

const lsn = "00000000016B6C50";

class Rows extends Streamsy.state<Rows>()("Frontier/Rows", "frontier/rows", {
  params: {},
  collections: { reflected: { ...Streamsy.frontier } },
}) {}

baseIt("decodes Streamsy offsets, LSNs, and closed rows", () => {
  const decode = Schema.decodeUnknownSync(Streamsy.Frontier);

  expect(decode({ stream, offset })).toEqual({ stream, offset });
  expect(decode({ stream, offset: lsn })).toEqual({ stream, offset: lsn });
  expect(decode({ stream, offset, closed: true })).toEqual({ stream, offset, closed: true });
  expect(() => decode({ stream, offset, closed: false })).toThrow();
});

baseIt("frontier streams hold frontier rows and keep the State type stream", () => {
  expect(Streamsy.frontierStreamCollections.stream).toBe(Streamsy.frontier);
  expect(Streamsy.frontierStreamCollections.stream.schema).toBe(Streamsy.Frontier);
});

baseIt("decodes a frontier stream message written in the old encoded row shape", () => {
  // The JSON an earlier release stored for a closed source in a frontier stream.
  const stored = JSON.parse(
    '{"type":"stream","key":"source/events","value":{"stream":"source/events","offset":"0000000000000001_0000000000000000","closed":true},"headers":{"operation":"upsert"}}',
  );

  expect(Schema.decodeUnknownSync(Streamsy.FrontierMessage)(stored)).toEqual({
    type: "stream",
    key: stream,
    value: { stream, offset, closed: true },
    headers: { operation: "upsert" },
  });
});

baseIt("builds the token of an append from its address and result", () => {
  const appended = AppendResult.Appended({ offset, closed: false });

  expect(Streamsy.token(Rows.at({}), appended)).toEqual({ stream: Rows.at({}).id, offset });
  expect(Schema.decodeSync(Streamsy.Token)({ stream, offset: lsn })).toEqual({
    stream,
    offset: lsn,
  });
  expect(Streamsy.Token).not.toBe(Streamsy.Frontier);
});

layer(MemoryStorage.layer(Streamsy.group(Rows)))((it) => {
  it.effect("round trips a frontier at a caller-chosen collection name", () =>
    Effect.gen(function* () {
      const rows = yield* Rows;
      const value: Streamsy.Frontier = { stream, offset: lsn };

      const change = DurableState.changes(Rows.at({}), {}, [
        DurableState.upsert("reflected", value),
      ]);

      expect(Rows.collections.reflected.schema).toBe(Streamsy.Frontier);
      yield* rows.create({});
      yield* rows.append({}, change);
      expect((yield* rows.collect({})).items).toEqual([
        { type: "reflected", key: stream, value, headers: { operation: "upsert" } },
      ]);
    }),
  );
});
