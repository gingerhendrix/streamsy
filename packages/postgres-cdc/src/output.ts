import { DurableState, Streamsy } from "@streamsy/core";
import { bindDeclaration } from "@streamsy/core/internal";
import { Streams, StreamsReader, StreamsWriter } from "@streamsy/core/protocol";
import { type Array, Context, Effect, Layer, Option, Predicate, Schema } from "effect";
import type { Collections, Resolved } from "./options.ts";
import { encodePosition } from "./position.ts";

/** The connector's checkpoint for one slot. */
export const SlotRecord = Schema.Struct({
  slot: Schema.String,
  generation: Schema.Int,
  consistentPoint: Schema.String,
  phase: Schema.Literals(["snapshotting", "streaming"]),
  tables: Schema.Array(Schema.String),
});

export interface SlotRecord extends Schema.Schema.Type<typeof SlotRecord> {}

/**
 * The slot record stream, one stream for each slot at `postgres-cdc/slots/:slot`.
 * Add it to the host's group beside the output declaration.
 */
export class Slots extends Streamsy.state<Slots>()(
  "PostgresCdc/Slots",
  "postgres-cdc/slots/:slot",
  {
    params: { slot: Schema.String },
    collections: { slot: { schema: SlotRecord, key: "slot" } },
  },
) {}

export type Event = DurableState.CollectionsEvent<Collections>;

/** The service that `yield* address.stream` gives: a wire with the route and owner checks. */
export interface Bound {
  readonly wire: typeof StreamsWriter.Service & typeof StreamsReader.Service;
}

export interface DataOutput {
  readonly address: Resolved["output"];
  /** `duplicate` when the server refuses `seq` as a sequence conflict: an earlier append holds it. */
  readonly append: (
    seq: string,
    events: Array.NonEmptyReadonlyArray<Event>,
  ) => Effect.Effect<"appended" | "duplicate", Streams.AppendFailure>;
}

export type OutputError = Streams.AppendFailure | Streams.CreateFailure | Streams.ReadFailure;

export class CdcOutput extends Context.Service<
  CdcOutput,
  {
    readonly open: Effect.Effect<DataOutput, Streams.CreateFailure>;
    readonly readRecord: Effect.Effect<Option.Option<SlotRecord>, Streams.ReadFailure>;
    readonly writeRecord: (
      record: SlotRecord,
    ) => Effect.Effect<void, Streams.AppendFailure | Streams.CreateFailure>;
  }
>()("@streamsy/postgres-cdc/CdcOutput") {}

/** A redelivered append. Without a reason, an older or foreign server sent the conflict. */
export const isSequenceConflict = (error: Streams.AppendFailure) =>
  Predicate.isTagged(error, "AppendConflict") && error.reason === "sequence";

/** The slot record's `Stream-Seq`. Each write of one generation sorts after the one before. */
export const recordPosition = (record: SlotRecord) =>
  encodePosition({
    generation: record.generation,
    // An empty consistentPoint reserves the generation before the slot is replaced.
    // Page 1 keeps the exported record above the intent, even at LSN 0/0.
    lsn: record.consistentPoint || "0/0",
    phase: record.phase === "snapshotting" ? 0 : 1,
    page: record.phase === "snapshotting" && record.consistentPoint !== "" ? 1 : 0,
  });

const makeOutput = (resolved: Resolved, data: Bound, slots: Bound): typeof CdcOutput.Service => {
  const recordAddress = bindDeclaration(Slots, { slot: resolved.slot });

  const output: DataOutput = {
    address: resolved.output,
    append: (seq, events) =>
      Streams.append(resolved.output, events, { seq }).pipe(
        Effect.as("appended" as const),
        Effect.catchIf(isSequenceConflict, () => Effect.succeed("duplicate" as const)),
        Effect.provideService(StreamsWriter, data.wire),
        Effect.withSpan("PostgresCdc.append"),
      ),
  };

  return CdcOutput.of({
    open: Streams.create(resolved.output).pipe(
      Effect.as(output),
      Effect.provideService(StreamsWriter, data.wire),
      Effect.withSpan("PostgresCdc.open"),
    ),
    readRecord: Streams.fold(
      recordAddress,
      (): Option.Option<SlotRecord> => Option.none(),
      (state, event) => (DurableState.isUpsert(event) ? Option.some(event.value) : state),
    ).pipe(
      Effect.map((result) => result.state),
      Effect.catchTag("StreamNotFound", () => Effect.succeedNone),
      Effect.provideService(StreamsReader, slots.wire),
      Effect.withSpan("PostgresCdc.readRecord"),
    ),
    writeRecord: Effect.fn("PostgresCdc.writeRecord")(function* (record: SlotRecord) {
      yield* Streams.create(recordAddress).pipe(Effect.provideService(StreamsWriter, slots.wire));
      const seq = recordPosition(record);

      yield* Streams.append(
        recordAddress,
        DurableState.changes(recordAddress, [DurableState.upsert("slot", record)], {
          position: seq,
        }),
        { seq },
      ).pipe(
        // An accepted append whose reply was lost.
        Effect.catchIf(isSequenceConflict, () => Effect.void),
        Effect.provideService(StreamsWriter, slots.wire),
      );
    }),
  });
};

/** The output over the bound services of the output declaration and of `Slots`. */
export const outputLayer = (resolved: Resolved, data: Bound, slots: Bound) =>
  Layer.succeed(CdcOutput, makeOutput(resolved, data, slots));
