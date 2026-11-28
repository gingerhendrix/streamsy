import { DurableState, StreamAddress } from "@streamsy/core";
import { Streams, type StreamsReader, type StreamsWriter } from "@streamsy/core/protocol";
import { Array, Context, Effect, Layer, Schema } from "effect";
import type { CdcConfig, Table } from "./options.ts";
import { streamId } from "./options.ts";
import { dataAddress, type Event } from "./changes.ts";
import { encodePosition } from "./position.ts";

export const SlotStatus = Schema.Struct({
  slot: Schema.String,
  generation: Schema.Int,
  consistentPoint: Schema.String,
  phase: Schema.Literals(["snapshotting", "streaming"]),
  tables: Schema.Array(Schema.String),
});

export interface SlotStatus extends Schema.Schema.Type<typeof SlotStatus> {}

const headers = {
  offset: Schema.optionalKey(Schema.String),
  txid: Schema.optionalKey(Schema.String),
  timestamp: Schema.optionalKey(Schema.String),
};

// Core's State codec normalizes insert/update to upsert. This compatible writer codec preserves provenance on the wire.
const WireEvent = Schema.Union([
  Schema.Struct({
    type: Schema.String,
    key: Schema.String,
    value: Schema.Record(Schema.String, Schema.Json),
    headers: Schema.Struct({
      ...headers,
      operation: Schema.Literals(["insert", "update", "upsert"]),
    }),
  }),
  Schema.Struct({
    type: Schema.String,
    key: Schema.String,
    old_value: Schema.optionalKey(Schema.Record(Schema.String, Schema.Json)),
    headers: Schema.Struct({ ...headers, operation: Schema.Literal("delete") }),
  }),
  StreamAddress.stateControl,
]);

export interface DataOutput {
  readonly address: ReturnType<typeof dataAddress>;
  readonly append: (
    seq: string,
    events: ReadonlyArray<Event>,
    operations?: ReadonlyArray<"insert" | "update" | "delete" | undefined>,
  ) => Effect.Effect<"appended" | "duplicate", Streams.AppendFailure>;
}

export type OutputError = Streams.AppendFailure | Streams.CreateFailure | Streams.ReadFailure;

// oxlint-disable-next-line effecttsgo/lazy-effect -- Imported unchanged; each call starts a fresh operation. The service surface is redesigned later.
export class CdcOutput extends Context.Service<
  CdcOutput,
  {
    readonly open: (
      tables: ReadonlyArray<Table>,
    ) => Effect.Effect<DataOutput, Streams.CreateFailure>;
    readonly readStatus: () => Effect.Effect<SlotStatus | undefined, Streams.ReadFailure>;
    readonly writeStatus: (
      status: SlotStatus,
    ) => Effect.Effect<void, Streams.AppendFailure | Streams.CreateFailure>;
  }
>()("@streamsy/postgres-cdc/CdcOutput") {}

export const isSequenceConflict = (message: string) => message === "Sequence conflict";

export const outputLayer = (config: CdcConfig) =>
  Layer.effect(
    CdcOutput,
    Effect.gen(function* () {
      const context = yield* Effect.context<StreamsReader | StreamsWriter>();

      const statusAddress = StreamAddress.state(`${streamId(config)}.__cdc`, {
        collections: { slot: { schema: SlotStatus, key: "slot" } },
      });

      const openData = Effect.fn("CdcOutput.openData")(function* (
        id: string,
        tables: ReadonlyArray<Table>,
      ): Effect.fn.Return<DataOutput, Streams.CreateFailure> {
        const address = dataAddress(id, tables);
        const writer = StreamAddress.json(address.id, { schema: WireEvent });
        yield* Streams.create(writer).pipe(Effect.provide(context));

        return {
          address,
          append: Effect.fn("CdcOutput.append")(function* (
            seq: string,
            events: ReadonlyArray<Event>,
            operations: ReadonlyArray<"insert" | "update" | "delete" | undefined> = [],
          ) {
            const items = Array.map(events, (event, index): typeof WireEvent.Type => {
              if (StreamAddress.isControl(event) || !StreamAddress.isUpsert(event)) return event;
              const operation = operations[index];

              return {
                ...event,
                headers: {
                  ...event.headers,
                  operation:
                    operation === "insert" || operation === "update" ? operation : "upsert",
                },
              };
            });

            if (!Array.isArrayNonEmpty(items)) return "appended";

            return yield* Streams.append(writer, items, { seq }).pipe(
              Effect.as("appended" as const),
              Effect.catchTag("AppendConflict", (error) =>
                isSequenceConflict(error.message)
                  ? Effect.succeed("duplicate" as const)
                  : Effect.fail(error),
              ),
              Effect.provide(context),
            );
          }),
        };
      });

      return CdcOutput.of({
        open: Effect.fn("CdcOutput.open")(function* (tables: ReadonlyArray<Table>) {
          return yield* openData(streamId(config), tables);
        }),
        readStatus: Effect.fn("CdcOutput.readStatus")(function* () {
          return yield* Streams.fold(
            statusAddress,
            (): SlotStatus | undefined => undefined,
            (state, event) =>
              StreamAddress.isUpsert(event) && event.value.slot === config.slot
                ? event.value
                : state,
          ).pipe(
            Effect.map((result) => result.state),
            // oxlint-disable-next-line effecttsgo/effect-succeed-with-void -- readStatus returns undefined when no status exists.
            Effect.catchTag("StreamNotFound", () => Effect.succeed(undefined)),
            Effect.provide(context),
          );
        }),
        writeStatus: Effect.fn("CdcOutput.writeStatus")(function* (status: SlotStatus) {
          yield* Streams.create(statusAddress).pipe(Effect.provide(context));

          const seq = encodePosition({
            generation: status.generation,
            // Empty consistentPoint reserves the generation before slot replacement.
            // Page 1 keeps the exported status above intent even at LSN 0/0.
            lsn: status.consistentPoint || "0/0",
            phase: status.phase === "snapshotting" ? 0 : 1,
            page: status.phase === "snapshotting" && status.consistentPoint !== "" ? 1 : 0,
          });

          yield* Streams.append(
            statusAddress,
            DurableState.changes(statusAddress, { offset: seq }, [
              DurableState.upsert("slot", status),
            ]),
            { seq },
          ).pipe(
            Effect.catchTag("AppendConflict", (error) =>
              isSequenceConflict(error.message) ? Effect.void : Effect.fail(error),
            ),
            Effect.provide(context),
          );
        }),
      });
    }),
  );
