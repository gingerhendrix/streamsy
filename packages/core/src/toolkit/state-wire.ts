import { Effect, Schema, SchemaGetter } from "effect";

const upsertOperation = Schema.Union([
  Schema.Literal("upsert"),
  Schema.Literal("insert").transform("upsert"),
  Schema.Literal("update").transform("upsert"),
]);

/**
 * Change headers. `offset` is the upstream field for the event's own stream offset. Streamsy
 * does not write it but keeps it on decode. Unknown headers, such as the `from` that 0.18
 * accepted, are dropped on decode.
 */
const headers = {
  offset: Schema.optionalKey(Schema.String),
  txid: Schema.optionalKey(Schema.String),
  timestamp: Schema.optionalKey(Schema.String),
};

/**
 * A change key. Encoding rejects an empty key, which Durable State clients cannot address, so
 * an append of such a change fails with `EncodeFault`. Decoding accepts any string.
 */
const changeKey = (type: string) =>
  Schema.String.pipe(
    Schema.decodeTo(Schema.String, {
      decode: SchemaGetter.passthrough(),
      encode: SchemaGetter.checkEffect((key: string) =>
        Effect.succeed(
          key.length > 0 ||
            `Invalid state key for type "${type}": must not be null, undefined, or empty`,
        ),
      ),
    }),
  );

export const wireChangeCodec = <Type extends string, A, I, RD, RE>(
  type: Schema.Codec<Type>,
  value: Schema.Codec<A, I, RD, RE>,
  name = "*",
) =>
  Schema.Union([
    Schema.Struct({
      type,
      key: changeKey(name),
      value,
      headers: Schema.Struct({ operation: upsertOperation, ...headers }),
    }),
    Schema.Struct({
      type,
      key: changeKey(name),
      old_value: Schema.optionalKey(value),
      headers: Schema.Struct({ operation: Schema.Literal("delete"), ...headers }),
    }),
  ]);

export const wireControlCodec = Schema.Struct({
  headers: Schema.Struct({
    control: Schema.Literals(["snapshot-start", "snapshot-end", "reset"]),
    offset: Schema.optionalKey(Schema.String),
  }),
});

export const rawChange = wireChangeCodec(Schema.String, Schema.Unknown);

/** Decode the State envelope while keeping row values in their wire form. */
export const decodeStateWire = Schema.decodeEffect(
  Schema.fromJsonString(Schema.Union([wireControlCodec, rawChange])),
);
