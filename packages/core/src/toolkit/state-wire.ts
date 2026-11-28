import { Schema } from "effect";

const upsertOperation = Schema.Union([
  Schema.Literal("upsert"),
  Schema.Literal("insert").transform("upsert"),
  Schema.Literal("update").transform("upsert"),
]);

const headers = {
  offset: Schema.optionalKey(Schema.String),
  txid: Schema.optionalKey(Schema.String),
  timestamp: Schema.optionalKey(Schema.String),
  from: Schema.optionalKey(Schema.String),
};

export const changeCodec = <Type extends string, A, I, RD, RE>(
  type: Schema.Codec<Type>,
  value: Schema.Codec<A, I, RD, RE>,
) =>
  Schema.Union([
    Schema.Struct({
      type,
      key: Schema.String,
      value,
      headers: Schema.Struct({ operation: upsertOperation, ...headers }),
    }),
    Schema.Struct({
      type,
      key: Schema.String,
      old_value: Schema.optionalKey(value),
      headers: Schema.Struct({ operation: Schema.Literal("delete"), ...headers }),
    }),
  ]);

export const controlCodec = Schema.Struct({
  headers: Schema.Struct({
    control: Schema.Literals(["snapshot-start", "snapshot-end", "reset"]),
    offset: Schema.optionalKey(Schema.String),
  }),
});

export const rawChange = changeCodec(Schema.String, Schema.Unknown);

/** Decode the State envelope while keeping row values in their wire form. */
export const decodeStateWire = Schema.decodeEffect(
  Schema.fromJsonString(Schema.Union([controlCodec, rawChange])),
);
