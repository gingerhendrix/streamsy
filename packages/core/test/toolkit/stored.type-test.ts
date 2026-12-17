import { Context, Effect, Schema, Stream } from "effect";
import { EncodeFault, InvalidTrimRequest, Offset, Streamsy } from "../../src/index.ts";

type Equal<A, B> = [A] extends [B] ? ([B] extends [A] ? true : false) : false;

class Facts extends Streamsy.json<Facts>()("StoredTypes/Facts", "facts", {
  schema: Schema.Struct({ n: Schema.Finite }),
}) {}

class Blobs extends Streamsy.bytes<Blobs>()("StoredTypes/Blobs", "blobs") {}

class Rows extends Streamsy.state<Rows>()("StoredTypes/Rows", "rows", {
  collections: { row: { schema: Schema.Struct({ id: Schema.String }), key: "id" } },
}) {}

class Limit extends Context.Service<Limit, number>()("StoredTypes/Limit") {}

declare const facts: Effect.Success<typeof Facts>["singleton"];

declare const blobs: Effect.Success<typeof Blobs>["singleton"];

declare const rows: Effect.Success<typeof Rows>["singleton"];

const through = Offset.make("a");

// The error and the requirements of `replace` are those of the call.
const compacted = facts.compact({
  through,
  replace: Stream.filterEffect(({ item }) =>
    Effect.flatMap(Limit, (limit) =>
      limit === 0 ? Effect.fail("no" as const) : Effect.succeed(item.n > limit),
    ),
  ),
});

export const services: Equal<Effect.Services<typeof compacted>, Limit> = true;

export const replaceError: "no" extends Effect.Error<typeof compacted> ? true : false = true;

export const trimErrors: InvalidTrimRequest | EncodeFault extends Effect.Error<typeof compacted>
  ? true
  : false = true;

// Both the stored messages and new ones can come back.
export const mixed = facts.compact({
  through,
  replace: (messages) => Stream.concat(messages, Stream.make({ item: { n: 1 } })),
});

export const bytes = blobs.compact({
  through,
  replace: (messages) => Stream.map(messages, ({ item }) => ({ item: item.slice(1) })),
});

export const trimmed = [facts.trim({ through }), blobs.trim({ through })];

const wrong = () => Stream.make({ item: { n: "1" } });

// @ts-expect-error a new item must have the type of the stream
export const wrongItem = facts.compact({ through, replace: wrong });

// @ts-expect-error a custom compact needs `replace`: without it, use `trim`
export const noReplace: typeof compacted = facts.compact({ through });

// @ts-expect-error a State stream has no `trim`, which can lose rows
export const stateTrim = rows.trim;

export const stateReplace = rows.compact({
  through,
  // @ts-expect-error the compact of a State stream takes no `replace`
  replace: () => Stream.empty,
});

// @ts-expect-error only Streamsy makes a `Stored`
export const forged = new Streamsy.Stored({ n: 1 }, through);
