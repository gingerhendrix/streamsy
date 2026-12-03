import { Streamsy } from "@streamsy/core";
import { expect, it } from "@effect/vitest";
import { Effect, Schema } from "effect";
import { View, ViewDataFault, type LocalInputChange } from "../../src/index.ts";

const Item = Schema.Struct({
  id: Schema.String,
  total: Schema.Finite,
  note: Schema.optionalKey(Schema.String),
});

class Ledger extends Streamsy.state<Ledger>()("ViewsTest/DataReasons", "data-reasons", {
  collections: { item: { schema: Item, key: "id" } },
}) {}

const items = View.from(Ledger, "item");

const put = (value: typeof Item.Type): Extract<LocalInputChange, { readonly kind: "upsert" }> => ({
  state: Ledger.key,
  collection: "item",
  kind: "upsert",
  key: value.id,
  value,
});

// NaN is a number to the types and not JSON to the runtime check.
const notJson = View.fn("data-reasons/not-json", 1, (total: number) =>
  total > 0 ? Number.NaN : total,
);

const local = View.local({
  id: "data-reasons",
  views: {
    doubled: items.select((item) => ({ id: item.id, total: item.total.add(item.total) })),
    noted: items.select((item) => ({ id: item.id, note: item.note.unwrap() })),
    checked: items.select((item) => ({ id: item.id, total: notJson(item.total) })),
  },
});

const fail = (value: typeof Item.Type) =>
  Effect.scoped(
    Effect.gen(function* () {
      const host = yield* View.localHost;

      return yield* local.open(host, { seed: [put(value)] }).pipe(Effect.flip);
    }),
  );

it.effect("each data reason names the view, operator and key, and has no output", () =>
  Effect.gen(function* () {
    const overflow = yield* fail({ id: "big", total: Number.MAX_VALUE, note: "n" });

    if (!Schema.is(ViewDataFault)(overflow)) throw new Error("Expected a ViewDataFault");
    expect(overflow).toMatchObject({
      view: "doubled",
      operator: "project/0",
      key: "big",
      reason: { _tag: "NumericOverflow", message: "add produced a non-finite number" },
    });
    expect(overflow).not.toHaveProperty("output");
    expect(overflow.message).toBe(
      'doubled project/0 at key "big": add produced a non-finite number',
    );
    expect(overflow.cause).toBe(overflow.reason);

    expect(yield* fail({ id: "plain", total: -1 })).toMatchObject({
      view: "noted",
      operator: "project/0",
      key: "plain",
      reason: { _tag: "AbsentValue", message: "cannot unwrap an absent value" },
    });

    expect(yield* fail({ id: "nan", total: 1, note: "n" })).toMatchObject({
      view: "checked",
      operator: "project/0",
      key: "nan",
      reason: { _tag: "TypeMismatch", message: "View.fn must return JSON or undefined" },
    });
  }),
);

it.effect("a caller recovers one reason with catchReason", () =>
  Effect.gen(function* () {
    const recovered = yield* Effect.scoped(
      Effect.gen(function* () {
        const host = yield* View.localHost;

        return yield* local
          .open(host, { seed: [put({ id: "big", total: Number.MAX_VALUE, note: "n" })] })
          .pipe(
            Effect.as("opened"),
            Effect.catchTag("ViewClosed", Effect.die),
            Effect.catchReason("ViewDataFault", "NumericOverflow", (reason) =>
              Effect.succeed(reason.message),
            ),
          );
      }),
    );

    expect(recovered).toBe("add produced a non-finite number");
  }),
);
