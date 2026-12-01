/** `tx.at(state)` without params for a singleton State stream, and with params otherwise. */
import { Streamsy } from "@streamsy/core";
import { Effect, Schema } from "effect";
import { Sync } from "../src/index.ts";

const Item = Schema.Struct({ id: Schema.String, total: Schema.Finite });

class Inbox extends Streamsy.state<Inbox>()("SingletonSync/Inbox", "inbox", {
  collections: { item: { schema: Item, key: "id" } },
}) {}

class Legacy extends Streamsy.state<Legacy>()("SingletonSync/Legacy", "legacy", {
  params: {},
  collections: { item: { schema: Item, key: "id" } },
}) {}

class Board extends Streamsy.state<Board>()("SingletonSync/Board", "boards/:board", {
  params: { board: Schema.String },
  collections: { item: { schema: Item, key: "id" } },
}) {}

export const add = Sync.mutation({
  name: "add",
  args: { id: Schema.String },
  error: Schema.Never,
  optimistic: (tx, { id }) => {
    // A singleton State stream takes no params.
    tx.at(Inbox).item.upsert({ id, total: 1 });
    // `{}` stays legal.
    tx.at(Inbox, {}).item.upsert({ id, total: 2 });
    tx.at(Legacy).item.upsert({ id, total: 3 });
    // A State stream with params needs them.
    tx.at(Board, { board: "b1" }).item.upsert({ id, total: 4 });
    // @ts-expect-error a State stream with params needs its params
    tx.at(Board);
    // @ts-expect-error the params of a State stream must match its codecs
    tx.at(Board, {});
  },
  send: () => Effect.void,
});
