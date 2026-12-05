/** Compile-time contract for Durable State collections. */
import { Array, Schema } from "effect";
import * as DurableState from "../../src/toolkit/durable-state.ts";
import * as StreamAddress from "../../src/toolkit/address.ts";
import { Offset, Streamsy, Frontier } from "../../src/index.ts";

const Entry = Schema.Struct({
  id: Schema.String,
  metadata: Schema.Struct({ source: Schema.String }),
});

const Note = Schema.Struct({ noteId: Schema.Finite, text: Schema.String });

const workspace = StreamAddress.state("entries", {
  collections: {
    entry: { schema: Entry, key: "id" },
    note: { schema: Note, key: "noteId" },
  },
});

DurableState.changes(
  workspace,
  [
    DurableState.upsert("entry", { id: "a", metadata: { source: "s" } }),
    DurableState.remove("note", 1, { oldValue: { noteId: 1, text: "t" } }),
    DurableState.remove("entry", "a"),
  ],
  { txid: "0" },
);

DurableState.changes(workspace, [DurableState.upsert("note", { noteId: 2, text: "u" })]);

const change: DurableState.Change<typeof workspace.collections> = DurableState.remove("note", 1);

export const tag: "Upsert" | "Delete" = change._tag;

// @ts-expect-error the old value must match the named collection's schema
DurableState.changes(workspace, [DurableState.remove("note", 1, { oldValue: { id: "a" } })]);

// @ts-expect-error the collection name is required
DurableState.upsert({ noteId: 1, text: "t" });

// @ts-expect-error state keys must decode to strings or numbers
StreamAddress.state("entries", { collections: { entry: { schema: Entry, key: "metadata" } } });

// @ts-expect-error the key must be a field of the same collection's value
StreamAddress.state("entries", { collections: { note: { schema: Note, key: "id" } } });

// @ts-expect-error the change type must be a declared collection
DurableState.changes(workspace, [DurableState.upsert("comment", { id: "c" })], { txid: "0" });

const noteWithoutFields = DurableState.upsert("note", { id: "a" });

// @ts-expect-error the value must match the named collection's schema
DurableState.changes(workspace, [noteWithoutFields], { txid: "0" });

DurableState.changes(workspace, [DurableState.upsert("note", { noteId: 1, text: "t" })], {
  // @ts-expect-error `changes` takes a `txid`. It writes no `offset` header.
  offset: "0",
});

DurableState.changes(workspace, [DurableState.upsert("note", { noteId: 1, text: "t" })], {
  // @ts-expect-error `position` became `txid`.
  position: "0",
});

// @ts-expect-error a change has no `from` header.
DurableState.upsert("note", { noteId: 1, text: "t" }, { headers: { from: "source" } });

// State addresses carry changes and controls.
type Item = Schema.Schema.Type<typeof workspace.codec>;

type Same<A, B> = [A] extends [B] ? ([B] extends [A] ? true : false) : false;

type Assert<T extends true> = T;

class Report extends Streamsy.state<Report>()("Frontier/Report", "report", {
  collections: { reflected: { ...Frontier.collection } },
}) {}

export type FrontierChecks = [
  Assert<Same<typeof Report.collections.reflected.key, "stream">>,
  Assert<
    Same<
      DurableState.CollectionsChange<typeof Report.collections>,
      DurableState.ChangeEvent<Frontier.Row, "reflected">
    >
  >,
];

export type ItemChecks = [
  Assert<Same<Item, DurableState.CollectionsEvent<typeof workspace.collections>>>,
  Assert<
    Same<Item, DurableState.CollectionsChange<typeof workspace.collections> | DurableState.Control>
  >,
  Assert<Same<Extract<Item, DurableState.Control>, DurableState.Control>>,
];

export const describe = (item: Item): string => {
  if (DurableState.isControl(item)) {
    const control: DurableState.ControlName = item.headers.control;

    // @ts-expect-error a control has no collection type
    const missing: unknown = item.type;

    return `${control}:${String(missing)}`;
  }

  const type: "entry" | "note" = item.type;
  const key: string = item.key;
  const operation: "upsert" | "delete" = item.headers.operation;

  return `${type}:${key}:${operation}`;
};

export const changesOnly = (items: ReadonlyArray<Item>) => {
  const changes = Array.filter(items, DurableState.isChange);
  const first: "entry" | "note" | undefined = changes[0]?.type;

  return first;
};

declare const item: Item;

// @ts-expect-error a change needs its `type` narrowed away from controls first
export const unnarrowed = item.key;

const mixed: ReadonlyArray<DurableState.CollectionsEvent<typeof workspace.collections>> =
  DurableState.changes(
    workspace,
    [
      DurableState.reset(),
      DurableState.upsert("note", { noteId: 3, text: "v" }),
      DurableState.snapshotStart({ offset: Offset.make("0") }),
      DurableState.snapshotEnd(),
    ],
    { txid: "0" },
  );

export const entries: ReadonlyArray<DurableState.Entry<typeof workspace.collections>> = [
  DurableState.reset(),
  DurableState.remove("entry", "a"),
];

export { mixed };

// @ts-expect-error a control name must be one of the three protocol controls
export const truncate: DurableState.Control = { headers: { control: "truncate" } };
