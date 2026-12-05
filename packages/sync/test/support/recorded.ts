import type { Frontier } from "@streamsy/core";
import { Array, Deferred, Option, Predicate, Record } from "effect";
import { Sync } from "../../src/index.ts";
import type { CollectionTx } from "../../src/mutation.ts";
import type { Row } from "../../src/table.ts";
import { Workspaces, type EventChange } from "./schema.ts";
import { IssueRejected } from "./server.ts";

export type Change = EventChange;

export const Optimistic = {
  upsert: (type: string, value: Row): Change => ({ op: "upsert", type, value }),
  update: (type: string, key: string, patch: Row): Change => ({ op: "update", type, key, patch }),
  delete: (type: string, key: string): Change => ({ op: "delete", type, key }),
};

/** The source tests replay pre-recorded edits and simulate a gated server answer. */
export const Recorded: Sync.Mutation<
  {
    readonly workspaceId: string;
    readonly changes: ReadonlyArray<Change>;
    readonly control: Deferred.Deferred<Frontier.Token, IssueRejected>;
  },
  IssueRejected
> = {
  name: "recorded",
  error: IssueRejected,
  optimistic: (tx, { workspaceId, changes }) => {
    const collections = tx.at(Workspaces, { workspaceId });

    for (const change of changes) {
      const type = Option.getOrThrow(
        Array.findFirst(Record.keys(collections), (name) => name === change.type),
      );

      // SAFETY: The test server and source fixtures send rows for the named State collection.
      // oxlint-disable-next-line typescript/no-unsafe-type-assertion -- This adapter replays dynamically named changes.
      const table = collections[type] as (typeof collections)[typeof type] & CollectionTx<Row>;

      if (change.op === "upsert") {
        if (!Predicate.isString(change.value.id)) throw new Error("Expected a recorded row key");
        table.upsert(change.value);
      } else if (change.op === "update") table.update(change.key, change.patch);
      else table.delete(change.key);
    }
  },
  send: ({ control }) => Deferred.await(control),
};
