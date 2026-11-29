import { Array, Context, Effect, Layer, Predicate, Schema, type Scope, Stream } from "effect";
import { HttpServer } from "effect/http";
import { DurableState, Http, Streamsy } from "@streamsy/core";
import { CheckpointStore, Projection, StateTableBackend, Transaction } from "@streamsy/projection";
import { Serve } from "@streamsy/serve";
import { listener } from "@streamsy/serve/bun";
import { BunStorage } from "@streamsy/storage/bun";
import { migrateReadModel, WIP_LIMIT, workspaceProjection } from "./projection.ts";
import { type EventChange, Events, type WorkspaceEvent, Workspaces } from "./schema.ts";

export { WIP_LIMIT };

const group = Streamsy.group(Workspaces, Events);

/** The server refused a write. The demo server answers 4xx with `{ error }`; this is that refusal. */
export class IssueRejected extends Schema.TaggedError<
  IssueRejected,
  { readonly brand: unique symbol }
>()("IssueRejected", {
  reason: Schema.String,
}) {}

import { Sync } from "../../src/index.ts";

export interface Written {
  readonly token: Sync.Token;
}

type Entry = DurableState.Entry<typeof Workspaces.collections>;

/** A State entry as an event change: the tests and seeds still speak in State entries. */
const changeOf = (entry: Entry): EventChange => {
  if (Predicate.isTagged(entry, "Delete"))
    return { op: "delete", type: entry.type, key: String(entry.key) };

  if (Predicate.isTagged(entry, "Upsert"))
    return { op: "upsert", type: entry.type, value: entry.value };

  throw new Error("Controls must be appended directly to State");
};

export const startServer = Effect.fn("Spike.startServer")(function* (scope: Scope.Scope) {
  // A private in-memory SQLite database per server: the projection's StateTable and wip table need SQLite.
  const storage = Layer.merge(
    Layer.effectDiscard(migrateReadModel),
    StateTableBackend.layerSql,
  ).pipe(
    Layer.provideMerge(
      BunStorage.layer(group, { client: { filename: ":memory:" }, longPollTimeoutMs: 30_000 }),
    ),
  );

  const context = yield* Layer.buildWithScope(
    Serve.layer(Http.routes(Streamsy.group(Workspaces), { prefix: "/streams", access: "full" }), {
      disableLogger: true,
      disableListenLog: true,
    }).pipe(
      Layer.provideMerge(Layer.mergeAll(CheckpointStore.layer, Transaction.layer)),
      Layer.provideMerge(storage),
      Layer.provideMerge(listener({ port: 0 })),
    ),
    scope,
  );

  const base = HttpServer.formatAddress(Context.get(context, HttpServer.HttpServer).address);
  const workspaces = Context.get(context, Workspaces);
  const events = Context.get(context, Events);

  /** Create the workspace's event and State streams and start its projection. */
  const create = (workspaceId: string) =>
    Effect.gen(function* () {
      yield* events.create({ workspaceId });
      yield* workspaces.create({ workspaceId });
      yield* Projection.follow(workspaceProjection.at({ workspaceId })).pipe(
        Stream.runDrain,
        Effect.tapCause((cause) => Effect.logError("projection failed", cause)),
        Effect.provideContext(context),
        Effect.forkIn(scope),
      );
    }).pipe(Effect.orDie);

  /** Append one event. Returns its token: the event stream and the offset after the event. */
  const write = (workspaceId: string, event: WorkspaceEvent) =>
    events.append({ workspaceId }, [event]).pipe(
      Effect.map((appended): Written => ({
        token: Sync.token(Events.at({ workspaceId }), appended),
      })),
      Effect.orDie,
    );

  /** State entries as one event, with the txid of the first entry. */
  const append = (workspaceId: string, entries: Array.NonEmptyReadonlyArray<Entry>) =>
    write(workspaceId, {
      txid: Predicate.hasProperty(entries[0].headers, "txid")
        ? String(entries[0].headers.txid)
        : "",
      changes: Array.map(entries, changeOf),
    });

  /** The token for "nothing to append": the event stream's tail. */
  const tail = (workspaceId: string) =>
    events.head({ workspaceId }).pipe(
      Effect.map((h): Sync.Token => ({
        stream: Events.at({ workspaceId }).id,
        offset: h.nextOffset,
      })),
      Effect.orDie,
    );

  return { baseUrl: `${base}/streams`, workspaces, events, create, write, append, tail };
});
