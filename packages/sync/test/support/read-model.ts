// Bench only: the test-11 server with a switchable read model and timing probes.
//
// Every model runs on the same host: Bun SQLite in memory, as startServer uses, with the
// Views operator state in the same database (on the storage owner), and the table model's
// StateTable rows there too (on the storage owner).
//
// "projection": Events -> checkpointProjection (Projection.mapAccumBatch, frontier: true,
// every row in checkpoint state) -> Workspaces. The sync tests' fixture before the table.
//
// "table": Events -> workspaceProjection (Projection.mapAccumBatch, frontier: true, null
// state, rows read from a StateTable over Workspaces and a wip table) -> Workspaces, as
// startServer does.
//
// "circuit": Events -> Projection.emit (no transaction, frontier: true, no state) -> Rows
// -> View.circuit (frontier: true) -> Workspaces. View.circuit needs a generation-addressed
// output, and Workspaces ("workspace/:workspaceId") has no generation parameter. So the
// circuit writes CircuitWorkspaces ("workspace/:generation") with the generation set to the
// numeric workspace id: both classes address the same stream id, and the client engine reads
// it through Workspaces unchanged. The bench therefore uses numeric workspace ids.
import { Array, Context, Effect, Layer, Predicate, Schema, type Scope, Stream } from "effect";
import { DurableState, Streamsy, Frontier, StorageOwner } from "@streamsy/core";
import { decorateOwner, ownerParts } from "@streamsy/core/internal";
import { CheckpointStore, Projection } from "@streamsy/projection";
import { BunStorage } from "@streamsy/storage/bun";
import { View } from "@streamsy/views";
import { Sync } from "../../src/index.ts";
import { checkpointProjection } from "./checkpoint-projection.ts";
import { migrateReadModel, projectionStats, workspaceProjection } from "./projection.ts";
import {
  Comment,
  type EventChange,
  Events,
  Issue,
  Project,
  type WorkspaceEvent,
  Workspaces,
} from "./schema.ts";

export type ReadModel = "projection" | "circuit" | "table";

type Entry = DurableState.Entry<typeof Workspaces.collections>;

/** The emit stage's output: the rows as events state them, plus the Events frontier. */
export class Rows extends Streamsy.state<Rows>()("SyncBench/Rows", "bench-rows/:workspaceId", {
  params: { workspaceId: Schema.String },
  collections: {
    project: { schema: Project, key: "id" },
    issue: { schema: Issue, key: "id" },
    comment: { schema: Comment, key: "id" },
    reflected: Frontier.collection,
  },
}) {}

/** Workspaces with a generation parameter, at the same stream id as Workspaces for a numeric id. */
export class CircuitWorkspaces extends Streamsy.state<CircuitWorkspaces>()(
  "SyncBench/CircuitWorkspaces",
  "workspace/:generation",
  {
    params: { generation: Schema.FiniteFromString },
    collections: Workspaces.collections,
  },
) {}

type RowEntry = DurableState.Entry<typeof Rows.collections>;

/** Stateless: upserts and deletes pass through. A stateless stage cannot merge an update patch or check the WIP limit. */
const rowsEmit = Projection.emit({
  id: "bench-rows",
  params: Rows.paramCodecs,
  inputs: { events: Events },
  outputs: { rows: Rows },
  frontier: true,
  emit: ({ item }) => {
    const t0 = performance.now();
    const out: RowEntry[] = [];

    for (const change of item.changes) {
      if (change.op === "update")
        throw new Error("bench circuit read model: update is unsupported");

      const entry =
        change.op === "delete"
          ? DurableState.remove(change.type, change.key)
          : DurableState.upsert(change.type, change.value);

      // SAFETY: the bench sends rows for the declared State collections.
      // oxlint-disable-next-line typescript/no-unsafe-type-assertion -- A dynamic fixture dispatches against the State declarations.
      out.push(entry as RowEntry);
    }

    probe.emitMs += performance.now() - t0;
    probe.emitUnits++;

    return { rows: out };
  },
});

const workspaceCircuit = (generation: number) =>
  View.circuit({
    id: "bench-workspace-circuit",
    params: Rows.paramCodecs,
    generation,
    output: Projection.perGeneration(CircuitWorkspaces, "generation"),
    frontier: true,
    views: {
      project: View.from(Rows, "project"),
      issue: View.from(Rows, "issue"),
      comment: View.from(Rows, "comment"),
    },
  });

interface Span {
  readonly start: number;
  readonly end: number;
}

interface Probe {
  emitMs: number;
  emitUnits: number;
  /** The final writer's appends to the Workspaces stream. */
  readonly appends: Span[];
  /** The emit stage's appends to Rows (circuit model). */
  readonly rowsAppends: Span[];
  /** Each Progress a follower emits, after its unit commits. */
  readonly units: Array<{ readonly at: number }>;
  /** Owner record reads and writes (projection checkpoints), with the encoded length. */
  readonly records: Array<Span & { readonly op: "read" | "write"; readonly bytes: number }>;
  /** Outer owner transactions. */
  readonly transactions: Span[];
}

/** Wall-clock marks for the read-model bench, and running totals. */
export const probe: Probe = {
  emitMs: 0,
  emitUnits: 0,
  appends: [],
  rowsAppends: [],
  units: [],
  records: [],
  transactions: [],
};

export const resetProbe = () => {
  probe.appends.length = 0;
  probe.rowsAppends.length = 0;
  probe.units.length = 0;
  probe.records.length = 0;
  probe.transactions.length = 0;
};

const mark = <A, E, R>(
  effect: Effect.Effect<A, E, R>,
  push: (start: number, end: number, a: A) => void,
) =>
  Effect.suspend(() => {
    const start = performance.now();

    return Effect.tap(effect, (a) => Effect.sync(() => push(start, performance.now(), a)));
  });

/** The owner with timing marks on its records and on outer transactions. Keeps its id. */
const timedOwner = Layer.effect(
  StorageOwner,
  Effect.map(Effect.service(StorageOwner), (owner) => {
    const { records } = ownerParts(owner);
    let depth = 0;

    return decorateOwner(owner, {
      records: {
        ...records,
        read: (key: string) =>
          mark(records.read(key), (start, end, value) =>
            probe.records.push({
              op: "read",
              start,
              end,
              bytes: value._tag === "Some" ? value.value.length : 0,
            }),
          ),
        write: (key: string, encoded: string) =>
          mark(records.write(key, encoded), (start, end) =>
            probe.records.push({ op: "write", start, end, bytes: encoded.length }),
          ),
      },
      withTransaction: <A, E, R>(body: Effect.Effect<A, E, R>) =>
        Effect.suspend(() => {
          const outer = depth === 0;
          const start = performance.now();
          depth++;

          return owner.withTransaction(body).pipe(
            Effect.ensuring(
              Effect.sync(() => {
                depth--;

                if (outer) probe.transactions.push({ start, end: performance.now() });
              }),
            ),
          );
        }),
    });
  }),
);

/** A State entry as an event change, as server.ts does. */
const changeOf = (entry: Entry): EventChange => {
  if (Predicate.isTagged(entry, "Delete"))
    return { op: "delete", type: entry.type, key: String(entry.key) } as const;

  if (Predicate.isTagged(entry, "Upsert"))
    return { op: "upsert", type: entry.type, value: entry.value } as const;

  throw new Error("Controls must be appended directly to State");
};

type Wire = Streamsy.Any["Service"]["wire"];

/** Wrap a stream service so its appends record wall-clock marks. */
const timedAppend = <S extends { readonly wire: Wire }>(service: S, marks: Span[]): S => ({
  ...service,
  wire: {
    ...service.wire,
    append: (...args: Parameters<Wire["append"]>) =>
      mark(service.wire.append(...args), (start, end) => marks.push({ start, end })),
  },
});

/**
 * The Workspaces service under the CircuitWorkspaces tag. The circuit appends through the
 * service's owner and wire, which address streams by id; both classes share collections and
 * content type, and the bench picks ids so both routes name the same stream.
 */
const aliasService = (service: (typeof Workspaces)["Service"]) => {
  const alias: object = service;

  // SAFETY: owner and wire are route-independent; the circuit never calls the route-typed methods with Workspaces params.
  // oxlint-disable-next-line typescript/no-unsafe-type-assertion -- Alias one stream service under a second tag.
  return alias as (typeof CircuitWorkspaces)["Service"];
};

/**
 * Give the circuit's output the `Owned` marker of a local stream. Its service is the Workspaces
 * service of the host, so it is on the host's owner; a hand-provided alias carries no marker.
 */
const ownedAlias = <A, E, R>(stream: Stream.Stream<A, E, R>) =>
  // SAFETY: the marker has no runtime value, and the alias is the local Workspaces service.
  // oxlint-disable-next-line typescript/no-unsafe-type-assertion, effecttsgo/unsafe-effect-type-assertion -- The marker is phantom; see SAFETY.
  stream as Stream.Stream<A, E, Exclude<R, Streamsy.Owned<CircuitWorkspaces>>>;

export const startReadModelServer = Effect.fn("SyncBench.startServer")(function* (
  scope: Scope.Scope,
  model: ReadModel,
) {
  // CircuitWorkspaces overlaps Workspaces' template, so a group rejects both. Its service is the
  // Workspaces service: same owner and wire, and the wire addresses streams by id.
  const group = Streamsy.group(Workspaces, Events, Rows);

  const migrations = Layer.effectDiscard(
    Effect.gen(function* () {
      yield* migrateReadModel;
      yield* View.migrate;
    }),
  );

  const context = yield* Layer.buildWithScope(
    CheckpointStore.layer.pipe(
      Layer.provideMerge(timedOwner),
      Layer.provideMerge(migrations),
      Layer.provideMerge(
        BunStorage.layer(group, { client: { filename: ":memory:" }, longPollTimeoutMs: 30_000 }),
      ),
    ),
    scope,
  );

  const workspaces = Context.get(context, Workspaces);
  const events = Context.get(context, Events);
  const rows = Context.get(context, Rows);
  const circuitOut: (typeof CircuitWorkspaces)["Service"] = aliasService(workspaces);
  const boundary = Context.get(context, StorageOwner);

  const run = <A, E, R>(stream: Stream.Stream<A, E, R>) =>
    stream.pipe(
      Stream.tap(() => Effect.sync(() => probe.units.push({ at: performance.now() }))),
      Stream.runDrain,
      Effect.tapCause((cause) => Effect.logError("read model failed", cause)),
      Effect.provideContext(context),
      Effect.forkIn(scope),
    );

  const create = (workspaceId: string) =>
    Effect.gen(function* () {
      yield* events.at({ workspaceId }).create();

      if (model === "projection") {
        yield* workspaces.at({ workspaceId }).create();
        yield* run(
          Projection.follow(checkpointProjection.at({ workspaceId })).pipe(
            Stream.provideService(Workspaces, timedAppend(workspaces, probe.appends)),
          ),
        );

        return;
      }

      if (model === "table") {
        yield* workspaces.at({ workspaceId }).create();
        yield* run(
          Projection.follow(workspaceProjection.at({ workspaceId })).pipe(
            Stream.provideService(Workspaces, timedAppend(workspaces, probe.appends)),
          ),
        );

        return;
      }

      const generation = Number(workspaceId);

      if (!Number.isInteger(generation)) throw new Error("circuit read model needs a numeric id");
      yield* rows.at({ workspaceId }).create();
      yield* run(
        Projection.follow(rowsEmit.at({ workspaceId })).pipe(
          Stream.provideService(Rows, timedAppend(rows, probe.rowsAppends)),
        ),
      );
      // The circuit creates its generation output (the Workspaces stream) in its first unit.
      yield* run(
        ownedAlias(
          Projection.follow(workspaceCircuit(generation).at({ workspaceId })).pipe(
            Stream.provideService(CircuitWorkspaces, timedAppend(circuitOut, probe.appends)),
          ),
        ),
      );
    }).pipe(Effect.orDie);

  const write = (workspaceId: string, event: WorkspaceEvent) =>
    events
      .at({ workspaceId })
      .append([event])
      .pipe(
        Effect.map((appended) => ({
          token: Sync.token(Events.address({ workspaceId }), appended),
        })),
        Effect.orDie,
      );

  const append = (workspaceId: string, entries: Array.NonEmptyReadonlyArray<Entry>) =>
    write(workspaceId, {
      txid: Predicate.hasProperty(entries[0].headers, "txid")
        ? String(entries[0].headers.txid)
        : "",
      changes: Array.map(entries, changeOf),
    });

  /** An empty outer transaction on the owner. */
  const emptyTransaction = Effect.gen(function* () {
    const t0 = performance.now();
    yield* boundary.withTransaction(Effect.void);

    return performance.now() - t0;
  });

  return { workspaces, events, create, write, append, emptyTransaction, context };
});

export { projectionStats };
