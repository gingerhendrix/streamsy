/* oxlint-disable effecttsgo/strict-effect-provide -- Each test provides its own memory host and test feed. */
import { expect, it } from "@effect/vitest";
import {
  DecodeFault,
  DurableState,
  MemoryStorage,
  StreamAddress,
  Streamsy,
  Frontier,
} from "@streamsy/core";
import { Protocol, Streams, StreamsReader } from "@streamsy/core/protocol";
import { CheckpointStore, Projection } from "@streamsy/projection";
import { Array, Effect, Fiber, Layer, Queue, Schema } from "effect";
import { resolve } from "../src/options.ts";
import { outputLayer, Slots } from "../src/output.ts";
import type { Message } from "../src/replication.ts";
import { pass, type StatusSink } from "../src/run.ts";
import { adminFixture, snapshotFixture, TestFeed, testFeedLayer } from "./support/feed.ts";
import { begin, commit, labels, options, projects, relation, Row } from "./support/fixtures.ts";

/** The connector's declaration: two tables and a frontier collection. */
class SourceDb extends Streamsy.state<SourceDb>()("PostgresCdcTest/ReadersDb", "pg/readers", {
  collections: {
    projects: { schema: Row, key: "id" },
    labels: { schema: Row, key: "id" },
    progress: Frontier.collection,
  },
}) {}

/** A reader's declaration of the same stream: one table, no `labels`, no frontier collection. */
class ProjectsOnly extends Streamsy.state<ProjectsOnly>()(
  "PostgresCdcTest/ProjectsOnly",
  "pg/readers",
  { collections: { projects: { schema: Row, key: "id" } } },
) {}

/** A projection output that mirrors `projects` and publishes frontier rows. */
class Mirror extends Streamsy.state<Mirror>()("PostgresCdcTest/Mirror", "pg/readers-mirror", {
  collections: { project: { schema: Row, key: "id" }, reflected: Frontier.collection },
}) {}

const source = "app-db";

const resolved = resolve({ ...options, output: SourceDb.address(), source });

const storage = MemoryStorage.layerProtocol();

/** The connector host and the reader host share one memory store, each with its own group. */
const host = Layer.unwrap(
  Effect.gen(function* () {
    return outputLayer(resolved, (yield* SourceDb).singleton, yield* Slots);
  }),
).pipe(
  Layer.provideMerge(
    Layer.mergeAll(
      CheckpointStore.layer,
      Protocol.bind(storage, Streamsy.group(SourceDb, Slots)),
      Protocol.bind(storage, Streamsy.group(ProjectsOnly, Mirror)),
    ),
  ),
  Layer.provideMerge(storage),
  Layer.provideMerge(
    Layer.mergeAll(
      testFeedLayer,
      adminFixture({ tables: [projects, labels], slot: undefined }),
      snapshotFixture([
        [projects, [{ id: 1, name: "alpha" }]],
        [labels, [{ id: 1, name: "bug" }]],
      ]),
    ),
  ),
);

const ignore: StatusSink = () => Effect.void;

const insert = (table: typeof projects, id: number, name: string): Message => ({
  tag: "insert",
  relation: relation(table),
  new: { id, name },
});

/** Snapshot both tables, then commit one insert into each, at commit end LSN 0/120. */
const replicate = Effect.scoped(
  Effect.gen(function* () {
    const feed = yield* TestFeed;
    const running = yield* pass(resolved, ignore).pipe(Effect.forkScoped);

    for (const message of [begin, insert(projects, 2, "beta"), insert(labels, 2, "docs"), commit])
      yield* feed.offer(message);

    expect(yield* Queue.take(feed.acknowledgements)).toBe("0/120");
    yield* Fiber.interrupt(running);
  }),
);

it.effect("a reader that declares a subset of the collections reads only its own rows", () =>
  Effect.gen(function* () {
    yield* replicate;

    const { items } = yield* (yield* ProjectsOnly).singleton.collect();

    expect(
      Array.map(items, (item) =>
        DurableState.isControl(item) ? item.headers.control : `${item.type}:${item.key}`,
      ),
    ).toEqual(["snapshot-start", "projects:1", "snapshot-end", "projects:2"]);
    expect(
      DurableState.materialize(DurableState.materialized(ProjectsOnly.address()), items).rows
        .projects,
    ).toEqual(
      new Map([
        ["1", { id: 1, name: "alpha" }],
        ["2", { id: 2, name: "beta" }],
      ]),
    );

    // `strict: true` restores the failure on the collections the reader does not declare.
    const strict = StreamAddress.state(ProjectsOnly.address().id, {
      collections: ProjectsOnly.collections,
      strict: true,
    });

    const failure = yield* Streams.collect(strict).pipe(
      Effect.provideService(StreamsReader, (yield* SourceDb).singleton.wire),
      Effect.flip,
    );

    expect(Schema.is(DecodeFault)(failure)).toBe(true);
  }).pipe(Effect.provide(host)),
);

it.effect("a projection with frontier: true forwards the connector's frontier row", () =>
  Effect.gen(function* () {
    yield* replicate;

    const mirror = Projection.emit({
      id: "postgres-cdc-mirror",
      inputs: { db: SourceDb },
      outputs: { mirror: Mirror },
      frontier: true,
      emit: ({ item }) =>
        DurableState.isUpsert(item) && item.type === "projects"
          ? { mirror: [DurableState.upsert("project", item.value)] }
          : {},
    }).singleton;

    yield* (yield* Mirror).singleton.create();
    yield* Projection.run(mirror);

    const { items } = yield* (yield* Mirror).singleton.collect();
    const state = DurableState.materialize(DurableState.materialized(Mirror.address()), items);

    expect(state.rows.project.size).toBe(2);
    // The connector's row, forwarded by source: the commit end LSN as 16 hex digits.
    expect(state.rows.reflected.get(source)).toEqual({
      stream: source,
      offset: "0000000000000120",
    });
    // The projection's own row for its direct input, at the input's Streamsy offset.
    expect(state.rows.reflected.get(SourceDb.address().id)).toEqual({
      stream: SourceDb.address().id,
      offset: (yield* (yield* SourceDb).singleton.head()).offset,
    });
  }).pipe(Effect.provide(host)),
);
