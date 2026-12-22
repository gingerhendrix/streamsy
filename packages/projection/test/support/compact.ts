/**
 * What a compact promises to readers, as one scenario for every host. It throws on a broken
 * promise in place of `expect`, because it also runs inside workerd.
 */
import { Array, Context, Effect, Layer, Order, Schema, Stream } from "effect";
import {
  DurableState,
  HeadMessages,
  type Offset,
  StreamId,
  StreamsyOffset,
  Streamsy,
  StorageOwner,
} from "@streamsy/core";
import { Protocol, type StreamsReader, StreamsWriter } from "@streamsy/core/protocol";
import { decorateOwner, ownerParts } from "@streamsy/core/internal";
import { type CheckpointStore, Projection, StateTable } from "@streamsy/projection";

const Row = Schema.Struct({ id: Schema.String, count: Schema.Finite });

export class Workspace extends Streamsy.state<Workspace>()("Compact/Workspace", "compact/:id", {
  params: { id: Schema.String },
  collections: { issue: { schema: Row, key: "id" }, note: { schema: Row, key: "id" } },
}) {}

const WorkspaceTable = StateTable.define(Workspace);

type Entry = DurableState.Entry<typeof Workspace.collections>;

type Event = DurableState.CollectionsEvent<typeof Workspace.collections>;

/** The streams and the row index over a host's protocol layer. */
export const withWorkspace = <E, R>(
  local: Layer.Layer<StorageOwner | CheckpointStore | StreamsReader | StreamsWriter, E, R>,
) => {
  const streams = Protocol.bind(local, Streamsy.group(Workspace)).pipe(Layer.provideMerge(local));

  return Layer.effectDiscard(StateTable.migrate).pipe(Layer.provideMerge(streams));
};

const check = <A>(what: string, actual: A, expected: NoInfer<A>) => {
  const [left, right] = [JSON.stringify(actual), JSON.stringify(expected)];

  if (left !== right) throw new Error(`${what}: expected ${right}, got ${left}`);
};

const random = (seed: number) => {
  let state = seed;

  return (below: number) => {
    state = (Math.imul(state, 1664525) + 1013904223) >>> 0;

    return Math.floor((state / 0x1_0000_0000) * below);
  };
};

const COLLECTIONS = ["issue", "note"] as const;

const randomEntry = (next: (below: number) => number): Entry => {
  const collection = next(2) === 0 ? "issue" : "note";
  const key = String(next(12));
  const kind = next(24);

  if (kind === 0) return DurableState.reset();

  if (kind <= 2) return DurableState.snapshotStart();

  if (kind <= 5) return DurableState.snapshotEnd();

  if (kind <= 10) return DurableState.remove(collection, key);

  return DurableState.upsert(collection, { id: key, count: next(10_000) });
};

/** A State reader that is independent of the code under test. */
class Model {
  offset: Offset | "-1" = "-1";
  open = false;
  #epoch = 0;
  readonly #rows = new Map<string, { readonly count: number; readonly epoch: number }>();

  apply(events: ReadonlyArray<Event>, offset: Offset): void {
    for (const event of events) {
      if ("type" in event) {
        const key = `${event.type}/${event.key}`;

        if ("value" in event) this.#rows.set(key, { count: event.value.count, epoch: this.#epoch });
        else this.#rows.delete(key);
        continue;
      }

      const { control } = event.headers;

      if (control === "reset") this.#rows.clear();

      if (control === "snapshot-start") this.#epoch += 1;

      if (control === "snapshot-end" && this.open)
        for (const [key, row] of this.#rows) if (row.epoch < this.#epoch) this.#rows.delete(key);
      this.open = control === "snapshot-start";
    }

    this.offset = offset;
  }

  rows(): ReadonlyArray<string> {
    return Array.sort(
      Array.map([...this.#rows], ([key, { count }]) => `${key}=${count}`),
      Order.String,
    );
  }
}

interface Written {
  readonly offset: Offset;
  readonly events: ReadonlyArray<Event>;
}

/** The rows that the first messages of a history give, up to `through`. */
const modelAt = (history: ReadonlyArray<Written>, through: Offset) => {
  const model = new Model();

  for (const { offset, events } of history) if (offset <= through) model.apply(events, offset);

  return model;
};

/**
 * Random histories with compacts between the appends. Fresh readers, readers that were behind
 * and started again from "-1", readers that stopped inside a snapshot, a `StateTable` and its
 * runner must all end with the rows of the full history. The host's `readLimit` must be small, so that readers do stop there.
 */
export const readersConverge = Effect.fn("Test.readersConverge")(function* (seeds: number) {
  const workspaces = yield* Workspace;
  const owner = yield* StorageOwner;

  const stats = {
    compacted: 0,
    open: 0,
    atTail: 0,
    repeated: 0,
    insideHead: 0,
    behind: 0,
    restarted: 0,
  };

  for (let seed = 1; seed <= seeds; seed++) {
    const next = random(seed * 7919);
    const params = { id: `s${seed}` };
    const stream = workspaces.at(params);
    const address = Workspace.address(params);
    const table = WorkspaceTable.at(params);
    yield* stream.create();
    const history: Array<Written> = [];
    const readers: Array<Model> = [];

    const pagesOf = (model: Model, pages: number) =>
      stream.read({ offset: model.offset }).pipe(
        Stream.take(pages),
        Stream.runForEach((batch) =>
          Effect.sync(() => {
            model.apply(batch.items, batch.offset);
          }),
        ),
      );

    // A reader below the trim point of a compact gets `OffsetGone`, and reads from "-1" again.
    // It keeps its rows, and the `snapshot-end` drops the ones that the snapshot does not hold.
    const follow = (model: Model, pages: number) =>
      pagesOf(model, pages).pipe(
        Effect.catchTag("OffsetGone", () =>
          Effect.suspend(() => {
            stats.restarted++;
            model.offset = "-1";

            return pagesOf(model, pages);
          }),
        ),
      );

    for (let round = 0; round < 4; round++) {
      const where = `seed ${seed} round ${round}`;
      const offsets: Array<Offset> = [];

      for (let i = 0, count = next(14) + 3; i < count; i++) {
        const events = DurableState.changes(address, [
          randomEntry(next),
          ...Array.makeBy(next(5) + 1, () => randomEntry(next)).slice(1),
        ]);

        // One message for each append, so that `through` can be at any message.
        for (const event of events) {
          const { offset } = yield* stream.append([event]);
          offsets.push(offset);
          history.push({ offset, events: [event] });
        }

        if (next(4) === 0) {
          const behind = new Model();
          yield* follow(behind, next(6) + 1);
          readers.push(behind);
        }

        // The table is behind when the compact runs, unless this is the last append.
        if (next(5) === 0) yield* Projection.run(table);
      }

      const tail = offsets.at(-1)!;
      const through = next(4) === 0 ? tail : offsets[next(offsets.length)]!;
      const expected = modelAt(history, through);
      const full = modelAt(history, tail);
      const result = yield* Effect.result(stream.compact({ through }));

      if (result._tag === "Failure") {
        check(
          `${where} refusal`,
          [result.failure._tag, expected.open],
          ["InvalidTrimRequest", true],
        );
        stats.open++;
      } else {
        check(`${where} open snapshot`, expected.open, false);
        stats.compacted++;

        if (through === tail) stats.atTail++;
        const stored = yield* ownerParts(owner).storage.messages(address.id, {});
        check<string | undefined>(`${where} tail`, stored.at(-1)?.offset, tail);

        // The snapshot alone holds the rows that the full history had at `through`.
        const head = new Model();

        for (const { offset, data } of stored)
          if (offset <= through)
            head.apply(
              [yield* Schema.decodeEffect(address.codec)(new TextDecoder().decode(data))],
              offset,
            );
        check(`${where} rows at through`, head.rows(), expected.rows());

        for (const again of [through, stored[0]!.offset, stored[1]!.offset]) {
          check(`${where} repeat`, yield* stream.compact({ through: again }), { removed: 0 });
          stats.repeated++;
        }

        check(
          `${where} unchanged`,
          yield* ownerParts(owner).storage.messages(address.id, {}),
          stored,
        );
      }

      const inside = new Model();
      yield* follow(inside, next(3) + 1);
      readers.push(inside);
      stats.insideHead++;

      // The runner goes on from its checkpoint, and `sync` from the table's own offset.
      if (next(2) === 0) yield* Projection.run(table);
      else yield* owner.withTransaction(table.sync());

      const rows = yield* Effect.forEach(COLLECTIONS, (collection) =>
        Effect.map(table.list(collection), (page) =>
          Array.map(page.rows, (row) => `${collection}/${row.key}=${row.value.count}`),
        ),
      );

      check<ReadonlyArray<string>>(
        `${where} table`,
        Array.sort(Array.flatten(rows), Order.String),
        full.rows(),
      );
      const fresh = new Model();
      yield* follow(fresh, Infinity);
      check(`${where} fresh reader`, fresh.rows(), full.rows());

      for (const reader of readers) {
        // Some readers stay behind over several compacts.
        if (round < 3 && next(2) === 0) continue;
        yield* follow(reader, Infinity);
        check(`${where} reader that was behind`, reader.rows(), full.rows());
        check(`${where} reader offset`, reader.offset, tail);
        stats.behind++;
      }
    }
  }

  return stats;
});

const KEYS = [
  "a",
  'q"uote',
  "back\\slash",
  "\u0001control\n",
  "\u0000nul",
  " line",
  "😀",
  "a ",
  "A",
  "é",
  "é",
  "\ud800lone",
  "x".repeat(3_000),
];

const VALUES: ReadonlyArray<Schema.Json> = [
  { z: 1, a: 'quote " and \\ backslash' },
  "nul \u0000 and control \u0007",
  "lone \udc00 surrogate",
  "emoji 👩‍👩‍👧",
  null,
  1e21,
  [1, { key: "not a key", headers: { operation: "delete" } }],
];

const text = new TextDecoder();

const body = (messages: ReadonlyArray<Schema.Json>) =>
  new TextEncoder().encode(JSON.stringify(messages));

/** Every live row of a compacted stream is the stored message of its last write, byte for byte. */
export const copiesBytes = Effect.gen(function* () {
  const stream = (yield* Workspace).at({ id: "bytes" });
  const storage = ownerParts(yield* StorageOwner).storage;
  const id = StreamId.make("compact/bytes");
  yield* stream.create();

  // Two writes of each key, in two collections. The wire takes types that are not declared.
  const messages = Array.flatMap([0, 1], (pass) =>
    Array.flatMap(KEYS, (key, index) =>
      Array.map(['ty"pe\u0000', "note"], (type) => ({
        type,
        key,
        value: VALUES[(index + pass) % VALUES.length] ?? null,
        headers: { operation: "upsert", txid: `tx-${pass}-${index}` },
      })),
    ),
  );

  const removed = { type: "note", key: "a", headers: { operation: "delete", txid: "gone" } };

  const { offset } = yield* stream.wire.append(id, {
    contentType: "application/json",
    data: body([...messages, removed]),
  });

  const before = yield* storage.messages(id, {});
  const live = Array.filter(before.slice(messages.length / 2, -1), (_, index) => index !== 1);
  check("removed", yield* stream.compact({ through: offset }), { removed: before.length });
  const after = yield* storage.messages(id, {});
  check("copied bytes", Array.map(after.slice(1, -1), hex), Array.map(live, hex));
  check(
    "controls",
    Array.map([after[0]!, after.at(-1)!], ({ data }) => text.decode(data)),
    [`{"headers":{"control":"snapshot-start"}}`, `{"headers":{"control":"snapshot-end"}}`],
  );
  check("live rows", live.length, KEYS.length * 2 - 1);

  return { copied: live.length };
});

const hex = ({ data }: { readonly data: Uint8Array }) =>
  Array.join(
    Array.map([...data], (byte) => byte.toString(16)),
    " ",
  );

/** A snapshot that opens after `through` stays in the stream, and its end still works. */
export const snapshotAfterThrough = Effect.gen(function* () {
  const stream = (yield* Workspace).at({ id: "later-snapshot" });
  yield* stream.create();

  const write = (entry: Entry) =>
    stream.append(DurableState.changes(Workspace.address({ id: "later-snapshot" }), [entry]));

  yield* write(DurableState.upsert("issue", { id: "old", count: 1 }));
  const { offset: through } = yield* write(DurableState.upsert("issue", { id: "kept", count: 1 }));
  const { offset: open } = yield* write(DurableState.snapshotStart());
  yield* write(DurableState.upsert("issue", { id: "kept", count: 2 }));
  const { offset: last } = yield* write(DurableState.snapshotEnd());

  const refused = yield* Effect.flip(stream.compact({ through: open }));
  check("open snapshot", refused._tag, "InvalidTrimRequest");
  check("compact below it", yield* stream.compact({ through }), { removed: 2 });
  const { items, offset } = yield* stream.collect();
  const model = new Model();
  model.apply(items, offset);
  check("rows", model.rows(), ["issue/kept=2"]);
  check("compact above it", yield* stream.compact({ through: last }), { removed: 7 });
});

/**
 * Another commit lands between the plan and the replace. `between` runs before each
 * `ReplacePrefix` of the compact, on the same owner but outside its transaction.
 */
const compactWith = <E>(
  id: StreamId,
  through: Offset,
  between: (attempt: number) => Effect.Effect<unknown, E>,
) =>
  Effect.gen(function* () {
    const owner = yield* StorageOwner;
    const { storage } = ownerParts(owner);
    let attempts = 0;

    const decorated = decorateOwner(owner, {
      storage: {
        ...storage,
        mutate: (mutation) =>
          mutation.operations[0]._tag === "ReplacePrefix"
            ? Effect.suspend(() => Effect.orDie(between(++attempts))).pipe(
                Effect.andThen(storage.mutate(mutation)),
              )
            : storage.mutate(mutation),
      },
    });

    const context = yield* Layer.build(
      Protocol.layer().pipe(Layer.provide(Layer.succeed(StorageOwner, decorated))),
    );

    const result = yield* Effect.result(
      Context.get(context, StreamsWriter).compact(id, { through }),
    );

    return {
      outcome: result._tag === "Success" ? result.success.removed : result.failure._tag,
      attempts,
    };
  }).pipe(Effect.scoped);

const rowsOf = (keys: number, count = 1) => Array.makeBy(keys, (key) => `issue/${key}=${count}`);

/** What a compact does when another commit changes the stream between its plan and its replace. */
export const compactRaces = Effect.gen(function* () {
  const workspaces = yield* Workspace;

  /** A stream with one row for each of `keys`, and the offset of each write. */
  const start = (name: string, keys: number, count = 1) =>
    Effect.gen(function* () {
      const params = { id: `race-${name}` };
      const stream = workspaces.at(params);
      const offsets: Array<Offset> = [];
      yield* stream.create();

      for (const key of Array.makeBy(keys, String)) {
        const events = DurableState.changes(Workspace.address(params), [
          DurableState.upsert("issue", { id: key, count }),
        ]);

        offsets.push((yield* stream.append(events)).offset);
      }

      const rows = Effect.map(stream.collect(), ({ items, offset }) => {
        const model = new Model();
        model.apply(items, offset);

        return model.rows();
      });

      return { id: Workspace.address(params).id, stream, offsets, rows };
    });

  // An append does not disturb the plan.
  const append = yield* start("append", 4);
  check(
    "append between",
    yield* compactWith(append.id, append.offsets[2]!, () => start("append", 5)),
    { outcome: 3, attempts: 1 },
  );
  check("rows after the append", yield* append.rows, rowsOf(5));

  // A compact below `through` moves the messages to copy, so the plan runs again.
  const below = yield* start("below", 4);
  check(
    "compact below",
    yield* compactWith(below.id, below.offsets[3]!, () =>
      below.stream.compact({ through: below.offsets[1]! }),
    ),
    // The second attempt removes the four messages of the first head and two more.
    { outcome: 6, attempts: 2 },
  );
  check("rows after the compact below", yield* below.rows, rowsOf(4));

  for (const [name, index] of [
    ["at", 2],
    ["above", 3],
  ] as const) {
    const raced = yield* start(name, 4);
    check(
      `compact ${name}`,
      yield* compactWith(raced.id, raced.offsets[2]!, () =>
        raced.stream.compact({ through: raced.offsets[index]! }),
      ),
      { outcome: 0, attempts: 1 },
    );
    check(`rows after the compact ${name}`, yield* raced.rows, rowsOf(4));
  }

  // Each attempt meets a compact one message further on. The first one leaves a message at the
  // offset of row 0, the `snapshot-end`, so the copy finds a message but not the planned one.
  const busy = yield* start("busy", 8);
  check(
    "a compact in every attempt",
    yield* compactWith(busy.id, busy.offsets[7]!, (attempt) =>
      busy.stream.compact({ through: busy.offsets[attempt - 1]! }),
    ),
    { outcome: "StreamBusy", attempts: 5 },
  );
  check("rows after the busy stream", yield* busy.rows, rowsOf(8));

  const removed = yield* start("removed", 4);
  check(
    "delete between",
    yield* compactWith(removed.id, removed.offsets[2]!, () => removed.stream.remove()),
    { outcome: "StreamNotFound", attempts: 1 },
  );

  // The new stream has messages at the same offsets. Only `createdAt` shows that it is new.
  const recreated = yield* start("recreated", 4);
  check(
    "delete and create between",
    yield* compactWith(recreated.id, recreated.offsets[2]!, (attempt) =>
      attempt > 1
        ? Effect.void
        : recreated.stream
            .remove()
            .pipe(
              Effect.andThen(Effect.sleep("5 millis")),
              Effect.andThen(start("recreated", 4, 2)),
            ),
    ),
    { outcome: 3, attempts: 2 },
  );
  check("rows of the new stream", yield* recreated.rows, rowsOf(4, 2));

  const forked = yield* start("forked", 4);
  check(
    "fork between",
    yield* compactWith(forked.id, forked.offsets[2]!, () =>
      workspaces.at({ id: "race-fork" }).fork({ id: "race-forked" }),
    ),
    { outcome: "InvalidTrimRequest", attempts: 1 },
  );
});

/**
 * A runner that is behind a compact or a `reset` takes several units to pass it. Other code can
 * read the table between them, and must not see it without the rows that the restart or the
 * `reset` cleared.
 */
export const tableStaysWhole = Effect.gen(function* () {
  const workspaces = yield* Workspace;
  const ROWS = 10;

  for (const name of ["compact", "reset"] as const) {
    const params = { id: `whole-${name}` };
    const stream = workspaces.at(params);
    const table = WorkspaceTable.at(params);
    const address = Workspace.address(params);

    const write = (entries: Array.NonEmptyReadonlyArray<Entry>) =>
      stream.append(DurableState.changes(address, entries));

    const issues = (count: number) =>
      Array.makeBy(ROWS, (key) => DurableState.upsert("issue", { id: String(key), count }));

    yield* stream.create();
    yield* write(issues(1));
    yield* Projection.run(table);

    // The runner has not read these writes. With a read limit of 3, the `reset` of the
    // application is the last message of a page.
    if (name === "compact") {
      const { offset } = yield* write(issues(2));
      yield* stream.compact({ through: offset });
    } else
      yield* write([
        DurableState.upsert("issue", { id: "0", count: 2 }),
        DurableState.upsert("issue", { id: "1", count: 2 }),
        DurableState.reset(),
        ...issues(2),
      ]);

    const seen: Array<number> = [];
    let caughtUp = false;

    while (!caughtUp) {
      caughtUp = (yield* Projection.run(table, { limit: 1 })).status === "caught-up";
      seen.push((yield* table.list("issue")).rows.length);
    }

    if (seen.length < 2) throw new Error(`${name}: the runner was not behind by two units`);
    check(
      `${name}: rows after each unit`,
      seen,
      Array.map(seen, () => ROWS),
    );
    const { rows } = yield* table.list("issue");
    check(
      `${name}: the last rows`,
      Array.map(rows, ({ value }) => value.count),
      Array.makeBy(ROWS, () => 2),
    );
  }
});

const writeControl = (name: "reset" | "snapshot-start" | "snapshot-end") =>
  HeadMessages.Write({
    data: new TextEncoder().encode(JSON.stringify({ headers: { control: name } })),
  });

/** Write the snapshot that a compact in 0.21.0 stored: `reset`, and then the snapshot of today. */
const compactAs0210 = (
  stream: { readonly wire: StreamsWriter["Service"] },
  id: StreamId,
  through: Offset,
  live: ReadonlyArray<Offset>,
) =>
  stream.wire.replace(id, {
    through,
    replace: () =>
      Stream.make(
        writeControl("reset"),
        writeControl("snapshot-start"),
        ...Array.map(live, (offset) => HeadMessages.Copy({ offset: StreamsyOffset.make(offset) })),
        writeControl("snapshot-end"),
      ),
  });

/**
 * A stream that 0.21.0 compacted holds a `reset` before its snapshot. Every reader still ends
 * with the right rows, and the next compact stores a snapshot without the `reset`.
 */
export const storedReset = Effect.gen(function* () {
  const params = { id: "stored-reset" };
  const stream = (yield* Workspace).at(params);
  const address = Workspace.address(params);
  const owner = yield* StorageOwner;
  const { storage } = ownerParts(owner);
  const behind = WorkspaceTable.at(params);

  const write = (entry: Entry) =>
    Effect.map(stream.append(DurableState.changes(address, [entry])), ({ offset }) => offset);

  const put = (id: string, count: number) => write(DurableState.upsert("issue", { id, count }));

  /** The controls of the stored messages, in order. */
  const controls = Effect.gen(function* () {
    const messages = yield* storage.messages(address.id, {});

    const events = yield* Effect.forEach(messages, ({ data }) =>
      Schema.decodeEffect(address.codec)(text.decode(data)),
    );

    return Array.map(
      Array.filter(events, DurableState.isControl),
      ({ headers }) => headers.control,
    );
  });

  /** Read on, or from "-1" when the messages after the offset are gone. */
  const readOn = (model: Model) => {
    const pages = Effect.suspend(() =>
      stream.read({ offset: model.offset }).pipe(
        Stream.runForEach((batch) =>
          Effect.sync(() => {
            model.apply(batch.items, batch.offset);
          }),
        ),
      ),
    );

    return pages.pipe(
      Effect.catchTag("OffsetGone", () => {
        model.offset = "-1";

        return pages;
      }),
    );
  };

  const tableRows = Effect.map(behind.list("issue"), ({ rows }) =>
    Array.map(rows, ({ key, value }) => `issue/${key}=${value.count}`),
  );

  yield* stream.create();
  yield* put("changed", 1);
  yield* put("deleted", 1);
  const reader = new Model();
  yield* readOn(reader);
  yield* Projection.run(behind);

  yield* write(DurableState.remove("issue", "deleted"));
  const changed = yield* put("changed", 2);
  const kept = yield* put("kept", 1);
  check("0.21.0 compact", yield* compactAs0210(stream, address.id, kept, [changed, kept]), {
    removed: 5,
  });
  check("0.21.0 controls", yield* controls, ["reset", "snapshot-start", "snapshot-end"]);
  yield* put("after", 1);

  const expected = ["issue/after=1", "issue/changed=2", "issue/kept=1"];
  const fresh = new Model();
  yield* readOn(fresh);
  check("fresh reader of a stored reset", fresh.rows(), expected);
  yield* readOn(reader);
  check("reader behind a stored reset", reader.rows(), expected);
  yield* Projection.run(behind);
  check("table behind a stored reset", yield* tableRows, expected);

  // A new table reads the `reset` in its first unit, which then applies the whole stream.
  yield* owner.withTransaction(StateTable.clear(behind));
  yield* Projection.forget(behind);
  yield* Projection.run(behind, { limit: 1 });
  check("new table on a stored reset", yield* tableRows, expected);

  const last = yield* write(DurableState.remove("issue", "kept"));
  check("compact again", yield* stream.compact({ through: last }), { removed: 7 });
  check("controls of the new snapshot", yield* controls, ["snapshot-start", "snapshot-end"]);

  const rows = ["issue/after=1", "issue/changed=2"];
  const later = new Model();
  yield* readOn(later);
  check("fresh reader after both compacts", later.rows(), rows);
  yield* readOn(reader);
  check("reader behind the second compact", reader.rows(), rows);
  yield* Projection.run(behind);
  check("table behind the second compact", yield* tableRows, rows);
});

/** Every promise in this file, with the counts of the random part. */
export const compactScenario = (seeds: number) =>
  Effect.gen(function* () {
    const bytes = yield* copiesBytes;
    yield* snapshotAfterThrough;
    yield* compactRaces;
    yield* tableStaysWhole;
    yield* storedReset;

    return { ...bytes, ...(yield* readersConverge(seeds)) };
  });
