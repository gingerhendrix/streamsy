/* oxlint-disable effecttsgo/strict-effect-provide -- Each test owns a complete host. */
import { layer } from "@effect/vitest";
import { expect } from "vitest";
import { Array, DateTime, Effect, Layer, Option, Schema, Stream } from "effect";
import { HttpRouter } from "effect/http";
import { SqlClient } from "effect/sql";
import { DurableState, type Offset, type StorageOwner, StreamId, Streamsy } from "@streamsy/core";
import { Protocol, Streams } from "@streamsy/core/protocol";
import { Http } from "@streamsy/http";
import { StateTable } from "@streamsy/projection";
import { layerSqlite } from "./support/sqlite.ts";

const Issue = Schema.Struct({
  id: Schema.String,
  count: Schema.Finite,
  at: Schema.optionalKey(Schema.Date),
});

class Board extends Streamsy.state<Board>()("Snapshots/Board", "snapshots/:id", {
  params: { id: Schema.String },
  collections: { issue: { schema: Issue, key: "id" }, note: { schema: Issue, key: "id" } },
}) {}

// `FiniteFromString` decodes "01" and "1" to the same param.
class Numbered extends Streamsy.state<Numbered>()("Snapshots/Numbered", "numbered/:id", {
  params: { id: Schema.FiniteFromString },
  collections: { issue: { schema: Issue, key: "id" } },
}) {}

const DateFixture = DateTime.toDateUtc(DateTime.makeUnsafe(1780000000000));

const BoardTable = StateTable.define(Board);

const NumberedTable = StateTable.define(Numbered);

const source = StateTable.snapshots(BoardTable);

type Entry = DurableState.Entry<typeof Board.collections>;

const host = () => {
  // A read limit of 3 makes every history span several pages.
  const local = layerSqlite(3);

  const streams = Protocol.bind(local, Streamsy.group(Board, Numbered)).pipe(
    Layer.provideMerge(local),
  );

  return Layer.effectDiscard(StateTable.migrate).pipe(Layer.provideMerge(streams));
};

const upsert = (id: string, count: number): Entry => DurableState.upsert("issue", { id, count });

const append = (id: string, entries: Array.NonEmptyReadonlyArray<Entry>) =>
  Effect.gen(function* () {
    const stream = (yield* Board).at({ id });

    return yield* stream.append(DurableState.changes(Board, entries));
  });

const create = (id: string) => Effect.flatMap(Board, (stream) => stream.at({ id }).create());

/** A web handler over the test's own storage, so that the request and the test share it. */
const serve = Effect.gen(function* () {
  const context = yield* Effect.context<Board | StorageOwner>();

  const web = yield* Effect.acquireRelease(
    Effect.sync(() =>
      HttpRouter.toWebHandler(
        Http.routes(Streamsy.group(Board), { access: "read", snapshots: [source] }).pipe(
          HttpRouter.provideRequest(Layer.succeedContext(context)),
        ),
        { disableLogger: true },
      ),
    ),
    (edge) => Effect.promise(() => edge.dispose()),
  );

  return (id: string, query = "offset=-1&snapshot=materialized", headers?: HeadersInit) =>
    Effect.promise(() =>
      web.handler(new Request(`http://host/snapshots/${id}?${query}`, { headers })),
    );
});

const json = (response: Response) => Effect.promise(() => response.json());

/** The messages of a JSON response body. */
const decodeItems = Schema.decodeEffect(Schema.fromJsonString(Schema.Array(Schema.Json)));

/** Decode a response body as a State client does, and fold it. */
const foldBody = (id: string, response: Response) =>
  Effect.gen(function* () {
    const { codec } = Board.address({ id });
    const items = yield* decodeItems(yield* Effect.promise(() => response.text()));

    const events = yield* Effect.forEach(items, (item) =>
      Schema.decodeEffect(codec)(JSON.stringify(item)),
    );

    return DurableState.materialize(DurableState.materialized(Board), events);
  });

layer(host())((it) => {
  it.effect("the snapshot of a random history equals its fold", () =>
    Effect.gen(function* () {
      const get = yield* serve;
      let random = 7;

      const next = (n: number) => {
        random = (Math.imul(random, 1664525) + 1013904223) >>> 0;

        return Math.floor((random / 0x1_0000_0000) * n);
      };

      for (let round = 0; round < 10; round += 1) {
        const id = `random-${round}`;
        yield* create(id);
        let expected = DurableState.materialized(Board);

        for (let batch = 0; batch < 12; batch += 1) {
          const entries = Array.makeBy(next(6) + 1, (): Entry => {
            const key = String(next(9));
            const collection = next(2) === 0 ? "issue" : "note";

            switch (next(10)) {
              case 0:
                return DurableState.reset();
              case 1:
                return DurableState.snapshotStart();
              case 2:
                return DurableState.snapshotEnd();
              case 3:
              case 4:
                return DurableState.remove(collection, key);
              default:
                return DurableState.upsert(collection, {
                  id: key,
                  count: next(1000),
                  at: DateFixture,
                });
            }
          });

          const written = yield* append(id, entries);
          expected = DurableState.materialize(expected, DurableState.changes(Board, entries));

          // The owner reads the same rows, open snapshot or not.
          const own = yield* BoardTable.at({ id }).snapshot();
          expect(own.offset).toBe(written.offset);
          expect(own.open).toBe(expected.snapshot !== undefined);

          for (const type of ["issue", "note"] as const)
            expect(
              new Map(
                Array.map(
                  Array.filter(own.rows, (row) => row.type === type),
                  (row) => [row.key, row.value],
                ),
              ),
            ).toEqual(expected.rows[type]);

          const found = yield* source.snapshot(Board.address({ id }).id);
          expect(Option.isNone(found)).toBe(own.open);

          if (own.open) continue;
          const response = yield* get(id);
          expect(response.headers.get("stream-next-offset")).toBe(written.offset);
          expect((yield* foldBody(id, response)).rows).toEqual(expected.rows);
        }
      }
    }),
  );

  it.effect("a row is the State message that the stream stores for an upsert", () =>
    Effect.gen(function* () {
      const id = "encoding";
      yield* create(id);

      const keys = ['quote " and \\', "control \u0001", "nul \u0000", "😀 é", "/"];

      const entries = Array.map(keys, (key, count) =>
        DurableState.upsert("issue", { id: key, count, at: DateFixture }),
      );

      if (!Array.isReadonlyArrayNonEmpty(entries)) throw new Error("Expected entries");
      yield* append(id, entries);

      const { wire } = yield* Board;
      const messages: Array<string> = [];
      let offset: Offset | undefined;

      do {
        const page = yield* wire.read(Board.address({ id }).id, { offset });

        for (const message of page.messages) messages.push(new TextDecoder().decode(message.data));
        offset = page.upToDate ? undefined : page.nextOffset;
      } while (offset !== undefined);

      expect(messages).toHaveLength(keys.length);
      const response = yield* (yield* serve)(id);
      const body = yield* Effect.promise(() => response.text());
      // The table lists rows in key order, so compare the messages as sets.
      const rows = yield* decodeItems(body);

      expect(new Set(Array.map(rows.slice(1, -1), (row) => JSON.stringify(row)))).toEqual(
        new Set(messages),
      );
    }),
  );

  it.effect("a key that SQL text cannot hold gets the ordinary read", () =>
    Effect.gen(function* () {
      const id = "surrogate";
      yield* create(id);
      yield* append(id, [upsert("lone \ud800", 1)]);
      const response = yield* (yield* serve)(id);
      expect(response.headers.get("etag")).not.toContain(":snapshot:");
      expect(yield* json(response)).toMatchObject([{ key: "lone \ud800" }]);
    }),
  );

  it.effect("an open snapshot gets the ordinary read, and a finished one the rows", () =>
    Effect.gen(function* () {
      const id = "open";
      yield* create(id);
      yield* append(id, [upsert("a", 1)]);
      yield* append(id, [DurableState.snapshotStart(), upsert("b", 2)]);
      const get = yield* serve;
      const ordinary = yield* get(id, "offset=-1");
      const open = yield* get(id);
      expect(open.headers.get("etag")).toBe(ordinary.headers.get("etag"));
      expect(yield* json(open)).toEqual(yield* json(ordinary));

      yield* append(id, [DurableState.snapshotEnd()]);
      const closed = yield* get(id);
      expect(closed.headers.get("etag")).toContain(":snapshot:");
      expect([...(yield* foldBody(id, closed)).rows.issue.keys()]).toEqual(["b"]);
    }),
  );

  it.effect("an unchanged stream answers 304, and a changed one its new rows", () =>
    Effect.gen(function* () {
      const id = "etag";
      yield* create(id);
      yield* append(id, [upsert("a", 1)]);
      const get = yield* serve;
      const query = "offset=-1&snapshot=materialized";
      const etag = (yield* get(id)).headers.get("etag") ?? "";
      expect((yield* get(id, query, { "if-none-match": etag })).status).toBe(304);
      yield* append(id, [upsert("a", 2)]);
      const changed = yield* get(id, query, { "if-none-match": etag });
      expect(changed.status).toBe(200);
      expect((yield* foldBody(id, changed)).rows.issue.get("a")?.count).toBe(2);
    }),
  );

  it.effect("an empty stream gives an empty snapshot at its tail", () =>
    Effect.gen(function* () {
      const created = yield* create("empty");
      const response = yield* (yield* serve)("empty");
      expect(response.headers.get("stream-next-offset")).toBe(created.offset);
      expect(yield* json(response)).toEqual([
        { headers: { control: "snapshot-start" } },
        { headers: { control: "snapshot-end" } },
      ]);
    }),
  );

  it.effect("a source gives nothing for a missing stream, another route or another spelling", () =>
    Effect.gen(function* () {
      const stream = yield* Numbered;
      yield* stream.at({ id: 1 }).create();
      const numbered = StateTable.snapshots(NumberedTable);
      expect(Option.isSome(yield* numbered.snapshot(StreamId.make("numbered/1")))).toBe(true);
      expect(Option.isNone(yield* numbered.snapshot(StreamId.make("numbered/01")))).toBe(true);
      expect(Option.isNone(yield* numbered.snapshot(StreamId.make("numbered/2")))).toBe(true);
      expect(Option.isNone(yield* source.snapshot(StreamId.make("numbered/1")))).toBe(true);

      yield* create("removed");
      yield* append("removed", [upsert("a", 1)]);
      const { id } = Board.address({ id: "removed" });
      expect(Option.isSome(yield* source.snapshot(id))).toBe(true);
      yield* (yield* Board).at({ id: "removed" }).remove();
      // The table still has the rows of the removed stream.
      expect(Option.isNone(yield* source.snapshot(id))).toBe(true);
      expect((yield* (yield* serve)("removed")).status).toBe(404);
    }),
  );

  it.effect("a table that cannot be read is a StorageFault, and the request still answers", () =>
    Effect.gen(function* () {
      const id = "broken";
      yield* create(id);
      yield* append(id, [upsert("a", 1)]);
      const get = yield* serve;
      const sql = yield* SqlClient.SqlClient;
      yield* sql`ALTER TABLE streamsy_state_heads RENAME TO hidden_heads`;

      yield* Effect.gen(function* () {
        const fault = yield* Effect.flip(source.snapshot(Board.address({ id }).id));
        expect(fault._tag).toBe("StorageFault");
        const response = yield* get(id);
        expect(response.status).toBe(200);
        expect(yield* json(response)).toHaveLength(1);
      }).pipe(
        Effect.ensuring(Effect.orDie(sql`ALTER TABLE hidden_heads RENAME TO streamsy_state_heads`)),
      );
    }),
  );

  it.effect("the owner reads a snapshot and follows the stream from its offset", () =>
    Effect.gen(function* () {
      const id = "owner";
      yield* create(id);
      yield* append(id, [upsert("a", 1), upsert("b", 1)]);
      const { offset, rows } = yield* BoardTable.at({ id }).snapshot();
      expect(rows).toEqual([
        { type: "issue", key: "a", value: { id: "a", count: 1 } },
        { type: "issue", key: "b", value: { id: "b", count: 1 } },
      ]);
      yield* append(id, [DurableState.remove("issue", "a")]);

      const next = yield* Streams.follow(Board.address({ id }), { offset }).pipe(Stream.runHead);
      expect(Option.getOrThrow(next).items).toEqual([
        { type: "issue", key: "a", headers: { operation: "delete" } },
      ]);
    }),
  );
});
