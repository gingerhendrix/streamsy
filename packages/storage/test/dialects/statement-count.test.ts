/* oxlint-disable effecttsgo/async-function -- Bun owns the database fixtures. */
/**
 * Each statement of a mutation is one round trip to a server database. A recording
 * tracer lists the statements of each mutation transaction, so these tests pin how
 * many statements an append sends on Postgres and MySQL.
 */
import { describe, expect, test } from "vitest";
import { Array, Effect, Layer, Option, Tracer } from "effect";
import {
  ProducerId,
  StreamsyOffset,
  StreamId,
  type Mutation,
  type StoredMessage,
} from "@streamsy/core";
import { storageLayer } from "../../src/storage.ts";
import { dialectClient, freshDatabase, sqlDialects, type SqlDialect } from "./support.ts";
import { partsOf } from "../support/owner-parts.ts";

const dialects: ReadonlyArray<SqlDialect> = [sqlDialects.pg, sqlDialects.mysql];

/** The statements of each outermost transaction, in the order they ran. */
const recorder = () => {
  const spans: globalThis.Array<Tracer.NativeSpan> = [];

  const tracer = Tracer.make({
    span: (options) => {
      const span = new Tracer.NativeSpan(options);
      spans.push(span);

      return span;
    },
  });

  const transactions = () => {
    const grouped = new Map<Tracer.AnySpan, globalThis.Array<string>>();

    for (const span of spans) {
      if (!span.attributes.has("db.query.text")) continue;
      let outer: Tracer.AnySpan | undefined;

      for (let parent = span.parent; Option.isSome(parent);) {
        const value: Tracer.AnySpan = parent.value;

        if (!(value instanceof Tracer.NativeSpan)) break;

        if (value.name === "sql.transaction") outer = value;
        parent = value.parent;
      }

      if (outer === undefined) continue;
      const statements = grouped.get(outer) ?? [];
      statements.push(String(span.attributes.get("db.query.text")));
      grouped.set(outer, statements);
    }

    return [...grouped.values()];
  };

  return { tracer, transactions };
};

const offset = (n: number) =>
  StreamsyOffset.make(`${String(n).padStart(16, "0")}_${"0".repeat(16)}`);

const messages = (first: number, count: number): ReadonlyArray<StoredMessage> =>
  Array.makeBy(count, (i) => ({
    offset: offset(first + i),
    timestamp: first + i,
    data: new TextEncoder().encode(String(first + i)),
  }));

const stream = StreamId.make("stream");

const create: Mutation = {
  operations: [
    {
      _tag: "Create",
      record: {
        id: stream,
        config: { contentType: "text/plain", createdAt: 0 },
        lifecycle: { closed: false, softDeleted: false },
        currentOffset: offset(30),
      },
      initialMessages: messages(1, 30),
    },
  ],
};

const append: Mutation = {
  operations: [
    {
      _tag: "Append",
      streamId: stream,
      expectedOffset: offset(30),
      messages: messages(31, 60),
      patch: { currentOffset: offset(90) },
    },
  ],
};

const MESSAGE_INSERT = /^INSERT INTO streamsy_messages\b/u;

const KINDS: ReadonlyArray<readonly [string, RegExp]> = [
  ["lock", /^SELECT stream_id FROM streamsy_streams WHERE stream_id IN\b/u],
  ["record", /^SELECT stream_id,content_type\b/u],
  ["producer", /^SELECT epoch, last_seq FROM streamsy_producers\b/u],
  ["messages", MESSAGE_INSERT],
  ["update", /^UPDATE streamsy_streams\b/u],
  ["upsert-producer", /^INSERT INTO streamsy_producers\b/u],
];

/** Name each statement by what it does, so one list fits both dialects. */
const kinds = (statements: ReadonlyArray<string>) =>
  Array.map(statements, (statement) =>
    Option.getOrElse(
      Array.findFirst(KINDS, ([, pattern]) => pattern.test(statement)).pipe(
        Option.map(([kind]) => kind),
      ),
      () => statement,
    ),
  );

const producerAppend: Mutation = {
  operations: [
    {
      _tag: "Append",
      streamId: stream,
      expectedOffset: offset(90),
      messages: messages(91, 1),
      patch: { currentOffset: offset(91) },
      producer: {
        producerId: ProducerId.make("producer"),
        expected: Option.none(),
        next: { epoch: 0, lastSeq: 0 },
      },
    },
  ],
};

for (const dialect of dialects) {
  const url = dialect.url;
  describe.skipIf(url === undefined)(`${dialect.name} statement count`, () => {
    test("messages insert in chunks of 25 rows", async () => {
      if (url === undefined) return;
      const { tracer, transactions } = recorder();

      const stored = await Effect.runPromise(
        freshDatabase(dialect, url).pipe(
          Effect.flatMap((fresh) =>
            Effect.gen(function* () {
              const context = yield* Layer.build(
                storageLayer().pipe(Layer.provideMerge(dialectClient(dialect, fresh))),
              );

              const storage = partsOf(context).storage;
              yield* Effect.gen(function* () {
                yield* storage.mutate(create);
                yield* storage.mutate(append);
              }).pipe(Effect.withTracer(tracer));

              return yield* storage.messages(stream, {});
            }).pipe(Effect.scoped),
          ),
          Effect.scoped,
        ),
      );

      expect(Array.map(stored, (message) => message.offset)).toEqual(
        Array.map(messages(1, 90), (message) => message.offset),
      );

      const inserts = Array.map(
        transactions(),
        (statements) =>
          Array.filter(statements, (statement) => MESSAGE_INSERT.test(statement)).length,
      );

      // 30 initial messages, then 60 appended ones.
      expect(inserts).toEqual([2, 3]);
    });

    test("an append reads its stream record once, under the lock", async () => {
      if (url === undefined) return;
      const { tracer, transactions } = recorder();

      await Effect.runPromise(
        freshDatabase(dialect, url).pipe(
          Effect.flatMap((fresh) =>
            Effect.gen(function* () {
              const context = yield* Layer.build(
                storageLayer().pipe(Layer.provideMerge(dialectClient(dialect, fresh))),
              );

              const storage = partsOf(context).storage;
              yield* storage.mutate(create);
              yield* Effect.gen(function* () {
                yield* storage.mutate(append);
                yield* storage.mutate(producerAppend);
              }).pipe(Effect.withTracer(tracer));
            }).pipe(Effect.scoped),
          ),
          Effect.scoped,
        ),
      );

      expect(Array.map(transactions(), kinds)).toEqual([
        ["lock", "record", "messages", "messages", "messages", "update"],
        ["lock", "record", "producer", "messages", "update", "upsert-producer"],
      ]);
    });
  });
}
