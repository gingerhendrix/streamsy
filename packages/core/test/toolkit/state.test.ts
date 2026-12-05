import { expect, it as baseIt, layer } from "@effect/vitest";
import { Array, Effect, Schema, Stream } from "effect";
import * as DurableState from "../../src/toolkit/durable-state.ts";
import * as StreamAddress from "../../src/toolkit/address.ts";
import { Batch, DecodeFault, EncodeFault, MemoryStorage } from "../../src/index.ts";
import * as Streams from "../../src/toolkit/streams.ts";

const Story = Schema.Struct({ id: Schema.Finite, title: Schema.String });

const stories = StreamAddress.state("stories", {
  collections: { story: { schema: Story, key: "id" } },
});

const Slug = Schema.Struct({ slug: Schema.String, title: Schema.String });

const slugs = StreamAddress.state("slugs", {
  collections: { slug: { schema: Slug, key: "slug" } },
});

layer(MemoryStorage.layerProtocol())((it) => {
  it.effect("state changes round trip with Durable State wire fields and a batch txid", () =>
    Effect.gen(function* () {
      const first = { id: 7, title: "first" };
      const second = { id: 8, title: "second" };

      const facts = DurableState.changes(
        stories,
        [
          DurableState.upsert("story", first),
          DurableState.remove("story", second.id, { oldValue: second }),
        ],
        { txid: "source:4" },
      );

      yield* Streams.create(stories);
      yield* Streams.append(stories, facts);

      expect(yield* Streams.read(stories).pipe(Batch.items, Stream.runCollect)).toEqual([...facts]);
      expect(Array.map(facts, (fact) => fact.headers)).toEqual([
        { operation: "upsert", txid: "source:4" },
        { operation: "delete", txid: "source:4" },
      ]);

      const raw = yield* Streams.read(StreamAddress.bytes("stories")).pipe(
        Batch.items,
        Stream.runCollect,
      );

      expect(Array.map(raw, (item) => new TextDecoder().decode(item))).toEqual([
        '{"type":"story","key":"7","value":{"id":7,"title":"first"},"headers":{"operation":"upsert","txid":"source:4"}}',
        '{"type":"story","key":"8","old_value":{"id":8,"title":"second"},"headers":{"operation":"delete","txid":"source:4"}}',
      ]);
    }),
  );
});

baseIt("encodes the row with the collection codec and a string key", () => {
  const Card = Schema.Struct({ id: Schema.String, total: Schema.FiniteFromString });

  const cards = StreamAddress.state("cards", {
    collections: { card: { schema: Card, key: "id" } },
  });

  const [event] = DurableState.changes(cards, [DurableState.upsert("card", { id: "a", total: 2 })]);

  expect(
    Schema.decodeSync(Schema.fromJsonString(Schema.Unknown))(
      Schema.decodeUnknownSync(Schema.String)(Schema.encodeSync(cards.codec)(event)),
    ),
  ).toEqual({
    type: "card",
    key: "a",
    value: { id: "a", total: "2" },
    headers: { operation: "upsert" },
  });
});

baseIt("supports string keys and keeps an empty derived key for append to reject", () => {
  expect(
    DurableState.changes(slugs, [DurableState.upsert("slug", { slug: "a", title: "A" })], {
      txid: "source:5",
    }),
  ).toEqual([
    {
      type: "slug",
      key: "a",
      value: { slug: "a", title: "A" },
      headers: { operation: "upsert", txid: "source:5" },
    },
  ]);
  expect(
    DurableState.changes(slugs, [DurableState.upsert("slug", { slug: "", title: "empty" })], {
      txid: "source:6",
    })[0],
  ).toMatchObject({ type: "slug", key: "" });
});

layer(MemoryStorage.layerProtocol())((it) => {
  it.effect("an append with an empty State key fails with EncodeFault", () =>
    Effect.gen(function* () {
      yield* Streams.create(slugs);

      const upsert = yield* Streams.append(
        slugs,
        DurableState.changes(slugs, [DurableState.upsert("slug", { slug: "", title: "x" })]),
      ).pipe(Effect.flip);

      expect(upsert).toBeInstanceOf(EncodeFault);
      expect(String(upsert.cause)).toContain('Invalid state key for type "slug"');

      const remove = yield* Streams.append(
        slugs,
        DurableState.changes(slugs, [DurableState.remove("slug", "")]),
      ).pipe(Effect.flip);

      expect(remove).toBeInstanceOf(EncodeFault);
    }),
  );
});

baseIt("keeps an omitted optional key empty for append to reject", () => {
  const OptionalSlug = Schema.Struct({
    slug: Schema.optionalKey(Schema.String),
    title: Schema.String,
  });

  const optionalSlugs = StreamAddress.state("optional-slugs", {
    collections: {
      // @ts-expect-error bypass the compile-time key constraint to cover the runtime boundary.
      slug: { schema: OptionalSlug, key: "slug" },
    },
  });

  expect(
    DurableState.changes(optionalSlugs, [DurableState.upsert("slug", { title: "missing" })], {
      txid: "source:7",
    })[0],
  ).toMatchObject({ key: "" });
  expect(() =>
    Schema.encodeSync(optionalSlugs.codec)(
      DurableState.changes(optionalSlugs, [DurableState.upsert("slug", { title: "missing" })])[0],
    ),
  ).toThrow('Invalid state key for type "slug"');
});

baseIt("lets a change override the batch txid and add a timestamp", () => {
  const facts = DurableState.changes(
    stories,
    [
      DurableState.upsert(
        "story",
        { id: 7, title: "first" },
        {
          headers: { txid: "client-uuid", timestamp: "2026-09-20T10:00:00Z" },
        },
      ),
      DurableState.upsert("story", { id: 8, title: "second" }),
    ],
    { txid: "source:8" },
  );

  expect(Array.map(facts, (fact) => fact.headers)).toEqual([
    {
      operation: "upsert",
      txid: "client-uuid",
      timestamp: "2026-09-20T10:00:00Z",
    },
    { operation: "upsert", txid: "source:8" },
  ]);
  const encoded = Schema.encodeSync(stories.codec)(facts[0]);
  const encodedText = Schema.decodeUnknownSync(Schema.String)(encoded);
  expect(JSON.parse(encodedText).headers).toEqual(facts[0].headers);
});

baseIt("stamps no default txid when the batch has no txid", () => {
  const facts = DurableState.changes(stories, [
    DurableState.upsert("story", { id: 7, title: "first" }),
    DurableState.upsert("story", { id: 8, title: "second" }, { headers: { txid: "client-uuid" } }),
    DurableState.remove("story", 9),
  ]);

  expect(facts).toEqual([
    {
      type: "story",
      key: "7",
      value: { id: 7, title: "first" },
      headers: { operation: "upsert" },
    },
    {
      type: "story",
      key: "8",
      value: { id: 8, title: "second" },
      headers: { operation: "upsert", txid: "client-uuid" },
    },
    { type: "story", key: "9", headers: { operation: "delete" } },
  ]);
});

baseIt("treats an empty batch txid as omitted", () => {
  const facts = DurableState.changes(
    stories,
    [
      DurableState.upsert("story", { id: 7, title: "first" }),
      DurableState.upsert(
        "story",
        { id: 8, title: "second" },
        { headers: { txid: "client-uuid" } },
      ),
    ],
    { txid: "" },
  );

  expect(Array.map(facts, (fact) => fact.headers)).toEqual([
    { operation: "upsert" },
    { operation: "upsert", txid: "client-uuid" },
  ]);
});

baseIt("rejects an empty delete key on encode and an unknown collection", () => {
  expect(() =>
    Schema.encodeSync(slugs.codec)(
      DurableState.changes(slugs, [DurableState.remove("slug", "")])[0],
    ),
  ).toThrow('Invalid state key for type "slug"');
  expect(() =>
    // @ts-expect-error unknown collection names are rejected at both boundaries
    DurableState.changes(slugs, [DurableState.remove("missing", "a")]),
  ).toThrow(TypeError);
});

layer(MemoryStorage.layerProtocol())((it) => {
  it.effect("writes and reads several collections through one state address", () =>
    Effect.gen(function* () {
      const Project = Schema.Struct({ id: Schema.String, name: Schema.String });

      const workspace = StreamAddress.state("workspace", {
        collections: {
          project: { schema: Project, key: "id" },
          story: { schema: Story, key: "id" },
        },
      });

      const facts = DurableState.changes(
        workspace,
        [
          DurableState.upsert("project", { id: "p1", name: "Streamsy" }),
          DurableState.upsert("story", { id: 7, title: "first" }),
          DurableState.remove("project", "p1"),
        ],
        { txid: "source:9" },
      );

      const changes = Array.filter(facts, DurableState.isChange);

      expect(Array.map(changes, (fact) => [fact.type, fact.key, fact.headers.operation])).toEqual([
        ["project", "p1", "upsert"],
        ["story", "7", "upsert"],
        ["project", "p1", "delete"],
      ]);

      yield* Streams.create(workspace);
      yield* Streams.append(workspace, facts);

      const items = yield* Streams.read(workspace).pipe(Batch.items, Stream.runCollect);
      expect(items).toEqual([...facts]);

      const stored = Array.filter(items, DurableState.isChange);

      const names = Array.flatMap(stored, (item) =>
        item.type === "project" && "value" in item ? [item.value.name] : [],
      );

      expect(names).toEqual(["Streamsy"]);
    }),
  );
});

layer(MemoryStorage.layerProtocol({ readLimit: 1 }))((it) => {
  const options = { collections: stories.collections };
  const reader = StreamAddress.state("state-subset", options);

  const writer = StreamAddress.state(reader.id, {
    collections: { ...options.collections, comment: { schema: Story, key: "id" } },
  });

  const [comment] = DurableState.changes(writer, [
    DurableState.upsert("comment", { id: 3, title: "hidden" }),
  ]);

  const [story] = DurableState.changes(writer, [
    DurableState.upsert("story", { id: 4, title: "visible" }),
  ]);

  it.effect("read and follow deliver a skipped-only page with its cursor and retain controls", () =>
    Effect.gen(function* () {
      yield* Streams.create(writer);
      const skipped = yield* Streams.append(writer, [comment]);
      const visible = yield* Streams.append(writer, [story]);
      const reset = DurableState.reset();
      const end = yield* Streams.append(writer, [reset]);

      for (const batches of [Streams.read(reader), Streams.follow(reader).pipe(Stream.take(3))]) {
        const pages = yield* Stream.runCollect(batches);
        expect(Array.map(pages, ({ items, offset }) => [items, offset])).toEqual([
          [[], skipped.offset],
          [[story], visible.offset],
          [[reset], end.offset],
        ]);
      }
    }),
  );

  it.effect("strict reads and appends still reject undeclared changes", () =>
    Effect.gen(function* () {
      const address = StreamAddress.state("state-strict", options);
      const raw = StreamAddress.json(address.id, { schema: Schema.Unknown });
      yield* Streams.create(address);

      const error = yield* Streams.append(
        address,
        // @ts-expect-error A reader's narrower State address does not accept this change on write.
        [comment],
      ).pipe(Effect.flip);

      expect(Schema.is(EncodeFault)(error)).toBe(true);

      yield* Streams.append(raw, [comment]);

      const failure = yield* Streams.collect(
        StreamAddress.state(address.id, { ...options, strict: true }),
      ).pipe(Effect.flip);

      expect(Schema.is(DecodeFault)(failure)).toBe(true);
    }),
  );

  it.effect("malformed changes and controls fail even in a non-strict read", () =>
    Effect.gen(function* () {
      const address = StreamAddress.state("state-malformed", options);
      const raw = StreamAddress.json(address.id, { schema: Schema.Unknown });
      yield* Streams.create(raw);
      let { offset } = yield* Streams.head(raw);

      for (const item of [
        { ...story, value: { id: "bad", title: "visible" } },
        { ...comment, key: 3 },
        { ...comment, headers: {} },
        { ...comment, headers: { operation: "truncate" } },
        { ...comment, headers: { operation: "upsert", control: "truncate" } },
        { headers: { control: "truncate" } },
      ]) {
        const appended = yield* Streams.append(raw, [item]);
        const error = yield* Streams.collect(address, { offset }).pipe(Effect.flip);
        expect(Schema.is(DecodeFault)(error)).toBe(true);
        offset = appended.offset;
      }
    }),
  );
});

baseIt.effect("decodes foreign-writer optional headers and delete null values", () =>
  Effect.gen(function* () {
    expect(
      yield* Schema.decodeEffect(stories.codec)(
        '{"type":"story","key":"7","value":{"id":7,"title":"first"},"headers":{"operation":"upsert","offset":"0000000000000007","timestamp":"2026-09-20T10:00:00Z"}}',
      ),
    ).toEqual({
      type: "story",
      key: "7",
      value: { id: 7, title: "first" },
      headers: {
        operation: "upsert",
        offset: "0000000000000007",
        timestamp: "2026-09-20T10:00:00Z",
      },
    });
    expect(
      yield* Schema.decodeEffect(stories.codec)(
        '{"type":"story","key":"8","value":null,"old_value":{"id":8,"title":"second"},"headers":{"operation":"delete"}}',
      ),
    ).toEqual({
      type: "story",
      key: "8",
      old_value: { id: 8, title: "second" },
      headers: { operation: "delete" },
    });
  }),
);

baseIt("decodes 0.18 events that carry the offset and from headers", () => {
  // 0.18 wrote the source position to `headers.offset` and accepted `headers.from`.

  const upsert = {
    type: "story",
    key: "7",
    value: { id: 7, title: "first" },
    headers: { operation: "upsert", offset: "source:4", txid: "source:4:0", from: "source" },
  };

  const remove = {
    type: "story",
    key: "8",
    headers: { operation: "delete", offset: "source:4", txid: "source:4:1", from: "source" },
  };

  expect(Schema.decodeSync(stories.codec)(JSON.stringify(upsert))).toEqual({
    type: "story",
    key: "7",
    value: { id: 7, title: "first" },
    headers: { operation: "upsert", offset: "source:4", txid: "source:4:0" },
  });
  expect(Schema.decodeSync(stories.codec)(JSON.stringify(remove))).toEqual({
    type: "story",
    key: "8",
    headers: { operation: "delete", offset: "source:4", txid: "source:4:1" },
  });
  expect(
    Schema.decodeSync(stories.codec)(
      JSON.stringify({ headers: { control: "snapshot-start", offset: "source:4" } }),
    ),
  ).toEqual({ headers: { control: "snapshot-start", offset: "source:4" } });
});

baseIt("decodes key-only deletes without inventing an old row", () => {
  const change = { type: "story", key: "8", headers: { operation: "delete" } } as const;
  expect(Schema.decodeSync(stories.codec)(JSON.stringify(change))).toEqual(change);
});

baseIt("normalizes Durable State insert, update, and upsert operations", () => {
  for (const operation of ["insert", "update", "upsert"] as const) {
    const decoded = Schema.decodeSync(stories.codec)(
      JSON.stringify({
        type: "story",
        key: "7",
        value: { id: 7, title: operation },
        headers: { operation },
      }),
    );

    expect(decoded).toMatchObject({ headers: { operation: "upsert" } });
  }

  const encoded = Schema.encodeSync(stories.codec)({
    type: "story",
    key: "7",
    value: { id: 7, title: "canonical" },
    headers: { operation: "upsert" },
  });

  expect(
    Schema.decodeSync(
      Schema.fromJsonString(
        Schema.Struct({ headers: Schema.Struct({ operation: Schema.String }) }),
      ),
    )(Schema.decodeUnknownSync(Schema.String)(encoded)).headers.operation,
  ).toBe("upsert");
});
