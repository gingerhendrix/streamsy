import { memoryStorageLayer as memoryStorage, ZERO_OFFSET } from "@streamsy/core/internal";
import { routes as protocolRoutes } from "../../src/adapter.ts";
// oxlint-disable effecttsgo/async-function -- Web boundary tests use requests and response body promises.
import { expect, it } from "vitest";
import { Effect, Layer, Schema } from "effect";
import { StreamId, StorageOwner } from "@streamsy/core";
import { ownerParts } from "@streamsy/core/internal";
import { MemoryStorage } from "@streamsy/core";
import { Protocol, StreamsReader, StreamsWriter } from "@streamsy/core/protocol";
import { faultyStorage } from "@streamsy/core/testing";
import { HttpRouter } from "effect/http";
import { read } from "../../src/protocol/read.ts";

it("rejects malformed cursor and producer tuple fields at ingress", async () => {
  const edge = HttpRouter.toWebHandler(
    protocolRoutes({}).pipe(Layer.provideMerge(MemoryStorage.layerProtocol())),
    { disableLogger: true },
  );

  try {
    await edge.handler(new Request("http://x/s", { method: "PUT" }));

    for (const cursor of [
      "",
      "NaN",
      "Infinity",
      "c1",
      "1x",
      "-1",
      "1.5",
      "01",
      "9007199254740992",
    ]) {
      const response = await edge.handler(
        new Request(`http://x/s?offset=-1&live=long-poll&cursor=${cursor}`),
      );

      expect(response.status).toBe(400);
      expect(await response.text()).toBe("Invalid cursor");
    }

    for (const field of ["producer-epoch", "producer-seq"]) {
      for (const value of ["-1", "1.5", "01", "NaN", "9007199254740992"]) {
        const response = await edge.handler(
          new Request("http://x/s", {
            method: "POST",
            headers: {
              "producer-id": "p",
              "producer-epoch": "0",
              "producer-seq": "0",
              [field]: value,
            },
            body: "x",
          }),
        );

        expect(response.status).toBe(400);
        expect(await response.text()).toBe("Invalid producer headers");
      }
    }
  } finally {
    await edge.dispose();
  }
});

it("Stream-Expected-Offset: -1 appends only if nothing was ever appended", async () => {
  const edge = HttpRouter.toWebHandler(
    protocolRoutes({}).pipe(Layer.provideMerge(MemoryStorage.layerProtocol())),
    { disableLogger: true },
  );

  const append = (expected: string) =>
    edge.handler(
      new Request("http://x/s", {
        method: "POST",
        headers: { "content-type": "text/plain", "stream-expected-offset": expected },
        body: "x",
      }),
    );

  try {
    await edge.handler(
      new Request("http://x/s", { method: "PUT", headers: { "content-type": "text/plain" } }),
    );
    const invalid = await append("now");
    expect(invalid.status).toBe(400);
    expect(await invalid.text()).toBe("Invalid expected offset");

    const first = await append("-1");
    expect(first.status).toBe(204);
    const tail = first.headers.get("stream-next-offset");
    expect(tail).toBe("0000000000000001_0000000000000000");

    const second = await append("-1");
    expect(second.status).toBe(409);
    expect(second.headers.get("stream-next-offset")).toBe(tail);
  } finally {
    await edge.dispose();
  }
});

it("reads the unread body to its end when an append is rejected at ingress", async () => {
  const edge = HttpRouter.toWebHandler(
    protocolRoutes({}).pipe(Layer.provideMerge(MemoryStorage.layerProtocol())),
    { disableLogger: true },
  );

  try {
    await edge.handler(new Request("http://x/s", { method: "PUT" }));

    const rejected: ReadonlyArray<Record<string, string>> = [
      { "producer-id": "p", "producer-epoch": "x", "producer-seq": "0" },
      { "stream-expected-offset": "nope" },
    ];

    for (const headers of rejected) {
      let pulls = 0;
      let cancelled = false;

      const request = new Request("http://x/s", {
        method: "POST",
        headers,
        body: new ReadableStream<Uint8Array>({
          pull: (controller) => {
            pulls += 1;

            if (pulls < 3) controller.enqueue(new Uint8Array([pulls]));
            else controller.close();
          },
          cancel: () => {
            cancelled = true;
          },
        }),
      });

      const response = await edge.handler(request);
      expect(response.status).toBe(400);
      expect(request.bodyUsed).toBe(true);
      expect(pulls).toBe(3);
      expect(cancelled).toBe(false);
    }
  } finally {
    await edge.dispose();
  }
});

for (const when of ["before", "after"] as const) {
  it(`maps ${when}-commit StorageFault to 500 without an opaque append retry`, async () => {
    const layer = Protocol.layer().pipe(
      Layer.provide(faultyStorage(memoryStorage(), { failOn: 2, when })),
    );

    const edge = HttpRouter.toWebHandler(protocolRoutes({}).pipe(Layer.provideMerge(layer)), {
      disableLogger: true,
    });

    try {
      await edge.handler(
        new Request("http://x/s", { method: "PUT", headers: { "content-type": "text/plain" } }),
      );

      const failed = await edge.handler(
        new Request("http://x/s", {
          method: "POST",
          headers: { "content-type": "text/plain" },
          body: "once",
        }),
      );

      expect(failed.status).toBe(500);
      expect(await failed.text()).toBe("Internal server error");
      expect(failed.headers.get("x-content-type-options")).toBe("nosniff");
      const result = await edge.handler(new Request("http://x/s"));
      expect(await result.text()).toBe(when === "after" ? "once" : "");
    } finally {
      await edge.dispose();
    }
  });
}

it("keeps long-poll transport-neutral and forwards a valid cursor", () =>
  Effect.runPromise(
    Effect.gen(function* () {
      let observed: import("@streamsy/core").ReadNextOptions | undefined;

      const reader = StreamsReader.of({
        head: () =>
          Effect.succeed({ closed: false, contentType: "text/plain", offset: ZERO_OFFSET }),
        read: () => Effect.die("unexpected catch-up"),
        readNext: (_id, options) =>
          Effect.sync(() => {
            observed = options;

            return {
              contentType: "text/plain",
              timedOut: true,
              closed: false,
              messages: [],
              nextOffset: ZERO_OFFSET,
              upToDate: true,
              cursor: "42",
            };
          }),
      });

      const response = yield* read(
        reader,
        StreamId.make("s"),
        new URL(`http://x/s?offset=${ZERO_OFFSET}&live=long-poll&cursor=12`),
        new Headers(),
        "private",
      );

      expect(observed).toEqual({ offset: ZERO_OFFSET, cursor: "12" });
      expect(response.status).toBe(204);

      if (!(response instanceof Response)) throw new Error("Expected empty Web response");
      expect(response.headers.get("stream-cursor")).toBe("42");
      expect(response.headers.get("cache-control")).toBe("no-store");
    }),
  ));

const inspectedLayer = MemoryStorage.layerProtocol();

it("preserves close-only sequence lowering and unpersisted fresh tuple on an already closed stream", () =>
  Effect.runPromise(
    Effect.gen(function* () {
      const { storage } = ownerParts(yield* StorageOwner);
      const writer = yield* StreamsWriter;
      const id = StreamId.make("s");
      yield* writer.create(id, { contentType: "text/plain" });
      yield* writer.append(id, {
        data: new TextEncoder().encode("x"),
        contentType: "text/plain",
        seq: "z",
      });
      expect(
        yield* writer.append(id, {
          data: new Uint8Array(),
          contentType: "other",
          seq: "a",
          close: true,
        }),
      ).toMatchObject({ _tag: "Appended", closed: true });
      const record = yield* storage.record(id);
      expect(record).toMatchObject({ _tag: "Some", value: { lifecycle: { lastSeq: "a" } } });
      const producer = { producerId: "fresh", producerEpoch: 0, producerSeq: 0 };
      expect(
        yield* writer.append(id, {
          data: new Uint8Array(),
          contentType: "other",
          close: true,
          producer,
        }),
      ).toMatchObject({ _tag: "Appended", closed: true });
      expect(
        yield* Effect.flip(
          writer.append(id, {
            data: new Uint8Array(),
            contentType: "other",
            close: true,
            producer: { ...producer, producerSeq: 1 },
          }),
        ),
      ).toMatchObject({ _tag: "ProducerGap", expectedSeq: 0, receivedSeq: 1 });
    }).pipe(
      // oxlint-disable-next-line effecttsgo/strict-effect-provide -- This test is the runtime owner and provides its complete layer here.
      Effect.provide(inspectedLayer),
    ),
  ));

it("caps catch-up pages while live reads return the entire available burst", () =>
  Effect.runPromise(
    Effect.gen(function* () {
      const writer = yield* StreamsWriter;
      const reader = yield* StreamsReader;
      const id = StreamId.make("burst");
      yield* writer.create(id, {
        contentType: "application/json",
        initialData: new TextEncoder().encode("[1,2,3]"),
      });
      const first = yield* reader.read(id);
      expect(first.messages).toHaveLength(1);
      expect(first.upToDate).toBe(false);
      const second = yield* reader.read(id, { offset: first.nextOffset });
      expect(second.messages).toHaveLength(1);
      expect(second.nextOffset > first.nextOffset).toBe(true);
      const live = yield* reader.readNext(id, { offset: ZERO_OFFSET });

      expect(live.messages).toHaveLength(3);

      return undefined;
    }).pipe(
      // oxlint-disable-next-line effecttsgo/strict-effect-provide -- This test owns the memory runtime.
      Effect.provide(MemoryStorage.layerProtocol({ readLimit: 1 })),
    ),
  ));

it("HTTP catch-up omits up-to-date until the server page reaches the tail", async () => {
  const edge = HttpRouter.toWebHandler(
    protocolRoutes({}).pipe(Layer.provideMerge(MemoryStorage.layerProtocol({ readLimit: 1 }))),
    { disableLogger: true },
  );

  try {
    await edge.handler(
      new Request("http://example.test/pages", {
        method: "PUT",
        headers: { "content-type": "application/json" },
        body: "[1,2]",
      }),
    );
    const first = await edge.handler(new Request("http://example.test/pages?offset=-1"));
    expect(await first.json()).toEqual([1]);
    expect(first.headers.has("stream-up-to-date")).toBe(false);

    const second = await edge.handler(
      new Request(`http://example.test/pages?offset=${first.headers.get("stream-next-offset")}`),
    );

    expect(await second.json()).toEqual([2]);
    expect(second.headers.get("stream-up-to-date")).toBe("true");
  } finally {
    await edge.dispose();
  }
});

it("the default catch-up page holds 1000 messages", () =>
  Effect.runPromise(
    Effect.gen(function* () {
      const writer = yield* StreamsWriter;
      const reader = yield* StreamsReader;
      const id = StreamId.make("default-page");
      yield* writer.create(id, {
        contentType: "application/json",
        initialData: new TextEncoder().encode(
          yield* Schema.encodeEffect(Schema.fromJsonString(Schema.Array(Schema.Finite)))(
            Array.from({ length: 1001 }, (_, n) => n),
          ),
        ),
      });
      const first = yield* reader.read(id);
      expect(first.messages).toHaveLength(1000);
      expect(first.upToDate).toBe(false);
      const last = yield* reader.read(id, { offset: first.nextOffset });
      expect(last.messages).toHaveLength(1);
      expect(last.upToDate).toBe(true);
    }).pipe(
      // oxlint-disable-next-line effecttsgo/strict-effect-provide -- This test owns the memory runtime.
      Effect.provide(MemoryStorage.layerProtocol()),
    ),
  ));

it("SSE closes its body normally at the configured deadline", async () => {
  const edge = HttpRouter.toWebHandler(
    protocolRoutes({ sseDeadlineMs: 20 }).pipe(Layer.provideMerge(MemoryStorage.layerProtocol())),
    { disableLogger: true },
  );

  try {
    await edge.handler(new Request("http://example.test/deadline", { method: "PUT" }));

    const response = await edge.handler(
      new Request("http://example.test/deadline?offset=-1&live=sse"),
    );

    expect(response.status).toBe(200);
    const reader = response.body!.getReader();
    let chunks = 0;

    while (!(await reader.read()).done) chunks++;
    expect(await reader.closed).toBeUndefined();
    expect(chunks).toBeGreaterThan(0);
  } finally {
    await edge.dispose();
  }
});

it("GET, POST and DELETE use their protocol call without extra HEAD requests", async () => {
  let heads = 0;

  const readers = Layer.effect(
    StreamsReader,
    Effect.gen(function* () {
      const reader = yield* StreamsReader;

      return StreamsReader.of({
        ...reader,
        head: (id) => {
          heads++;

          return reader.head(id);
        },
      });
    }),
  ).pipe(Layer.provideMerge(MemoryStorage.layerProtocol()));

  const edge = HttpRouter.toWebHandler(protocolRoutes({}).pipe(Layer.provideMerge(readers)), {
    disableLogger: true,
  });

  try {
    await edge.handler(
      new Request("http://example.test/round-trips", {
        method: "PUT",
        headers: { "content-type": "text/plain" },
        body: "a",
      }),
    );

    for (const suffix of ["?offset=-1", "?offset=now", "?offset=-1&live=long-poll"]) {
      const response = await edge.handler(new Request(`http://example.test/round-trips${suffix}`));
      expect(response.status).toBe(200);
      expect(response.headers.get("content-type")).toBe("text/plain");
      await response.text();
    }

    expect(
      (
        await edge.handler(
          new Request("http://example.test/round-trips", {
            method: "POST",
            headers: { "content-type": "text/plain" },
            body: "b",
          }),
        )
      ).status,
    ).toBe(204);
    expect(
      (await edge.handler(new Request("http://example.test/round-trips", { method: "DELETE" })))
        .status,
    ).toBe(204);
    expect(heads).toBe(0);
  } finally {
    await edge.dispose();
  }
});
