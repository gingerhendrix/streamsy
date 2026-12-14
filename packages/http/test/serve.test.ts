import { Protocol } from "@streamsy/core/protocol";
import { routes as protocolRoutes } from "../src/adapter.ts";
import { Streamsy, MemoryStorage } from "@streamsy/core";
/* oxlint-disable effecttsgo/async-function -- These request tests own web handler disposal at the Web boundary. */
import { expect, test } from "vitest";
import { Context, Effect, Layer, Schema } from "effect";
import { HttpRouter, HttpServerRequest, HttpServerResponse } from "effect/http";
import { Http } from "../src/index.ts";

class stream extends Streamsy.json<stream>()("serve/serve.test/stream", "events/:seat", {
  params: { seat: Schema.String },
  schema: Schema.String,
}) {}

class rows extends Streamsy.state<rows>()("serve/serve.test/rows", "rows/:seat", {
  params: { seat: Schema.String },
  collections: { cards: { schema: Schema.Struct({ id: Schema.String }), key: "id" } },
}) {}

const protocol = MemoryStorage.layerProtocol();

const storage = Protocol.bind(protocol, Streamsy.group(stream, rows)).pipe(
  Layer.provideMerge(protocol),
);

class Seat extends Context.Service<Seat, { readonly seat: string }>()("test/Seat") {}

const auth = HttpRouter.middleware<{ provides: Seat }>()((handler) =>
  Effect.gen(function* () {
    const request = yield* HttpServerRequest.HttpServerRequest;

    if (request.headers.authorization !== "Bearer seat")
      return HttpServerResponse.empty({ status: 401 });

    return yield* handler.pipe(Effect.provideService(Seat, { seat: "mine" }));
  }),
);

function app() {
  return HttpRouter.toWebHandler(
    Layer.mergeAll(
      protocolRoutes(),
      Http.mount(stream, "/feed/:seat"),
      Http.mount(rows, "/state/:seat"),
      Http.get(
        "/me",
        Effect.flatMap(Seat, (p) => Http.read(stream.address(p))),
      ).pipe(Layer.provide(auth.layer)),
    ).pipe(HttpRouter.provideRequest(storage)),
    { disableLogger: true },
  );
}

test("Serve owns every method beneath the root protocol wildcard", async () => {
  const web = app();

  try {
    await web.handler(
      new Request("http://host/events/a", {
        method: "PUT",
        headers: { "content-type": "application/json" },
        body: '"one"',
      }),
    );
    expect(await (await web.handler(new Request("http://host/feed/a"))).json()).toEqual(["one"]);
    const head = await web.handler(new Request("http://host/feed/a", { method: "HEAD" }));
    expect(head.status).toBe(200);
    expect(head.headers.get("x-streamsy-stream-version")).toBeNull();
    expect(await head.text()).toBe("");

    for (const method of ["POST", "PUT", "DELETE", "OPTIONS"]) {
      const response = await web.handler(new Request("http://host/feed/a", { method }));
      expect(response.status).toBe(405);
      expect(response.headers.get("allow")).toBe("GET, HEAD");
    }

    expect(
      (await web.handler(new Request("http://host/events/a", { method: "HEAD" }))).status,
    ).toBe(200);
  } finally {
    await web.dispose();
  }
});

test("an address handler reads the middleware seat and unauthenticated requests get 401", async () => {
  const App = Layer.mergeAll(
    protocolRoutes({ prefix: "/_seed" }),
    Http.get(
      "/me",
      Effect.flatMap(Seat, (p) => Http.read(stream.address(p))),
    ),
  ).pipe(Layer.provide(auth.layer), HttpRouter.provideRequest(storage));

  const web = HttpRouter.toWebHandler(App, { disableLogger: true });

  try {
    const seed = await web.handler(
      new Request("http://host/_seed/events/mine", {
        method: "PUT",
        headers: { authorization: "Bearer seat", "content-type": "application/json" },
        body: '"private-seat-item"',
      }),
    );

    expect(seed.status).toBe(201);
    expect((await web.handler(new Request("http://host/me"))).status).toBe(401);
    expect((await web.handler(new Request("http://host/unknown"))).status).toBe(404);

    const response = await web.handler(
      new Request("http://host/me", { headers: { authorization: "Bearer seat" } }),
    );

    expect(response.status).toBe(200);
    expect(await response.json()).toEqual(["private-seat-item"]);
    expect(response.headers.get("x-streamsy-stream-contract")).toBeNull();
  } finally {
    await web.dispose();
  }
});

test("state reads answer as the protocol routes do and ignore the snapshot reset header", async () => {
  const web = app();

  try {
    await web.handler(
      new Request("http://host/rows/a", {
        method: "PUT",
        headers: { "content-type": "application/json" },
        body: "[]",
      }),
    );
    const response = await web.handler(new Request("http://host/state/a?offset=-1"));
    expect(response.status).toBe(200);
    expect(await response.json()).toEqual([]);
    expect(response.headers.get("x-streamsy-state-version")).toBeNull();
    expect(response.headers.get("x-streamsy-state-contract")).toBeNull();
    expect(
      (
        await web.handler(
          new Request("http://host/state/a", { headers: { "x-streamsy-state-reset": "snapshot" } }),
        )
      ).status,
    ).toBe(200);
    const invalid = await web.handler(new Request("http://host/state/a?offset=invalid"));
    expect(invalid.status).toBe(400);
    expect((await web.handler(new Request("http://host/state/a?cursor=invalid"))).status).toBe(400);
  } finally {
    await web.dispose();
  }
});

test("state serves stored controls beside changes", async () => {
  const web = app();

  const items = [
    { type: "cards", key: "x", value: { id: "x" }, headers: { operation: "upsert" } },
    { headers: { control: "reset", offset: "0" } },
    { headers: { control: "snapshot-start" } },
    { type: "cards", key: "y", value: { id: "y" }, headers: { operation: "upsert" } },
    { headers: { control: "snapshot-end" } },
  ];

  try {
    await web.handler(
      new Request("http://host/rows/b", {
        method: "PUT",
        headers: { "content-type": "application/json" },
        body: JSON.stringify(items),
      }),
    );
    const response = await web.handler(new Request("http://host/state/b?offset=-1"));
    expect(response.status).toBe(200);
    expect(await response.json()).toEqual(items);
  } finally {
    await web.dispose();
  }
});

test("value encodes canonical JSON and conditional HEAD", async () => {
  const web = HttpRouter.toWebHandler(
    Http.get(
      "/value",
      Http.value(
        Schema.Struct({ b: Schema.Finite, a: Schema.String }),
        Effect.succeed({ b: 2, a: "one" }),
      ),
    ),
    { disableLogger: true },
  );

  try {
    const response = await web.handler(new Request("http://host/value"));
    expect(await response.text()).toBe('{"a":"one","b":2}');
    const etag = response.headers.get("etag")!;

    const cached = await web.handler(
      new Request("http://host/value", {
        method: "HEAD",
        headers: { "if-none-match": `W/${etag}` },
      }),
    );

    expect(cached.status).toBe(304);
    expect(await cached.text()).toBe("");
  } finally {
    await web.dispose();
  }
});

test("path codecs transform strings and reject invalid requests", async () => {
  class numbered extends Streamsy.json<numbered>()("serve/serve.test/numbered", "numbers/:n", {
    params: { n: Schema.FiniteFromString },
    schema: Schema.String,
  }) {}

  const path: `/${string}` = "/numbers/:n";

  const web = HttpRouter.toWebHandler(
    Http.mount(numbered, path).pipe(
      HttpRouter.provideRequest(Protocol.bind(protocol, Streamsy.group(numbered))),
    ),
    { disableLogger: true },
  );

  try {
    expect((await web.handler(new Request("http://host/numbers/no"))).status).toBe(400);
    expect((await web.handler(new Request("http://host/numbers/1"))).status).toBe(404);
  } finally {
    await web.dispose();
  }
});

test("duplicate route shapes fail application construction", async () => {
  const web = HttpRouter.toWebHandler(
    Layer.mergeAll(Http.mount(stream, "/feed/:seat"), Http.mount(stream, "/feed/:seat")).pipe(
      HttpRouter.provideRequest(storage),
    ),
    { disableLogger: true },
  );

  try {
    let rejected = false;

    try {
      await web.handler(new Request("http://host/feed/a"));
    } catch {
      rejected = true;
    }

    expect(rejected).toBe(true);
  } finally {
    await web.dispose();
  }
});

test("decoded stream parameters differ from raw protocol ids for encoded segments", async () => {
  const web = app();

  try {
    for (const value of ["w 1", "α"]) {
      const segment = encodeURIComponent(value);
      expect(
        (
          await web.handler(
            new Request(`http://host/events/${segment}`, {
              method: "PUT",
              headers: { "content-type": "application/json" },
              body: '"raw-id"',
            }),
          )
        ).status,
      ).toBe(201);
      expect(
        await (await web.handler(new Request(`http://host/events/${segment}`))).json(),
      ).toEqual(["raw-id"]);
      expect((await web.handler(new Request(`http://host/feed/${segment}`))).status).toBe(404);
    }
  } finally {
    await web.dispose();
  }
});

test("CORS handles mount preflight and exposes the cursor headers", async () => {
  const web = HttpRouter.toWebHandler(
    Layer.mergeAll(
      Http.mount(stream, "/feed/:seat"),
      HttpRouter.cors({
        allowedOrigins: ["https://app.example.com"],
        allowedMethods: ["GET", "HEAD", "OPTIONS"],
        allowedHeaders: ["if-none-match"],
        exposedHeaders: ["stream-next-offset", "stream-cursor", "stream-up-to-date", "etag"],
      }),
    ).pipe(HttpRouter.provideRequest(storage)),
    { disableLogger: true },
  );

  try {
    const response = await web.handler(
      new Request("http://host/feed/a", {
        method: "OPTIONS",
        headers: {
          origin: "https://app.example.com",
          "access-control-request-method": "GET",
          "access-control-request-headers": "if-none-match",
        },
      }),
    );

    expect(response.status).toBe(204);
    expect(response.headers.get("access-control-allow-headers")).toContain("if-none-match");

    const read = await web.handler(
      new Request("http://host/feed/a", { headers: { origin: "https://app.example.com" } }),
    );

    expect(read.headers.get("access-control-expose-headers")).toContain("stream-next-offset");
    expect(read.headers.get("access-control-expose-headers")).toContain("stream-cursor");
  } finally {
    await web.dispose();
  }
});

test("a resume on an absent or removed stream answers as the protocol routes do", async () => {
  const web = app();

  try {
    expect((await web.handler(new Request("http://host/feed/absent?offset=-1"))).status).toBe(404);

    await web.handler(
      new Request("http://host/events/removed", {
        method: "PUT",
        headers: { "content-type": "application/json" },
        body: '"one"',
      }),
    );

    const first = await web.handler(new Request("http://host/feed/removed?offset=-1"));
    const offset = first.headers.get("stream-next-offset")!;
    await first.text();

    expect(
      (await web.handler(new Request("http://host/events/removed", { method: "DELETE" }))).status,
    ).toBe(204);

    for (const seat of ["removed", "absent"]) {
      const route = await web.handler(new Request(`http://host/events/${seat}?offset=${offset}`));
      const mounted = await web.handler(new Request(`http://host/feed/${seat}?offset=${offset}`));
      expect([404, 410]).toContain(mounted.status);
      expect(mounted.status).toBe(route.status);
    }
  } finally {
    await web.dispose();
  }
});

test("handlers compose with app routes and a read error answers in the protocol's form", async () => {
  const web = HttpRouter.toWebHandler(
    Layer.mergeAll(
      HttpRouter.add("GET", "/health", HttpServerResponse.text("ok")),
      HttpRouter.add(
        "GET",
        "/custom/:seat",
        Effect.flatMap(Http.params(stream), (p) => Http.read(stream.address(p))),
      ),
    ).pipe(HttpRouter.provideRequest(storage)),
    { disableLogger: true },
  );

  try {
    expect(await (await web.handler(new Request("http://host/health"))).text()).toBe("ok");
    expect(
      (
        await web.handler(
          new Request("http://host/custom/a", { headers: { "x-streamsy-stream-version": "2" } }),
        )
      ).status,
    ).toBe(404);
    const rejected = await web.handler(new Request("http://host/custom/a?offset=invalid"));
    expect(rejected.status).toBe(400);
    expect(rejected.headers.get("x-streamsy-stream-version")).toBeNull();
    expect(rejected.headers.get("x-content-type-options")).toBe("nosniff");
  } finally {
    await web.dispose();
  }
});

class ComputeFailed extends Schema.TaggedError<ComputeFailed, { readonly brand: unique symbol }>()(
  "ComputeFailed",
  {},
) {}

test("value handlers retain compute errors and answer an encode failure with 500", async () => {
  const web = HttpRouter.toWebHandler(
    Layer.mergeAll(
      Http.get(
        "/failed",
        Http.value(Schema.String, Effect.fail(new ComputeFailed())).pipe(
          Effect.catchTag("ComputeFailed", () =>
            Effect.succeed(HttpServerResponse.empty({ status: 502 })),
          ),
        ),
      ),
      Http.get("/invalid", Http.value(Schema.Finite, Effect.succeed(NaN))),
      // oxlint-disable-next-line effecttsgo/schema-number -- The schema must encode Infinity to reach the canonical JSON check.
      Http.get("/infinite", Http.value(Schema.Number, Effect.succeed(Infinity))),
      Http.get("/value", Http.value(Schema.String, Effect.succeed("ok"))),
    ),
    { disableLogger: true },
  );

  try {
    expect((await web.handler(new Request("http://host/failed"))).status).toBe(502);
    const invalid = await web.handler(new Request("http://host/invalid"));
    expect(invalid.status).toBe(500);
    expect(invalid.headers.get("cache-control")).toBe("no-store");

    // The schema encodes Infinity, so the canonical JSON step rejects it.
    const infinite = await web.handler(new Request("http://host/infinite"));
    expect(infinite.status).toBe(500);
    expect(infinite.headers.get("cache-control")).toBe("no-store");
    expect(await infinite.text()).toBe("Value cannot be encoded as finite JSON");

    const ignored = await web.handler(
      new Request("http://host/value", { headers: { "x-streamsy-value-contract": "old" } }),
    );

    expect(ignored.status).toBe(200);
    expect(ignored.headers.get("x-streamsy-value-contract")).toBeNull();
    expect(await ignored.text()).toBe('"ok"');
  } finally {
    await web.dispose();
  }
});
