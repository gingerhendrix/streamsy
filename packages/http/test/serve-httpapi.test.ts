/* oxlint-disable effecttsgo/async-function -- These tests own the Web request boundary. */
import { expect, test } from "vitest";
import { Layer, Schema } from "effect";
import { HttpRouter, Etag } from "effect/http";
import { HttpApi, HttpApiBuilder, HttpApiEndpoint, HttpApiGroup } from "effect/http-api";
import { BunServices, BunHttpPlatform } from "@effect/platform-bun";
import { Streamsy, MemoryStorage } from "@streamsy/core";
import { Http } from "../src/index.ts";

class Events extends Streamsy.json<Events>()("serve/httpapi/Events", "events/:seat", {
  params: { seat: Schema.String },
  schema: Schema.String,
}) {}

class Api extends HttpApi.make("ServeApi").add(
  HttpApiGroup.make("feed").add(
    HttpApiEndpoint.get("declared", "/declared/:seat", { params: { seat: Schema.String } }),
  ),
) {}

const Feed = HttpApiBuilder.group(Api, "feed", (handlers) =>
  handlers.handleRaw("declared", ({ params }) => Http.read(Events.address(params))),
);

test("handleRaw serves stream responses, and read errors answer in the protocol's form", async () => {
  const web = HttpRouter.toWebHandler(
    Layer.mergeAll(
      HttpApiBuilder.layer(Api),
      Http.routes(Streamsy.group(Events), { prefix: "/_seed", access: "full" }),
    ).pipe(
      Layer.provide(Feed),
      Layer.provide([BunServices.layer, BunHttpPlatform.layer, Etag.layer]),
      HttpRouter.provideRequest(MemoryStorage.layer(Streamsy.group(Events))),
    ),
    { disableLogger: true },
  );

  try {
    // An absent stream response passes through handleRaw.
    expect((await web.handler(new Request("http://host/declared/a"))).status).toBe(404);

    const seeded = await web.handler(
      new Request("http://host/_seed/events/a", {
        method: "PUT",
        headers: { "content-type": "application/json" },
        body: '"one"',
      }),
    );

    expect(seeded.status).toBe(201);
    const read = await web.handler(new Request("http://host/declared/a?offset=-1"));
    expect(read.status).toBe(200);
    expect(await read.json()).toEqual(["one"]);
    expect(read.headers.get("x-streamsy-stream-version")).toBeNull();

    const invalid = await web.handler(new Request("http://host/declared/a?offset=invalid"));
    expect(invalid.status).toBe(400);
  } finally {
    await web.dispose();
  }
});
