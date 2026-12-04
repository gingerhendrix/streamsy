import { expect, it as baseIt } from "@effect/vitest";
import { Array, Effect, Layer, Schema } from "effect";
import { HttpRouter } from "effect/http";
import { MemoryStorage, Offset, StreamId, Streamsy, Frontier } from "@streamsy/core";
import { Http } from "../src/index.ts";

class Files extends Streamsy.json<Files>()(
  "FrontierStream/Files",
  "users/:user/folders/:folder/files",
  {
    params: { user: Schema.String, folder: Schema.String },
    schema: Schema.Struct({ path: Schema.String }),
  },
) {}

class UserFrontier extends Frontier.stream<UserFrontier>()(
  "FrontierStream/UserFrontier",
  "users/:user/wake",
  {
    params: { user: Schema.String },
  },
) {}

const streams = Streamsy.group(Files, UserFrontier);

const annId = Files.address({ user: "ann", folder: "docs" }).id;

baseIt.live("HTTP applies a literal access policy to wake and source streams", () =>
  Effect.gen(function* () {
    const edge = yield* Effect.acquireRelease(
      Effect.sync(() =>
        HttpRouter.toWebHandler(
          Http.routes(streams, { prefix: "/streams", access: "full" }).pipe(
            HttpRouter.provideRequest(MemoryStorage.layer(streams)),
          ),
          { disableLogger: true },
        ),
      ),
      (acquired) => Effect.promise(() => acquired.dispose()),
    );

    const request = (path: string, method: string, body?: string) =>
      Effect.promise(() =>
        edge.handler(
          new Request(`http://host/streams/${path}`, {
            method,
            // oxlint-disable-next-line unicorn/no-invalid-fetch-options -- Only writes pass a body.
            body,
            headers: { "content-type": "application/json" },
          }),
        ),
      );

    const body = yield* Schema.encodeEffect(Schema.fromJsonString(Schema.Unknown))([row(annId)]);

    expect((yield* request(annId, "PUT")).status).toBe(201);
    expect((yield* request("users/ann/wake", "PUT")).status).toBe(201);
    expect((yield* request("users/ann/wake", "POST", body)).status).toBe(204);
    expect((yield* request("users/ann/wake", "DELETE")).status).toBe(204);
    expect((yield* request("users/ann/wake?offset=-1", "GET")).status).toBe(404);
  }),
);

baseIt.live("an internal mount opens wake writes; the public mount still refuses them", () =>
  Effect.gen(function* () {
    const storage = MemoryStorage.layer(streams);

    const routes = Layer.mergeAll(
      Http.routes(streams, { prefix: "/streams", access: "read" }),
      Http.routes(streams, {
        prefix: "/__wake",
        access: (stream) => (stream === UserFrontier ? "full" : "read"),
      }),
    );

    const edge = yield* Effect.acquireRelease(
      Effect.sync(() =>
        HttpRouter.toWebHandler(routes.pipe(HttpRouter.provideRequest(storage)), {
          disableLogger: true,
        }),
      ),
      (acquired) => Effect.promise(() => acquired.dispose()),
    );

    const row = yield* Schema.encodeEffect(Schema.fromJsonString(Schema.Unknown))([
      {
        type: "stream",
        key: annId,
        value: { stream: annId, offset: "0000000000000001_0000000000000000" },
        headers: { operation: "upsert" },
      },
    ]);

    const producer = { "producer-id": "files-wake", "producer-epoch": "1", "producer-seq": "0" };

    const request = (path: string, method: string, headers: Record<string, string> = {}) =>
      Effect.promise(() =>
        edge.handler(
          new Request(`http://host${path}`, {
            method,
            // oxlint-disable-next-line unicorn/no-invalid-fetch-options -- Only writes pass a body.
            body: method === "POST" ? row : undefined,
            headers: { "content-type": "application/json", ...headers },
          }),
        ),
      );

    expect((yield* request("/streams/users/ann/wake", "PUT")).status).toBe(405);
    expect((yield* request("/__wake/users/ann/wake", "PUT")).status).toBe(201);
    expect((yield* request("/streams/users/ann/wake", "POST", producer)).status).toBe(405);
    expect((yield* request("/__wake/users/ann/wake", "POST", producer)).status).toBe(200);
    // A retry of the same producer tuple is a duplicate and writes nothing.
    expect((yield* request("/__wake/users/ann/wake", "POST", producer)).status).toBe(204);
    expect((yield* request(`/__wake/${annId}`, "PUT")).status).toBe(405);

    const read = yield* request("/streams/users/ann/wake?offset=-1", "GET");
    expect(read.status).toBe(200);

    const events = yield* Schema.decodeEffect(
      Schema.fromJsonString(Schema.Array(Schema.Struct({ key: Schema.String }))),
    )(yield* Effect.promise(() => read.text()));

    expect(Array.map(events, (event) => event.key)).toEqual([annId]);
  }),
);

const row = (key: string) => ({
  type: "stream" as const,
  key,
  value: { stream: StreamId.make(key), offset: Offset.make("0000000000000001_0000000000000000") },
  headers: { operation: "upsert" as const },
});
