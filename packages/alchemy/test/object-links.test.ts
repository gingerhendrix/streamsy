/* oxlint-disable effecttsgo/strict-effect-provide, unicorn/consistent-function-scoping -- Each test program is its own entry point, and the helpers stay beside the test that reads them. */
import { expect, it as baseIt } from "@effect/vitest";
import { Effect, Layer, Schema } from "effect";
import { HttpRouter, HttpServerRequest, HttpServerResponse } from "effect/http";
import { MemoryStorage, Streamsy, Frontier } from "@streamsy/core";
// The @streamsy/cloudflare root loads `cloudflare:workers`, which Bun cannot
// load. The portable entry does not.
import { AlarmSlot, type ObjectFetch, ObjectLink, Placement } from "@streamsy/cloudflare/portable";
import { objectTransportError } from "@streamsy/cloudflare/host";
import { objectHandlers } from "../src/cloudflare.ts";
import { noCallbacks } from "./support/runtime.ts";

class Notes extends Streamsy.json<Notes>()("ObjectLinks/Notes", "notes/:user", {
  params: { user: Schema.String },
  schema: Schema.String,
}) {}

class Inbox extends Frontier.stream<Inbox>()("ObjectLinks/Inbox", "inbox/:user", {
  params: { user: Schema.String },
}) {}

class Other extends Streamsy.json<Other>()("ObjectLinks/Other", "other/:user", {
  params: { user: Schema.String },
  schema: Schema.String,
}) {}

const placement = Placement.byRoute([
  Placement.rule({ stream: Notes, owner: ({ user }) => `user-${user}` }),
  Placement.rule({ stream: Inbox, owner: ({ user }) => `user-${user}` }),
]);

const link = ObjectLink.make({
  group: Streamsy.group(Notes, Inbox),
  prefix: "/__link",
  placement,
  access: "full",
});

interface Owner {
  readonly handler: (request: Request) => Promise<Response>;
  readonly dispose: () => Promise<void>;
}

/** The owner mount of `link` over its own memory storage, as one owner object serves it. */
const ownerObject = (): Owner => {
  const web = HttpRouter.toWebHandler(
    link.routes.pipe(Layer.provideMerge(MemoryStorage.layer(Streamsy.group(Notes, Inbox)))),
    { disableLogger: true },
  );

  return { handler: (request) => web.handler(request), dispose: () => web.dispose() };
};

/** One owner object for each name. `names` records each object call. */
const owners = () => {
  const names: Array<string> = [];
  const objects = new Map<string, Owner>();

  const fetch: ObjectFetch = (name, request) =>
    Effect.tryPromise({
      try: () => {
        names.push(name);
        const object = objects.get(name) ?? ownerObject();
        objects.set(name, object);

        return object.handler(request);
      },
      catch: (cause) => objectTransportError(request, cause),
    });

  const dispose = Effect.suspend(() =>
    Effect.forEach(objects.values(), (object) => Effect.promise(() => object.dispose()), {
      concurrency: "unbounded",
    }),
  );

  return { names, fetch, dispose };
};

const slot = Layer.succeed(AlarmSlot, {
  current: Effect.succeedNone,
  arm: () => Effect.void,
  clear: Effect.void,
});

const get = (handlers: Effect.Success<ReturnType<typeof objectHandlers>>, path: string) =>
  handlers.fetch.pipe(
    Effect.provideService(
      HttpServerRequest.HttpServerRequest,
      HttpServerRequest.fromWeb(new Request(`https://streamsy.internal${path}`)),
    ),
    Effect.map((response) => response.status),
  );

baseIt.live("the Alchemy host refuses a clash and serves linked streams to its app", () =>
  Effect.gen(function* () {
    const owner = owners();
    yield* Effect.addFinalizer(() => owner.dispose);

    const probe = HttpRouter.add(
      "GET",
      "/probe",
      Effect.flatMap(Notes, (service) => service.at({ user: "ann" }).create()).pipe(
        Effect.as(HttpServerResponse.text("ok")),
        Effect.orDie,
      ),
    );

    const clashing = yield* objectHandlers({
      app: probe,
      layer: MemoryStorage.layer(Streamsy.group(Notes)).pipe(
        Layer.provideMerge(MemoryStorage.layerProtocol()),
      ),
      links: [link.client(owner.fetch)],
      alarm: slot,
    }).pipe(Effect.provide(noCallbacks));

    expect(yield* get(clashing, "/probe")).toBe(503);

    const linked = yield* objectHandlers({
      app: probe,
      layer: MemoryStorage.layer(Streamsy.group(Other)).pipe(
        Layer.provideMerge(MemoryStorage.layerProtocol()),
      ),
      links: [link.client(owner.fetch)],
      alarm: slot,
    }).pipe(Effect.provide(noCallbacks));

    expect(yield* get(linked, "/probe")).toBe(200);
    expect(owner.names).toEqual(["user-ann"]);
  }),
);
