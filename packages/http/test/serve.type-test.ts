import { Protocol } from "@streamsy/core/protocol";
import { Streamsy, MemoryStorage } from "@streamsy/core";
import { Context, Effect, Layer, Schema } from "effect";
import { HttpRouter, HttpServerRequest, HttpServerResponse } from "effect/http";
import { listener } from "../src/bun.ts";
import { Http } from "../src/index.ts";

class stream extends Streamsy.json<stream>()("serve/serve.type-test/stream", "events/:seat", {
  params: { seat: Schema.String },
  schema: Schema.String,
}) {}

class state extends Streamsy.state<state>()("serve/serve.type-test/state", "rows/:seat", {
  params: { seat: Schema.String },
  collections: { rows: { schema: Schema.Struct({ id: Schema.String }), key: "id" } },
}) {}

Http.mount(stream, "/feed/:seat");

Http.mount(state, "/rows/:seat");

// @ts-expect-error wrong parameter
Http.mount(stream, "/feed/:wrong");

// @ts-expect-error missing parameter
Http.mount(stream, "/feed");

// @ts-expect-error extra parameter
Http.mount(stream, "/feed/:seat/:extra");

// @ts-expect-error optional parameters are not supported
Http.mount(stream, "/feed/:seat?");

void Http.read(state.address({ seat: "one" }));

// @ts-expect-error the stream's params decode the address
void Http.read(stream.address({ seat: 1 }));

class Seat extends Context.Service<Seat, { readonly seat: string }>()("Seat") {}

const mine = Http.get(
  "/me",
  Effect.flatMap(Seat, (p) => Http.read(stream.address(p))),
);

const protocol = MemoryStorage.layerProtocol();

const storage = Protocol.bind(protocol, Streamsy.group(stream, state)).pipe(
  Layer.provideMerge(protocol),
);

const unsafe = HttpRouter.toWebHandler(mine.pipe(HttpRouter.provideRequest(storage)));

// @ts-expect-error no auth supplied the seat; handler requires a context
void unsafe.handler(new Request("http://host/me"));

const auth = HttpRouter.middleware<{ provides: Seat }>()((handler) =>
  Effect.flatMap(HttpServerRequest.HttpServerRequest, (request) =>
    request.headers.authorization
      ? Effect.provideService(handler, Seat, { seat: "one" })
      : Effect.succeed(HttpServerResponse.empty({ status: 401 })),
  ),
);

const safe = HttpRouter.toWebHandler(
  mine.pipe(Layer.provide(auth.layer), HttpRouter.provideRequest(storage)),
);

void safe.handler(new Request("http://host/me"));

const missingSeat = Layer.launch(
  HttpRouter.serve(mine).pipe(Layer.provide(storage), Layer.provide(listener({ port: 0 }))),
);

// @ts-expect-error a runnable server still needs the seat
// oxlint-disable-next-line effecttsgo/missing-effect-context -- This negative type test deliberately omits Seat.
void Effect.runPromise(missingSeat);
