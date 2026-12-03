import { BunRuntime } from "@effect/platform-bun";
import { Http } from "@streamsy/http";
import { listener } from "@streamsy/http/bun";
import { Config, Effect, Layer } from "effect";
import { Server } from "./server.ts";

const Listener = Layer.unwrap(
  Effect.map(Config.Port("PORT").pipe(Config.withDefault(1337)), (port) =>
    listener({ port, hostname: "::", idleTimeout: 60, gracefulShutdownTimeout: 1000 }),
  ),
);

BunRuntime.runMain(Layer.launch(Server.pipe(Layer.provide(Listener))), {
  teardown: Http.teardown,
});
