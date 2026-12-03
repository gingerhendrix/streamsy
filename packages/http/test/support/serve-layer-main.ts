/**
 * A minimal long-running host for the `Http.serve` spawn tests: the protocol
 * routes over memory storage, served through `Http.serve`, and launched with
 * `Http.teardown`. The listener and `runMain` come from `./runtime.ts`.
 */
import { Config, Effect, Layer } from "effect";
import { HttpRouter, HttpServerResponse } from "effect/http";
import { ShutdownSignal, routes } from "../../src/adapter.ts";
import { MemoryStorage } from "@streamsy/core";
import { Http } from "../../src/index.ts";
import { listener, runMain } from "./runtime.ts";

// Reports the live-read count, so the test sends SIGTERM only once its poll is parked.
const Active = HttpRouter.add(
  "GET",
  "/active",
  Effect.gen(function* () {
    const signal = yield* ShutdownSignal;

    return HttpServerResponse.text(String(yield* signal.active));
  }),
);

const Listener = Layer.unwrap(Effect.map(Config.Port("PORT"), (port) => listener({ port })));

const Server = Http.serve(Layer.mergeAll(routes({ prefix: "/streams" }), Active), {
  disableLogger: true,
  disableListenLog: true,
}).pipe(
  Layer.provide(MemoryStorage.layerProtocol({ longPollTimeoutMs: 30_000 })),
  Layer.provide(Listener),
);

runMain(Layer.launch(Server), { teardown: Http.teardown });
