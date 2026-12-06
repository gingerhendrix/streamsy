/** The official server suite exercises the remote Layer through a local HTTP gateway. */
import { runConformanceTests } from "@durable-streams/server-conformance-tests";
import { afterAll, beforeAll, describe } from "vitest";
import { Effect, Layer } from "effect";
import { FetchHttpClient } from "effect/http";
import { Socket } from "effect/socket";
import { MemoryStorage } from "@streamsy/core";
import { RemoteStreams } from "@streamsy/http";
import { testHost, type TestHost } from "../../http/test/support/scoped-host.ts";

for (const live of ["long-poll", "websocket"] as const) {
  let backend: TestHost | undefined;

  let gateway: TestHost | undefined;

  // The memory backend answers `live=websocket` with 426, so websocket mode runs the fallback path.
  describe(`Official conformance through RemoteStreams (${live})`, () => {
    const config = { baseUrl: "" };
    beforeAll(() =>
      Effect.runPromise(
        Effect.gen(function* () {
          backend = yield* testHost({
            layer: MemoryStorage.layerProtocol({ longPollTimeoutMs: 1500 }),
            port: 0,
          });
          gateway = yield* testHost({
            layer: RemoteStreams.layerProtocol({
              baseUrl: new URL("/streams", backend.url).href,
              live,
            }).pipe(Layer.provide([FetchHttpClient.layer, Socket.layerWebSocketConstructorGlobal])),
            port: 0,
          });
          config.baseUrl = new URL(gateway.url).origin;
        }),
      ),
    );
    afterAll(() =>
      Effect.runPromise(
        (gateway?.stop ?? Effect.void).pipe(Effect.ensuring(backend?.stop ?? Effect.void)),
      ),
    );
    runConformanceTests(config);
  });
}
