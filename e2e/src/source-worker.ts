import * as Cloudflare from "@alchemy.run/cloudflare";
import { Effect } from "effect";
import { Http } from "@streamsy/http";
import { Streamsy } from "@streamsy/core";
import * as Host from "@streamsy/alchemy/cloudflare";
// The portable entry, because Alchemy's plan and deploy import this module in Node.
import { Placement } from "@streamsy/cloudflare/portable";
import { DurableObjectStorage } from "@streamsy/storage/durable-object";
import {
  COMPATIBILITY_DATE,
  COMPATIBILITY_FLAGS,
  CONFORMANCE_LONG_POLL_TIMEOUT_MS,
} from "./contract.ts";

const streams = Streamsy.group(Streamsy.Wildcard);

/** The runtime phase alone reads raw Durable Object storage. */
export class StreamsObject extends Cloudflare.DurableObject<StreamsObject>()(
  "Streams",
  // oxlint-disable-next-line typescript/no-unsafe-class-instance-assignment -- RuntimeContext is only a requirement of the Effect. Alchemy provides it.
  Effect.gen(function* () {
    const state = yield* Cloudflare.DurableObjectState;

    return yield* Effect.succeed(
      Effect.suspend(() =>
        Host.objectHandlers({
          app: Http.routes(streams, { prefix: "/streams", access: "full" }),
          // Shared mode: the host books its alarm through the streamsy/wakeups callback.
          layer: DurableObjectStorage.layer(streams, {
            client: { storage: state.raw.storage },
            longPollTimeoutMs: CONFORMANCE_LONG_POLL_TIMEOUT_MS,
          }),
        }),
      ),
    );
  }),
) {}

const worker = Effect.gen(function* () {
  const objects = yield* StreamsObject;

  return {
    fetch: Host.router({
      objects,
      prefix: "/streams",
      placement: Placement.byKey(() => "conformance"),
    }),
  };
});

/** Effect-native source form selected by alchemy.source.run.ts. */
export const sourceWorker = (name: string) =>
  Cloudflare.Worker(
    "Server",
    {
      name,
      main: import.meta.url,
      compatibility: { date: COMPATIBILITY_DATE, flags: [...COMPATIBILITY_FLAGS] },
      workersDev: true,
    },
    worker,
  );
