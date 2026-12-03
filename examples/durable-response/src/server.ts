import { BunCrypto } from "@effect/platform-bun";
import { Streamsy } from "@streamsy/core";
import { Http } from "@streamsy/http";
import { listener } from "@streamsy/http/bun";
import { BunStorage } from "@streamsy/storage/bun";
import { Layer } from "effect";
import { generationsLayer } from "./generations.ts";
import { scriptedModel } from "./model.ts";
import { routes } from "./routes.ts";
import { Responses } from "./streams.ts";

/** The same SQLite/Http.serve Bun host is used by the executable and HTTP proofs. */
export const server = (options: { database: string; port: number; paceMs?: number }) => {
  const storage = BunStorage.layer(Streamsy.group(Responses), {
    client: { filename: options.database },
  });

  return Http.serve(routes).pipe(
    Layer.provide(listener({ port: options.port, hostname: "127.0.0.1", idleTimeout: 60 })),
    Layer.provide(generationsLayer),
    Layer.provide(scriptedModel(options.paceMs)),
    Layer.provide([storage, BunCrypto.layerSecureRandom]),
  );
};
