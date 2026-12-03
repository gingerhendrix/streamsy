/**
 * Deno entry: `deno run --allow-all src/deno.ts`. SQLite runs on Deno's
 * `node:sqlite`, with the `nodeSqliteCompat` shim applied before each open.
 */
import { DenoRuntime } from "@effect/platform-deno";
import { SqliteClient } from "@effect/sql-sqlite-node";
import { Http } from "@streamsy/http";
import { listener } from "@streamsy/http/deno";
import { nodeSqliteCompat } from "@streamsy/storage/deno";
import { Effect, Layer } from "effect";
import * as Server from "./server.ts";

const Main = Server.layer(
  {
    runtime: "deno",
    drivers: {
      sqlite: (filename) => nodeSqliteCompat.pipe(Effect.andThen(SqliteClient.make({ filename }))),
    },
  },
  (port) => listener({ port }),
);

DenoRuntime.runMain(Layer.launch(Main), { teardown: Http.teardown });
