/** Deno entry: `deno run -A src/hosts/deno.ts`. */
import { DenoRuntime } from "@effect/platform-deno";
import { Http } from "@streamsy/http";
import { listener } from "@streamsy/http/deno";
import { nodeSqliteCompat } from "@streamsy/storage/deno";
import { Layer } from "effect";
import { hostLayer } from "./sqlite-host.ts";

const Host = hostLayer({
  listener: ({ port }) => listener({ port }),
  beforeOpen: nodeSqliteCompat,
});

DenoRuntime.runMain(Layer.launch(Host), { teardown: Http.teardown });
