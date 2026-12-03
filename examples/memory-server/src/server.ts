import { Http } from "@streamsy/http";
import { MemoryStorage, Streamsy } from "@streamsy/core";
import { Layer } from "effect";

const streams = Streamsy.group(Streamsy.Wildcard);

export const Server = Http.serve(Http.routes(streams, { access: "full" })).pipe(
  Layer.provide(MemoryStorage.layer(streams)),
);
