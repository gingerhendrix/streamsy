import { Schema } from "effect";
import { Http } from "@streamsy/http";
import { Streamsy } from "@streamsy/core";
import { DurableObjectStorage } from "@streamsy/storage/durable-object";
import { StreamsyObject } from "../../src/object.ts";

class Notes extends Streamsy.json<Notes>()("ObjectTypes/Notes", "notes", {
  schema: Schema.String,
}) {}

class Other extends Streamsy.bytes<Other>()("ObjectTypes/Other", "other", {}) {}

const group = Streamsy.group(Notes, Other);

const app = Http.routes(group, { access: "full" });

export const object = StreamsyObject.make<unknown, Streamsy.Services<typeof group>>({
  app,
  layer: (state) => DurableObjectStorage.layer(group, { client: { storage: state.storage } }),
});

export const missing = StreamsyObject.make<unknown, Streamsy.Services<typeof group>>({
  app,
  // @ts-expect-error Storage and Notes do not provide the Other stream required by the object.
  layer: (state) => DurableObjectStorage.layer(Notes, { client: { storage: state.storage } }),
});

export const defaultRequirements = StreamsyObject.make({
  // @ts-expect-error Specifying only Env uses R = never; stream requirements must be named too.
  // oxlint-disable-next-line effecttsgo/missing-layer-context -- This negative type test deliberately omits them.
  app,
  layer: (state) => DurableObjectStorage.layer(group, { client: { storage: state.storage } }),
});
