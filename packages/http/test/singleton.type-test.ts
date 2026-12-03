/** `Serve.mount` takes a singleton stream at a path without params. */
import { Streamsy } from "@streamsy/core";
import { Schema } from "effect";
import { Serve } from "../src/index.ts";

class Feed extends Streamsy.json<Feed>()("serve/singleton.type-test/Feed", "feed", {
  schema: Schema.String,
}) {}

class Rows extends Streamsy.state<Rows>()("serve/singleton.type-test/Rows", "rows", {
  collections: { rows: { schema: Schema.Struct({ id: Schema.String }), key: "id" } },
}) {}

class Seats extends Streamsy.json<Seats>()("serve/singleton.type-test/Seats", "seats/:seat", {
  params: { seat: Schema.String },
  schema: Schema.String,
}) {}

export const feed = Serve.mount(Feed, "/feed");

export const rows = Serve.mount(Rows, "/rows");

export const seats = Serve.mount(Seats, "/seats/:seat");

// @ts-expect-error a singleton stream mounts at a path without params
Serve.mount(Feed, "/feed/:seat");

// @ts-expect-error a stream with params needs them in the path
Serve.mount(Seats, "/seats");
