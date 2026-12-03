import { createStreamDB } from "@durable-streams/state/db";
import { hackerNewsState } from "../state-schema.ts";

// The installed binding writes the string event key into row.id, despite HnStory.id being typed number.
/** createStreamDB starts a fresh session at -1, then follows the live suffix. */
export function createHnDb(origin: string) {
  return createStreamDB({
    streamOptions: {
      url: new URL("/state/newest", origin).toString(),
      contentType: "application/json",
      warnOnHttp: false,
    },
    live: "long-poll",
    state: hackerNewsState,
  });
}

export type HnDb = ReturnType<typeof createHnDb>;
