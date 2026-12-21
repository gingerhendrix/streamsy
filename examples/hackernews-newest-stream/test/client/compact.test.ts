/* oxlint-disable effecttsgo/async-function -- Bun tests own the HTTP server and runtime lifetime. */
import { expect, test } from "vitest";
import { DurableState } from "@streamsy/core";
import { HttpRouter } from "effect/http";
import { Array, Effect, Order } from "effect";
import { createHnDb } from "../../src/client/db.ts";
import { stateRoute } from "../../src/server/http.ts";
import { HackerNewsStories } from "../../src/server/stories.ts";
import { demoHarness, story } from "../../src/server/test-support.ts";

const compactAll = Effect.gen(function* () {
  const stories = (yield* HackerNewsStories).singleton;
  const { offset } = yield* stories.head();

  return yield* stories.compact({ through: offset });
});

// `@durable-streams/state` 0.3.2 throws on a `reset` that comes before it has a row, so this
// fails when a compact stores one.
test("a new StreamDB loads a compacted stream and follows it", async () => {
  const h = await demoHarness();

  const web = HttpRouter.toWebHandler(stateRoute.pipe(HttpRouter.provideRequest(h.clientLayer)), {
    disableLogger: true,
  });

  const server = Bun.serve({ port: 0, fetch: (request) => web.handler(request) });
  const db = createHnDb(server.url.origin);

  const titles = () =>
    Array.sort(
      Array.map([...db.collections.stories.values()], ({ title }) => title),
      Order.String,
    );

  try {
    await h.append([DurableState.upsert("hn-story", story(1, 10, "one"))]);
    await h.append([DurableState.upsert("hn-story", story(2, 10, "two"))]);
    await h.append([DurableState.upsert("hn-story", story(2, 10, "two again"))]);
    await h.append([DurableState.remove("hn-story", 1)]);
    expect(await h.runtime.runPromise(compactAll)).toEqual({ removed: 4 });

    await db.preload();
    expect(titles()).toEqual(["two again"]);

    await h.append([DurableState.upsert("hn-story", story(3, 10, "three"))]);
    await expect.poll(titles).toEqual(["three", "two again"]);
  } finally {
    db.close();
    await server.stop(true);
    await web.dispose();
    await h.close();
  }
});
