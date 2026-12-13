// oxlint-disable effecttsgo/async-function -- Named Web boundary owns native request, response and handler disposal.
import { expect, it } from "vitest";
import { Effect, Layer } from "effect";
import { HttpRouter, HttpServerResponse } from "effect/http";
import { MemoryStorage } from "@streamsy/core";
import { routes } from "../src/adapter.ts";
import { Http } from "../src/index.ts";

it("the protocol preflight allows the fork headers", async () => {
  const web = HttpRouter.toWebHandler(
    routes({ prefix: "/streams" }).pipe(Layer.provideMerge(MemoryStorage.layerProtocol())),
    { disableLogger: true },
  );

  try {
    const response = await web.handler(
      new Request("http://host/streams/forks/a", {
        method: "OPTIONS",
        headers: {
          origin: "https://app.example.com",
          "access-control-request-method": "PUT",
          "access-control-request-headers":
            "stream-forked-from, stream-fork-offset, stream-fork-sub-offset",
        },
      }),
    );

    expect(response.status).toBe(204);
    const allowed = response.headers.get("access-control-allow-headers")?.split(", ");
    expect(allowed).toEqual(
      expect.arrayContaining([
        "Stream-Forked-From",
        "Stream-Fork-Offset",
        "Stream-Fork-Sub-Offset",
      ]),
    );
  } finally {
    await web.dispose();
  }
});

it("Http.get reads an unread body to its end before it answers 405", async () => {
  const web = HttpRouter.toWebHandler(
    Http.get("/value", Effect.succeed(HttpServerResponse.text("ok"))),
    { disableLogger: true },
  );

  let pulls = 0;

  const body = new ReadableStream<Uint8Array>({
    pull: (controller) => {
      pulls += 1;

      if (pulls <= 3) controller.enqueue(new Uint8Array([pulls]));
      else controller.close();
    },
  });

  try {
    const response = await web.handler(new Request("http://host/value", { method: "POST", body }));

    expect(response.status).toBe(405);
    expect(response.headers.get("allow")).toBe("GET, HEAD");
    expect(pulls).toBe(4);
  } finally {
    await web.dispose();
  }
});
