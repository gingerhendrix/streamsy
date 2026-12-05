/* oxlint-disable effecttsgo/async-function -- The Worker router delegates to native fetch. */
import type {
  DurableObjectNamespace,
  DurableObjectState,
  ExportedHandler,
} from "@cloudflare/workers-types";
import { Effect, Layer, Option } from "effect";
import { HttpRouter, HttpServerResponse } from "effect/http";
import { Http } from "@streamsy/http";
import { StreamBusy, Streamsy } from "@streamsy/core";
import { CheckpointStore, Projection, StateTable } from "@streamsy/projection";
import { Placement, router, StreamsyObject } from "@streamsy/cloudflare";
import { DurableObjectStorage } from "@streamsy/storage/durable-object";
import {
  Accepted,
  Facts,
  Numbers,
  Rows,
  failedHandler,
  numbers,
  params,
  sums,
  table,
} from "./generation-outputs.ts";

interface Env {
  readonly OBJECT: DurableObjectNamespace;
  readonly GENERATION: number;
}

const group = Streamsy.group(Facts, Numbers, Rows, Accepted);

const owner = ({ workspace }: { readonly workspace: string }) => `workspace:${workspace}`;

const streams = router<Env>({
  namespace: (env) => env.OBJECT,
  prefix: "/streams",
  placement: Placement.byRoute([
    Placement.rule({ stream: Facts, owner }),
    Placement.rule({ stream: Numbers, owner }),
    Placement.rule({ stream: Rows, owner }),
    Placement.rule({ stream: Accepted, owner }),
  ]),
});

const layer = (state: DurableObjectState) =>
  CheckpointStore.layer.pipe(
    Layer.provideMerge(DurableObjectStorage.layer(group, { client: { storage: state.storage } })),
  );

const run = HttpRouter.add(
  "GET",
  "/proof/:generation/:mode",
  Effect.gen(function* () {
    const path = yield* HttpRouter.params;
    const generation = Number(path.generation);

    if (path.mode === "retire" || path.mode === "retire-busy") {
      const accepted = yield* Accepted;

      const retire = Projection.retire(numbers(true, generation), params, {
        generation: 1,
      });

      const result = yield* (
        path.mode === "retire-busy"
          ? retire.pipe(
              Effect.provideService(Accepted, {
                ...accepted,
                wire: { ...accepted.wire, remove: (id) => new StreamBusy({ id }) },
              }),
            )
          : retire
      ).pipe(Effect.result);

      return HttpServerResponse.jsonUnsafe(
        result._tag === "Success" ? result.success : { reason: result.failure.reason._tag },
      );
    }

    if (path.mode === "inspect-old") {
      const old = numbers(true, 1).at(params);
      const result = yield* CheckpointStore.use((store) => store.load(old)).pipe(Effect.result);

      return HttpServerResponse.jsonUnsafe(
        result._tag === "Success"
          ? { live: Option.isSome(result.success.record), token: result.success.token }
          : { phase: result.failure.phase, reason: result.failure.reason._tag },
      );
    }

    const bound = numbers(true, generation, path.mode === "fail").at(params);
    const result = yield* Projection.run(bound).pipe(Effect.result);
    const store = yield* CheckpointStore;
    const record = yield* store.load(bound);

    if (result._tag === "Failure")
      return HttpServerResponse.jsonUnsafe({
        handlerFailed: result.failure === failedHandler,
        checkpoint: Option.isSome(record.record),
      });

    yield* StateTable.migrate;
    yield* Projection.run(sums(generation).at(params));
    const materialized = table.at({ ...params, rev: generation });
    yield* Projection.run(materialized);

    return HttpServerResponse.jsonUnsafe({
      checkpoint: Option.isSome(record.record),
      count: (yield* materialized.get("sum", "a")).value?.count,
      replayed: result.success.items,
    });
  }).pipe(Effect.orDie),
);

export class GenerationObject extends StreamsyObject.make<
  Env,
  Layer.Success<ReturnType<typeof layer>>
>({
  layer,
  app: Layer.mergeAll(Http.routes(group, { prefix: "/streams", access: "full" }), run),
}) {}

const worker: ExportedHandler<Env> = {
  async fetch(request, env, ctx) {
    const url = new URL(request.url);

    const mode = url.pathname.slice("/proof/".length);

    if (
      url.pathname.startsWith("/proof/") &&
      ["run", "fail", "retire", "retire-busy", "inspect-old"].includes(mode)
    ) {
      url.pathname = `/proof/${env.GENERATION}/${mode}`;

      return env.OBJECT.get(env.OBJECT.idFromName(owner(params))).fetch(url.toString());
    }

    return streams.fetch!(request, env, ctx);
  },
};

export default worker;
