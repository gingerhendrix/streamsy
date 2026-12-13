/** Fixtures for the owned-stream record, inventory and drop tests. */
import { Array, Effect, Schema } from "effect";
import { Streamsy } from "@streamsy/core";
import { CheckpointStore, type ProjectionKey } from "@streamsy/projection";
import { withFamilies } from "./families.ts";
import { Accepted, Facts, Numbers, Rows } from "./generation-outputs.ts";
import { layerSqlite } from "./sqlite.ts";

export class Dated extends Streamsy.json<Dated>()(
  "Owned/Dated",
  "owned/dated/:workspace/:date/g/:rev",
  {
    params: { workspace: Schema.String, date: Schema.String, rev: Schema.FiniteFromString },
    schema: Schema.Finite,
  },
) {}

export const host = withFamilies(layerSqlite(), Facts, Numbers, Rows, Accepted, Dated);

export const ID = "g1-numbers";

export const ids = (workspace: string, generation = 1) => ({
  numbers: Numbers.address({ workspace, rev: generation }).id,
  accepted: Accepted.address({ workspace, epoch: generation }).id,
});

/** The owned-stream records of a binding, sorted by output name. */
export const owned = (workspace: string, generation = 1) => {
  const { numbers: numberId, accepted: acceptedId } = ids(workspace, generation);

  return [
    { output: "@streamsy/accepted", streamId: acceptedId },
    { output: "numbers", streamId: numberId },
  ];
};

export const routeList = (key: ProjectionKey) =>
  Effect.gen(function* () {
    const store = yield* CheckpointStore;
    const listed = yield* store.routes!.list(key);

    return Array.sort(
      listed,
      (left: { readonly output: string }, right: { readonly output: string }) =>
        left.output < right.output ? -1 : left.output > right.output ? 1 : 0,
    );
  });

export const seed = (workspace: string, n = 1) =>
  Effect.gen(function* () {
    const facts = yield* Facts;
    const address = facts.at({ workspace });

    yield* address.create();
    yield* address.append([{ id: "a", n }]);
  });

export const missing = { failure: { _tag: "StreamNotFound" } };
