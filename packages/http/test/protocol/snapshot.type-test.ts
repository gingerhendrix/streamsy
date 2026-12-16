import { Context, type Layer, Schema } from "effect";
import type { HttpRouter } from "effect/http";
import { Streamsy } from "@streamsy/core";
import { Http } from "../../src/index.ts";

class Rows extends Streamsy.state<Rows>()("SnapshotTypes/Rows", "rows", {
  collections: { card: { schema: Schema.Struct({ id: Schema.String }), key: "id" } },
}) {}

class One extends Context.Service<One, { readonly one: string }>()("SnapshotTypes/One") {}

class Two extends Context.Service<Two, { readonly two: string }>()("SnapshotTypes/Two") {}

declare const one: Http.SnapshotSource<One>;

declare const two: Http.SnapshotSource<Two>;

declare const free: Http.SnapshotSource;

const group = Streamsy.group(Rows);

type Same<A, B> = [A] extends [B] ? ([B] extends [A] ? true : false) : false;

type Assert<A extends true> = A;

type Requires<R> = HttpRouter.HttpRouter | HttpRouter.Request.From<"Requires", R>;

const plain = Http.routes(group, { access: "read" });

const served = Http.routes(group, { access: "read", snapshots: [one, two, free] });

const sourceless = Http.routes(group, { access: "read", snapshots: [free] });

export type Checks = [
  Assert<Same<Layer.Services<typeof plain>, Requires<Rows>>>,
  Assert<Same<Layer.Services<typeof sourceless>, Requires<Rows>>>,
  // The mount requires the services of every source.
  Assert<Same<Layer.Services<typeof served>, Requires<Rows | One | Two>>>,
];

// Options typed without sources keep working, and cannot hide a source.
const options: Http.RoutesOptions = { access: "read" };

export const fromOptions = Http.routes(group, options);

// @ts-expect-error name the sources in the type of the options
export const hidden: Http.RoutesOptions = { access: "read", snapshots: [one] };
