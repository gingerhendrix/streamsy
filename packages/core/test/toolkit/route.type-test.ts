/**
 * Compile-time contract for `StreamRoute`.
 *
 * `Params` must be inferred from the codec record, and the template's `:name`
 * set must equal the codec record's key set. Vitest does not collect this
 * file, so every assertion below is checked by `tsc` alone.
 */
import { Schema } from "effect";
import type { Params } from "../../src/toolkit/route.ts";
import * as StreamRoute from "../../src/toolkit/route.ts";

const Entry = Schema.Struct({ text: Schema.String });

const codecs = { user: Schema.String };

type Codecs = typeof codecs;

const inferred: Params<Codecs> = { user: "ann" };

void inferred;

// @ts-expect-error the parameter type comes from the codec, not from the caller
const wrongType: Params<Codecs> = { user: 7 };

void wrongType;

// @ts-expect-error the parameter set is exactly the codec record's key set
const wrongKey: Params<Codecs> = { account: "ann" };

void wrongKey;

const numbers = { orderId: Schema.FiniteFromString };

const numeric: Params<typeof numbers> = { orderId: 7 };

void numeric;

// @ts-expect-error a numeric codec decodes to a number, not a string
const numericText: Params<typeof numbers> = { orderId: "7" };

void numericText;

const two = { user: Schema.String, kind: Schema.String };

const both: Params<typeof two> = { user: "ann", kind: "note" };

void both;

// A matching template and codec record is accepted.
StreamRoute.json("journal/:user", { params: { user: Schema.String }, schema: Entry });

const renamed = { account: Schema.String };

// @ts-expect-error the template names a parameter that the codec record omits
StreamRoute.json("journal/:user", { params: renamed, schema: Entry });

const extra = { user: Schema.String, extra: Schema.String };

// @ts-expect-error the codec record carries a parameter that the template omits
StreamRoute.json("journal/:user", { params: extra, schema: Entry });

const one = { user: Schema.String };

// @ts-expect-error a two-parameter template needs both codecs
StreamRoute.json("journal/:user/:kind", { params: one, schema: Entry });

StreamRoute.bytes("uploads/:name", { params: { name: Schema.String }, contentType: "image/png" });

// @ts-expect-error the bytes template names a parameter that the codec record omits
StreamRoute.bytes("uploads/:name", { params: renamed });

// A widened string template cannot be checked, so the declaration is rejected.
const widened: string = "journal/:user";

// @ts-expect-error the template must be a string literal
StreamRoute.json(widened, { params: one, schema: Entry });

// @ts-expect-error the template must be a string literal
StreamRoute.state(widened, { params: one, collections: { entry: { schema: Entry, key: "text" } } });

// @ts-expect-error the template must be a string literal
StreamRoute.bytes(widened, { params: one });

// `as const` keeps the literal type of a template built in a variable.
const declared = "journal/:user" as const;

StreamRoute.json(declared, { params: one, schema: Entry });

// A union of literals is accepted.
declare const either: "journal/:user" | "notes/:user";

StreamRoute.json(either, { params: one, schema: Entry });

// A template with a hole is accepted. The names in its literal parts are still checked.
declare const generation: number;

declare const publication: string;

type Same<A, B> = [A] extends [B] ? ([B] extends [A] ? true : false) : false;

const pinned = StreamRoute.json(`results/:user/g/${generation}`, { params: one, schema: Entry });

export const pinnedHasParams: Same<
  StreamRoute.IsSingleton<(typeof pinned)["template"]>,
  false
> = true;

const numberHole = StreamRoute.json(`results/g/${generation}`, { schema: Entry });

export const numberHoleIsSingleton: Same<
  StreamRoute.IsSingleton<(typeof numberHole)["template"]>,
  true
> = true;

const stringHole = StreamRoute.json(`pg/${publication}`, { schema: Entry });

export const stringHoleIsSingleton: Same<
  StreamRoute.IsSingleton<(typeof stringHole)["template"]>,
  true
> = true;

// @ts-expect-error the literal part names `user`, so the hole does not hide it
StreamRoute.json(`results/:user/g/${generation}`, { schema: Entry });

// The decoded parameter type flows into `address`, so a route builds its own address shape.
const journal = StreamRoute.json("journal/:user", { params: one, schema: Entry });

const built = journal.address({ user: "ann" });

void built;

// @ts-expect-error the address constructor takes the decoded parameter set
journal.address({ account: "ann" });

const catalog = StreamRoute.state("catalog/:user", {
  params: one,
  collections: { entry: { schema: Entry, key: "text" } },
});

void catalog.address({ user: "ann" }).collections.entry.schema;

StreamRoute.state("catalog/:user", {
  // @ts-expect-error template params must be exact
  params: {},
  collections: { entry: { schema: Entry, key: "text" } },
});

StreamRoute.state("catalog/:user", {
  params: one,
  // @ts-expect-error collection keys must name a string field in the row
  collections: { entry: { schema: Entry, key: "missing" } },
});
