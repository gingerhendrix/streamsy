/** Singleton streams and the stream handle: optional `params`, `address()`, `singleton` and `at(params)`. */
import { Array, Effect, Schema, Stream } from "effect";

import { DurableState, Offset, Streamsy } from "../../src/index.ts";

import type { InvalidStreamParams } from "../../src/fault.ts";

import type { AppendResult } from "../../src/protocol/results.ts";

import type { AppendFailure, ReadFailure } from "../../src/index.ts";

import type { Batch } from "../../src/toolkit/streams.ts";

import { bindDeclaration } from "../../src/internal/index.ts";

type Equal<A, B> = [A] extends [B] ? ([B] extends [A] ? true : false) : false;

// ---------- singleton declarations without `params` ----------

class Events extends Streamsy.json<Events>()("Singleton/Events", "events", {
  schema: Schema.String,
}) {}

class Counters extends Streamsy.state<Counters>()("Singleton/Counters", "counters", {
  collections: { counter: { schema: Schema.Struct({ id: Schema.String }), key: "id" } },
}) {}

class Blob extends Streamsy.bytes<Blob>()("Singleton/Blob", "blob") {}

class TypedBlob extends Streamsy.bytes<TypedBlob>()("Singleton/TypedBlob", "typed-blob", {
  contentType: "text/plain",
}) {}

class Frontiers extends Streamsy.frontierStream<Frontiers>()("Singleton/Frontiers", "frontiers") {}

// An empty options argument stays legal on a singleton frontier stream.
class EmptyFrontiers extends Streamsy.frontierStream<EmptyFrontiers>()(
  "Singleton/EmptyFrontiers",
  "empty-frontiers",
  {},
) {}

export const emptyFrontiers = EmptyFrontiers.address();

// @ts-expect-error a frontier stream with params needs its options
Streamsy.frontierStream<Frontiers>()("Singleton/UserFrontiers", "frontiers/:user");

// `params: {}` stays legal.
class Legacy extends Streamsy.json<Legacy>()("Singleton/Legacy", "legacy", {
  params: {},
  schema: Schema.Finite,
}) {}

class LegacyBlob extends Streamsy.bytes<LegacyBlob>()("Singleton/LegacyBlob", "legacy-blob", {
  params: {},
}) {}

// `address()` is the cached address. `at`, `resolve` and `singleton` are absent.
export const eventsAddress: Streamsy.Address<string, Events> = Events.address();

export const countersCollections = Counters.address().collections.counter;

export const blobAddress: Streamsy.Address<Uint8Array, Blob> = Blob.address();

export const singletons = [TypedBlob.address(), Frontiers.address(), Legacy.address()] as const;

export const legacyBlob: Streamsy.Address<Uint8Array, LegacyBlob> = LegacyBlob.address();

// @ts-expect-error a singleton stream has no `at`
Events.at({});

// @ts-expect-error a singleton stream has no `resolve`
Events.resolve({});

// @ts-expect-error a singleton stream has no `singleton` static: use `address()`
export const noSingletonStatic = Events.singleton;

// @ts-expect-error a singleton State stream has no `at`
Counters.at({});

// @ts-expect-error a singleton bytes stream has no `at`
Blob.at({});

// `address` still takes the empty params, as the route did.
export const routeAddress = Events.address({});

// ---------- streams with params ----------

class Journal extends Streamsy.json<Journal>()("Singleton/Journal", "journal/:user", {
  params: { user: Schema.String },
  schema: Schema.Finite,
}) {}

class Blobs extends Streamsy.bytes<Blobs>()("Singleton/Blobs", "blobs/:id", {
  params: { id: Schema.String },
}) {}

export const journalAddress: Streamsy.Address<number, Journal> = Journal.address({ user: "ada" });

// @ts-expect-error a stream with params has no `resolve`: use the handle's `address`
Journal.resolve({ user: "ada" });

// @ts-expect-error a stream with params has no `at` static: use `address(params)`
Journal.at({ user: "ada" });

// @ts-expect-error a stream with params needs its params
Journal.address();

export const blobsAddress = Blobs.address({ id: "one" });

// @ts-expect-error a stream with params has no `singleton`
export const noSingleton = Journal.singleton;

// Custom and Wildcard streams are never singletons.
export const wildcard = Streamsy.Wildcard.address({ id: "any" });

// @ts-expect-error Wildcard has no `singleton`
export const wildcardSingleton = Streamsy.Wildcard.singleton;

// ---------- the template must be a string literal ----------

declare const runtimeId: string;

declare const publication: string;

declare const generation: number;

// @ts-expect-error a widened `string` template is rejected
export class Widened extends Streamsy.json<Widened>()("Singleton/Widened", runtimeId, {
  params: {},
  schema: Schema.String,
}) {}

// @ts-expect-error a widened `string` template is rejected
export class WidenedBlob extends Streamsy.bytes<WidenedBlob>()("Singleton/WidenedBlob", runtimeId, {
  params: {},
}) {}

export class WidenedState extends Streamsy.state<WidenedState>()(
  "Singleton/WidenedState",
  // @ts-expect-error a widened `string` template is rejected
  runtimeId,
  {
    params: {},
    collections: { row: { schema: Schema.Struct({ id: Schema.String }), key: "id" } },
  },
) {}

export class WidenedFrontier extends Streamsy.frontierStream<WidenedFrontier>()(
  "Singleton/WidenedFrontier",
  // @ts-expect-error a widened `string` template is rejected
  runtimeId,
  { params: {} },
) {}

// `as const` keeps the literal, so the class is a singleton.
const constId = "pg/main" as const;

class Constant extends Streamsy.json<Constant>()("Singleton/Constant", constId, {
  schema: Schema.String,
}) {}

export const constantAddress = Constant.address();

// A hole with no `:name` in the literal parts is a singleton.
class Publication extends Streamsy.json<Publication>()(
  "Singleton/Publication",
  `pg/${publication}`,
  { schema: Schema.String },
) {}

export const publicationAddress = Publication.address();

// @ts-expect-error a singleton built from a hole has no `at`
export const publicationAt = Publication.at({});

// A `:name` in the literal parts keeps `params` and `at`.
class Pinned extends Streamsy.json<Pinned>()("Singleton/Pinned", `results/:shop/g/${generation}`, {
  params: { shop: Schema.String },
  schema: Schema.String,
}) {}

export const pinnedAddress = Pinned.address({ shop: "one" });

// ---------- wrong declarations fail ----------

// @ts-expect-error the template names `user`, so `params` is required
export class Missing extends Streamsy.json<Missing>()("Singleton/Missing", "missing/:user", {
  schema: Schema.Finite,
}) {}

export class Extra extends Streamsy.json<Extra>()("Singleton/Extra", "extra", {
  // @ts-expect-error `user` is not in the template
  params: { user: Schema.String },
  schema: Schema.Finite,
}) {}

// @ts-expect-error a bytes template with a name needs options with `params`
export class MissingBlob extends Streamsy.bytes<MissingBlob>()("Singleton/MissingBlob", "mb/:id") {}

export class MissingState extends Streamsy.state<MissingState>()(
  "Singleton/MissingState",
  "ms/:id",
  // @ts-expect-error the template names `id`, so `params` is required
  { collections: { row: { schema: Schema.Struct({ id: Schema.String }), key: "id" } } },
) {}

// ---------- services ----------

export const singletonService = Effect.gen(function* () {
  const events = (yield* Events).singleton;

  yield* events.create();

  const receipt = yield* events.append(["hello"]);

  const batches = yield* events.read().pipe(Stream.runCollect);

  const collected = yield* events.collect();

  const folded = yield* events.fold(
    () => 0,
    (n, item) => n + item.length,
  );

  yield* events.head();

  yield* events.readNext({ offset: "now" });

  yield* events.remove();

  const address = yield* events.address;

  return [receipt, batches, collected, folded, address] as const;
});

// No `InvalidStreamParams` in a singleton method's error channel.
export const singletonErrors: Equal<
  Extract<Effect.Error<typeof singletonService>, InvalidStreamParams>,
  never
> = true;

declare const events: Streamsy.StreamHandle<string>;

export const singletonRead: Equal<
  ReturnType<typeof events.read>,
  Stream.Stream<Batch<string>, ReadFailure>
> = true;

// `const O` inference on `append` through the handle.
const conditional = events.append(["x"], { expectedOffset: Offset.make("0") });

export const conditionalType: Equal<
  typeof conditional,
  Effect.Effect<AppendResult, AppendFailure<{ expectedOffset: Offset }>>
> = true;

// @ts-expect-error `expectedOffset` takes an `Offset`, not any string
export const unbranded = events.append(["x"], { expectedOffset: "tail" });

export const paramsService = Effect.gen(function* () {
  const journal = yield* Journal;

  const ada = journal.at({ user: "ada" });

  yield* ada.create();

  yield* ada.append([1, 2]);

  yield* ada.fork({ user: "bob" });

  const address = yield* ada.address;

  return address;
});

declare const eventsService: Effect.Success<typeof Events>;

declare const journalService: Effect.Success<typeof Journal>;

const adaHandle = journalService.at({ user: "ada" });

// The service of a singleton stream is a `StreamSingleton`: its handle is `singleton`.
export const singletonServiceType: Equal<
  typeof eventsService,
  Streamsy.StreamSingleton<string, never, never, Streamsy.Address<string, Events>>
> = true;

export const singletonHandleType: Equal<
  typeof eventsService.singleton,
  Streamsy.StreamHandle<string, never, never, never, Streamsy.Address<string, Events>>
> = true;

// The handle's `address` has the type of the class's `address`, so a State stream keeps its
// collections.
export const handleAddressType: Equal<
  Effect.Success<typeof eventsService.singleton.address>,
  ReturnType<typeof Events.address>
> = true;

declare const countersService: Effect.Success<typeof Counters>;

export const stateHandleCollections = Effect.map(
  countersService.singleton.address,
  (address) => address.collections.counter,
);

export const journalHandleAddress: Effect.Effect<
  ReturnType<typeof Journal.address>,
  InvalidStreamParams
> = journalService.at({ user: "ada" }).address;

// The service keeps `owner` and `wire` for `Streamsy.bind` and the HTTP routes.
export const singletonServiceWire = [eventsService.owner, eventsService.wire] as const;

// @ts-expect-error the singleton service is not a handle: use `singleton`
eventsService.append(["hello"]);

// @ts-expect-error a singleton handle method takes no params argument
export const singletonParams = eventsService.singleton.append({}, ["hello"]);

// @ts-expect-error a singleton handle has no `fork`
eventsService.singleton.fork({});

// @ts-expect-error a singleton service has no `at`
eventsService.at({});

// @ts-expect-error the service of a stream with params has no `singleton`
export const familySingleton = journalService.singleton;

// @ts-expect-error the handle's methods take no params argument
export const handleParams = adaHandle.append({ user: "ada" }, [1]);

// @ts-expect-error the service of a stream with params has no params-first methods
journalService.append({ user: "ada" }, [1]);

// @ts-expect-error `fork` takes the source params of the same declaration
export const wrongFork = adaHandle.fork({ id: "x" });

// `at` on the service never throws: a bad value fails each method instead.
export const badParams = journalService.at({ user: "" }).create();

// `InvalidStreamParams` is in a params handle's error channel.
export const paramsErrors: Equal<
  Extract<Effect.Error<typeof paramsService>, InvalidStreamParams>,
  InvalidStreamParams
> = true;

declare const journal: Streamsy.StreamFamily<{ readonly user: string }, number>;

export const handleRead: Equal<
  ReturnType<ReturnType<typeof journal.at>["read"]>,
  Stream.Stream<Batch<number>, ReadFailure | InvalidStreamParams>
> = true;

export const handleAddress: Equal<
  ReturnType<typeof journal.at>["address"],
  Effect.Effect<import("../../src/toolkit/address.ts").StreamAddress<number>, InvalidStreamParams>
> = true;

// ---------- generic helpers take a handle from either kind ----------

const total = <E, RD, RE>(stream: Streamsy.StreamHandle<number, E, RD, RE>) =>
  stream.read().pipe(
    Stream.runFold(
      () => 0,
      (sum, batch) => Array.reduce(batch.items, sum, (a, b) => a + b),
    ),
  );

const count = <A, E, RD, RE>(stream: Streamsy.StreamHandle<A, E, RD, RE>) =>
  stream.read().pipe(
    Stream.runFold(
      () => 0,
      (n, batch) => n + batch.items.length,
    ),
  );

export const generic = Effect.gen(function* () {
  const sum = yield* total((yield* Journal).at({ user: "ada" }));

  const n = yield* count((yield* Events).singleton);

  const legacy = yield* total((yield* Legacy).singleton);

  const counters = yield* count((yield* Counters).singleton);

  return sum + n + legacy + counters;
});

export const genericErrors: Equal<
  Extract<Effect.Error<typeof generic>, InvalidStreamParams>,
  InvalidStreamParams
> = true;

// ---------- frontier helpers take a handle ----------

export const frontier = Effect.gen(function* () {
  const frontiers = (yield* Frontiers).singleton;

  yield* Streamsy.awaitFrontier(frontiers, { stream: "a", offset: "1" });

  return Streamsy.followFrontier(frontiers, { cursors: new Map() });
});

// ---------- the internal binding helper ----------

export const boundSingleton: Streamsy.Address<string, Events> = bindDeclaration(Events, {});

export const boundParams: Streamsy.Address<number, Journal> = bindDeclaration(Journal, {
  user: "ada",
});

// `DurableState.changes` takes the class of a singleton too.
export const changes = DurableState.changes(Counters, [
  DurableState.upsert("counter", { id: "one" }),
]);
