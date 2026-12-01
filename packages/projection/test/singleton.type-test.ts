/** Singleton projections and State tables: optional `params`, `singleton`, and `at(params)`. */
import { Effect, Schema } from "effect";
import type { SqlError } from "effect/sql";
import { Streamsy, type StorageOwner } from "@streamsy/core";
import { Commit, Projection, StateTable, type ProjectionFault } from "../src/index.ts";

class Numbers extends Streamsy.json<Numbers>()("SingletonProjection/Numbers", "numbers", {
  schema: Schema.Finite,
}) {}

class Doubled extends Streamsy.json<Doubled>()("SingletonProjection/Doubled", "doubled", {
  schema: Schema.Finite,
}) {}

class Journal extends Streamsy.json<Journal>()("SingletonProjection/Journal", "journal/:user", {
  params: { user: Schema.String },
  schema: Schema.Finite,
}) {}

class Agents extends Streamsy.state<Agents>()("SingletonProjection/Agents", "agents", {
  collections: {
    agent: { schema: Schema.Struct({ id: Schema.String, status: Schema.String }), key: "id" },
  },
}) {}

class Workspace extends Streamsy.state<Workspace>()("SingletonProjection/Workspace", "ws/:id", {
  params: { id: Schema.String },
  collections: {
    issue: { schema: Schema.Struct({ id: Schema.String }), key: "id" },
  },
}) {}

// ---------- projections without params ----------

// `params` omitted.
const doubled = Projection.emit({
  id: "singleton-doubled",
  inputs: { input: Numbers },
  outputs: { output: Doubled },
  commit: Commit.transaction,
  emit: ({ item }) => ({ output: [item * 2] }),
});

// `params: {}` stays legal.
const counted = Projection.fold({
  id: "singleton-counted",
  params: {},
  inputs: { input: Numbers },
  state: { schema: Schema.Finite, initial: 0 },
  fold: (count) => count + 1,
});

const logged = Projection.process({
  id: "singleton-logged",
  inputs: { input: Numbers },
  commit: Commit.atLeastOnce,
  process: () => Effect.void,
});

const routed = Projection.process({
  id: "singleton-routed",
  inputs: { input: Numbers },
  outputs: { output: Doubled },
  commit: Commit.transaction,
  process: () => Effect.void,
});

const accumulated = Projection.mapAccum({
  id: "singleton-accumulated",
  inputs: { input: Numbers },
  outputs: { output: Doubled },
  commit: Commit.transaction,
  state: { schema: Schema.Finite, initial: 0 },
  mapAccum: (total, { item }) => [total + item, { output: [total + item] }] as const,
});

// A `Projection.each` handler does not set the codec record: `params` omitted stays a singleton.
const each = Projection.process({
  id: "singleton-each",
  inputs: { input: Numbers },
  commit: Commit.atLeastOnce,
  process: Projection.each(() => Effect.void),
});

export const eachBound = each.singleton;

// @ts-expect-error a `Projection.each` projection without params has no `at`
each.at({});

// `singleton` is the bound value, one cached object.
export const bound = [
  doubled.singleton,
  counted.singleton,
  logged.singleton,
  routed.singleton,
  accumulated.singleton,
] as const;

export const doubledStreams = doubled.singleton.streams;

export const runDoubled = Projection.run(doubled.singleton, { limit: 10 });

export const attachCounted = Projection.attach(counted);

export const attachRouted = Projection.attach(routed);

// @ts-expect-error a projection without params has no `at`
doubled.at({});

// @ts-expect-error a projection without params has no `resolve`
counted.resolve({});

// @ts-expect-error a process without params has no `at`
routed.at({});

// ---------- projections with params ----------

const perUser = Projection.fold({
  id: "per-user",
  params: { user: Schema.String },
  inputs: { journal: Journal },
  state: { schema: Schema.Finite, initial: 0 },
  fold: (count) => count + 1,
});

export const perUserBound = perUser.at({ user: "ada" });

export const perUserResolved = perUser.resolve({ user: "ada" });

export const attachPerUser = Projection.attach(perUser);

// @ts-expect-error a projection with params has no `singleton`
export const perUserSingleton = perUser.singleton;

Projection.fold({
  id: "missing-params",
  // @ts-expect-error an input with params needs the projection params
  inputs: { journal: Journal },
  state: { schema: Schema.Finite, initial: 0 },
  fold: (count) => count + 1,
});

// ---------- State tables ----------

const agents = StateTable.define(Agents);

export const agentsSync: Effect.Effect<void, ProjectionFault, StorageOwner | Agents> =
  agents.singleton.sync();

export const agentStatus = agents.singleton.get("agent", "a1");

export const agentsAttach = Projection.attach(agents);

export const agentsRun = Projection.run(agents.singleton);

// @ts-expect-error a State table of a singleton State stream has no `at`
agents.at({});

// @ts-expect-error a State table of a singleton State stream has no `resolve`
agents.resolve({});

const workspaces = StateTable.define(Workspace);

export const workspaceRows: Effect.Effect<
  unknown,
  Schema.SchemaError | SqlError.SqlError,
  StorageOwner
> = workspaces.at({ id: "w1" }).get("issue", "i1");

export const workspaceResolved = workspaces.resolve({ id: "w1" });

// @ts-expect-error a State table of a State stream with params has no `singleton`
export const workspaceSingleton = workspaces.singleton;

// @ts-expect-error a State table with params needs them
workspaces.at({});
