import { Streamsy } from "@streamsy/core";
import { bindDeclaration } from "@streamsy/core/internal";
import type { StreamRoute } from "@streamsy/core/protocol";
import { Commit, Projection } from "@streamsy/projection";
import { Effect, Schema } from "effect";
import { assert, describe, expect, expectTypeOf, test } from "vitest";

class config extends Streamsy.json<config>()("widened-codecs.test/config", "config", {
  schema: Schema.String,
}) {}

const declaration = <C extends StreamRoute.ParamCodecs>(id: string, params: C) =>
  Projection.process({
    commit: Commit.transaction,
    id,
    params,
    inputs: { config },
    process: () => Effect.void,
  });

describe("a codec record typed wider than its empty value", () => {
  const widened: StreamRoute.ParamCodecs = {};
  const p = declaration("widened-codecs.test/widened", widened);

  test("the type has `at`, and `at` gives the singleton", () => {
    expectTypeOf(p).toHaveProperty("at");
    assert("singleton" in p);
    expect(p.singleton).toBeDefined();
    expect(p.at({})).toBe(p.singleton);
  });

  test("`resolve` gives the singleton", () => {
    assert("singleton" in p);
    expect(Effect.runSync(p.resolve({}))).toBe(p.singleton);
  });

  test("`bindDeclaration` selects the singleton", () => {
    expect(bindDeclaration(p, {})).toBe(p.at({}));
  });

  test("`at` and `resolve` stay out of key lists and spreads", () => {
    const spread = { ...p };

    expect(Object.getOwnPropertyDescriptor(p, "at")).toMatchObject({ enumerable: false });
    expect(Object.getOwnPropertyDescriptor(p, "resolve")).toMatchObject({ enumerable: false });
    expect(Object.getOwnPropertyDescriptor(p, "singleton")).toMatchObject({ enumerable: true });
    expect("singleton" in spread).toBe(true);
    expect("at" in spread).toBe(false);
    expect("resolve" in spread).toBe(false);
  });
});

test("an inferred empty record also has non-enumerable `at` and `resolve`", () => {
  const p = declaration("widened-codecs.test/inferred", {});

  expectTypeOf(p).not.toHaveProperty("at");
  expect(Object.getOwnPropertyDescriptor(p, "at")).toMatchObject({ enumerable: false });
  expect(Object.getOwnPropertyDescriptor(p, "resolve")).toMatchObject({ enumerable: false });
});

// KNOWN OPEN GAP: this records today's behaviour, not the behaviour we want. A record typed
// narrower than its value has the `singleton` type, but its entries make it a declaration with
// params at run time, so `singleton` is missing and only `at` and `resolve` exist.
describe("known open gap: a codec record typed narrower than its value", () => {
  // oxlint-disable-next-line typescript/no-empty-object-type -- The narrowed annotation is the subject of this test.
  const narrowed: {} = { user: Schema.String };
  const p = declaration("widened-codecs.test/narrowed", narrowed);

  test("the type has `singleton`, but the run time has `at` and `resolve`", () => {
    expectTypeOf(p).toHaveProperty("singleton");
    expect(p.singleton).toBeUndefined();
    expect("singleton" in p).toBe(false);
    expect("at" in p).toBe(true);
    expect("resolve" in p).toBe(true);
  });
});
