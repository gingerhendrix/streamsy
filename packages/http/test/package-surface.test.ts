import { expect, test } from "vitest";
import { Array, Order, Record } from "effect";
import manifest from "../package.json";
import * as Root from "../src/index.ts";
import * as Adapter from "../src/adapter.ts";
import { entryImports, matching } from "../../../examples/test-support/entry-imports.ts";

const dist = (name: string) => new URL(`../dist/${name}`, import.meta.url).pathname;

test("the package exposes the root, adapter and host entries", () => {
  expect(Array.sort(Record.keys(manifest.exports), Order.String)).toEqual([
    ".",
    "./adapter",
    "./bun",
    "./deno",
    "./node",
  ]);
});

test("the root exposes Http and RemoteStreams", () => {
  expect(Array.sort(Record.keys(Root), Order.String)).toEqual(["Http", "RemoteStreams"]);
});

test("Http carries the routes and the renamed Serve functions, not the adapter parts", () => {
  for (const name of [
    "routes",
    "mount",
    "get",
    "params",
    "read",
    "value",
    "serve",
    "teardown",
    "InvalidParams",
  ])
    expect(Record.keys(Root.Http)).toContain(name);

  for (const name of [
    "app",
    "streamPath",
    "ShutdownSignal",
    "layerShutdownSignal",
    "layer",
    "route",
    "stream",
    "state",
    "ResumeRejected",
    "ContractChanged",
    "ProtocolVersionUnsupported",
    "TransportUnavailable",
    "WireEncodeFailed",
  ])
    expect(Record.keys(Root.Http)).not.toContain(name);
});

test("the adapter holds the raw protocol program and the live frame helpers", () => {
  for (const name of [
    "app",
    "routes",
    "streamPath",
    "checkReadOptions",
    "ShutdownSignal",
    "layerShutdownSignal",
    "openFrame",
    "controlFrame",
  ])
    expect(Record.keys(Adapter)).toContain(name);
});

test("the root and adapter entries reach no @effect/platform-* module", () => {
  expect(matching(entryImports(dist("index.js")), ["@effect/platform-"])).toEqual([]);
  expect(matching(entryImports(dist("adapter.js")), ["@effect/platform-"])).toEqual([]);
});

test("each runtime host entry reaches its own platform", () => {
  for (const host of ["bun", "node", "deno"])
    expect(entryImports(dist(`${host}.js`)).has(`@effect/platform-${host}`)).toBe(true);
});
