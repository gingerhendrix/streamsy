import { Record } from "effect";
import { expect, test } from "vitest";
import * as Root from "../src/index.ts";
import * as Internal from "../src/internal/index.ts";
import * as Protocol from "../src/protocol/index.ts";
import manifest from "../package.json";

test("public root exposes fault schemas, guards and result matchers", () => {
  for (const name of [
    "StreamsFault",
    "isStreamsFault",
    "isRetryableFault",
    "CreateResult",
    "InvalidCreateRequest",
    "AppendResult",
  ]) {
    expect(Record.keys(Root)).toContain(name);
  }

  expect(
    Root.CreateResult.$is("Exists")(
      Root.CreateResult.Exists({
        offset: Internal.ZERO_OFFSET,
        contentType: "application/json",
        closed: false,
      }),
    ),
  ).toBe(true);
  expect(
    Root.AppendResult.$is("Appended")(
      Root.AppendResult.Appended({ offset: Internal.ZERO_OFFSET, closed: false }),
    ),
  ).toBe(true);
});

test("Protocol binds streams with and without their Owned markers", () => {
  expect(Record.keys(Protocol.Protocol)).toContain("bind");
  expect(Record.keys(Protocol.Protocol)).toContain("bindOwned");
});

test("public roots isolate internals", () => {
  expect(Record.keys(Root)).not.toContain("OwnerRecords");
  expect(Record.keys(Protocol.Protocol)).not.toContain("create");
  expect(Record.keys(Protocol.Protocol)).not.toContain("expireIfNeeded");
});

test("Streamsy keeps declaration internals and wake classification private", () => {
  for (const name of [
    "isWake",
    "WakeKey",
    "declareStream",
    "wireApi",
    "DeclaredClass",
    "Bound",
    "Wires",
    "WakeApi",
  ]) {
    expect(Record.keys(Root.Streamsy)).not.toContain(name);
  }
});

test("offset ordering is Offset.compare, not a bare root export", () => {
  expect(Record.keys(Root)).not.toContain("compare");
  expect(Record.keys(Root)).toContain("InputOffset");
  expect(Root.Offset.compare("1", "2")).toBe(-1);
  expect(Root.Offset.is("1")).toBe(true);
});

test('ZERO_OFFSET is an internal export only: callers use "-1"', () => {
  expect(Record.keys(Root)).not.toContain("ZERO_OFFSET");
  expect(Record.keys(Protocol)).not.toContain("ZERO_OFFSET");
  expect(Record.keys(Internal)).toContain("ZERO_OFFSET");
});

test("read offset helpers are internal exports only", () => {
  for (const name of ["attachOffsets", "offsetsOf"]) {
    expect(Record.keys(Internal)).toContain(name);
    expect(Record.keys(Root)).not.toContain(name);
    expect(Record.keys(Protocol)).not.toContain(name);
  }
});

test("core has no HTTP entry: Http, ./http and ./remote moved to @streamsy/http", () => {
  expect(Record.keys(Root)).not.toContain("Http");
  expect(Record.keys(Protocol)).not.toContain("routes");
  expect(Record.keys(manifest.exports)).not.toContain("./http");
  expect(Record.keys(manifest.exports)).not.toContain("./remote");
});
