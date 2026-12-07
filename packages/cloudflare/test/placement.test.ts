import { expect, expectTypeOf, it } from "@effect/vitest";
import { Option, Schema } from "effect";
import { Streamsy } from "@streamsy/core";
import { Placement, type PlacementRule } from "../src/placement.ts";

class Notes extends Streamsy.json<Notes>()("PlacementTest/Notes", "notes/:user", {
  params: { user: Schema.String },
  schema: Schema.String,
}) {}

class Boards extends Streamsy.json<Boards>()("PlacementTest/Boards", "boards/:board", {
  params: { board: Schema.String },
  schema: Schema.String,
}) {}

const notes = Placement.rule({ stream: Notes, owner: ({ user }) => `user-${user}` });

const boards = Placement.rule({ stream: Boards, owner: ({ board }) => `board-${board}` });

/** The rules of a `byRoute` placement. Narrowing on `kind` is what types `rules`. */
const rulesOf = (placement: Placement): ReadonlyArray<PlacementRule> => {
  if (placement.kind !== "route")
    throw new Error(`Expected a route placement, got ${placement.kind}`);

  return placement.rules;
};

it("each constructor sets its kind", () => {
  expect(Placement.byStream().kind).toBe("stream");
  expect(Placement.byKey((path) => path).kind).toBe("key");
  expect(Placement.byRoute([notes]).kind).toBe("route");
});

it("byRoute keeps the rules it was given, in order", () => {
  const rules = [notes, boards];
  const placement = Placement.byRoute(rules);

  expect(rulesOf(placement)).toBe(rules);
  expect(rulesOf(placement)[0]).toBe(notes);
  expect(rulesOf(placement)[1]).toBe(boards);
  expect(rulesOf(placement)[0]?.stream).toBe(Notes);
  expect(rulesOf(Placement.byRoute([boards, notes]))).toEqual([boards, notes]);
});

it("a rule built from a stream class exposes the stream's key and template", () => {
  const [first, second] = rulesOf(Placement.byRoute([notes, boards]));

  expect(first?.stream.key).toBe("@streamsy/core/Stream/PlacementTest/Notes");
  expect(first?.stream.key).toBe(Notes.key);
  expect(first?.stream.template).toBe("notes/:user");
  expect(second?.stream.key).toBe(Boards.key);
  expect(second?.stream.template).toBe("boards/:board");
});

it("a rule still accepts a parse-only stream, without identity", () => {
  const parseOnly = Placement.rule({
    stream: { parse: (id: string) => Option.some({ id }) },
    owner: ({ id }) => `any-${id}`,
  });

  const placement = Placement.byRoute([parseOnly]);

  expect(placement.name("x/1")).toBe("any-x/1");
  expect(rulesOf(placement)[0]?.stream.key).toBeUndefined();
  expect(rulesOf(placement)[0]?.stream.template).toBeUndefined();
});

it("narrowing on kind types the rules", () => {
  const placement: Placement = Placement.byRoute([notes]);

  if (placement.kind === "route")
    expectTypeOf(placement.rules).toEqualTypeOf<ReadonlyArray<PlacementRule>>();
  else expectTypeOf(placement).not.toHaveProperty("rules");

  expectTypeOf<Placement["kind"]>().toEqualTypeOf<"stream" | "key" | "route">();
});

it("byRoute still names the owner of the first matching rule", () => {
  const placement = Placement.byRoute([notes, boards]);

  expect(placement.name("notes/ada")).toBe("user-ada");
  expect(placement.name("boards/b1")).toBe("board-b1");
  expect(placement.name("other/x")).toBe("");
});

it("byStream and byKey have no rules", () => {
  expect("rules" in Placement.byStream()).toBe(false);
  expect("rules" in Placement.byKey((path) => path)).toBe(false);
});
