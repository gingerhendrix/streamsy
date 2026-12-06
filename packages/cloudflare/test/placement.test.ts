import { expect, it } from "@effect/vitest";
import { Schema } from "effect";
import { Streamsy } from "@streamsy/core";
import { Placement } from "../src/placement.ts";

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

it("byRoute keeps the rules it was given, in order", () => {
  const rules = [notes, boards];
  const placement = Placement.byRoute(rules);

  expect(placement.rules).toBe(rules);
  expect(placement.rules?.[0]).toBe(notes);
  expect(placement.rules?.[1]).toBe(boards);
  expect(placement.rules?.[0]?.stream).toBe(Notes);
  expect(Placement.byRoute([boards, notes]).rules).toEqual([boards, notes]);
});

it("byRoute still names the owner of the first matching rule", () => {
  const placement = Placement.byRoute([notes, boards]);

  expect(placement.name("notes/ada")).toBe("user-ada");
  expect(placement.name("boards/b1")).toBe("board-b1");
  expect(placement.name("other/x")).toBe("");
});

it("byStream and byKey have no rules", () => {
  expect(Placement.byStream().rules).toBeUndefined();
  expect(Placement.byKey((path) => path).rules).toBeUndefined();
  expect("rules" in Placement.byStream()).toBe(false);
});
