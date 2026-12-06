import { expect, it } from "@effect/vitest";
import { Schema } from "effect";
import { Streamsy } from "@streamsy/core";
import { ObjectLink, type LinkAccess } from "../src/object-link.ts";
import { Placement } from "../src/placement.ts";

class Notes extends Streamsy.json<Notes>()("ObjectLinkTest/Notes", "notes/:user", {
  params: { user: Schema.String },
  schema: Schema.String,
}) {}

const placement = Placement.byRoute([
  Placement.rule({ stream: Notes, owner: ({ user }) => `user-${user}` }),
]);

const accesses: ReadonlyArray<LinkAccess> = ["read", "append", "full"];

it.each(accesses)("make keeps access %s and the placement", (access) => {
  const group = Streamsy.group(Notes);
  const link = ObjectLink.make({ group, prefix: "/__notes", placement, access });

  expect(link.access).toBe(access);
  expect(link.placement).toBe(placement);
  expect(link.placement.rules).toBe(placement.rules);
  expect(link.group).toBe(group);
  expect(link.prefix).toBe("/__notes");
});

it("make still refuses a prefix outside /__", () => {
  expect(() =>
    ObjectLink.make({
      group: Streamsy.group(Notes),
      // @ts-expect-error the prefix type requires "/__"
      prefix: "/notes",
      placement,
      access: "read",
    }),
  ).toThrow(RangeError);
});
