import { expect, test } from "@effect/vitest";
import { Record } from "effect";
import * as Root from "@streamsy/projection";
import * as Internal from "@streamsy/projection/internal";
import manifest from "../package.json";

test("the frontier helpers are on the internal entry, not the root", () => {
  for (const name of ["isFrontierCollection", "unitFrontiers", "validateFrontier"]) {
    expect(Record.keys(Internal)).toContain(name);
    expect(Record.keys(Root)).not.toContain(name);
  }

  expect(Record.keys(manifest.exports)).toContain("./internal");
});
