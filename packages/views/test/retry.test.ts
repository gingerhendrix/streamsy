import { describe, expect, it } from "@effect/vitest";
import { isRetryableFault } from "@streamsy/core";
import { Record } from "effect";
import { NonRetryable } from "@streamsy/projection";
import {
  FunctionFailed,
  PlanCheckFailed,
  ViewClosed,
  ViewDataFault,
  ViewPlanChanged,
} from "../src/index.ts";

const errors = {
  ViewDataFault: new ViewDataFault({
    output: "output",
    view: "spend",
    operator: "project/0",
    key: "a1",
    reason: new FunctionFailed({
      message: "View.fn score version 1 threw: no",
      fn: "score",
      version: 1,
      cause: new Error("no"),
    }),
  }),
  ViewPlanChanged: new ViewPlanChanged({
    id: "shop",
    generation: 1,
    params: { shopId: "main" },
    stored: "fb5297b4",
    requested: "eed5b546",
  }),
  ViewClosed: new ViewClosed({ id: "local" }),
  PlanCheckFailed: new PlanCheckFailed({ issues: [] }),
};

describe("views errors are not retryable", () => {
  for (const [name, error] of Record.toEntries(errors)) {
    it(name, () => {
      expect(error.isRetryable).toBe(false);
      expect(isRetryableFault(error)).toBe(false);
    });
  }

  // Projection stops an attached binding on `isRetryable: false`, so no class needs the marker.
  it("stops a binding through isRetryable alone, with no NonRetryable marker", () => {
    for (const error of [errors.ViewDataFault, errors.ViewPlanChanged, errors.ViewClosed]) {
      expect(error.isRetryable).toBe(false);
      expect(NonRetryable in error).toBe(false);
    }
  });
});
