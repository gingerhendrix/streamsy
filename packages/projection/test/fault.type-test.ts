/** Compiled, never executed: `ProjectionFaultReasonTag` lists the reasons of the fault union by hand. */
import type { ProjectionFaultReason, ProjectionFaultReasonTag } from "../src/fault.ts";

type ReasonTagOfUnion = ProjectionFaultReason["_tag"];

// The literal list must name every reason, and only reasons.
export const reasonTagsMatch: [ReasonTagOfUnion] extends [ProjectionFaultReasonTag]
  ? [ProjectionFaultReasonTag] extends [ReasonTagOfUnion]
    ? true
    : false
  : false = true;
