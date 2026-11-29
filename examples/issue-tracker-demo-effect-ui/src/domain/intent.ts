import { Schema } from "effect";
import { UiSchema } from "@effect/ui";
import { IssuePatch } from "./workspace.ts";

/** A change the user asked for. It has no ids or times yet. */
export const Intent = UiSchema.TaggedEnum({
  CreateProject: { name: Schema.String, description: Schema.String },
  CreateIssue: { projectId: Schema.String, title: Schema.String },
  UpdateIssue: { issueId: Schema.String, patch: IssuePatch },
  CreateComment: { issueId: Schema.String, body: Schema.String },
});

export type Intent = typeof Intent.Type;

/** Randomness and time supplied by a Command so update stays pure. */
export const Stamp = Schema.Struct({ entropy: Schema.String, at: Schema.String });

export type Stamp = typeof Stamp.Type;

export const idFor = (prefix: string, stamp: Stamp) => `${prefix}_${stamp.entropy.slice(0, 8)}`;
