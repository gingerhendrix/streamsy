import { Story } from "@effect/ui/testing";
import { Schema } from "effect";
import { describe, expect, test } from "vitest";
import { Message } from "../src/message.ts";
import { Model } from "../src/model.ts";
import { IssueTrackerPageNoDeps } from "../src/page.ts";
import {
  issue,
  project,
  props,
  status,
  workspaceResult,
  upsertIssue,
  upsertProject,
} from "./support.ts";

// Effect UI encodes the Model with its Schema for the message log, history
// restore and server page state. A Model that fails this codec can't be kept.
const ModelJson = Schema.toCodecJson(Model);

describe("Model", () => {
  test("a live Model survives the JSON codec", () => {
    const live = Story.start(IssueTrackerPageNoDeps, props)
      .loaded("workspace", workspaceResult([upsertProject(project), upsertIssue(issue("issue_a"))]))
      .loaded("status", status())
      .send(Message.UpdatedIssueTitle({ value: "draft" })).model;

    const json = JSON.parse(JSON.stringify(Schema.encodeUnknownSync(ModelJson)(live)));

    expect(Schema.decodeUnknownSync(ModelJson)(json)).toEqual(live);
  });
});
