import { describe, expect, test } from "vitest";
import { workspaceFromSearch, workspaceHref } from "../src/domain/links.ts";

describe("workspace links", () => {
  test("?w= selects a workspace; no query is main", () => {
    expect(workspaceFromSearch("?w=team-1")).toBe("team-1");
    expect(workspaceFromSearch("?w=%20")).toBe("main");
    expect(workspaceFromSearch("")).toBe("main");
    expect(workspaceHref("main")).toBe("?");
    expect(workspaceHref("team-1")).toBe("?w=team-1");
  });
});
