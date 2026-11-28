import { Option } from "effect";

/** The always-present demo workspace, used when no `?w=` param is set. */
export const mainWorkspaceId = "main";

/** Where the display name is kept, shared with the base app. */
export const displayNameKey = "issue-tracker-demo:display-name";

/** The page link for a workspace. `main` has no query. */
export const workspaceHref = (workspaceId: string) =>
  workspaceId === mainWorkspaceId ? "?" : `?w=${encodeURIComponent(workspaceId)}`;

/** The workspace that the link selects (`?w=<id>`), or `main`. */
export const workspaceFromSearch = (search: string) =>
  Option.fromNullishOr(new URLSearchParams(search).get("w")).pipe(
    Option.map((workspaceId) => workspaceId.trim()),
    Option.filter((workspaceId) => workspaceId !== ""),
    Option.getOrElse(() => mainWorkspaceId),
  );
