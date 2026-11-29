import { Array, Option, Order, Schema } from "effect";
import {
  IssueStatus,
  issueStatuses,
  type Project,
} from "@streamsy/issue-tracker-demo-contract/state-schema";

export const IssuePatch = Schema.Struct({
  title: Schema.optionalKey(Schema.String),
  status: Schema.optionalKey(IssueStatus),
});

export const StatusFilter = Schema.Literals(["all", ...issueStatuses]);

export type StatusFilter = typeof StatusFilter.Type;

const byCreated = Order.mapInput(Order.String, (project: Project) => project.createdAt);

const byName = Order.mapInput(Order.String, (project: Project) => project.name);

/** All projects, oldest first. Projects with the same time sort by name. */
export const projectsOldestFirst = (projects: ReadonlyArray<Project>) =>
  Array.sort(projects, Order.combine(byCreated, byName));

/** The selected project, or the first project when nothing valid is selected. */
export const selectedProject = (
  projects: ReadonlyArray<Project>,
  maybeProjectId: Option.Option<string>,
): Option.Option<Project> =>
  maybeProjectId.pipe(
    Option.flatMap((projectId) => Array.findFirst(projects, ({ id }) => id === projectId)),
    Option.orElse(() => Array.head(projects)),
  );
