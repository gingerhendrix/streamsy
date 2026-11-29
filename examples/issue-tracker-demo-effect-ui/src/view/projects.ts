import type { Html } from "@effect/ui/html";
import type { Project } from "@streamsy/issue-tracker-demo-contract/types";
import { Array, Option } from "effect";
import { projectsOldestFirst, selectedProject } from "../domain/workspace.ts";
import { Message } from "../message.ts";
import type { Model } from "../model.ts";

type H = Html.H<Message>;

export const ProjectsPanel = (h: H, model: Model, rows: ReadonlyArray<Project>) => {
  const projects = projectsOldestFirst(rows);

  const selectedId = Option.map(
    selectedProject(projects, model.maybeSelectedProjectId),
    ({ id }) => id,
  );

  const counts = model.confirmedCounts.issueCountByProject;

  return h.aside.class("panel projects").children(
    h.div
      .class("panel-header")
      .children(h.h2("Projects"), h.span.class("count-badge").children(String(rows.length))),
    h.div.class("project-list").children(
      ...Array.match(projects, {
        onEmpty: () => [h.p.class("project-empty").children("No projects yet")],
        onNonEmpty: (shown) =>
          Array.map(shown, (project) =>
            ProjectButton(
              h,
              project,
              Option.contains(selectedId, project.id),
              counts[project.id] ?? 0,
            ),
          ),
      }),
    ),
    NewProjectForm(h, model),
  );
};

const ProjectButton = (h: H, project: Project, isSelected: boolean, issueCount: number) =>
  h.button
    .key(project.id)
    .attr("type", "button")
    .class("project-button", isSelected && "selected")
    .on("click", Message.SelectedProject({ projectId: project.id }))
    .children(
      h.span.children(
        h.span.class("project-name").children(project.name),
        project.description !== "" &&
          h.span.class("project-description").children(project.description),
      ),
      h.span.class("project-count").children(String(issueCount)),
    );

const NewProjectForm = (h: H, model: Model) =>
  h.form
    .class("stack-form")
    .on("submit", Message.SubmittedProject())
    .children(
      h.h3("New project"),
      h.input
        .attrs({ placeholder: "Project name", "aria-label": "Project name" })
        .value(model.projectName)
        .on("input", ({ value }) => Message.UpdatedProjectName({ value })),
      h.textarea
        .attrs({ placeholder: "Description (optional)", "aria-label": "Project description" })
        .value(model.projectDescription)
        .on("input", ({ value }) => Message.UpdatedProjectDescription({ value })),
      h.button.attr("type", "submit").children("Create project"),
    );
