import { Schema } from "effect";
import { Streamsy, Frontier } from "@streamsy/core";

export const Request = Schema.Struct({ key: Schema.String, text: Schema.String });

export type Request = typeof Request.Type;

export class Commands extends Streamsy.json<Commands>()("Command/Requests", "commands", {
  schema: Request,
}) {}

export class CommandChanges extends Frontier.stream<CommandChanges>()(
  "Command/Changes",
  "command-changes",
) {}

export class CommandFrontier extends Frontier.stream<CommandFrontier>()(
  "Command/CommandFrontier",
  "command-accepted",
) {}
