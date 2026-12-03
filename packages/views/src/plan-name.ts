import { Option, Schema } from "effect";

/** Where a plan sits: the circuit output route, absent for live and local views, and the view. */
export interface ViewLocation {
  readonly output?: string;
  readonly view: string;
}

const CircuitPlanName = Schema.fromJsonString(Schema.Tuple([Schema.String, Schema.String]));

const decodeCircuitPlanName = Schema.decodeUnknownOption(CircuitPlanName);

/**
 * Read a plan name without renaming it. A circuit plan is named `JSON.stringify([route, name])`;
 * a live or local plan is named by its view. Both names are in the hashed plan JSON.
 */
export const viewLocation = (planName: string): ViewLocation =>
  Option.match(decodeCircuitPlanName(planName), {
    onNone: () => ({ view: planName }),
    onSome: ([output, view]) => ({ output, view }),
  });

/** A node id without its plan name prefix: `["output","spend"]/project/0` is `project/0`. */
export const operatorName = (planName: string, nodeId: string): string =>
  nodeId.startsWith(`${planName}/`) ? nodeId.slice(planName.length + 1) : nodeId;

/** `output.view` for a circuit view, the view name otherwise. */
export const formatViewLocation = ({ output, view }: ViewLocation): string =>
  output === undefined ? view : `${output}.${view}`;
