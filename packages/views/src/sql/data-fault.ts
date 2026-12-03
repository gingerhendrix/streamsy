import { Schema } from "effect";
import { NonRetryable } from "@streamsy/projection";
import { formatViewLocation, viewLocation } from "../plan-name.ts";
import { DataReasonError, TypeMismatch, ViewDataReason } from "./data-reason.ts";

export * from "./data-reason.ts";

export const rowKeySchema = Schema.Union([
  Schema.String,
  Schema.Finite,
  Schema.Boolean,
  Schema.Array(Schema.Union([Schema.String, Schema.Finite, Schema.Boolean])),
]);

/** A plan name and a node id of that plan, as the planner records them. */
export interface Location {
  readonly view: string;
  readonly node: string;
  /** The node reads a State collection. Its id is the source id, not a plan node id. */
  readonly source?: boolean;
}

/**
 * A row failed in a view. `output` is the circuit output route, absent for live and local views.
 * `operator` is the node of the view's plan, such as `project/0`, or `source`. `reason` says why.
 */
export class ViewDataFault extends Schema.TaggedError<
  ViewDataFault,
  { readonly brand: unique symbol }
>()("ViewDataFault", {
  output: Schema.optionalKey(Schema.String),
  view: Schema.String,
  operator: Schema.String,
  key: Schema.NullOr(rowKeySchema),
  reason: ViewDataReason,
}) {
  // `isRetryable` is the property to read. Projection stops an attached binding only through
  // the symbol until it reads `isRetryable` as well.
  readonly [NonRetryable] = true;

  /** The reason, as the JavaScript error cause. */
  override readonly cause = this.reason;

  override get message(): string {
    return `${formatViewLocation(this)} ${this.operator} at key ${JSON.stringify(this.key)}: ${this.reason.message}`;
  }

  /** A retry fails the same way. */
  get isRetryable(): boolean {
    return false;
  }
}

export type DataFault = (key: ViewDataFault["key"], reason: ViewDataReason) => ViewDataFault;

/** Location fields from a plan name and node id, without renaming either: both are hashed. */
const locate = ({ view: planName, node, source }: Location) => {
  // The operator store reports some faults with no plan; it names its own node.
  if (planName === "*") return { view: planName, operator: node };

  const prefix = `${planName}/`;

  return {
    ...viewLocation(planName),
    // Node ids start with their plan name, as `["output","spend"]/project/0`.
    operator:
      source === true ? "source" : node.startsWith(prefix) ? node.slice(prefix.length) : node,
  };
};

export const dataFault = (location: Location): DataFault => {
  const where = locate(location);

  return (key, reason) =>
    new ViewDataFault({
      ...where,
      key: Schema.is(rowKeySchema)(key) || key === null ? key : String(key),
      reason,
    });
};

/** Evaluate data at its row boundary. Other defects remain engine faults. */
export function checkData<A>(fault: DataFault, key: ViewDataFault["key"], evaluate: () => A): A {
  try {
    return evaluate();
  } catch (cause) {
    if (cause instanceof DataReasonError) throw fault(key, cause.reason);

    // Row key and order encoding reject values that are not JSON scalars of one type.
    if (cause instanceof TypeError) throw fault(key, new TypeMismatch({ message: cause.message }));
    throw cause;
  }
}
