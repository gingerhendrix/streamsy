/* oxlint-disable effecttsgo/strict-effect-provide -- The test allocates an isolated memory owner. */
import { expect, it } from "@effect/vitest";
import { Array, Effect, Record, Schema, Tracer } from "effect";
import { DurableState, Streamsy } from "@streamsy/core";
import { Projection } from "@streamsy/projection";
import { View } from "../../src/index.ts";
import { namespaceOf } from "../../src/circuit.ts";
import { memoryHost } from "../support/memory.ts";

const Row = Schema.Struct({ id: Schema.String, score: Schema.Finite });

/** A distinctive item value, so the test can assert that no attribute carries one. */
const PAYLOAD = 7_654_321;

class Rows extends Streamsy.state<Rows>()("Views/SpanRows", "views/spans/rows", {
  collections: { row: { schema: Row, key: "id" } },
}) {}

class Results extends Streamsy.state<Results>()(
  "Views/SpanResults",
  "views/spans/results/:generation",
  {
    params: { generation: Schema.FiniteFromString },
    collections: { row: { schema: Row, key: "id" } },
  },
) {}

const circuit = View.circuit({
  id: "spans-circuit",
  params: {},
  output: Projection.perGeneration(Results, "generation"),
  views: { row: View.from(Rows, "row") },
}).singleton;

it.live("ViewsSql.process carries the projection id and its views namespace", () =>
  Effect.gen(function* () {
    yield* (yield* Rows).singleton.create();
    yield* (yield* Results).at({ generation: 1 }).create();
    yield* (yield* Rows).singleton.append(
      DurableState.changes(Rows.address(), [
        DurableState.upsert("row", { id: "a", score: PAYLOAD }),
      ]),
    );

    const spans: globalThis.Array<Tracer.NativeSpan> = [];

    const tracer = Tracer.make({
      span: (options) => {
        const span = new Tracer.NativeSpan(options);
        spans.push(span);

        return span;
      },
    });

    yield* Projection.run(circuit).pipe(Effect.withTracer(tracer));

    const processes = Array.filter(spans, (span) => span.name === "ViewsSql.process");
    expect(processes.length).toBeGreaterThan(0);

    expect(Record.fromEntries([...(processes[0]?.attributes ?? [])])).toEqual({
      "streamsy.projection.id": "spans-circuit",
      "streamsy.views.namespace": namespaceOf({
        id: "spans-circuit",
        generation: 1,
        params: {},
      }),
    });

    const leaked = Array.some(spans, (span) =>
      Array.some([...span.attributes.values()], (value) => String(value).includes(String(PAYLOAD))),
    );

    expect(leaked).toBe(false);
  }).pipe(Effect.provide(memoryHost(Streamsy.group(Rows, Results)))),
);
