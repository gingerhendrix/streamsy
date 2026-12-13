// PL-7: a TypeScript 6 consumer with `skipLibCheck: false` must accept the built
// declarations, and its row types must stay precise. If View.Row became `any`,
// each @ts-expect-error below is unused and tsc reports TS2578.
// Run with `bun run check:consumer-ts6` after `bun run build`.
import { View } from "@streamsy/views";
import { Orders } from "./streams.ts";

const orders = View.from(Orders, "order");

const totals = orders
  .groupBy((row) => ({ customerId: row.customerId }))
  .aggregate((row) => ({ orders: View.count(), revenue: View.sum(row.total) }));

type TotalRow = View.Row<typeof totals>;

export const ok: TotalRow = { customerId: "c", orders: 1, revenue: 2 };

// @ts-expect-error revenue is a number
export const wrongType: TotalRow = { customerId: "c", orders: 1, revenue: "2" };

// @ts-expect-error row has no field missing
export const wrongField = orders.where((row) => row.missing.gte(1));
