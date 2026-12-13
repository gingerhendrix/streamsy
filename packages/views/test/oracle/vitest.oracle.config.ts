// The oracle files alone, for the gap check (`--config test/oracle/vitest.oracle.config.ts`).
import { fileURLToPath } from "node:url";
import { defineConfig } from "vitest/config";

export default defineConfig({
  root: fileURLToPath(new URL("../..", import.meta.url)),
  test: {
    include: ["test/oracle/**/*.oracle.property.test.ts"],
    environment: "node",
    testTimeout: 300_000,
  },
});
