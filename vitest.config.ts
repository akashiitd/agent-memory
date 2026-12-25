import { defineConfig } from "vitest/config";

export default defineConfig({
  test: {
    environment: "node",
    include: ["tests/**/*.test.ts"],
    testTimeout: 15000,
    env: {
      AGENT_MEMORY_CONFIG: "/tmp/agent-memory-vitest-isolated-config.json",
    },
  },
});
