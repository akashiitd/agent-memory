import { execFileSync } from "node:child_process";
import { existsSync, mkdtempSync, rmSync } from "node:fs";
import os from "node:os";
import path from "node:path";
import { Client } from "@modelcontextprotocol/sdk/client/index.js";
import { StdioClientTransport } from "@modelcontextprotocol/sdk/client/stdio.js";
import { afterEach, describe, expect, it } from "vitest";

const CLI_BIN = path.resolve("dist/packages/cli/index.js");

describe("CLI binary & mcp-stdio bridge", () => {
  const tmpDirs: string[] = [];
  const clients: Client[] = [];

  afterEach(async () => {
    for (const c of clients.splice(0)) {
      try {
        await c.close();
      } catch {
        // ignore
      }
    }
    for (const d of tmpDirs.splice(0)) rmSync(d, { recursive: true, force: true });
  });

  it("runs mcp-stdio over real stdio transport and exports/imports L2 JSONL cleanly", async () => {
    expect(existsSync(CLI_BIN)).toBe(true);

    const dir = mkdtempSync(path.join(os.tmpdir(), "agent-mem-cli-"));
    tmpDirs.push(dir);
    const db1 = path.join(dir, "db1.sqlite");
    const db2 = path.join(dir, "db2.sqlite");
    const exportFile = path.join(dir, "export.jsonl");

    // 1. Connect real MCP Client over StdioClientTransport to `agent-mem mcp-stdio`
    const transport = new StdioClientTransport({
      command: process.execPath,
      args: [CLI_BIN, "mcp-stdio", "--db", db1],
    });
    const client = new Client({ name: "stdio-test-client", version: "0.1.0" });
    clients.push(client);
    await client.connect(transport);

    const tools = await client.listTools();
    expect(tools.tools.map((t) => t.name).sort()).toEqual([
      "memory_algo_feedback",
      "memory_algo_run",
      "memory_algo_save",
      "memory_algo_search",
      "memory_context",
      "memory_index",
      "memory_log",
      "memory_read",
      "memory_rlm_execute",
      "memory_search",
      "memory_sql",
      "memory_vec_search",
    ]);

    await client.callTool({
      name: "memory_log",
      arguments: {
        agent_id: "pi-cli",
        event_type: "decision",
        repo_id: "github.com/akash/agent-memory",
        branch: "main",
        text: "Stdio bridge persists decisions cleanly across processes.",
        pin_l0: {
          scope_type: "repo",
          key: "stdio_check",
          label: "Stdio Bridge",
        },
      },
    });

    await client.close();
    clients.pop();

    // 2. Verify CLI `l0`, `search`, `export`, `import`, `rebuild-index`, `status`
    const l0Out = execFileSync(
      process.execPath,
      [CLI_BIN, "l0", "--db", db1, "--repo-id", "github.com/akash/agent-memory", "--branch", "main"],
      { encoding: "utf8" }
    );
    expect(l0Out).toContain("Stdio Bridge");

    const searchOut = execFileSync(
      process.execPath,
      [CLI_BIN, "search", "persists", "--db", db1, "--all-repos"],
      { encoding: "utf8" }
    );
    expect(searchOut).toContain("pi-cli");

    execFileSync(process.execPath, [CLI_BIN, "export", "--db", db1, "--out", exportFile], {
      encoding: "utf8",
    });
    expect(existsSync(exportFile)).toBe(true);

    const importOut = execFileSync(
      process.execPath,
      [CLI_BIN, "import", exportFile, "--db", db2, "--rebuild-index"],
      { encoding: "utf8" }
    );
    const importJson = JSON.parse(importOut) as { ok: boolean; read: number; inserted: number };
    expect(importJson).toEqual({ ok: true, read: 1, inserted: 1 });

    const statusOut = execFileSync(
      process.execPath,
      [CLI_BIN, "status", "--db", db2, "--daemon-url", "http://127.0.0.1:1"],
      { encoding: "utf8" }
    );
    const statusJson = JSON.parse(statusOut) as { stats: { totalEvents: number; totalEpisodes: number } };
    expect(statusJson.stats.totalEvents).toBe(1);
    expect(statusJson.stats.totalEpisodes).toBe(1);
  });
});
