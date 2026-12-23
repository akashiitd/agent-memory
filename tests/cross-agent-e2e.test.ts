import { mkdirSync, mkdtempSync, rmSync, writeFileSync } from "node:fs";
import os from "node:os";
import path from "node:path";
import { Client } from "@modelcontextprotocol/sdk/client/index.js";
import { StreamableHTTPClientTransport } from "@modelcontextprotocol/sdk/client/streamableHttp.js";
import { afterEach, describe, expect, it } from "vitest";
import { SqliteMemoryStore } from "../packages/core/index.js";
import { MemoryDaemon } from "../packages/daemon/index.js";
import { harvestClaudeCode } from "../packages/harvesters/index.js";

function textOf(res: { content: Array<{ type: string; text?: string }> }): string {
  return res.content
    .filter((c) => c.type === "text" && typeof c.text === "string")
    .map((c) => c.text!)
    .join("\n");
}

/**
 * Section 11 End-to-End Acceptance Walkthrough:
 *   10:00 AM — Claude Code debugs flaky Redis mock test in src/auth/token.ts (passive harvest)
 *   2:00 PM  — GitHub Copilot / Pi / Antigravity opens src/auth/token.ts, reads L0 (0 hops) + L1 (1 hop) + L2, adds refresh-token rotation
 *   5:00 PM  — Codex runs cross-agent audit via memory_sql + memory_read across both agents' verbatim L2 logs
 */
describe("Cross-Agent E2E Walkthrough (Claude -> Copilot/Pi -> Codex)", () => {
  const tmpDirs: string[] = [];
  const daemons: MemoryDaemon[] = [];
  const stores: SqliteMemoryStore[] = [];
  const clients: Client[] = [];

  afterEach(async () => {
    for (const c of clients.splice(0)) {
      try {
        await c.close();
      } catch {
        // ignore
      }
    }
    for (const d of daemons.splice(0)) await d.stop();
    for (const s of stores.splice(0)) s.close();
    for (const dir of tmpDirs.splice(0)) rmSync(dir, { recursive: true, force: true });
  });

  it("completes the full multi-agent daily handoff with zero clobbering and 0-to-1 hop recall", async () => {
    const dir = mkdtempSync(path.join(os.tmpdir(), "agent-mem-e2e-"));
    tmpDirs.push(dir);
    const store = new SqliteMemoryStore(path.join(dir, "memory.db"));
    stores.push(store);

    const daemon = new MemoryDaemon({
      store,
      host: "127.0.0.1",
      port: 0,
      bearerToken: null,
    });
    daemons.push(daemon);
    const { url } = await daemon.start();

    const REPO = "github.com/akash/payments-api";
    const BRANCH = "feat/token-refresh";

    // Seed a repo-level L0 rule (e.g. test command)
    await store.upsertHotCache({
      cache_key: `repo:${REPO}:test_cmd`,
      scope_type: "repo",
      scope_id: REPO,
      label: "Test Command",
      value: "npx jest --runInBand tests/auth.test.ts",
      source_seqs: [1],
      watched_files: ["package.json"],
    });

    // =========================================================================
    // 10:00 AM — Claude Code debugs flaky auth test (passive JSONL harvester)
    // =========================================================================
    const claudeProjects = path.join(dir, "claude-projects");
    const claudeRepoDir = path.join(claudeProjects, "-payments");
    mkdirSync(claudeRepoDir, { recursive: true });
    const claudeFile = path.join(claudeRepoDir, "claude_sess_9812.jsonl");

    const claudeLines = [
      JSON.stringify({
        type: "user",
        uuid: "c1",
        sessionId: "claude_sess_9812",
        timestamp: "2026-08-20T10:00:00Z",
        gitBranch: BRANCH,
        message: { role: "user", content: "Debug flaky auth test in src/auth/token.ts" },
      }),
      JSON.stringify({
        type: "user",
        uuid: "c2",
        sessionId: "claude_sess_9812",
        timestamp: "2026-08-20T10:05:00Z",
        gitBranch: BRANCH,
        message: {
          role: "user",
          content: [
            {
              type: "tool_result",
              is_error: true,
              content: "FAIL tests/auth.test.ts AssertionError: shared Redis mock TTL collided across parallel Jest workers",
            },
          ],
        },
      }),
      JSON.stringify({
        type: "assistant",
        uuid: "c3",
        sessionId: "claude_sess_9812",
        timestamp: "2026-08-20T10:12:00Z",
        gitBranch: BRANCH,
        message: {
          role: "assistant",
          content: [
            {
              type: "text",
              text: "Fixed flaky auth test in src/auth/token.ts: Redis mock TTL resets on parallel Jest workers unless isolated with worker-scoped prefixes.",
            },
            {
              type: "tool_use",
              name: "Edit",
              input: { file_path: "src/auth/token.ts" },
            },
          ],
        },
      }),
      JSON.stringify({
        type: "user",
        uuid: "c4",
        sessionId: "claude_sess_9812",
        timestamp: "2026-08-20T10:15:00Z",
        gitBranch: BRANCH,
        message: {
          role: "user",
          content: [
            {
              type: "tool_result",
              is_error: false,
              content: "PASS tests/auth.test.ts — all tests passed on parallel workers",
            },
          ],
        },
      }),
    ];
    writeFileSync(claudeFile, `${claudeLines.join("\n")}\n`, "utf8");

    // Harvest into daemon write queue with repo_id stamped as payments-api
    await harvestClaudeCode({
      projectsDir: claudeProjects,
      store,
      ingest: (evts) =>
        daemon.writeQueue.enqueue(
          evts.map((e) => ({ ...e, repo_id: REPO, branch: BRANCH }))
        ),
    });
    await daemon.writeQueue.drain();
    // Flush idle session into L1 & L0 branch handoff
    await daemon.indexer.indexSession("claude_sess_9812");

    // =========================================================================
    // 2:00 PM — Switch to GitHub Copilot (over live Streamable HTTP MCP)
    // =========================================================================
    const copilotClient = new Client({ name: "github-copilot", version: "1.0.0" });
    clients.push(copilotClient);
    await copilotClient.connect(new StreamableHTTPClientTransport(new URL(`${url}/mcp`)));

    // 0-hop L0 read: sees repo test command + Claude's branch handoff immediately!
    const l0Res = await copilotClient.callTool({
      name: "memory_context",
      arguments: { repo_id: REPO, branch: BRANCH },
    });
    const l0Text = textOf(l0Res as { content: Array<{ type: string; text?: string }> });
    expect(l0Text).toContain("npx jest --runInBand tests/auth.test.ts");
    expect(l0Text).toContain("Latest handoff (claude-code)");
    expect(l0Text).toContain("src/auth/token.ts");

    // 1-hop L1 file history lookup on src/auth/token.ts
    const l1Res = await copilotClient.callTool({
      name: "memory_index",
      arguments: { repo_id: REPO, file_path: "src/auth/token.ts" },
    });
    const l1Text = textOf(l1Res as { content: Array<{ type: string; text?: string }> });
    expect(l1Text).toContain("claude-code");
    expect(l1Text).toContain("src/auth/token.ts");
    expect(l1Text).toContain("FAIL tests/auth.test.ts");

    // Extract Claude's seq range from L1 and read verbatim L2
    const seqMatch = /seq (\d+)\.\.(\d+)/.exec(l1Text);
    expect(seqMatch).toBeTruthy();
    const claudeReadRes = await copilotClient.callTool({
      name: "memory_read",
      arguments: { from_seq: Number(seqMatch![1]), to_seq: Number(seqMatch![2]) },
    });
    const claudeL2 = textOf(claudeReadRes as { content: Array<{ type: string; text?: string }> });
    expect(claudeL2).toContain("worker-scoped prefixes");

    // Copilot implements refresh-token rotation using parallel-safe Redis mocks and logs its work
    await copilotClient.callTool({
      name: "memory_log",
      arguments: {
        agent_id: "github-copilot",
        session_id: "copilot_sess_44",
        event_type: "decision",
        repo_id: REPO,
        branch: BRANCH,
        files_touched: ["src/auth/token.ts", "tests/auth.test.ts"],
        text: "Added refresh-token rotation with sliding expiry and worker-isolated Redis mock keys.",
      },
    });
    await daemon.writeQueue.drain();

    // =========================================================================
    // 5:00 PM — Switch to OpenAI Codex for cross-agent audit via memory_sql
    // =========================================================================
    const codexClient = new Client({ name: "codex", version: "1.0.0" });
    clients.push(codexClient);
    await codexClient.connect(new StreamableHTTPClientTransport(new URL(`${url}/mcp`)));

    const auditSqlRes = await codexClient.callTool({
      name: "memory_sql",
      arguments: {
        sql: `
          SELECT seq, agent_id, event_type, files_json
          FROM events
          WHERE repo_id = '${REPO}'
            AND files_json LIKE '%auth%'
            AND ts >= '2026-08-20'
          ORDER BY seq ASC
        `,
      },
    });

    const auditData = JSON.parse(
      textOf(auditSqlRes as { content: Array<{ type: string; text?: string }> })
    ) as { rows: Array<[number, string, string, string]> };

    const participatingAgents = new Set(auditData.rows.map((r) => r[1]));
    expect(participatingAgents.has("claude-code")).toBe(true);
    expect(participatingAgents.has("github-copilot")).toBe(true);

    // Codex reads both agents' verbatim logs without any clobbering
    const firstSeq = auditData.rows[0]![0];
    const lastSeq = auditData.rows[auditData.rows.length - 1]![0];
    const fullLogRes = await codexClient.callTool({
      name: "memory_read",
      arguments: { from_seq: firstSeq, to_seq: lastSeq },
    });
    const fullLog = textOf(fullLogRes as { content: Array<{ type: string; text?: string }> });
    expect(fullLog).toContain("claude-code");
    expect(fullLog).toContain("github-copilot");
    expect(fullLog).toContain("refresh-token rotation");
  });
});
