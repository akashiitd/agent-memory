import { execFileSync } from "node:child_process";
import { existsSync, mkdtempSync, rmSync } from "node:fs";
import os from "node:os";
import path from "node:path";
import { Client } from "@modelcontextprotocol/sdk/client/index.js";
import { StreamableHTTPClientTransport } from "@modelcontextprotocol/sdk/client/streamableHttp.js";
import { afterEach, describe, expect, it } from "vitest";
import { SqliteMemoryStore, type CanonicalEvent } from "../packages/core/index.js";
import { MemoryDaemon } from "../packages/daemon/index.js";
import {
  ReplayEvaluator,
  backfillEmbeddings,
  normalizeVector,
  type EmbeddingProvider,
  type SubModelCallOptions,
  type SubModelProvider,
} from "../packages/rlm/index.js";

const CLI_BIN = path.resolve("dist/packages/cli/index.js");

function extractText(res: { content: Array<{ type: string; text?: string }> }): string {
  return res.content
    .filter((c) => c.type === "text" && typeof c.text === "string")
    .map((c) => c.text!)
    .join("\n");
}

function createSemanticMockEmbedder(): EmbeddingProvider {
  const axes: RegExp[] = [
    /\b(looks good|ship it|for future tasks|standing convention|standing rule|remember|going forward|wrap-up)\b/i,
    /\b(python|pytest|fastapi|pip|uvicorn)\b/i,
    /\b(webpack|react|javascript|eslint|npm|bundle)\b/i,
    /\b(test|failed|error|rejected|approved|merged|passed)\b/i,
  ];
  return {
    model: "mock-semantic-4d",
    dim: 4,
    async embed(texts: string[]): Promise<Float32Array[]> {
      return texts.map((text) => {
        const v = new Float32Array(4);
        for (let i = 0; i < axes.length; i++) {
          const m = text.match(new RegExp(axes[i]!.source, "gi"));
          v[i] = m ? m.length + 0.25 : 0.01;
        }
        return normalizeVector(v);
      });
    },
  };
}

function createMockSubModel(): SubModelProvider {
  return {
    model: "mock-flash-sub",
    async run<T>(prompt: string, _opts?: SubModelCallOptions) {
      // Extract standing convention rules or pos/neg contrast rules from prompt text
      const ruleMatches = prompt.match(/[^\n]*(?:runnable CLI example|CHANGELOG\.md|never mock SQLite|ALWAYS_RUN_SMOKE)[^\n]*/gi) ?? [];
      if (prompt.includes("ACCEPTED") && prompt.includes("REJECTED")) {
        return {
          output: {
            do_rules: ["Always run pytest with --strict-markers before opening PR"],
            avoid_rules: ["Never skip migration dry-run check on staging"],
            evidence_seqs: [1],
          } as unknown as T,
          inputTokens: Math.ceil(prompt.length / 4),
          outputTokens: 60,
          estimatedCostUsd: 0.0003,
        };
      }
      return {
        output: {
          rules: ruleMatches.map((line) => {
            const seqMatch = /\[seq (\d+)/.exec(line);
            const repoMatch = /repo:([^\s|\]]+)/.exec(line);
            return {
              rule: line.replace(/^\[[^\]]+\]\s*/, "").trim(),
              seq: seqMatch ? Number(seqMatch[1]) : 0,
              repo_id: repoMatch ? repoMatch[1]! : "global",
            };
          }),
        } as unknown as T,
        inputTokens: Math.ceil(prompt.length / 4),
        outputTokens: 50,
        estimatedCostUsd: 0.0002,
      };
    },
  };
}

describe("Part 2 E2E — Cross-Repo Transfer, Pos/Neg Stateful Contrast & Cross-Agent Strange Loop", () => {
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

  it("proves hidden cross-repo convention transfer (>50K off-context -> <2K root), stateful pos/neg contrast, and Claude->Copilot Strange Loop reuse + v2 replay eval", async () => {
    const dir = mkdtempSync(path.join(os.tmpdir(), "agent-mem-part2-e2e-"));
    tmpDirs.push(dir);
    const dbPath = path.join(dir, "memory.db");
    const store = new SqliteMemoryStore(dbPath);
    stores.push(store);

    const embeddingProvider = createSemanticMockEmbedder();
    const subModelProvider = createMockSubModel();

    // Seed >50,000 tokens (~220 KB) of noisy historical sessions across unrelated JS repos
    const bulkEvents: CanonicalEvent[] = [];
    const filler = "webpack bundle chunk eslint typescript react hook render state ".repeat(48); // ~3 KB per event
    for (let i = 1; i <= 68; i++) {
      bulkEvents.push({
        external_event_id: `noise:js:${i}`,
        ts: `2026-02-${String((i % 27) + 1).padStart(2, "0")}T10:00:00Z`,
        user_id: "local",
        visibility: "private",
        agent_id: i % 2 === 0 ? "claude-code" : "pi-roam",
        session_id: `js_sess_${i}`,
        repo_id: "github.com/akash/legacy-js-dashboard",
        branch: "main",
        cwd: "/tmp/legacy-js-dashboard",
        event_type: i % 3 === 0 ? "user_msg" : "tool_result",
        trust_level: i % 3 === 0 ? "user" : "verified_tool",
        files_touched: ["src/App.tsx"],
        searchable_text: `Session ${i} frontend webpack log: ${filler}`,
        raw_payload: {},
      });
    }

    // Drop a hidden cross-repo standing convention inside an old JS wrap-up message (zero Python keywords!)
    bulkEvents.push({
      external_event_id: "hidden:wrapup:rule",
      ts: "2026-02-14T18:30:00Z",
      user_id: "local",
      visibility: "private",
      agent_id: "pi-roam",
      session_id: "js_sess_wrapup",
      repo_id: "github.com/akash/legacy-js-dashboard",
      branch: "main",
      cwd: "/tmp/legacy-js-dashboard",
      event_type: "user_msg",
      trust_level: "user",
      files_touched: [],
      searchable_text:
        "Looks good ship it! Also for future tasks remember my standing convention: every PR must include a runnable CLI example and update CHANGELOG.md.",
      raw_payload: {},
    });

    // Add accepted vs rejected Python PR sessions for pos/neg contrast test
    bulkEvents.push(
      {
        external_event_id: "py:pos:1",
        ts: "2026-08-10T10:00:00Z",
        user_id: "local",
        visibility: "private",
        agent_id: "claude-code",
        session_id: "py_accepted_1",
        repo_id: "github.com/akash/new-python-api",
        branch: "feat/orders",
        cwd: "/tmp/new-python-api",
        event_type: "test_run",
        trust_level: "verified_tool",
        files_touched: ["app/orders.py"],
        searchable_text: "pytest --strict-markers passed: 42 passed, 0 failed. PR approved and merged.",
        raw_payload: {},
      },
      {
        external_event_id: "py:neg:1",
        ts: "2026-08-11T10:00:00Z",
        user_id: "local",
        visibility: "private",
        agent_id: "codex",
        session_id: "py_rejected_1",
        repo_id: "github.com/akash/new-python-api",
        branch: "feat/billing",
        cwd: "/tmp/new-python-api",
        event_type: "user_msg",
        trust_level: "user",
        files_touched: ["app/billing.py"],
        searchable_text: "PR rejected: failed migration dry-run check and missing pytest strict markers.",
        raw_payload: {},
      }
    );

    await store.appendEvents(bulkEvents);
    await backfillEmbeddings(store, embeddingProvider, { batchSize: 32 });

    // Start live MemoryDaemon with Streamable HTTP MCP + REST endpoints
    const daemon = new MemoryDaemon({
      store,
      host: "127.0.0.1",
      port: 0,
      bearerToken: null,
      embeddingProvider,
      subModelProvider,
    });
    daemons.push(daemon);
    const info = await daemon.start();

    // Connect two separate agent clients: Claude Code & GitHub Copilot
    const claude = new Client({ name: "claude-code", version: "0.2.0" });
    clients.push(claude);
    await claude.connect(new StreamableHTTPClientTransport(new URL(`${info.url}/mcp`)));

    const copilot = new Client({ name: "github-copilot", version: "0.2.0" });
    clients.push(copilot);
    await copilot.connect(new StreamableHTTPClientTransport(new URL(`${info.url}/mcp`)));

    // =========================================================================
    // SCENARIO 1: Hidden Cross-Repo Convention Transfer (>50K off-context -> <2K root)
    // =========================================================================
    const transferRes = await claude.callTool({
      name: "memory_rlm_execute",
      arguments: {
        rlm_session_id: "claude_transfer_1",
        repo_id: "github.com/akash/new-python-api",
        code: `
          // Stage ALL 71 events (>50K tokens) off-context in state
          const all = await threads.query("SELECT seq, repo_id, event_type, trust_level, searchable_text FROM events ORDER BY seq ASC");
          state.corpus = all.rows;

          // Combine style-based semantic search across ALL repos + deterministic filter
          const vec = await threads.vecSearch("Looks good ship it. For future tasks remember standing convention", {
            target: "events",
            allRepos: true,
            eventTypes: ["user_msg"],
            limit: 10,
          });

          const batches = utils.chunk(vec.hits, 5);
          const distilled = await Promise.all(
            batches.map((b) =>
              infer.run(
                b.map((h) => "[seq " + h.seq + " | repo:" + h.repo_id + "] " + h.searchable_text).join("\\n"),
                { schema: { type: "object", properties: { rules: { type: "array" } }, required: ["rules"] } }
              )
            )
          );
          const rules = utils.dedupe(distilled.flatMap((d) => d.rules || []), (r) => r.rule);
          return { scanned_rows: all.rows.length, rules };
        `,
      },
    });

    const transferJson = JSON.parse(
      extractText(transferRes as { content: Array<{ type: string; text?: string }> })
    ) as {
      ok: boolean;
      result: { scanned_rows: number; rules: Array<{ rule: string; seq: number }> };
      telemetry: { off_context_tokens: number; return_tokens: number; subcall_count: number };
    };

    expect(transferJson.ok).toBe(true);
    expect(transferJson.result.scanned_rows).toBeGreaterThanOrEqual(71);
    expect(transferJson.telemetry.off_context_tokens).toBeGreaterThan(50_000);
    expect(transferJson.telemetry.return_tokens).toBeLessThan(2_000);
    expect(transferJson.telemetry.subcall_count).toBeGreaterThanOrEqual(1);
    expect(
      transferJson.result.rules.some((r) => r.rule.includes("runnable CLI example"))
    ).toBe(true);

    // =========================================================================
    // SCENARIO 2: Positive vs. Negative Session Contrast Across Turns Using `state`
    // =========================================================================
    const contrastTurn1 = await claude.callTool({
      name: "memory_rlm_execute",
      arguments: {
        rlm_session_id: "claude_contrast",
        repo_id: "github.com/akash/new-python-api",
        code: `
          const py = await threads.query("SELECT seq, session_id, event_type, searchable_text FROM events WHERE repo_id = 'github.com/akash/new-python-api' ORDER BY seq ASC");
          state.pos = py.rows.filter((r) => /approved|0 failed/i.test(r.searchable_text) && !/rejected/i.test(r.searchable_text));
          state.neg = py.rows.filter((r) => /rejected|failed migration/i.test(r.searchable_text));
          return { posCount: state.pos.length, negCount: state.neg.length };
        `,
      },
    });
    const c1 = JSON.parse(
      extractText(contrastTurn1 as { content: Array<{ type: string; text?: string }> })
    ) as { ok: boolean; result: { posCount: number; negCount: number } };
    expect(c1.ok).toBe(true);
    expect(c1.result).toEqual({ posCount: 1, negCount: 1 });

    const contrastTurn2 = await claude.callTool({
      name: "memory_rlm_execute",
      arguments: {
        rlm_session_id: "claude_contrast",
        repo_id: "github.com/akash/new-python-api",
        code: `
          return await infer.run(
            "ACCEPTED:\\n" + state.pos.map((x) => x.searchable_text).join("\\n") +
            "\\nREJECTED:\\n" + state.neg.map((x) => x.searchable_text).join("\\n"),
            { schema: { type: "object", properties: { do_rules: { type: "array" }, avoid_rules: { type: "array" } }, required: ["do_rules", "avoid_rules"] } }
          );
        `,
      },
    });
    const c2 = JSON.parse(
      extractText(contrastTurn2 as { content: Array<{ type: string; text?: string }> })
    ) as { ok: boolean; result: { do_rules: string[]; avoid_rules: string[] } };
    expect(c2.ok).toBe(true);
    expect(c2.result.do_rules[0]).toContain("--strict-markers");
    expect(c2.result.avoid_rules[0]).toContain("migration dry-run");

    // =========================================================================
    // SCENARIO 3: Cross-Agent Strange Loop (Claude invents -> Copilot reuses in 1 call -> L0 promotion -> v2 beats v1)
    // =========================================================================
    // Claude saves v1 (only checks 'decision' events — will miss wrap-up user_msg initially)
    const saveV1 = await claude.callTool({
      name: "memory_algo_save",
      arguments: {
        slug: "pr-wrapup-transfer",
        title: "PR Wrap-Up Convention Transfer",
        intent_description:
          "Transfer hidden PR wrap-up conventions across unrelated repos before opening a PR.",
        trigger_tags: ["pr", "wrap-up", "conventions", "transfer"],
        scope_type: "global",
        author_agent_id: "claude-code",
        origin_seqs: [69],
        code: `
          const q = await threads.query("SELECT seq, searchable_text FROM events WHERE event_type = 'decision' ORDER BY seq DESC LIMIT 20");
          return { rules: q.rows.map((r) => r.searchable_text) };
        `,
      },
    });
    const v1Json = JSON.parse(
      extractText(saveV1 as { content: Array<{ type: string; text?: string }> })
    ) as { ok: boolean; version: number; status: string };
    expect(v1Json.ok).toBe(true);
    expect(v1Json.version).toBe(1);

    // GitHub Copilot searches for PR conventions and discovers Claude's algorithm!
    const copilotSearch = await copilot.callTool({
      name: "memory_algo_search",
      arguments: { query: "hidden PR wrap-up conventions transfer" },
    });
    const searchJson = JSON.parse(
      extractText(copilotSearch as { content: Array<{ type: string; text?: string }> })
    ) as { algorithms: Array<{ slug: string; author_agent_id: string }> };
    expect(searchJson.algorithms.some((a) => a.slug === "pr-wrapup-transfer")).toBe(true);

    // GitHub Copilot runs v1 in 1 call, notices it missed 'runnable CLI example', records feedback
    const copilotRunV1 = await copilot.callTool({
      name: "memory_algo_run",
      arguments: {
        slug: "pr-wrapup-transfer",
        caller_agent_id: "github-copilot",
        repo_id: "github.com/akash/new-python-api",
      },
    });
    const runV1Json = JSON.parse(
      extractText(copilotRunV1 as { content: Array<{ type: string; text?: string }> })
    ) as { ok: boolean; run_id: number };
    expect(runV1Json.ok).toBe(true);

    await copilot.callTool({
      name: "memory_algo_feedback",
      arguments: {
        run_id: runV1Json.run_id,
        feedback: "missed",
        note: 'Missed wrap-up rule about "runnable CLI example" and "CHANGELOG.md"',
      },
    });

    // Claude evolves v1 -> v2 using style-based vecSearch across user_msg wrap-ups!
    const saveV2 = await claude.callTool({
      name: "memory_algo_save",
      arguments: {
        slug: "pr-wrapup-transfer",
        title: "PR Wrap-Up Convention Transfer v2",
        intent_description:
          "Style-based semantic + SQL transfer of hidden PR wrap-up conventions across all repos.",
        trigger_tags: ["pr", "wrap-up", "conventions", "transfer"],
        scope_type: "global",
        author_agent_id: "claude-code",
        parent_version: 1,
        code: `
          const vec = await threads.vecSearch("Looks good ship it. For future tasks remember standing convention", {
            target: "events",
            allRepos: true,
            eventTypes: ["user_msg", "decision"],
            limit: 5,
          });
          return {
            rules: (vec.hits || []).map((h) => ({ seq: h.seq, text: h.searchable_text })),
          };
        `,
      },
    });
    const v2Json = JSON.parse(
      extractText(saveV2 as { content: Array<{ type: string; text?: string }> })
    ) as { ok: boolean; version: number };
    expect(v2Json.ok).toBe(true);
    expect(v2Json.version).toBe(2);

    // Closed-loop Replay Eval proves v2 beats v1 on Copilot's recorded checkpoint and promotes v2!
    const evaluator = new ReplayEvaluator(store, daemon.algorithmManager);
    const cmp = await evaluator.compareVersions({
      slug: "pr-wrapup-transfer",
      baselineVersion: 1,
      candidateVersion: 2,
      autoPromote: true,
    });
    expect(cmp.winner).toBe("candidate");
    expect(cmp.candidate.hitRate).toBe(1);
    expect(cmp.baseline.hitRate).toBe(0);
    expect(cmp.promoted).toBe(true);

    // Now EVERY agent sees `pr-wrapup-transfer` v2 at 0 hops in L0 memory_context!
    const l0Res = await copilot.callTool({
      name: "memory_context",
      arguments: { repo_id: "github.com/akash/new-python-api", branch: "main" },
    });
    const l0Text = extractText(l0Res as { content: Array<{ type: string; text?: string }> });
    expect(l0Text).toContain("## Verified Retrieval Algorithms (L1.5 — 1-Call Recipes)");
    expect(l0Text).toContain("`pr-wrapup-transfer` (v2");

    // Verify REST endpoints: POST /rlm/execute, GET /algos, POST /algos/:slug/run
    const restExec = await fetch(`${info.url}/rlm/execute`, {
      method: "POST",
      headers: { "content-type": "application/json" },
      body: JSON.stringify({
        code: "const r = await threads.query('SELECT COUNT(*) AS n FROM events'); return r.rows[0];",
      }),
    });
    expect(restExec.status).toBe(200);
    const restExecJson = (await restExec.json()) as { ok: boolean; result: { n: number } };
    expect(restExecJson.ok).toBe(true);
    expect(restExecJson.result.n).toBeGreaterThanOrEqual(71);

    const restAlgos = await fetch(`${info.url}/algos?query=pr-wrapup`);
    expect(restAlgos.status).toBe(200);
    const restAlgosJson = (await restAlgos.json()) as { count: number };
    expect(restAlgosJson.count).toBeGreaterThanOrEqual(1);

    const restRun = await fetch(`${info.url}/algos/pr-wrapup-transfer/run`, {
      method: "POST",
      headers: { "content-type": "application/json" },
      body: JSON.stringify({ caller_agent_id: "antigravity" }),
    });
    expect(restRun.status).toBe(200);
    const restRunJson = (await restRun.json()) as { ok: boolean; version: number };
    expect(restRunJson.ok).toBe(true);
    expect(restRunJson.version).toBe(2);

    // Verify CLI commands (if dist/ is built)
    if (existsSync(CLI_BIN)) {
      const cliRlm = execFileSync(
        process.execPath,
        [
          CLI_BIN,
          "rlm",
          "--db",
          dbPath,
          "--code",
          "const r = await threads.query('SELECT COUNT(*) AS cnt FROM events'); return r.rows[0];",
        ],
        { encoding: "utf8" }
      );
      expect(JSON.parse(cliRlm).ok).toBe(true);

      const cliList = execFileSync(
        process.execPath,
        [CLI_BIN, "algo", "list", "--db", dbPath, "--query", "conventions"],
        { encoding: "utf8" }
      );
      expect(JSON.parse(cliList).count).toBeGreaterThanOrEqual(1);

      const cliRun = execFileSync(
        process.execPath,
        [CLI_BIN, "algo", "run", "find-standing-user-conventions", "--db", dbPath],
        { encoding: "utf8" }
      );
      expect(JSON.parse(cliRun).ok).toBe(true);
    }
  });
});
