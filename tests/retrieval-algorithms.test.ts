import { mkdtempSync, rmSync } from "node:fs";
import os from "node:os";
import path from "node:path";
import { afterEach, describe, expect, it } from "vitest";
import { SqliteMemoryStore, type CanonicalEvent } from "../packages/core/index.js";
import { renderL0Markdown } from "../packages/daemon/index.js";
import {
  AlgorithmManager,
  ReplayEvaluator,
  RlmExecutor,
} from "../packages/rlm/index.js";

function makeEvent(overrides: Partial<CanonicalEvent> = {}): CanonicalEvent {
  return {
    external_event_id: `ev:${Math.random().toString(36).slice(2)}`,
    ts: "2026-08-20T10:00:00Z",
    user_id: "local",
    visibility: "private",
    agent_id: "pi-roam",
    session_id: "s1",
    repo_id: "github.com/akash/demo",
    branch: "main",
    cwd: "/tmp/demo",
    event_type: "user_msg",
    trust_level: "user",
    files_touched: [],
    searchable_text: "Default text",
    raw_payload: {},
    ...overrides,
  };
}

describe("Part 2 Pillar 3 — Strange Loop Retrieval Algorithms & Closed-Loop Replay Eval", () => {
  const tmpDirs: string[] = [];
  const openStores: SqliteMemoryStore[] = [];

  function createHarness() {
    const dir = mkdtempSync(path.join(os.tmpdir(), "agent-mem-algo-"));
    tmpDirs.push(dir);
    const store = new SqliteMemoryStore(path.join(dir, "memory.db"));
    openStores.push(store);
    const executor = new RlmExecutor({ store });
    const manager = new AlgorithmManager({ store, executor });
    const evaluator = new ReplayEvaluator(store, manager);
    return { store, executor, manager, evaluator };
  }

  afterEach(() => {
    for (const s of openStores.splice(0)) s.close();
    for (const d of tmpDirs.splice(0)) rmSync(d, { recursive: true, force: true });
  });

  it("idempotently seeds the 4 built-in starter algorithms and rejects unsafe/malformed algorithm code", async () => {
    const { manager, store } = createHarness();

    const first = await manager.seedBuiltInAlgorithms();
    expect(first.seededCount).toBe(4);

    // Calling again is a no-op
    const second = await manager.seedBuiltInAlgorithms();
    expect(second.seededCount).toBe(0);

    const found = await manager.searchAlgorithms({ query: "conventions", includeCandidates: false });
    expect(found.map((a) => a.slug)).toContain("find-standing-user-conventions");

    // Static safety pre-check blocks forbidden patterns & syntax errors
    await expect(
      manager.saveAlgorithm({
        slug: "bad-require",
        title: "Bad",
        intent_description: "Tries require",
        code: `const fs = require("node:fs"); return fs.readdirSync("/");`,
        author_agent_id: "claude-code",
      })
    ).rejects.toThrow(/require\(\) is forbidden/i);

    await expect(
      manager.saveAlgorithm({
        slug: "bad-syntax",
        title: "Syntax error",
        intent_description: "Broken JS",
        code: `const x = (;;;`,
        author_agent_id: "claude-code",
      })
    ).rejects.toThrow(/syntax error/i);

    // Built-in seed runs cleanly offline
    await store.appendEvents([
      makeEvent({
        external_event_id: "mig:1",
        files_touched: ["migrations/004_rename_col.sql"],
        searchable_text: "Migration 004: ALTER TABLE invoices renamed column amount_cents to total_minor_units.",
      }),
      makeEvent({
        external_event_id: "mig:2",
        event_type: "decision",
        searchable_text: "Post-migration API returns total_minor_units everywhere.",
      }),
    ]);

    const tailRun = await manager.runAlgorithm({
      slug: "trace-post-migration-schema-tail",
      params: { repoId: "github.com/akash/demo" },
      callerAgentId: "github-copilot",
    });
    expect(tailRun.exec.ok).toBe(true);
    expect((tailRun.result as { pivot_seq: number }).pivot_seq).toBe(1);
  });

  it("handles save -> search -> run -> feedback -> auto-promote (candidate -> verified -> promoted) & L0 hints + auto-demote", async () => {
    const { store, manager } = createHarness();
    await store.appendEvents([
      makeEvent({
        external_event_id: "d1",
        event_type: "decision",
        searchable_text: "Standing PR rule: always include a runnable example in PR descriptions.",
      }),
    ]);

    // 1. Save v1 as candidate (also writes L2 provenance decision event!)
    const v1 = await manager.saveAlgorithm({
      slug: "find-pr-rules",
      title: "Find PR Rules",
      intent_description: "Finds standing PR rules and checklists from decisions across repos.",
      trigger_tags: ["pr", "rules", "checklist"],
      code: `
        const q = await threads.query("SELECT seq, searchable_text FROM events WHERE event_type = 'decision' ORDER BY seq DESC LIMIT 20");
        return { rules: q.rows.map((r) => ({ seq: r.seq, text: r.searchable_text })) };
      `,
      author_agent_id: "claude-code",
      origin_seqs: [1],
    });
    expect(v1.version).toBe(1);
    expect(v1.status).toBe("candidate");

    // Verify L2 provenance event was logged
    const provenance = await store.search({ query: "find-pr-rules", allRepos: true });
    expect(provenance.length).toBeGreaterThanOrEqual(1);

    // 2. Run 3 times and give positive feedback -> candidate -> verified (at 2) -> promoted (at 3)
    const r1 = await manager.runAlgorithm({ slug: "find-pr-rules", callerAgentId: "github-copilot" });
    const fb1 = await manager.recordFeedback({ runId: r1.runId, feedback: "helped" });
    expect(fb1.algo.status).toBe("candidate");

    const r2 = await manager.runAlgorithm({ slug: "find-pr-rules", callerAgentId: "codex" });
    const fb2 = await manager.recordFeedback({ runId: r2.runId, feedback: "helped" });
    expect(fb2.algo.status).toBe("verified");
    expect(fb2.statusChanged).toBe(true);

    const r3 = await manager.runAlgorithm({ slug: "find-pr-rules", callerAgentId: "pi-roam" });
    const fb3 = await manager.recordFeedback({ runId: r3.runId, feedback: "helped" });
    expect(fb3.algo.status).toBe("promoted");
    expect(fb3.statusChanged).toBe(true);

    // 3. Promoted algorithm surfaces in L0 Hot Cache as a compact 1-line hint!
    const promoted = await store.listPromotedAlgorithms("github.com/akash/demo", 5);
    expect(promoted.map((a) => a.slug)).toContain("find-pr-rules");
    const l0Md = renderL0Markdown({
      entries: [],
      promotedAlgorithms: promoted,
      repoId: "github.com/akash/demo",
      branch: "main",
    });
    expect(l0Md).toContain("## Verified Retrieval Algorithms (L1.5 — 1-Call Recipes)");
    expect(l0Md).toContain("`find-pr-rules` (v1, 100% helpful)");

    // 4. Verify auto-demotion after 3 misses
    await manager.saveAlgorithm({
      slug: "noisy-algo",
      title: "Noisy Algo",
      intent_description: "Returns empty",
      code: `return { hits: [] };`,
      author_agent_id: "codex",
    });
    for (let i = 0; i < 3; i++) {
      const nr = await manager.runAlgorithm({ slug: "noisy-algo", callerAgentId: "codex" });
      await manager.recordFeedback({ runId: nr.runId, feedback: "missed", note: "Returned nothing" });
    }
    const demoted = await store.getRetrievalAlgorithm("noisy-algo", 1);
    expect(demoted?.status).toBe("deprecated");
  });

  it("enforces maxRecursionDepth=3 for nested algos.run() composition", async () => {
    const { manager } = createHarness();

    await manager.saveAlgorithm({
      slug: "self-recurse",
      title: "Self-recursing recipe",
      intent_description: "Tests recursion depth guard",
      code: `
        const depth = Number(params.depth || 0);
        if (depth >= 10) return { done: true };
        return await algos.run("self-recurse", { depth: depth + 1 });
      `,
      author_agent_id: "pi-roam",
    });

    const res = await manager.runAlgorithm({
      slug: "self-recurse",
      params: { depth: 0 },
      callerAgentId: "pi-roam",
    });
    expect(res.exec.ok).toBe(false);
    expect(res.exec.error).toMatch(/recursion depth limit/i);
  });

  it("evolves v1 -> v2 and promotes v2 via closed-loop ReplayEvaluator without future leakage", async () => {
    const { store, manager, evaluator } = createHarness();

    // Historical events BEFORE checkpoint watermark
    await store.appendEvents([
      makeEvent({
        external_event_id: "h1",
        event_type: "decision",
        searchable_text: "Always write unit tests for parsers.",
      }),
      makeEvent({
        external_event_id: "h2",
        event_type: "user_msg",
        searchable_text:
          "Looks good ship it! Also for future tasks remember: always include a runnable example snippet.",
      }),
    ]);

    // v1 only checks event_type = 'decision' -> MISSES user_msg wrap-up rule!
    const v1 = await manager.saveAlgorithm({
      slug: "extract-user-rules",
      title: "Extract User Rules v1",
      intent_description: "Finds user standing rules",
      code: `
        const q = await threads.query("SELECT seq, searchable_text FROM events WHERE event_type = 'decision'");
        return { rules: q.rows.map((r) => r.searchable_text) };
      `,
      author_agent_id: "pi-roam",
      skipProvenanceLog: true,
    });
    await store.updateAlgorithmStatus(v1.algo_id, "promoted");

    // Run v1 at watermark_seq = 2 and record missed feedback checkpoint!
    const r1 = await manager.runAlgorithm({
      slug: "extract-user-rules",
      callerAgentId: "github-copilot",
    });
    await manager.recordFeedback({
      runId: r1.runId,
      feedback: "missed",
      note: 'Missed rule about "runnable example"',
    });

    // Append a FUTURE event AFTER watermark_seq = 2 that must NEVER leak into replay!
    await store.appendEvents([
      makeEvent({
        external_event_id: "future_3",
        event_type: "decision",
        searchable_text: "FUTURE_LEAK_MARKER runnable example added after checkpoint",
      }),
    ]);

    // Fork v2 that searches BOTH decision AND user_msg wrap-ups
    const v2 = await manager.saveAlgorithm({
      slug: "extract-user-rules",
      title: "Extract User Rules v2",
      intent_description: "Finds user standing rules across both decisions and user wrap-up messages",
      code: `
        const q = await threads.query("SELECT seq, searchable_text FROM events WHERE event_type IN ('decision', 'user_msg')");
        return { rules: q.rows.map((r) => r.searchable_text) };
      `,
      author_agent_id: "claude-code",
      parent_version: 1,
      skipProvenanceLog: true,
    });
    expect(v2.version).toBe(2);
    expect(v2.parent_algo_id).toBe(v1.algo_id);

    // Run closed-loop replay evaluation comparing v1 vs v2 with autoPromote: true
    const cmp = await evaluator.compareVersions({
      slug: "extract-user-rules",
      baselineVersion: 1,
      candidateVersion: 2,
      autoPromote: true,
    });

    expect(cmp.baseline.hitRate).toBe(0);
    expect(cmp.candidate.hitRate).toBe(1);
    expect(cmp.winner).toBe("candidate");
    expect(cmp.shouldPromoteCandidate).toBe(true);
    expect(cmp.promoted).toBe(true);

    // Verify ZERO future leakage during replay (neither v1 nor v2 saw FUTURE_LEAK_MARKER!)
    expect(cmp.baseline.details[0]!.preview).not.toContain("FUTURE_LEAK_MARKER");
    expect(cmp.candidate.details[0]!.preview).not.toContain("FUTURE_LEAK_MARKER");

    // Verify v2 is now promoted and v1 was superseded to deprecated!
    const v1After = await store.getRetrievalAlgorithm("extract-user-rules", 1);
    const v2After = await store.getRetrievalAlgorithm("extract-user-rules", 2);
    expect(v2After?.status).toBe("promoted");
    expect(v1After?.status).toBe("deprecated");
  });
});
