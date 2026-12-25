import { mkdtempSync, rmSync } from "node:fs";
import os from "node:os";
import path from "node:path";
import { afterEach, describe, expect, it } from "vitest";
import { SqliteMemoryStore, type CanonicalEvent } from "../packages/core/index.js";
import {
  PROMPT_INJECTION_GUARD,
  RlmExecutor,
  type SubModelCallOptions,
  type SubModelProvider,
} from "../packages/rlm/index.js";

function makeEvent(overrides: Partial<CanonicalEvent> = {}): CanonicalEvent {
  return {
    external_event_id: `ev:${Math.random().toString(36).slice(2)}`,
    ts: "2026-08-20T10:00:00Z",
    user_id: "local",
    visibility: "private",
    agent_id: "claude-code",
    session_id: "sess_1",
    repo_id: "github.com/akash/demo",
    branch: "main",
    cwd: "/tmp/demo",
    event_type: "user_msg",
    trust_level: "user",
    files_touched: [],
    searchable_text: "Sample event text",
    raw_payload: {},
    ...overrides,
  };
}

describe("Part 2 Pillar 2 — Sandboxed Off-Context JS REPL + Parallel Sub-Model Map-Reduce", () => {
  const tmpDirs: string[] = [];
  const openStores: SqliteMemoryStore[] = [];

  function createStore(): SqliteMemoryStore {
    const dir = mkdtempSync(path.join(os.tmpdir(), "agent-mem-rlm-"));
    tmpDirs.push(dir);
    const store = new SqliteMemoryStore(path.join(dir, "memory.db"));
    openStores.push(store);
    return store;
  }

  afterEach(() => {
    for (const s of openStores.splice(0)) s.close();
    for (const d of tmpDirs.splice(0)) rmSync(d, { recursive: true, force: true });
  });

  it("blocks sandbox escape vectors (process, require, eval, Function, constructor chain, dynamic import, SQL writes)", async () => {
    const store = createStore();
    const executor = new RlmExecutor({ store });

    // 1. Node globals are completely absent
    const globalsCheck = await executor.execute({
      code: `
        return {
          hasProcess: typeof process !== "undefined",
          hasRequire: typeof require !== "undefined",
          hasFetch: typeof fetch !== "undefined",
          hasBuffer: typeof Buffer !== "undefined",
          hasGlobalProcess: typeof globalThis.process !== "undefined",
        };
      `,
    });
    expect(globalsCheck.ok).toBe(true);
    expect(globalsCheck.result).toEqual({
      hasProcess: false,
      hasRequire: false,
      hasFetch: false,
      hasBuffer: false,
      hasGlobalProcess: false,
    });

    // 2. eval() and Function() blocked by codeGeneration: { strings: false }
    const evalAttempt = await executor.execute({ code: `return eval("1 + 1");` });
    expect(evalAttempt.ok).toBe(false);

    const fnAttempt = await executor.execute({
      code: `return new Function("return 42")();`,
    });
    expect(fnAttempt.ok).toBe(false);

    // 3. Bridge function constructor chain escape MUST stay inside VM realm and fail
    const bridgeEscape = await executor.execute({
      code: `
        const F = threads.query.constructor.constructor;
        return F("return process.env")();
      `,
    });
    expect(bridgeEscape.ok).toBe(false);

    // 4. Caught RPC Error constructor chain escape MUST stay inside VM realm and fail
    const errEscape = await executor.execute({
      code: `
        try {
          await threads.query("DELETE FROM events");
        } catch (e) {
          const F = e.constructor.constructor;
          return F("return process.env")();
        }
      `,
    });
    expect(errEscape.ok).toBe(false);

    // 5. Dynamic import() blocked
    const importAttempt = await executor.execute({
      code: `const fs = await import("node:fs"); return Object.keys(fs);`,
    });
    expect(importAttempt.ok).toBe(false);

    // 6. SQL mutation blocked inside threads.query()
    const sqlMutation = await executor.execute({
      code: `return await threads.query("DROP TABLE events");`,
    });
    expect(sqlMutation.ok).toBe(false);
    expect(sqlMutation.error).toMatch(/Only read-only/i);
  });

  it("terminates infinite loops via hard timeout and rolls back state transactionally", async () => {
    const store = createStore();
    const executor = new RlmExecutor({ store });

    // Turn 1: seed persistent state
    const t1 = await executor.execute({
      rlmSessionId: "sess_rollback",
      code: `state.safeValue = "preserved"; return { ok: true };`,
    });
    expect(t1.ok).toBe(true);

    // Turn 2: mutate state, then hang in infinite loop -> hard kill + rollback
    const t2 = await executor.execute({
      rlmSessionId: "sess_rollback",
      timeoutMs: 250,
      code: `state.safeValue = "corrupted"; while (true) {}`,
    });
    expect(t2.ok).toBe(false);
    expect(t2.error).toMatch(/timed out/i);
    expect(t2.state_summary.safeValue?.preview).toBe("preserved");

    // Turn 3: verify pre-turn state is intact
    const t3 = await executor.execute({
      rlmSessionId: "sess_rollback",
      code: `return state.safeValue;`,
    });
    expect(t3.ok).toBe(true);
    expect(t3.result).toBe("preserved");
  });

  it("supports 3-turn stateful off-context workflow and caps root return payload at 8 KB", async () => {
    const store = createStore();
    const events: CanonicalEvent[] = [];
    for (let i = 1; i <= 40; i++) {
      events.push(
        makeEvent({
          external_event_id: `bulk:${i}`,
          session_id: `s_${i % 4}`,
          event_type: i % 5 === 0 ? "decision" : "note",
          searchable_text:
            i % 5 === 0
              ? `Decision #${i}: Always tag database migrations with ticket ID.`
              : `Noisy build output chunk ${i}: ${"x".repeat(400)}`,
        })
      );
    }
    await store.appendEvents(events);

    const executor = new RlmExecutor({ store });

    // Turn 1: Stage all 40 rows off-context in state, return only counts
    const turn1 = await executor.execute({
      rlmSessionId: "multi_turn_1",
      code: `
        const res = await threads.query("SELECT seq, session_id, event_type, searchable_text FROM events ORDER BY seq ASC");
        state.allRows = res.rows;
        return { total: res.rows.length };
      `,
    });
    expect(turn1.ok).toBe(true);
    expect(turn1.result).toEqual({ total: 40 });
    expect(turn1.state_summary.allRows?.type).toBe("Array");
    expect(turn1.state_summary.allRows?.count).toBe(40);
    expect(turn1.telemetry.off_context_tokens).toBeGreaterThan(2000);
    expect(turn1.telemetry.return_tokens).toBeLessThan(50);

    // Turn 2: Filter off-context state without re-querying DB
    const turn2 = await executor.execute({
      rlmSessionId: "multi_turn_1",
      code: `
        state.decisions = state.allRows.filter((r) => r.event_type === "decision");
        return { decisionCount: state.decisions.length };
      `,
    });
    expect(turn2.ok).toBe(true);
    expect(turn2.result).toEqual({ decisionCount: 8 });
    expect(turn2.telemetry.sql_queries).toBe(0);

    // Turn 3: Return compact distilled answer
    const turn3 = await executor.execute({
      rlmSessionId: "multi_turn_1",
      code: `
        const desc = await threads.describe();
        return {
          tablesCount: desc.length,
          firstDecisionSeq: state.decisions[0].seq,
          lastDecisionSeq: state.decisions[state.decisions.length - 1].seq,
        };
      `,
    });
    expect(turn3.ok).toBe(true);
    expect(turn3.result).toEqual({
      tablesCount: 10,
      firstDecisionSeq: 5,
      lastDecisionSeq: 40,
    });

    // Accidental giant return triggers 8 KB cap + warning
    const huge = await executor.execute({
      rlmSessionId: "multi_turn_1",
      code: `return state.allRows;`,
    });
    expect(huge.ok).toBe(true);
    expect(huge.truncated).toBe(true);
    expect(huge.warning).toMatch(/8192-byte|root context cap/i);
    expect(huge.telemetry.return_tokens).toBeLessThanOrEqual(2200);
  });

  it("fans out parallel infer.run() map-reduce with semaphore concurrency limit, prompt-injection guard & subcall cap", async () => {
    const store = createStore();
    for (let i = 1; i <= 12; i++) {
      await store.appendEvents([
        makeEvent({
          external_event_id: `mr:${i}`,
          searchable_text:
            i === 4 || i === 10
              ? `RULE_SIGNAL_${i}: Never force-push to main branch.`
              : `Routine log line ${i}`,
        }),
      ]);
    }

    let inFlight = 0;
    let peakConcurrency = 0;
    let sawInjectionGuard = false;

    const mockSubModel: SubModelProvider = {
      model: "mock-flash",
      async run<T>(prompt: string, opts?: SubModelCallOptions) {
        if (opts?.system?.includes(PROMPT_INJECTION_GUARD)) {
          sawInjectionGuard = true;
        }
        inFlight += 1;
        peakConcurrency = Math.max(peakConcurrency, inFlight);
        await new Promise((r) => setTimeout(r, 20));
        inFlight -= 1;

        const matches = prompt.match(/RULE_SIGNAL_\d+:[^\n]+/g) ?? [];
        return {
          output: { found: matches } as unknown as T,
          inputTokens: 120,
          outputTokens: 30,
          estimatedCostUsd: 0.0002,
        };
      },
    };

    const executor = new RlmExecutor({
      store,
      subModelProvider: mockSubModel,
      budget: { maxConcurrency: 2, defaultMaxSubCalls: 10 },
    });

    const res = await executor.execute({
      code: `
        const q = await threads.query("SELECT seq, searchable_text FROM events ORDER BY seq ASC");
        const batches = utils.chunk(q.rows, 2); // 6 batches
        const partials = await Promise.all(
          batches.map((b) =>
            infer.run(
              b.map((r) => "[seq " + r.seq + "] " + r.searchable_text).join("\\n"),
              { schema: { type: "object", properties: { found: { type: "array" } }, required: ["found"] } }
            )
          )
        );
        return utils.dedupe(partials.flatMap((p) => p.found));
      `,
    });

    expect(res.ok).toBe(true);
    expect(sawInjectionGuard).toBe(true);
    expect(peakConcurrency).toBeLessThanOrEqual(2);
    expect(res.telemetry.subcall_count).toBe(6);
    expect(res.telemetry.estimated_cost_usd).toBeCloseTo(0.0012, 5);
    expect(res.result).toEqual([
      "RULE_SIGNAL_4: Never force-push to main branch.",
      "RULE_SIGNAL_10: Never force-push to main branch.",
    ]);

    // Verify maxSubCalls budget enforcement
    const capped = await executor.execute({
      maxSubCalls: 2,
      code: `
        await Promise.all([1, 2, 3].map((i) => infer.run("item " + i)));
        return "unreachable";
      `,
    });
    expect(capped.ok).toBe(false);
    expect(capped.error).toMatch(/sub-call budget exceeded/i);
  });

  it("enforces leak-free watermarkSeq clamping across threads.query, threads.search, and threads.readRange", async () => {
    const store = createStore();
    await store.appendEvents([
      makeEvent({ external_event_id: "w1", searchable_text: "Alpha secret keyword at seq 1" }),
      makeEvent({ external_event_id: "w2", searchable_text: "Beta secret keyword at seq 2" }),
      makeEvent({ external_event_id: "w3", searchable_text: "Future secret keyword at seq 3" }),
    ]);

    const executor = new RlmExecutor({ store });
    const res = await executor.execute({
      watermarkSeq: 2,
      code: `
        const q = await threads.query("SELECT seq FROM events ORDER BY seq ASC");
        const s = await threads.search("secret keyword", { allRepos: true });
        const r = await threads.readRange(1, 10);
        return {
          sqlSeqs: q.rows.map((x) => x.seq),
          searchSeqs: s.map((x) => x.seq).sort(),
          readSeqs: r.map((x) => x.seq),
        };
      `,
    });

    expect(res.ok).toBe(true);
    expect(res.result).toEqual({
      sqlSeqs: [1, 2],
      searchSeqs: [1, 2],
      readSeqs: [1, 2],
    });
  });
});
