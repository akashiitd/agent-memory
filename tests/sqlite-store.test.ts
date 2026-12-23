import { mkdtempSync, rmSync } from "node:fs";
import os from "node:os";
import path from "node:path";
import { afterEach, describe, expect, it } from "vitest";
import { SqliteMemoryStore, type CanonicalEvent } from "../packages/core/index.js";

function makeEvent(overrides: Partial<CanonicalEvent> = {}): CanonicalEvent {
  return {
    external_event_id: `ev:${Math.random().toString(36).slice(2)}`,
    ts: "2026-08-20T10:15:00Z",
    user_id: "local",
    visibility: "private",
    agent_id: "claude-code",
    session_id: "sess_1",
    repo_id: "github.com/akash/payments-api",
    branch: "feat/token-refresh",
    cwd: "/tmp/payments-api",
    event_type: "tool_result",
    trust_level: "verified_tool",
    files_touched: ["src/auth/token.ts"],
    searchable_text: "Fixed flaky auth test: Redis mock TTL resets on parallel Jest workers",
    raw_payload: { ok: true },
    ...overrides,
  };
}

describe("SqliteMemoryStore (WAL + FTS5 + Read-Only SQL Sandbox)", () => {
  const tmpDirs: string[] = [];
  const openStores: SqliteMemoryStore[] = [];

  function createFileStore(): SqliteMemoryStore {
    const dir = mkdtempSync(path.join(os.tmpdir(), "agent-mem-db-"));
    tmpDirs.push(dir);
    const store = new SqliteMemoryStore(path.join(dir, "memory.db"));
    openStores.push(store);
    return store;
  }

  afterEach(() => {
    for (const s of openStores.splice(0)) s.close();
    for (const d of tmpDirs.splice(0)) rmSync(d, { recursive: true, force: true });
  });

  it("appends events idempotently and enforces pre-L2 secret scrubbing", async () => {
    const store = createFileStore();
    const ev = makeEvent({
      external_event_id: "claude:sess_1:line_1",
      searchable_text: "Using token ghp_1234567890abcdefghijklmnopqrstuv for auth",
      raw_payload: { api_key: "sk-proj-abcdefghijklmnopqrstuvwxyz123456" },
    });

    const first = await store.appendEvents([ev]);
    const second = await store.appendEvents([ev]);

    expect(first.insertedSeqs).toHaveLength(1);
    expect(second.insertedSeqs).toHaveLength(0);

    const rows = await store.readRange({ fromSeq: 1, toSeq: 10 });
    expect(rows).toHaveLength(1);
    expect(rows[0]!.searchable_text).toContain("[REDACTED:github_token]");
    expect(rows[0]!.searchable_text).not.toContain("ghp_123456");
    expect(JSON.stringify(rows[0]!.raw_payload)).not.toContain("sk-proj-");

    // Secrets must not be searchable in FTS5 either
    const secretHits = await store.search({ query: "ghp_1234567890abcdefghijklmnopqrstuv", allRepos: true });
    expect(secretHits).toHaveLength(0);
  });

  it("enforces default repo scoping (current repo + global) and punctuation-safe FTS5 queries", async () => {
    const store = createFileStore();
    await store.appendEvents([
      makeEvent({
        external_event_id: "a:1",
        repo_id: "github.com/akash/payments-api",
        searchable_text: "Fixed ECONNREFUSED on src/auth/token.ts Redis mock",
      }),
      makeEvent({
        external_event_id: "b:1",
        repo_id: "github.com/akash/other-repo",
        searchable_text: "Unrelated Redis cache config in other-repo",
      }),
      makeEvent({
        external_event_id: "g:1",
        repo_id: null,
        searchable_text: "Global preference: always run Redis tests sequentially",
      }),
    ]);

    // Scoped to payments-api: sees payments-api + global, NOT other-repo
    const scoped = await store.search({
      query: "Redis",
      repoId: "github.com/akash/payments-api",
    });
    expect(scoped.map((h) => h.repo_id)).toContain("github.com/akash/payments-api");
    expect(scoped.map((h) => h.repo_id)).toContain(null);
    expect(scoped.map((h) => h.repo_id)).not.toContain("github.com/akash/other-repo");

    // Explicit allRepos: true sees all 3
    const global = await store.search({ query: "Redis", allRepos: true });
    expect(global).toHaveLength(3);

    // Path & hyphen queries don't break FTS5 syntax
    const pathHits = await store.search({
      query: "src/auth/token.ts ECONNREFUSED",
      repoId: "github.com/akash/payments-api",
    });
    expect(pathHits).toHaveLength(1);
  });

  it("executes SELECT/WITH via separate readOnly connection and blocks write/DDL/multi-statement SQL", async () => {
    const store = createFileStore();
    await store.appendEvents([
      makeEvent({ external_event_id: "1", agent_id: "claude-code" }),
      makeEvent({ external_event_id: "2", agent_id: "github-copilot" }),
      makeEvent({ external_event_id: "3", agent_id: "pi-roam" }),
    ]);

    const selectRes = await store.queryReadOnlySql(
      "SELECT agent_id, COUNT(*) AS cnt FROM events GROUP BY agent_id ORDER BY agent_id"
    );
    expect(selectRes.columns).toEqual(["agent_id", "cnt"]);
    expect(selectRes.rows).toEqual([
      ["claude-code", 1],
      ["github-copilot", 1],
      ["pi-roam", 1],
    ]);
    expect(selectRes.truncated).toBe(false);

    const cteRes = await store.queryReadOnlySql(
      "WITH recent AS (SELECT seq, agent_id FROM events) SELECT * FROM recent ORDER BY seq"
    );
    expect(cteRes.rows).toHaveLength(3);

    // Truncation budget enforcement
    const capped = await store.queryReadOnlySql("SELECT seq FROM events", { maxRows: 2 });
    expect(capped.rows).toHaveLength(2);
    expect(capped.truncated).toBe(true);

    // All destructive / mutating / sneaky SQL statements MUST fail
    const forbidden = [
      "DELETE FROM events",
      "UPDATE events SET agent_id = 'x'",
      "INSERT INTO events(external_event_id,ts,agent_id,session_id,event_type,searchable_text,raw_json) VALUES('x','t','a','s','note','x','{}')",
      "DROP TABLE events",
      "PRAGMA journal_mode = DELETE",
      "ATTACH DATABASE '/tmp/evil.db' AS evil",
      "SELECT 1; DROP TABLE events",
      "/* comment */ DELETE FROM events",
    ];
    for (const bad of forbidden) {
      await expect(store.queryReadOnlySql(bad)).rejects.toThrow();
    }

    // Verify all 3 rows are still untouched
    const stats = await store.getStats();
    expect(stats.totalEvents).toBe(3);
  });

  it("streams all events via exportEvents in batches", async () => {
    const store = createFileStore();
    await store.appendEvents(
      Array.from({ length: 7 }, (_, i) => makeEvent({ external_event_id: `batch:${i}` }))
    );

    const exported: CanonicalEvent[] = [];
    for await (const batch of store.exportEvents({ batchSize: 3 })) {
      exported.push(...batch);
    }
    expect(exported).toHaveLength(7);
    expect(exported.map((e) => e.seq)).toEqual([1, 2, 3, 4, 5, 6, 7]);
  });
});
