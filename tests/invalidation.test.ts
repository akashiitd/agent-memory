import { existsSync, mkdtempSync, readFileSync, rmSync } from "node:fs";
import os from "node:os";
import path from "node:path";
import { afterEach, describe, expect, it } from "vitest";
import { SqliteMemoryStore, type CanonicalEvent } from "../packages/core/index.js";
import { BackgroundIndexer, WriteQueue } from "../packages/daemon/index.js";

describe("L0 Auto-Invalidation & L1 Background Indexing / Rebuild", () => {
  const tmpDirs: string[] = [];
  const stores: SqliteMemoryStore[] = [];

  function setup() {
    const dir = mkdtempSync(path.join(os.tmpdir(), "agent-mem-inv-"));
    tmpDirs.push(dir);
    const store = new SqliteMemoryStore(path.join(dir, "memory.db"));
    stores.push(store);
    const indexer = new BackgroundIndexer({ store, idleMs: 60_000, batchThreshold: 25 });
    const writeQueue = new WriteQueue({
      store,
      flushDelayMs: 0,
      onCommitted: (events) => indexer.onEventsCommitted(events),
    });
    return { dir, store, indexer, writeQueue };
  }

  afterEach(() => {
    for (const s of stores.splice(0)) s.close();
    for (const d of tmpDirs.splice(0)) rmSync(d, { recursive: true, force: true });
  });

  it("Trigger 1: marks L0 entries stale when a watched file is modified in the same repo only", async () => {
    const { store, indexer, writeQueue } = setup();

    await store.upsertHotCache({
      cache_key: "repo:github.com/org/app-a:test_cmd",
      scope_type: "repo",
      scope_id: "github.com/org/app-a",
      label: "Test command",
      value: "npm test",
      source_seqs: [1],
      watched_files: ["package.json"],
    });
    await store.upsertHotCache({
      cache_key: "repo:github.com/org/app-b:test_cmd",
      scope_type: "repo",
      scope_id: "github.com/org/app-b",
      label: "Test command",
      value: "pnpm test",
      source_seqs: [2],
      watched_files: ["package.json"],
    });

    // Any agent modifies package.json in app-a
    const diffEvent: CanonicalEvent = {
      external_event_id: "codex:diff:1",
      ts: "2026-08-20T11:00:00Z",
      user_id: "local",
      visibility: "private",
      agent_id: "codex",
      session_id: "codex_1",
      repo_id: "github.com/org/app-a",
      branch: "main",
      cwd: "/tmp/app-a",
      event_type: "file_diff",
      trust_level: "verified_tool",
      files_touched: ["package.json"],
      searchable_text: "Updated test script in package.json to vitest",
      raw_payload: {},
    };

    await writeQueue.enqueue([diffEvent]);
    await writeQueue.drain();

    const appAActive = await store.getHotCache({ repoId: "github.com/org/app-a" });
    expect(appAActive.find((e) => e.cache_key === "repo:github.com/org/app-a:test_cmd")).toBeUndefined();

    const appAWithStale = await store.getHotCache({
      repoId: "github.com/org/app-a",
      includeStale: true,
    });
    expect(appAWithStale.find((e) => e.cache_key === "repo:github.com/org/app-a:test_cmd")?.status).toBe("stale");

    // app-b's package.json watcher must NOT be affected
    const appBActive = await store.getHotCache({ repoId: "github.com/org/app-b" });
    expect(appBActive.find((e) => e.cache_key === "repo:github.com/org/app-b:test_cmd")?.status).toBe("active");

    indexer.stop();
    await writeQueue.close();
  });

  it("Trigger 2, 3, 4: contradictory pin supersedes value, TTL expires entries, cold entries evict", async () => {
    const { store, indexer, writeQueue } = setup();

    // Trigger 2: supersede same cache_key
    await store.upsertHotCache({
      cache_key: "repo:r1:orm_policy",
      scope_type: "repo",
      scope_id: "r1",
      label: "ORM Policy",
      value: "Use Prisma only",
      source_seqs: [10],
    });
    await store.upsertHotCache({
      cache_key: "repo:r1:orm_policy",
      scope_type: "repo",
      scope_id: "r1",
      label: "ORM Policy",
      value: "Use Drizzle only — no raw ORM queries",
      source_seqs: [42],
    });

    // Trigger 3: expired TTL entry
    await store.upsertHotCache({
      cache_key: "repo:r1:temp_flag",
      scope_type: "repo",
      scope_id: "r1",
      label: "Temp Workaround",
      value: "Skip flaky lint",
      source_seqs: [11],
      expires_at: "2020-01-01T00:00:00Z",
    });

    const active = await store.getHotCache({ repoId: "r1" });
    expect(active).toHaveLength(1);
    expect(active[0]!.value).toContain("Drizzle");
    expect(active[0]!.source_seqs).toEqual([42]);

    // Trigger 4: access-frequency eviction
    await store.upsertHotCache({
      cache_key: "repo:r1:cold_fact",
      scope_type: "repo",
      scope_id: "r1",
      label: "Cold Fact",
      value: "Rarely used note",
      source_seqs: [43],
    });
    // orm_policy already has access_count = 1, cold_fact has 0
    const evicted = await store.evictColdHotCache("repo", "r1", 1);
    expect(evicted).toBe(1);

    const remaining = await store.getHotCache({ repoId: "r1" });
    expect(remaining.map((e) => e.cache_key)).toEqual(["repo:r1:orm_policy"]);

    indexer.stop();
    await writeQueue.close();
  });

  it("builds L1 episodes, file history, error resolutions, L0 file channel, and survives full rebuildIndex()", async () => {
    const { dir, store, indexer, writeQueue } = setup();
    const repoRoot = path.join(dir, "repo-root");
    indexer.registerL0ContextRepo("github.com/akash/payments-api", repoRoot);

    await writeQueue.enqueue([
      {
        external_event_id: "e:1",
        ts: "2026-08-20T10:00:00Z",
        user_id: "local",
        visibility: "private",
        agent_id: "claude-code",
        session_id: "s1",
        repo_id: "github.com/akash/payments-api",
        branch: "feat/token-refresh",
        cwd: repoRoot,
        event_type: "user_msg",
        trust_level: "user",
        files_touched: [],
        searchable_text: "Fix flaky auth test in src/auth/token.ts",
        raw_payload: {},
      },
      {
        external_event_id: "e:2",
        ts: "2026-08-20T10:05:00Z",
        user_id: "local",
        visibility: "private",
        agent_id: "claude-code",
        session_id: "s1",
        repo_id: "github.com/akash/payments-api",
        branch: "feat/token-refresh",
        cwd: repoRoot,
        event_type: "test_run",
        trust_level: "verified_tool",
        files_touched: ["src/auth/token.ts"],
        searchable_text: "FAIL tests/auth.test.ts AssertionError: Redis TTL mock collision",
        raw_payload: { exitCode: 1 },
      },
      {
        external_event_id: "e:3",
        ts: "2026-08-20T10:15:00Z",
        user_id: "local",
        visibility: "private",
        agent_id: "claude-code",
        session_id: "s1",
        repo_id: "github.com/akash/payments-api",
        branch: "feat/token-refresh",
        cwd: repoRoot,
        event_type: "decision",
        trust_level: "user",
        files_touched: ["src/auth/token.ts", "tests/auth.test.ts"],
        searchable_text: "Fixed flaky auth test by isolating Redis mock key prefixes per Jest worker — all tests passed",
        raw_payload: {},
      },
    ]);
    await writeQueue.drain();

    const idxBefore = await store.getIndex({
      repoId: "github.com/akash/payments-api",
      filePath: "src/auth/token.ts",
    });
    expect(idxBefore.episodes).toHaveLength(1);
    expect(idxBefore.fileHistory).toHaveLength(1);
    expect(idxBefore.errorResolutions).toHaveLength(1);
    expect(idxBefore.errorResolutions[0]!.error_signature).toContain("FAIL");

    // Check generated .agent-memory/l0-context.md
    const l0File = path.join(repoRoot, ".agent-memory", "l0-context.md");
    expect(existsSync(l0File)).toBe(true);
    expect(readFileSync(l0File, "utf8")).toContain("Latest Cross-Agent Branch Handoff");

    // Full L1 rebuild from L2 seq = 1 produces identical L1 state
    const rebuilt = await indexer.rebuildIndex();
    expect(rebuilt.eventsReplayed).toBe(3);
    expect(rebuilt.episodesCreated).toBe(1);

    const idxAfter = await store.getIndex({
      repoId: "github.com/akash/payments-api",
      filePath: "src/auth/token.ts",
    });
    expect(idxAfter.episodes).toHaveLength(1);
    expect(idxAfter.fileHistory).toHaveLength(1);
    expect(idxAfter.errorResolutions).toHaveLength(1);

    indexer.stop();
    await writeQueue.close();
  });
});
