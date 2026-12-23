import { mkdtempSync, rmSync } from "node:fs";
import os from "node:os";
import path from "node:path";
import { afterEach, describe, expect, it } from "vitest";
import { JsonlSyncMirror, SqliteMemoryStore, type CanonicalEvent } from "../packages/core/index.js";

describe("Multi-Machine SQLite Append-Only JSONL Segment Sync", () => {
  const tmpDirs: string[] = [];
  const stores: SqliteMemoryStore[] = [];

  afterEach(() => {
    for (const s of stores.splice(0)) s.close();
    for (const d of tmpDirs.splice(0)) rmSync(d, { recursive: true, force: true });
  });

  it("mirrors Machine A events to JSONL and syncs idempotently into Machine B with zero conflicts", async () => {
    const dir = mkdtempSync(path.join(os.tmpdir(), "agent-mem-sync-"));
    tmpDirs.push(dir);
    const syncDir = path.join(dir, "sync");

    const mirrorA = new JsonlSyncMirror(syncDir, "laptop-a");
    const mirrorB = new JsonlSyncMirror(syncDir, "laptop-b");

    const storeA = new SqliteMemoryStore({
      dbPath: path.join(dir, "a.db"),
      onEventsAppended: (evts) => mirrorA.mirrorEvents(evts),
    });
    const storeB = new SqliteMemoryStore({
      dbPath: path.join(dir, "b.db"),
      onEventsAppended: (evts) => mirrorB.mirrorEvents(evts),
    });
    stores.push(storeA, storeB);

    const ev: CanonicalEvent = {
      external_event_id: "pi:sync:1",
      ts: "2026-08-20T12:00:00Z",
      user_id: "local",
      visibility: "private",
      agent_id: "pi-roam",
      session_id: "s-a",
      repo_id: "github.com/akash/payments-api",
      branch: "main",
      cwd: "/repo",
      event_type: "decision",
      trust_level: "user",
      files_touched: ["src/auth/token.ts"],
      searchable_text: "Never store raw refresh tokens in Redis without SHA-256 hashing",
      raw_payload: {},
    };

    await storeA.appendEvents([ev]);

    const firstSync = await mirrorB.ingestPeerSegments(storeB);
    expect(firstSync.filesScanned).toBe(1);
    expect(firstSync.eventsInserted).toBe(1);

    // Second sync produces 0 duplicates
    const secondSync = await mirrorB.ingestPeerSegments(storeB);
    expect(secondSync.eventsInserted).toBe(0);

    const hitsOnB = await storeB.search({ query: "SHA-256", allRepos: true });
    expect(hitsOnB).toHaveLength(1);
    expect(hitsOnB[0]!.agent_id).toBe("pi-roam");
  });
});
