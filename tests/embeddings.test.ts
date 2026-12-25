import { mkdtempSync, rmSync } from "node:fs";
import os from "node:os";
import path from "node:path";
import { afterEach, describe, expect, it } from "vitest";
import { SqliteMemoryStore, type CanonicalEvent } from "../packages/core/index.js";
import {
  RlmExecutor,
  backfillEmbeddings,
  bufferToFloat32,
  cosineSimilarity,
  float32ToBuffer,
  normalizeVector,
  recencyWeightedScore,
  type EmbeddingProvider,
} from "../packages/rlm/index.js";

/**
 * Deterministic semantic toy embedder mapping 4 orthogonal concept axes:
 *   dim 0: wrap-up / standing convention / future rule style
 *   dim 1: database / SQL / schema migration
 *   dim 2: auth / JWT / token / Redis
 *   dim 3: UI / CSS / React layout
 */
function createToyEmbeddingProvider(model = "toy-embed-4d"): EmbeddingProvider {
  const axes: RegExp[] = [
    /\b(looks good|ship it|future tasks|convention|standing rule|remember|always include|going forward)\b/i,
    /\b(sql|migration|schema|postgres|sqlite|table|column|prisma|drizzle)\b/i,
    /\b(auth|token|jwt|redis|oauth|session|refresh)\b/i,
    /\b(css|react|button|layout|tailwind|ui|modal)\b/i,
  ];
  return {
    model,
    dim: 4,
    async embed(texts: string[]): Promise<Float32Array[]> {
      return texts.map((text) => {
        const raw = new Float32Array(4);
        for (let i = 0; i < axes.length; i++) {
          const matches = text.match(new RegExp(axes[i]!.source, "gi"));
          raw[i] = matches ? matches.length + 0.2 : 0.01;
        }
        return normalizeVector(raw);
      });
    },
  };
}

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
    searchable_text: "Default note",
    raw_payload: {},
    ...overrides,
  };
}

describe("Part 2 Pillar 1 — Hybrid Vector Math, BLOB Round-Trip, Recency Weighting & Offline Fallback", () => {
  const tmpDirs: string[] = [];
  const openStores: SqliteMemoryStore[] = [];

  function createStore(): SqliteMemoryStore {
    const dir = mkdtempSync(path.join(os.tmpdir(), "agent-mem-vec-"));
    tmpDirs.push(dir);
    const store = new SqliteMemoryStore(path.join(dir, "memory.db"));
    openStores.push(store);
    return store;
  }

  afterEach(() => {
    for (const s of openStores.splice(0)) s.close();
    for (const d of tmpDirs.splice(0)) rmSync(d, { recursive: true, force: true });
  });

  it("round-trips Float32 vectors through BLOB bytes and computes accurate cosine & recency scores", () => {
    const v1 = normalizeVector([3, 4, 0, 0]);
    const buf = float32ToBuffer(v1);
    const decoded = bufferToFloat32(buf);

    expect(decoded.length).toBe(4);
    expect(decoded[0]).toBeCloseTo(0.6, 5);
    expect(decoded[1]).toBeCloseTo(0.8, 5);
    expect(cosineSimilarity(v1, decoded)).toBeCloseTo(1.0, 5);

    const ortho = normalizeVector([0, 0, 1, 0]);
    expect(cosineSimilarity(v1, ortho)).toBeCloseTo(0, 5);

    const nowMs = Date.parse("2026-08-20T12:00:00Z");
    const fresh = recencyWeightedScore({
      cosineSim: 0.7,
      tsIso: "2026-08-20T11:00:00Z",
      recencyWeight: 0.3,
      halfLifeDays: 30,
      nowMs,
    });
    const stale = recencyWeightedScore({
      cosineSim: 0.7,
      tsIso: "2025-12-01T11:00:00Z",
      recencyWeight: 0.3,
      halfLifeDays: 30,
      nowMs,
    });
    expect(fresh).toBeGreaterThan(stale);
    expect(fresh).toBeCloseTo(0.7 * 0.7 + 0.3 * 1, 2);
  });

  it("backfills events_vec & episodes_vec and ranks semantic & recency-weighted hits accurately", async () => {
    const store = createStore();
    const provider = createToyEmbeddingProvider();

    await store.appendEvents([
      makeEvent({
        external_event_id: "e1",
        ts: "2026-01-10T10:00:00Z",
        repo_id: "github.com/akash/old-js-repo",
        searchable_text:
          "Looks good ship it. Also for future tasks remember my convention: always include a runnable example in PR descriptions.",
      }),
      makeEvent({
        external_event_id: "e2",
        ts: "2026-08-19T10:00:00Z",
        repo_id: "github.com/akash/py-service",
        searchable_text: "Fixed JWT refresh token race condition with Redis lock",
      }),
      makeEvent({
        external_event_id: "e3",
        ts: "2026-08-20T10:00:00Z",
        repo_id: "github.com/akash/py-service",
        searchable_text: "Postgres SQL migration altered user table schema column",
      }),
    ]);

    await store.insertEpisodeSummary({
      repo_id: "github.com/akash/py-service",
      branch: "main",
      agent_id: "claude-code",
      session_id: "s2",
      start_seq: 2,
      end_seq: 3,
      title: "SQL schema migration and JWT auth fix",
      summary: "Applied Postgres migration altering schema and stabilized JWT Redis auth tokens.",
      files: ["migrations/002.sql"],
      created_at: "2026-08-20T10:05:00Z",
    });

    const bf = await backfillEmbeddings(store, provider, { batchSize: 2 });
    expect(bf.eventsEmbedded).toBe(3);
    expect(bf.episodesEmbedded).toBe(1);

    // Second backfill is idempotent (0 missing)
    const bf2 = await backfillEmbeddings(store, provider);
    expect(bf2.eventsEmbedded).toBe(0);
    expect(bf2.episodesEmbedded).toBe(0);

    // Style-based query across all repos finds e1 at #1 despite zero topic overlap with Python
    const [qVec] = await provider.embed([
      "Looks good ship it, for future tasks remember standing rule convention",
    ]);
    const hits = await store.vectorSearchEvents({
      queryVector: qVec!,
      model: provider.model,
      allRepos: true,
      limit: 5,
    });
    expect(hits).toHaveLength(3);
    expect(hits[0]!.seq).toBe(1);
    expect(hits[0]!.cosine_score).toBeGreaterThan(0.95);

    // Episode vector search works too
    const [sqlVec] = await provider.embed(["postgres schema migration table"]);
    const epHits = await store.vectorSearchEpisodes({
      queryVector: sqlVec!,
      model: provider.model,
      allRepos: true,
      limit: 5,
    });
    expect(epHits).toHaveLength(1);
    expect(epHits[0]!.title).toContain("SQL schema migration");

    const stats = await store.getStats();
    expect(stats.totalEventVectors).toBe(3);
    expect(stats.totalEpisodeVectors).toBe(1);
  });

  it("degrades gracefully in offline mode when no EmbeddingProvider is configured", async () => {
    const store = createStore();
    const executor = new RlmExecutor({
      store,
      embeddingProvider: null,
      subModelProvider: null,
    });

    const res = await executor.execute({
      code: `
        const v = await threads.vecSearch("standing user rules");
        return v;
      `,
    });

    expect(res.ok).toBe(true);
    expect(res.result).toEqual({
      available: false,
      hits: [],
      note: "Embeddings not configured; use threads.search() or threads.query().",
    });
  });
});
