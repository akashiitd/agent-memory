import { describe, expect, it } from "vitest";
import {
  POSTGRES_PGVECTOR_SQL,
  POSTGRES_RLS_SQL,
  POSTGRES_SCHEMA_SQL,
  PostgresMemoryStore,
  type QueryableClient,
  type QueryablePool,
} from "../packages/core/index.js";

describe("PostgresMemoryStore (Drop-in v2 Backend)", () => {
  function createMockPool() {
    const queries: Array<{ text: string; values?: unknown[] }> = [];

    const client: QueryableClient = {
      async query(text: string, values?: unknown[]) {
        queries.push({ text: text.trim(), values });
        if (text.includes("RETURNING seq")) {
          return { rows: [{ seq: 101 }], rowCount: 1 };
        }
        if (text.includes("SELECT seq, agent_id FROM events")) {
          return {
            rows: [{ seq: 101, agent_id: "claude-code" }],
            fields: [{ name: "seq" }, { name: "agent_id" }],
          };
        }
        return { rows: [], rowCount: 0 };
      },
      release() {},
    };

    const pool: QueryablePool = {
      query: client.query,
      async connect() {
        return client;
      },
      async end() {},
    };

    return { pool, queries };
  }

  it("defines full PostgreSQL DDL (pg_trgm, tsvector, LISTEN/NOTIFY, Part 2 vectors & Strange Loop, agent_reader RLS)", () => {
    expect(POSTGRES_SCHEMA_SQL).toContain("CREATE EXTENSION IF NOT EXISTS pg_trgm");
    expect(POSTGRES_SCHEMA_SQL).toContain("fts_vec");
    expect(POSTGRES_SCHEMA_SQL).toContain("pg_notify('event_appended'");
    expect(POSTGRES_SCHEMA_SQL).toContain("gin_trgm_ops");
    expect(POSTGRES_SCHEMA_SQL).toContain("CREATE TABLE IF NOT EXISTS events_vec");
    expect(POSTGRES_SCHEMA_SQL).toContain("CREATE TABLE IF NOT EXISTS episodes_vec");
    expect(POSTGRES_SCHEMA_SQL).toContain("CREATE TABLE IF NOT EXISTS retrieval_algorithms");
    expect(POSTGRES_SCHEMA_SQL).toContain("CREATE TABLE IF NOT EXISTS retrieval_algorithm_runs");
    expect(POSTGRES_PGVECTOR_SQL).toContain("CREATE EXTENSION IF NOT EXISTS vector");
    expect(POSTGRES_RLS_SQL).toContain("CREATE ROLE agent_reader");
    expect(POSTGRES_RLS_SQL).toContain("retrieval_algorithms");
    expect(POSTGRES_RLS_SQL).toContain("ENABLE ROW LEVEL SECURITY");
    expect(POSTGRES_RLS_SQL).toContain("events_visibility");
  });

  it("scrubs secrets before INSERT and executes memory_sql inside READ ONLY + agent_reader + RLS", async () => {
    const { pool, queries } = createMockPool();
    const store = new PostgresMemoryStore({
      pool,
      readOnlyRole: "agent_reader",
      defaultUserId: "akash",
    });

    const { insertedSeqs } = await store.appendEvents([
      {
        external_event_id: "pg:1",
        ts: "2026-08-20T10:00:00Z",
        user_id: "akash",
        visibility: "team",
        agent_id: "claude-code",
        session_id: "s1",
        repo_id: "github.com/akash/payments-api",
        branch: "main",
        cwd: "/repo",
        event_type: "note",
        trust_level: "agent",
        files_touched: ["src/auth/token.ts"],
        searchable_text: "Secret key AKIAIOSFODNN7EXAMPLE leaked",
        raw_payload: { token: "ghp_1234567890abcdefghijklmnopqrstuv" },
      },
    ]);

    expect(insertedSeqs).toEqual([101]);
    const insertCall = queries.find((q) => q.text.startsWith("INSERT INTO events"));
    expect(insertCall).toBeDefined();
    expect(String(insertCall!.values?.[12])).toContain("[REDACTED:aws_access_key]");
    expect(String(insertCall!.values?.[13])).toContain("[REDACTED:github_token]");

    queries.length = 0;
    const res = await store.queryReadOnlySql("SELECT seq, agent_id FROM events", {
      timeoutMs: 2500,
      userId: "akash",
    });
    expect(res.columns).toEqual(["seq", "agent_id"]);
    expect(res.rows).toEqual([[101, "claude-code"]]);

    const sqlTexts = queries.map((q) => q.text);
    expect(sqlTexts[0]).toBe("BEGIN READ ONLY");
    expect(sqlTexts[1]).toBe("SET LOCAL statement_timeout = '2500ms'");
    expect(sqlTexts[2]).toBe("SET LOCAL ROLE agent_reader");
    expect(sqlTexts[3]).toContain("set_config('app.user_id'");

    await expect(store.queryReadOnlySql("DROP TABLE events")).rejects.toThrow(/Only read-only/i);
  });
});
