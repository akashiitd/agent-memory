import pg from "pg";
import { computeAlgorithmRankScore, computeNextAlgorithmStatus } from "./algo-fitness.js";
import { redactEvent } from "./redactor.js";
import {
  applyWatermarkClamping,
  enforceSqlResultBudget,
  validateReadOnlySql,
} from "./sql-guard.js";
import type {
  GetHotCacheParams,
  GetIndexParams,
  IndexResult,
  InvalidateHotCacheReason,
  MemoryStore,
  ReadOnlySqlParams,
  ReadRangeParams,
  SaveAlgorithmInput,
  SearchAlgorithmsParams,
  SearchParams,
  StoreStats,
  VectorSearchParams,
} from "./store.js";
import type {
  AlgorithmFeedback,
  AlgorithmRunRecord,
  AlgorithmScopeType,
  AlgorithmStatus,
  CanonicalEvent,
  EpisodeSearchHit,
  EpisodeSummary,
  EpisodeVectorHit,
  ErrorResolution,
  EventType,
  FileHistoryEntry,
  HarvesterCheckpoint,
  HotCacheEntry,
  HotCacheStatus,
  HotCacheUpsert,
  RetrievalAlgorithm,
  ScopeType,
  SearchHit,
  SqlQueryResult,
  TrustLevel,
  VectorSearchHit,
  Visibility,
} from "./types.js";
import {
  bufferToFloat32,
  cosineSimilarity,
  float32ToBuffer,
  float32ToPgVectorLiteral,
  normalizeVector,
  recencyWeightedScore,
} from "./vectors.js";

export const POSTGRES_SCHEMA_SQL = `
CREATE EXTENSION IF NOT EXISTS pg_trgm;

-- L2: Sessions
CREATE TABLE IF NOT EXISTS sessions (
  session_id   TEXT PRIMARY KEY,
  agent_id     TEXT NOT NULL,
  user_id      TEXT NOT NULL DEFAULT 'local',
  repo_id      TEXT,
  branch       TEXT,
  cwd          TEXT,
  started_at   TIMESTAMPTZ NOT NULL DEFAULT now(),
  ended_at     TIMESTAMPTZ,
  turn_count   INTEGER NOT NULL DEFAULT 0
);

-- L2: Unified Immutable Event Log
CREATE TABLE IF NOT EXISTS events (
  seq               BIGSERIAL PRIMARY KEY,
  external_event_id TEXT NOT NULL,
  ts                TIMESTAMPTZ NOT NULL DEFAULT now(),
  user_id           TEXT NOT NULL DEFAULT 'local',
  visibility        TEXT NOT NULL DEFAULT 'private',
  agent_id          TEXT NOT NULL,
  session_id        TEXT NOT NULL,
  repo_id           TEXT,
  branch            TEXT,
  cwd               TEXT,
  event_type        TEXT NOT NULL,
  trust_level       TEXT NOT NULL DEFAULT 'agent',
  files_touched     TEXT[] NOT NULL DEFAULT '{}',
  searchable_text   TEXT NOT NULL,
  raw_payload       JSONB NOT NULL DEFAULT '{}'::jsonb,
  fts_vec           TSVECTOR GENERATED ALWAYS AS (
                      to_tsvector('english', coalesce(searchable_text, ''))
                    ) STORED,
  UNIQUE(agent_id, external_event_id)
);

CREATE INDEX IF NOT EXISTS idx_events_fts     ON events USING GIN (fts_vec);
CREATE INDEX IF NOT EXISTS idx_events_trgm    ON events USING GIN (searchable_text gin_trgm_ops);
CREATE INDEX IF NOT EXISTS idx_events_files   ON events USING GIN (files_touched);
CREATE INDEX IF NOT EXISTS idx_events_scope   ON events (repo_id, branch, seq DESC);
CREATE INDEX IF NOT EXISTS idx_events_session ON events (session_id, seq ASC);
CREATE INDEX IF NOT EXISTS idx_events_agent   ON events (agent_id, seq DESC);
CREATE INDEX IF NOT EXISTS idx_events_type    ON events (event_type, seq DESC);

-- Instant event-driven wake-up for background L1/L0 indexer
CREATE OR REPLACE FUNCTION notify_event_appended() RETURNS trigger AS $$
BEGIN
  PERFORM pg_notify('event_appended', NEW.seq::text);
  RETURN NEW;
END;
$$ LANGUAGE plpgsql;

DROP TRIGGER IF EXISTS trg_notify_event_appended ON events;
CREATE TRIGGER trg_notify_event_appended
AFTER INSERT ON events FOR EACH ROW EXECUTE FUNCTION notify_event_appended();

-- L1: High-Scent Derived Indexes (1 Hop — Rebuildable)
CREATE TABLE IF NOT EXISTS episode_summaries (
  episode_id    BIGSERIAL PRIMARY KEY,
  repo_id       TEXT,
  branch        TEXT,
  agent_id      TEXT NOT NULL,
  session_id    TEXT NOT NULL,
  start_seq     BIGINT NOT NULL,
  end_seq       BIGINT NOT NULL,
  title         TEXT NOT NULL,
  summary       TEXT NOT NULL,
  files_touched TEXT[] NOT NULL DEFAULT '{}',
  created_at    TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE INDEX IF NOT EXISTS idx_episodes_scope   ON episode_summaries (repo_id, end_seq DESC);
CREATE INDEX IF NOT EXISTS idx_episodes_session ON episode_summaries (session_id, end_seq DESC);
CREATE INDEX IF NOT EXISTS idx_episodes_files   ON episode_summaries USING GIN (files_touched);

CREATE TABLE IF NOT EXISTS file_history_index (
  id            BIGSERIAL PRIMARY KEY,
  repo_id       TEXT NOT NULL,
  file_path     TEXT NOT NULL,
  agent_id      TEXT NOT NULL,
  episode_id    BIGINT,
  start_seq     BIGINT NOT NULL,
  end_seq       BIGINT NOT NULL,
  action_note   TEXT NOT NULL,
  ts            TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE INDEX IF NOT EXISTS idx_file_hist_lookup ON file_history_index (repo_id, file_path, end_seq DESC);

CREATE TABLE IF NOT EXISTS error_resolutions (
  id              BIGSERIAL PRIMARY KEY,
  repo_id         TEXT,
  agent_id        TEXT NOT NULL,
  error_signature TEXT NOT NULL,
  fix_summary     TEXT NOT NULL,
  start_seq       BIGINT NOT NULL,
  end_seq         BIGINT NOT NULL,
  ts              TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE INDEX IF NOT EXISTS idx_err_res_repo ON error_resolutions (repo_id, end_seq DESC);

-- L0: Scoped Hot Cache
CREATE TABLE IF NOT EXISTS hot_cache (
  cache_key     TEXT PRIMARY KEY,
  scope_type    TEXT NOT NULL,
  scope_id      TEXT NOT NULL,
  label         TEXT NOT NULL,
  value         TEXT NOT NULL,
  source_seqs   BIGINT[] NOT NULL DEFAULT '{}',
  watched_files TEXT[] NOT NULL DEFAULT '{}',
  status        TEXT NOT NULL DEFAULT 'active',
  access_count  INTEGER NOT NULL DEFAULT 0,
  updated_at    TIMESTAMPTZ NOT NULL DEFAULT now(),
  expires_at    TIMESTAMPTZ
);

CREATE INDEX IF NOT EXISTS idx_hot_cache_scope ON hot_cache (scope_type, scope_id, status, access_count DESC);

-- Harvester Checkpoints
CREATE TABLE IF NOT EXISTS harvester_checkpoints (
  source_key    TEXT PRIMARY KEY,
  byte_offset   BIGINT NOT NULL DEFAULT 0,
  last_mtime_ms BIGINT NOT NULL DEFAULT 0,
  updated_at    TIMESTAMPTZ NOT NULL DEFAULT now()
);

-- ============================================================
-- PART 2A: VECTOR INDEXES (BYTEA baseline + optional pgvector)
-- ============================================================

CREATE TABLE IF NOT EXISTS events_vec (
  seq         BIGINT PRIMARY KEY REFERENCES events(seq) ON DELETE CASCADE,
  model       TEXT NOT NULL,
  dim         INTEGER NOT NULL,
  vector_blob BYTEA NOT NULL,
  updated_at  TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE TABLE IF NOT EXISTS episodes_vec (
  episode_id  BIGINT PRIMARY KEY REFERENCES episode_summaries(episode_id) ON DELETE CASCADE,
  model       TEXT NOT NULL,
  dim         INTEGER NOT NULL,
  vector_blob BYTEA NOT NULL,
  updated_at  TIMESTAMPTZ NOT NULL DEFAULT now()
);

-- ============================================================
-- PART 2B: STRANGE LOOP — RETRIEVAL ALGORITHM MEMORY (L1.5)
-- ============================================================

CREATE TABLE IF NOT EXISTS retrieval_algorithms (
  algo_id             BIGSERIAL PRIMARY KEY,
  slug                TEXT NOT NULL,
  version             INTEGER NOT NULL DEFAULT 1,
  parent_algo_id      BIGINT REFERENCES retrieval_algorithms(algo_id),
  scope_type          TEXT NOT NULL DEFAULT 'global',
  scope_id            TEXT NOT NULL DEFAULT 'global',
  title               TEXT NOT NULL,
  intent_description  TEXT NOT NULL,
  trigger_tags        TEXT[] NOT NULL DEFAULT '{}',
  params_schema       JSONB NOT NULL DEFAULT '{}'::jsonb,
  code                TEXT NOT NULL,
  author_agent_id     TEXT NOT NULL,
  origin_seqs         BIGINT[] NOT NULL DEFAULT '{}',
  status              TEXT NOT NULL DEFAULT 'candidate',
  run_count           INTEGER NOT NULL DEFAULT 0,
  helped_count        INTEGER NOT NULL DEFAULT 0,
  missed_count        INTEGER NOT NULL DEFAULT 0,
  error_count         INTEGER NOT NULL DEFAULT 0,
  avg_duration_ms     DOUBLE PRECISION NOT NULL DEFAULT 0,
  avg_subcalls        DOUBLE PRECISION NOT NULL DEFAULT 0,
  avg_return_tokens   DOUBLE PRECISION NOT NULL DEFAULT 0,
  avg_cost_usd        DOUBLE PRECISION NOT NULL DEFAULT 0,
  fts_vec             TSVECTOR GENERATED ALWAYS AS (
                        to_tsvector(
                          'english',
                          coalesce(slug, '') || ' ' || coalesce(title, '') || ' ' || coalesce(intent_description, '')
                        )
                      ) STORED,
  created_at          TIMESTAMPTZ NOT NULL DEFAULT now(),
  updated_at          TIMESTAMPTZ NOT NULL DEFAULT now(),
  UNIQUE(slug, version)
);

CREATE INDEX IF NOT EXISTS idx_algos_slug_status
  ON retrieval_algorithms (slug, status, version DESC);
CREATE INDEX IF NOT EXISTS idx_algos_scope_status
  ON retrieval_algorithms (scope_type, scope_id, status, helped_count DESC);
CREATE INDEX IF NOT EXISTS idx_algos_fts
  ON retrieval_algorithms USING GIN (fts_vec);

CREATE TABLE IF NOT EXISTS retrieval_algorithms_vec (
  algo_id     BIGINT PRIMARY KEY REFERENCES retrieval_algorithms(algo_id) ON DELETE CASCADE,
  model       TEXT NOT NULL,
  dim         INTEGER NOT NULL,
  vector_blob BYTEA NOT NULL,
  updated_at  TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE TABLE IF NOT EXISTS retrieval_algorithm_runs (
  run_id              BIGSERIAL PRIMARY KEY,
  algo_id             BIGINT NOT NULL REFERENCES retrieval_algorithms(algo_id) ON DELETE CASCADE,
  caller_agent_id     TEXT NOT NULL,
  repo_id             TEXT,
  params              JSONB NOT NULL DEFAULT '{}'::jsonb,
  watermark_seq       BIGINT NOT NULL,
  status              TEXT NOT NULL,
  error_message       TEXT,
  duration_ms         INTEGER NOT NULL,
  subcall_count       INTEGER NOT NULL DEFAULT 0,
  off_context_tokens  INTEGER NOT NULL DEFAULT 0,
  return_tokens       INTEGER NOT NULL DEFAULT 0,
  estimated_cost_usd  DOUBLE PRECISION NOT NULL DEFAULT 0,
  result_preview      TEXT,
  feedback            TEXT,
  feedback_note       TEXT,
  ts                  TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE INDEX IF NOT EXISTS idx_algo_runs_algo ON retrieval_algorithm_runs (algo_id, ts DESC);
CREATE INDEX IF NOT EXISTS idx_algo_runs_fb   ON retrieval_algorithm_runs (feedback, ts DESC);
`;

export const POSTGRES_PGVECTOR_SQL = `
CREATE EXTENSION IF NOT EXISTS vector;
ALTER TABLE events_vec ADD COLUMN IF NOT EXISTS embedding VECTOR;
ALTER TABLE episodes_vec ADD COLUMN IF NOT EXISTS embedding VECTOR;
ALTER TABLE retrieval_algorithms_vec ADD COLUMN IF NOT EXISTS embedding VECTOR;
`;

export const POSTGRES_RLS_SQL = `
DO $$
BEGIN
  IF NOT EXISTS (SELECT 1 FROM pg_roles WHERE rolname = 'agent_reader') THEN
    CREATE ROLE agent_reader NOLOGIN;
  END IF;
END
$$;

GRANT SELECT ON events, sessions, episode_summaries, file_history_index, error_resolutions, hot_cache, events_vec, episodes_vec, retrieval_algorithms, retrieval_algorithms_vec, retrieval_algorithm_runs TO agent_reader;
ALTER ROLE agent_reader SET statement_timeout = '3s';
ALTER TABLE events ENABLE ROW LEVEL SECURITY;
DROP POLICY IF EXISTS events_visibility ON events;
CREATE POLICY events_visibility ON events FOR SELECT TO agent_reader
  USING (visibility = 'team' OR user_id = current_setting('app.user_id', true));
`;

export interface QueryableClient {
  query(text: string, values?: unknown[]): Promise<{
    rows: Record<string, unknown>[];
    fields?: Array<{ name: string }>;
    rowCount?: number | null;
  }>;
  release?(): void;
}

export interface QueryablePool extends QueryableClient {
  connect(): Promise<QueryableClient>;
  end(): Promise<void>;
}

export interface PostgresMemoryStoreOptions {
  connectionString?: string;
  pool?: QueryablePool;
  readOnlyRole?: string;
  defaultUserId?: string;
}

function estimateTokens(text: string): number {
  return Math.ceil(text.length / 4);
}

function toIsoString(val: unknown): string {
  if (val instanceof Date) return val.toISOString();
  if (typeof val === "string") return val;
  return new Date().toISOString();
}

function mapPgEventRow(row: Record<string, unknown>): CanonicalEvent {
  return {
    seq: Number(row.seq),
    external_event_id: String(row.external_event_id),
    ts: toIsoString(row.ts),
    user_id: String(row.user_id ?? "local"),
    visibility: String(row.visibility ?? "private") as Visibility,
    agent_id: String(row.agent_id),
    session_id: String(row.session_id),
    repo_id: row.repo_id ? String(row.repo_id) : null,
    branch: row.branch ? String(row.branch) : null,
    cwd: row.cwd ? String(row.cwd) : null,
    event_type: String(row.event_type) as EventType,
    trust_level: String(row.trust_level ?? "agent") as TrustLevel,
    files_touched: Array.isArray(row.files_touched)
      ? row.files_touched.map(String)
      : [],
    searchable_text: String(row.searchable_text ?? ""),
    raw_payload:
      row.raw_payload && typeof row.raw_payload === "object"
        ? (row.raw_payload as Record<string, unknown>)
        : {},
  };
}

function mapPgAlgorithmRow(row: Record<string, unknown>): RetrievalAlgorithm {
  return {
    algo_id: Number(row.algo_id),
    slug: String(row.slug),
    version: Number(row.version),
    parent_algo_id: row.parent_algo_id == null ? null : Number(row.parent_algo_id),
    scope_type: String(row.scope_type ?? "global") as AlgorithmScopeType,
    scope_id: String(row.scope_id ?? "global"),
    title: String(row.title),
    intent_description: String(row.intent_description),
    trigger_tags: Array.isArray(row.trigger_tags) ? row.trigger_tags.map(String) : [],
    params_schema:
      row.params_schema && typeof row.params_schema === "object"
        ? (row.params_schema as Record<string, unknown>)
        : {},
    code: String(row.code),
    author_agent_id: String(row.author_agent_id),
    origin_seqs: Array.isArray(row.origin_seqs) ? row.origin_seqs.map(Number) : [],
    status: String(row.status ?? "candidate") as AlgorithmStatus,
    run_count: Number(row.run_count ?? 0),
    helped_count: Number(row.helped_count ?? 0),
    missed_count: Number(row.missed_count ?? 0),
    error_count: Number(row.error_count ?? 0),
    avg_duration_ms: Number(row.avg_duration_ms ?? 0),
    avg_subcalls: Number(row.avg_subcalls ?? 0),
    avg_return_tokens: Number(row.avg_return_tokens ?? 0),
    avg_cost_usd: Number(row.avg_cost_usd ?? 0),
    created_at: toIsoString(row.created_at),
    updated_at: toIsoString(row.updated_at),
  };
}

function mapPgAlgorithmRunRow(row: Record<string, unknown>): AlgorithmRunRecord {
  return {
    run_id: Number(row.run_id),
    algo_id: Number(row.algo_id),
    caller_agent_id: String(row.caller_agent_id),
    repo_id: row.repo_id ? String(row.repo_id) : null,
    params:
      row.params && typeof row.params === "object"
        ? (row.params as Record<string, unknown>)
        : {},
    watermark_seq: Number(row.watermark_seq),
    status: String(row.status) as "ok" | "error" | "timeout",
    error_message: row.error_message ? String(row.error_message) : null,
    duration_ms: Number(row.duration_ms ?? 0),
    subcall_count: Number(row.subcall_count ?? 0),
    off_context_tokens: Number(row.off_context_tokens ?? 0),
    return_tokens: Number(row.return_tokens ?? 0),
    estimated_cost_usd: Number(row.estimated_cost_usd ?? 0),
    result_preview: row.result_preview ? String(row.result_preview) : null,
    feedback: (row.feedback ? String(row.feedback) : null) as AlgorithmFeedback | null,
    feedback_note: row.feedback_note ? String(row.feedback_note) : null,
    ts: toIsoString(row.ts),
  };
}

function makePgSnippet(text: string, maxLen = 220): string {
  const clean = text.replace(/\s+/g, " ").trim();
  return clean.length > maxLen ? `${clean.slice(0, maxLen - 1)}…` : clean;
}

export class PostgresMemoryStore implements MemoryStore {
  private readonly pool: QueryablePool;
  private readonly ownsPool: boolean;
  private readonly readOnlyRole?: string;
  private readonly defaultUserId: string;
  private pgvectorEnabled = false;

  constructor(options: PostgresMemoryStoreOptions) {
    if (options.pool) {
      this.pool = options.pool;
      this.ownsPool = false;
    } else {
      if (!options.connectionString) {
        throw new Error(
          "PostgresMemoryStore requires either `connectionString` or `pool`."
        );
      }
      this.pool = new pg.Pool({
        connectionString: options.connectionString,
      }) as unknown as QueryablePool;
      this.ownsPool = true;
    }
    this.readOnlyRole = options.readOnlyRole;
    this.defaultUserId = options.defaultUserId ?? "local";
  }

  async initialize(options?: { enableRls?: boolean }): Promise<void> {
    await this.pool.query(POSTGRES_SCHEMA_SQL);
    try {
      await this.pool.query(POSTGRES_PGVECTOR_SQL);
      this.pgvectorEnabled = true;
    } catch {
      // Gracefully skip pgvector if extension is unavailable; BYTEA fallback stays active
      this.pgvectorEnabled = false;
    }
    if (options?.enableRls) {
      await this.pool.query(POSTGRES_RLS_SQL);
    }
  }

  async close(): Promise<void> {
    if (this.ownsPool) {
      await this.pool.end();
    }
  }

  async getStats(): Promise<StoreStats> {
    const [ev, sess, ep, fh, er, l0] = await Promise.all([
      this.pool.query(
        "SELECT COUNT(*)::int AS cnt, COALESCE(MAX(seq), 0)::bigint AS latest FROM events"
      ),
      this.pool.query("SELECT COUNT(*)::int AS cnt FROM sessions"),
      this.pool.query("SELECT COUNT(*)::int AS cnt FROM episode_summaries"),
      this.pool.query("SELECT COUNT(*)::int AS cnt FROM file_history_index"),
      this.pool.query("SELECT COUNT(*)::int AS cnt FROM error_resolutions"),
      this.pool.query(
        `SELECT
           COUNT(*) FILTER (WHERE status = 'active')::int AS active,
           COUNT(*) FILTER (WHERE status = 'stale')::int AS stale
         FROM hot_cache`
      ),
    ]);

    return {
      totalEvents: Number(ev.rows[0]?.cnt ?? 0),
      totalSessions: Number(sess.rows[0]?.cnt ?? 0),
      totalEpisodes: Number(ep.rows[0]?.cnt ?? 0),
      totalFileHistory: Number(fh.rows[0]?.cnt ?? 0),
      totalErrorResolutions: Number(er.rows[0]?.cnt ?? 0),
      activeHotCache: Number(l0.rows[0]?.active ?? 0),
      staleHotCache: Number(l0.rows[0]?.stale ?? 0),
      latestSeq: Number(ev.rows[0]?.latest ?? 0),
    };
  }

  async appendEvents(events: CanonicalEvent[]): Promise<{ insertedSeqs: number[] }> {
    if (events.length === 0) return { insertedSeqs: [] };

    const client = await this.pool.connect();
    const insertedSeqs: number[] = [];

    try {
      await client.query("BEGIN");
      for (const rawEvent of events) {
        const safe = redactEvent(rawEvent);
        const ts = safe.ts || new Date().toISOString();

        const res = await client.query(
          `INSERT INTO events (
            external_event_id, ts, user_id, visibility, agent_id, session_id,
            repo_id, branch, cwd, event_type, trust_level,
            files_touched, searchable_text, raw_payload
          ) VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,$12,$13,$14)
          ON CONFLICT (agent_id, external_event_id) DO NOTHING
          RETURNING seq`,
          [
            safe.external_event_id,
            ts,
            safe.user_id || this.defaultUserId,
            safe.visibility || "private",
            safe.agent_id,
            safe.session_id,
            safe.repo_id ?? null,
            safe.branch ?? null,
            safe.cwd ?? null,
            safe.event_type,
            safe.trust_level || "agent",
            safe.files_touched ?? [],
            safe.searchable_text ?? "",
            JSON.stringify(safe.raw_payload ?? {}),
          ]
        );

        const seqRow = res.rows[0];
        if (seqRow && seqRow.seq !== undefined) {
          insertedSeqs.push(Number(seqRow.seq));
          const turnInc = safe.event_type === "user_msg" ? 1 : 0;
          await client.query(
            `INSERT INTO sessions (session_id, agent_id, user_id, repo_id, branch, cwd, started_at, ended_at, turn_count)
             VALUES ($1,$2,$3,$4,$5,$6,$7,$7,$8)
             ON CONFLICT (session_id) DO UPDATE SET
               repo_id = COALESCE(EXCLUDED.repo_id, sessions.repo_id),
               branch = COALESCE(EXCLUDED.branch, sessions.branch),
               cwd = COALESCE(EXCLUDED.cwd, sessions.cwd),
               ended_at = GREATEST(COALESCE(sessions.ended_at, EXCLUDED.ended_at), EXCLUDED.ended_at),
               turn_count = sessions.turn_count + EXCLUDED.turn_count`,
            [
              safe.session_id,
              safe.agent_id,
              safe.user_id || this.defaultUserId,
              safe.repo_id ?? null,
              safe.branch ?? null,
              safe.cwd ?? null,
              ts,
              turnInc,
            ]
          );
        }
      }
      await client.query("COMMIT");
    } catch (err) {
      await client.query("ROLLBACK");
      throw err;
    } finally {
      client.release?.();
    }

    return { insertedSeqs };
  }

  async readRange(params: ReadRangeParams): Promise<CanonicalEvent[]> {
    const limit = Math.max(1, Math.min(params.limit ?? 200, 1000));
    const effectiveToSeq =
      params.maxSeq !== undefined ? Math.min(params.toSeq, params.maxSeq) : params.toSeq;
    if (effectiveToSeq < params.fromSeq) return [];

    const values: unknown[] = [params.fromSeq, effectiveToSeq];
    let sql = "SELECT * FROM events WHERE seq >= $1 AND seq <= $2";
    if (params.sessionId) {
      values.push(params.sessionId);
      sql += ` AND session_id = $${values.length}`;
    }
    values.push(limit);
    sql += ` ORDER BY seq ASC LIMIT $${values.length}`;

    const res = await this.pool.query(sql, values);
    return res.rows.map(mapPgEventRow);
  }

  async getEventsAfter(afterSeq: number, limit = 500): Promise<CanonicalEvent[]> {
    const res = await this.pool.query(
      "SELECT * FROM events WHERE seq > $1 ORDER BY seq ASC LIMIT $2",
      [afterSeq, limit]
    );
    return res.rows.map(mapPgEventRow);
  }

  async getSessionEvents(sessionId: string, afterSeq = 0): Promise<CanonicalEvent[]> {
    const res = await this.pool.query(
      "SELECT * FROM events WHERE session_id = $1 AND seq > $2 ORDER BY seq ASC",
      [sessionId, afterSeq]
    );
    return res.rows.map(mapPgEventRow);
  }

  async queryReadOnlySql(
    sql: string,
    params?: ReadOnlySqlParams
  ): Promise<SqlQueryResult> {
    const validatedSql = validateReadOnlySql(sql);
    const cleanSql =
      params?.maxSeq !== undefined
        ? applyWatermarkClamping(validatedSql, params.maxSeq, "public")
        : validatedSql;
    const maxRows = Math.max(1, Math.min(params?.maxRows ?? 100, 2000));
    const maxBytes = Math.max(1024, Math.min(params?.maxBytes ?? 32 * 1024, 4 * 1024 * 1024));
    const timeoutMs = Math.max(250, Math.min(params?.timeoutMs ?? 3000, 10000));

    const client = await this.pool.connect();
    try {
      await client.query("BEGIN READ ONLY");
      await client.query(`SET LOCAL statement_timeout = '${Math.floor(timeoutMs)}ms'`);
      if (this.readOnlyRole) {
        if (!/^[a-zA-Z_][a-zA-Z0-9_]*$/.test(this.readOnlyRole)) {
          throw new Error("Invalid PostgreSQL readOnlyRole identifier.");
        }
        await client.query(`SET LOCAL ROLE ${this.readOnlyRole}`);
      }
      const userId = params?.userId ?? this.defaultUserId;
      await client.query("SELECT set_config('app.user_id', $1, true)", [userId]);

      const res = await client.query(cleanSql);
      await client.query("COMMIT");

      const columns =
        res.fields?.map((f) => f.name) ??
        (res.rows[0] ? Object.keys(res.rows[0]) : []);
      const allRows = res.rows.map((r) => columns.map((c) => r[c]));
      return enforceSqlResultBudget(columns, allRows, maxRows, maxBytes);
    } catch (err) {
      try {
        await client.query("ROLLBACK");
      } catch {
        // ignore rollback error
      }
      throw err;
    } finally {
      client.release?.();
    }
  }

  async getHotCache(params: GetHotCacheParams): Promise<HotCacheEntry[]> {
    const maxTokens = params.maxTokens ?? 750;
    const scopes: Array<{ type: ScopeType; id: string }> = [
      { type: "global", id: "global" },
    ];
    if (params.repoId) {
      scopes.push({ type: "repo", id: params.repoId });
      if (params.branch) {
        scopes.push({ type: "branch", id: `${params.repoId}::${params.branch}` });
      }
    }

    const args: unknown[] = [];
    const clauses = scopes.map((s) => {
      args.push(s.type, s.id);
      return `(scope_type = $${args.length - 1} AND scope_id = $${args.length})`;
    });
    const statusClause = params.includeStale
      ? "status IN ('active', 'stale')"
      : "status = 'active'";

    const res = await this.pool.query(
      `SELECT * FROM hot_cache
       WHERE (${clauses.join(" OR ")})
         AND ${statusClause}
         AND (expires_at IS NULL OR expires_at > now())
       ORDER BY
         CASE scope_type WHEN 'global' THEN 1 WHEN 'repo' THEN 2 ELSE 3 END ASC,
         access_count DESC,
         updated_at DESC`,
      args
    );

    const selected: HotCacheEntry[] = [];
    let usedTokens = 0;

    for (const row of res.rows) {
      const entry: HotCacheEntry = {
        cache_key: String(row.cache_key),
        scope_type: String(row.scope_type) as ScopeType,
        scope_id: String(row.scope_id),
        label: String(row.label),
        value: String(row.value),
        source_seqs: Array.isArray(row.source_seqs)
          ? row.source_seqs.map(Number)
          : [],
        watched_files: Array.isArray(row.watched_files)
          ? row.watched_files.map(String)
          : [],
        status: String(row.status) as HotCacheStatus,
        access_count: Number(row.access_count ?? 0),
        updated_at: toIsoString(row.updated_at),
        expires_at: row.expires_at ? toIsoString(row.expires_at) : null,
      };

      const entryTokens = estimateTokens(`${entry.label}: ${entry.value}`);
      if (selected.length > 0 && usedTokens + entryTokens > maxTokens) continue;
      selected.push(entry);
      usedTokens += entryTokens;
    }

    if (selected.length > 0) {
      const keys = selected.map((e) => e.cache_key);
      await this.pool.query(
        "UPDATE hot_cache SET access_count = access_count + 1 WHERE cache_key = ANY($1::text[])",
        [keys]
      );
      for (const e of selected) e.access_count += 1;
    }

    return selected;
  }

  async upsertHotCache(entry: HotCacheUpsert): Promise<void> {
    await this.pool.query(
      `INSERT INTO hot_cache (
        cache_key, scope_type, scope_id, label, value,
        source_seqs, watched_files, status, access_count, updated_at, expires_at
      ) VALUES ($1,$2,$3,$4,$5,$6,$7,$8,0,now(),$9)
      ON CONFLICT (cache_key) DO UPDATE SET
        scope_type = EXCLUDED.scope_type,
        scope_id = EXCLUDED.scope_id,
        label = EXCLUDED.label,
        value = EXCLUDED.value,
        source_seqs = EXCLUDED.source_seqs,
        watched_files = EXCLUDED.watched_files,
        status = EXCLUDED.status,
        updated_at = now(),
        expires_at = EXCLUDED.expires_at`,
      [
        entry.cache_key,
        entry.scope_type,
        entry.scope_id,
        entry.label,
        entry.value,
        entry.source_seqs,
        entry.watched_files ?? [],
        entry.status ?? "active",
        entry.expires_at ?? null,
      ]
    );
  }

  async invalidateHotCache(reason: InvalidateHotCacheReason): Promise<number> {
    const targetStatus = reason.markStatus ?? "stale";
    let count = 0;

    if (reason.cacheKey) {
      const res = await this.pool.query(
        "UPDATE hot_cache SET status = $1, updated_at = now() WHERE cache_key = $2 AND status = 'active'",
        [targetStatus, reason.cacheKey]
      );
      count += res.rowCount ?? 0;
    }

    if (reason.touchedFiles && reason.touchedFiles.length > 0) {
      const normalized = reason.touchedFiles.map((f) =>
        f.replace(/\\/g, "/").replace(/^\.\//, "")
      );
      const args: unknown[] = [targetStatus, normalized];
      let scopeSql = "";
      if (reason.repoId) {
        args.push(reason.repoId, `${reason.repoId}::%`);
        scopeSql =
          " AND (scope_type = 'global' OR (scope_type = 'repo' AND scope_id = $3) OR (scope_type = 'branch' AND scope_id LIKE $4))";
      }
      const res = await this.pool.query(
        `UPDATE hot_cache
         SET status = $1, updated_at = now()
         WHERE status = 'active'
           AND watched_files && $2::text[]
           ${scopeSql}`,
        args
      );
      count += res.rowCount ?? 0;
    }

    return count;
  }

  async evictColdHotCache(
    scopeType: ScopeType,
    scopeId: string,
    keepTopK: number
  ): Promise<number> {
    const res = await this.pool.query(
      `WITH ranked AS (
         SELECT cache_key,
                ROW_NUMBER() OVER (ORDER BY access_count DESC, updated_at DESC) AS rn
         FROM hot_cache
         WHERE scope_type = $1 AND scope_id = $2 AND status = 'active'
           AND (expires_at IS NULL OR expires_at > now())
       )
       UPDATE hot_cache
       SET status = 'invalidated', updated_at = now()
       WHERE cache_key IN (SELECT cache_key FROM ranked WHERE rn > $3)`,
      [scopeType, scopeId, keepTopK]
    );
    return res.rowCount ?? 0;
  }

  async getIndex(params: GetIndexParams): Promise<IndexResult> {
    const limit = Math.max(1, Math.min(params.limit ?? 20, 100));

    // Episodes
    const epWhere: string[] = [];
    const epArgs: unknown[] = [];
    if (!params.allRepos && params.repoId) {
      epArgs.push(params.repoId);
      epWhere.push(`(repo_id = $${epArgs.length} OR repo_id IS NULL)`);
    }
    if (params.agentId) {
      epArgs.push(params.agentId);
      epWhere.push(`agent_id = $${epArgs.length}`);
    }
    if (params.since) {
      epArgs.push(params.since);
      epWhere.push(`created_at >= $${epArgs.length}`);
    }
    if (params.filePath) {
      epArgs.push(params.filePath);
      epWhere.push(`$${epArgs.length} = ANY(files_touched)`);
    }
    epArgs.push(limit);

    // File History
    const fhWhere: string[] = [];
    const fhArgs: unknown[] = [];
    if (!params.allRepos && params.repoId) {
      fhArgs.push(params.repoId);
      fhWhere.push(`repo_id = $${fhArgs.length}`);
    }
    if (params.filePath) {
      const norm = params.filePath.replace(/\\/g, "/").replace(/^\.\//, "");
      fhArgs.push(norm, `%${norm}`);
      fhWhere.push(`(file_path = $${fhArgs.length - 1} OR file_path LIKE $${fhArgs.length})`);
    }
    if (params.agentId) {
      fhArgs.push(params.agentId);
      fhWhere.push(`agent_id = $${fhArgs.length}`);
    }
    if (params.since) {
      fhArgs.push(params.since);
      fhWhere.push(`ts >= $${fhArgs.length}`);
    }
    fhArgs.push(limit);

    // Error Resolutions
    const erWhere: string[] = [];
    const erArgs: unknown[] = [];
    if (!params.allRepos && params.repoId) {
      erArgs.push(params.repoId);
      erWhere.push(`(repo_id = $${erArgs.length} OR repo_id IS NULL)`);
    }
    if (params.agentId) {
      erArgs.push(params.agentId);
      erWhere.push(`agent_id = $${erArgs.length}`);
    }
    if (params.since) {
      erArgs.push(params.since);
      erWhere.push(`ts >= $${erArgs.length}`);
    }
    erArgs.push(limit);

    const [epRes, fhRes, erRes] = await Promise.all([
      this.pool.query(
        `SELECT * FROM episode_summaries ${epWhere.length ? `WHERE ${epWhere.join(" AND ")}` : ""} ORDER BY end_seq DESC LIMIT $${epArgs.length}`,
        epArgs
      ),
      this.pool.query(
        `SELECT * FROM file_history_index ${fhWhere.length ? `WHERE ${fhWhere.join(" AND ")}` : ""} ORDER BY end_seq DESC LIMIT $${fhArgs.length}`,
        fhArgs
      ),
      this.pool.query(
        `SELECT * FROM error_resolutions ${erWhere.length ? `WHERE ${erWhere.join(" AND ")}` : ""} ORDER BY end_seq DESC LIMIT $${erArgs.length}`,
        erArgs
      ),
    ]);

    return {
      episodes: epRes.rows.map((r) => ({
        episode_id: Number(r.episode_id),
        repo_id: r.repo_id ? String(r.repo_id) : null,
        branch: r.branch ? String(r.branch) : null,
        agent_id: String(r.agent_id),
        session_id: String(r.session_id),
        start_seq: Number(r.start_seq),
        end_seq: Number(r.end_seq),
        title: String(r.title),
        summary: String(r.summary),
        files: Array.isArray(r.files_touched) ? r.files_touched.map(String) : [],
        created_at: toIsoString(r.created_at),
      })),
      fileHistory: fhRes.rows.map((r) => ({
        id: Number(r.id),
        repo_id: String(r.repo_id),
        file_path: String(r.file_path),
        agent_id: String(r.agent_id),
        episode_id: r.episode_id == null ? null : Number(r.episode_id),
        start_seq: Number(r.start_seq),
        end_seq: Number(r.end_seq),
        action_note: String(r.action_note),
        ts: toIsoString(r.ts),
      })),
      errorResolutions: erRes.rows.map((r) => ({
        id: Number(r.id),
        repo_id: r.repo_id ? String(r.repo_id) : null,
        agent_id: String(r.agent_id),
        error_signature: String(r.error_signature),
        fix_summary: String(r.fix_summary),
        start_seq: Number(r.start_seq),
        end_seq: Number(r.end_seq),
        ts: toIsoString(r.ts),
      })),
    };
  }

  async insertEpisodeSummary(episode: Omit<EpisodeSummary, "episode_id">): Promise<number> {
    const res = await this.pool.query(
      `INSERT INTO episode_summaries (
        repo_id, branch, agent_id, session_id, start_seq, end_seq,
        title, summary, files_touched, created_at
      ) VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10) RETURNING episode_id`,
      [
        episode.repo_id ?? null,
        episode.branch ?? null,
        episode.agent_id,
        episode.session_id,
        episode.start_seq,
        episode.end_seq,
        episode.title,
        episode.summary,
        episode.files ?? [],
        episode.created_at,
      ]
    );
    return Number(res.rows[0]?.episode_id ?? 0);
  }

  async insertFileHistory(entries: Omit<FileHistoryEntry, "id">[]): Promise<void> {
    if (entries.length === 0) return;
    const client = await this.pool.connect();
    try {
      await client.query("BEGIN");
      for (const e of entries) {
        await client.query(
          `INSERT INTO file_history_index (
            repo_id, file_path, agent_id, episode_id, start_seq, end_seq, action_note, ts
          ) VALUES ($1,$2,$3,$4,$5,$6,$7,$8)`,
          [
            e.repo_id,
            e.file_path,
            e.agent_id,
            e.episode_id ?? null,
            e.start_seq,
            e.end_seq,
            e.action_note,
            e.ts,
          ]
        );
      }
      await client.query("COMMIT");
    } catch (err) {
      await client.query("ROLLBACK");
      throw err;
    } finally {
      client.release?.();
    }
  }

  async insertErrorResolution(entry: Omit<ErrorResolution, "id">): Promise<number> {
    const res = await this.pool.query(
      `INSERT INTO error_resolutions (
        repo_id, agent_id, error_signature, fix_summary, start_seq, end_seq, ts
      ) VALUES ($1,$2,$3,$4,$5,$6,$7) RETURNING id`,
      [
        entry.repo_id ?? null,
        entry.agent_id,
        entry.error_signature,
        entry.fix_summary,
        entry.start_seq,
        entry.end_seq,
        entry.ts,
      ]
    );
    return Number(res.rows[0]?.id ?? 0);
  }

  async clearL1Indexes(): Promise<void> {
    await this.pool.query(
      "TRUNCATE TABLE file_history_index, error_resolutions, episode_summaries RESTART IDENTITY"
    );
  }

  async getLatestEpisodeEndSeq(sessionId?: string): Promise<number> {
    const res = sessionId
      ? await this.pool.query(
          "SELECT COALESCE(MAX(end_seq), 0)::bigint AS max_seq FROM episode_summaries WHERE session_id = $1",
          [sessionId]
        )
      : await this.pool.query(
          "SELECT COALESCE(MAX(end_seq), 0)::bigint AS max_seq FROM episode_summaries"
        );
    return Number(res.rows[0]?.max_seq ?? 0);
  }

  async getLatestBranchEpisode(
    repoId: string,
    branch?: string | null
  ): Promise<EpisodeSummary | null> {
    const res = branch
      ? await this.pool.query(
          "SELECT * FROM episode_summaries WHERE repo_id = $1 AND branch = $2 ORDER BY end_seq DESC LIMIT 1",
          [repoId, branch]
        )
      : await this.pool.query(
          "SELECT * FROM episode_summaries WHERE repo_id = $1 ORDER BY end_seq DESC LIMIT 1",
          [repoId]
        );
    const r = res.rows[0];
    if (!r) return null;
    return {
      episode_id: Number(r.episode_id),
      repo_id: r.repo_id ? String(r.repo_id) : null,
      branch: r.branch ? String(r.branch) : null,
      agent_id: String(r.agent_id),
      session_id: String(r.session_id),
      start_seq: Number(r.start_seq),
      end_seq: Number(r.end_seq),
      title: String(r.title),
      summary: String(r.summary),
      files: Array.isArray(r.files_touched) ? r.files_touched.map(String) : [],
      created_at: toIsoString(r.created_at),
    };
  }

  async search(params: SearchParams): Promise<SearchHit[]> {
    const query = params.query.trim();
    if (!query) return [];
    const limit = Math.max(1, Math.min(params.limit ?? 20, 100));

    const args: unknown[] = [query];
    const where: string[] = [
      "(fts_vec @@ websearch_to_tsquery('english', $1) OR searchable_text ILIKE '%' || $1 || '%')",
    ];

    if (!params.allRepos && params.repoId) {
      args.push(params.repoId);
      where.push(`(repo_id = $${args.length} OR repo_id IS NULL)`);
    }
    if (params.agentId) {
      args.push(params.agentId);
      where.push(`agent_id = $${args.length}`);
    }
    if (params.eventTypes && params.eventTypes.length > 0) {
      args.push(params.eventTypes);
      where.push(`event_type = ANY($${args.length}::text[])`);
    }
    if (params.maxSeq !== undefined) {
      args.push(params.maxSeq);
      where.push(`seq <= $${args.length}`);
    }

    args.push(limit);

    const res = await this.pool.query(
      `SELECT
        seq, ts, agent_id, session_id, repo_id, branch, event_type, trust_level, files_touched,
        ts_headline('english', searchable_text, websearch_to_tsquery('english', $1), 'StartSel=[, StopSel=], MaxWords=25, MinWords=8') AS snippet,
        -ts_rank_cd(fts_vec, websearch_to_tsquery('english', $1)) AS score
      FROM events
      WHERE ${where.join(" AND ")}
      ORDER BY score ASC, seq DESC
      LIMIT $${args.length}`,
      args
    );

    return res.rows.map((r) => ({
      seq: Number(r.seq),
      ts: toIsoString(r.ts),
      agent_id: String(r.agent_id),
      session_id: String(r.session_id),
      repo_id: r.repo_id ? String(r.repo_id) : null,
      branch: r.branch ? String(r.branch) : null,
      event_type: String(r.event_type) as EventType,
      trust_level: String(r.trust_level ?? "agent") as TrustLevel,
      files_touched: Array.isArray(r.files_touched) ? r.files_touched.map(String) : [],
      snippet: String(r.snippet ?? ""),
      score: Number(r.score ?? 0),
    }));
  }

  async searchEpisodes(params: SearchParams): Promise<EpisodeSearchHit[]> {
    const query = params.query.trim();
    if (!query) return [];
    const limit = Math.max(1, Math.min(params.limit ?? 20, 100));

    const args: unknown[] = [query];
    const where: string[] = [
      "(to_tsvector('english', coalesce(title, '') || ' ' || coalesce(summary, '')) @@ websearch_to_tsquery('english', $1) OR title ILIKE '%' || $1 || '%' OR summary ILIKE '%' || $1 || '%')",
    ];

    if (!params.allRepos && params.repoId) {
      args.push(params.repoId);
      where.push(`(repo_id = $${args.length} OR repo_id IS NULL)`);
    }
    if (params.agentId) {
      args.push(params.agentId);
      where.push(`agent_id = $${args.length}`);
    }
    if (params.maxSeq !== undefined) {
      args.push(params.maxSeq);
      where.push(`end_seq <= $${args.length}`);
    }
    args.push(limit);

    const res = await this.pool.query(
      `SELECT *,
        ts_headline('english', summary, websearch_to_tsquery('english', $1), 'StartSel=[, StopSel=], MaxWords=25, MinWords=8') AS snippet,
        -ts_rank_cd(to_tsvector('english', coalesce(title, '') || ' ' || coalesce(summary, '')), websearch_to_tsquery('english', $1)) AS score
      FROM episode_summaries
      WHERE ${where.join(" AND ")}
      ORDER BY score ASC, end_seq DESC
      LIMIT $${args.length}`,
      args
    );

    return res.rows.map((r) => ({
      episode_id: Number(r.episode_id),
      repo_id: r.repo_id ? String(r.repo_id) : null,
      branch: r.branch ? String(r.branch) : null,
      agent_id: String(r.agent_id),
      session_id: String(r.session_id),
      start_seq: Number(r.start_seq),
      end_seq: Number(r.end_seq),
      title: String(r.title),
      summary: String(r.summary),
      files: Array.isArray(r.files_touched) ? r.files_touched.map(String) : [],
      created_at: toIsoString(r.created_at),
      snippet: String(r.snippet ?? r.summary ?? ""),
      score: Number(r.score ?? 0),
    }));
  }

  // ============================================================
  // Part 2 Pillar 1: Vector Storage & Semantic Search
  // ============================================================

  async upsertEventVectors(
    entries: Array<{ seq: number; model: string; vector: Float32Array }>
  ): Promise<void> {
    if (entries.length === 0) return;
    const client = await this.pool.connect();
    try {
      await client.query("BEGIN");
      for (const e of entries) {
        const norm = normalizeVector(e.vector);
        const blob = Buffer.from(float32ToBuffer(norm));
        if (this.pgvectorEnabled) {
          await client.query(
            `INSERT INTO events_vec (seq, model, dim, vector_blob, embedding, updated_at)
             VALUES ($1, $2, $3, $4, $5::vector, now())
             ON CONFLICT (seq) DO UPDATE SET
               model = EXCLUDED.model,
               dim = EXCLUDED.dim,
               vector_blob = EXCLUDED.vector_blob,
               embedding = EXCLUDED.embedding,
               updated_at = now()`,
            [e.seq, e.model, norm.length, blob, float32ToPgVectorLiteral(norm)]
          );
        } else {
          await client.query(
            `INSERT INTO events_vec (seq, model, dim, vector_blob, updated_at)
             VALUES ($1, $2, $3, $4, now())
             ON CONFLICT (seq) DO UPDATE SET
               model = EXCLUDED.model,
               dim = EXCLUDED.dim,
               vector_blob = EXCLUDED.vector_blob,
               updated_at = now()`,
            [e.seq, e.model, norm.length, blob]
          );
        }
      }
      await client.query("COMMIT");
    } catch (err) {
      await client.query("ROLLBACK");
      throw err;
    } finally {
      client.release?.();
    }
  }

  async upsertEpisodeVectors(
    entries: Array<{ episodeId: number; model: string; vector: Float32Array }>
  ): Promise<void> {
    if (entries.length === 0) return;
    const client = await this.pool.connect();
    try {
      await client.query("BEGIN");
      for (const e of entries) {
        const norm = normalizeVector(e.vector);
        const blob = Buffer.from(float32ToBuffer(norm));
        if (this.pgvectorEnabled) {
          await client.query(
            `INSERT INTO episodes_vec (episode_id, model, dim, vector_blob, embedding, updated_at)
             VALUES ($1, $2, $3, $4, $5::vector, now())
             ON CONFLICT (episode_id) DO UPDATE SET
               model = EXCLUDED.model,
               dim = EXCLUDED.dim,
               vector_blob = EXCLUDED.vector_blob,
               embedding = EXCLUDED.embedding,
               updated_at = now()`,
            [e.episodeId, e.model, norm.length, blob, float32ToPgVectorLiteral(norm)]
          );
        } else {
          await client.query(
            `INSERT INTO episodes_vec (episode_id, model, dim, vector_blob, updated_at)
             VALUES ($1, $2, $3, $4, now())
             ON CONFLICT (episode_id) DO UPDATE SET
               model = EXCLUDED.model,
               dim = EXCLUDED.dim,
               vector_blob = EXCLUDED.vector_blob,
               updated_at = now()`,
            [e.episodeId, e.model, norm.length, blob]
          );
        }
      }
      await client.query("COMMIT");
    } catch (err) {
      await client.query("ROLLBACK");
      throw err;
    } finally {
      client.release?.();
    }
  }

  async upsertAlgorithmVector(entry: {
    algoId: number;
    model: string;
    vector: Float32Array;
  }): Promise<void> {
    const norm = normalizeVector(entry.vector);
    const blob = Buffer.from(float32ToBuffer(norm));
    if (this.pgvectorEnabled) {
      await this.pool.query(
        `INSERT INTO retrieval_algorithms_vec (algo_id, model, dim, vector_blob, embedding, updated_at)
         VALUES ($1, $2, $3, $4, $5::vector, now())
         ON CONFLICT (algo_id) DO UPDATE SET
           model = EXCLUDED.model,
           dim = EXCLUDED.dim,
           vector_blob = EXCLUDED.vector_blob,
           embedding = EXCLUDED.embedding,
           updated_at = now()`,
        [entry.algoId, entry.model, norm.length, blob, float32ToPgVectorLiteral(norm)]
      );
    } else {
      await this.pool.query(
        `INSERT INTO retrieval_algorithms_vec (algo_id, model, dim, vector_blob, updated_at)
         VALUES ($1, $2, $3, $4, now())
         ON CONFLICT (algo_id) DO UPDATE SET
           model = EXCLUDED.model,
           dim = EXCLUDED.dim,
           vector_blob = EXCLUDED.vector_blob,
           updated_at = now()`,
        [entry.algoId, entry.model, norm.length, blob]
      );
    }
  }

  async vectorSearchEvents(params: VectorSearchParams): Promise<VectorSearchHit[]> {
    const limit = Math.max(1, Math.min(params.limit ?? 20, 200));
    const queryVec = normalizeVector(params.queryVector);
    if (queryVec.length === 0) return [];

    const args: unknown[] = [queryVec.length];
    const where: string[] = ["v.dim = $1"];

    if (params.model) {
      args.push(params.model);
      where.push(`v.model = $${args.length}`);
    }
    if (!params.allRepos && params.repoId) {
      args.push(params.repoId);
      where.push(`(e.repo_id = $${args.length} OR e.repo_id IS NULL)`);
    }
    if (params.agentId) {
      args.push(params.agentId);
      where.push(`e.agent_id = $${args.length}`);
    }
    if (params.eventTypes && params.eventTypes.length > 0) {
      args.push(params.eventTypes);
      where.push(`e.event_type = ANY($${args.length}::text[])`);
    }
    if (params.maxSeq !== undefined) {
      args.push(params.maxSeq);
      where.push(`e.seq <= $${args.length}`);
    }

    const res = await this.pool.query(
      `SELECT e.seq, e.ts, e.agent_id, e.session_id, e.repo_id, e.branch,
              e.event_type, e.trust_level, e.files_touched, e.searchable_text,
              v.vector_blob
       FROM events_vec v
       JOIN events e ON e.seq = v.seq
       WHERE ${where.join(" AND ")}`,
      args
    );

    const nowMs = Date.now();
    const scored: VectorSearchHit[] = [];
    for (const r of res.rows) {
      const rawBuf = r.vector_blob as Uint8Array;
      const vec = bufferToFloat32(rawBuf);
      const cosine = cosineSimilarity(queryVec, vec);
      const tsIso = toIsoString(r.ts);
      const score = recencyWeightedScore({
        cosineSim: cosine,
        tsIso,
        recencyWeight: params.recencyWeight,
        halfLifeDays: params.halfLifeDays,
        nowMs,
      });
      const text = String(r.searchable_text ?? "");
      scored.push({
        seq: Number(r.seq),
        ts: tsIso,
        agent_id: String(r.agent_id),
        session_id: String(r.session_id),
        repo_id: r.repo_id ? String(r.repo_id) : null,
        branch: r.branch ? String(r.branch) : null,
        event_type: String(r.event_type) as EventType,
        trust_level: String(r.trust_level ?? "agent") as TrustLevel,
        files_touched: Array.isArray(r.files_touched) ? r.files_touched.map(String) : [],
        searchable_text: text,
        snippet: makePgSnippet(text),
        cosine_score: cosine,
        score,
      });
    }

    scored.sort((a, b) => b.score - a.score || b.seq - a.seq);
    return scored.slice(0, limit);
  }

  async vectorSearchEpisodes(params: VectorSearchParams): Promise<EpisodeVectorHit[]> {
    const limit = Math.max(1, Math.min(params.limit ?? 20, 200));
    const queryVec = normalizeVector(params.queryVector);
    if (queryVec.length === 0) return [];

    const args: unknown[] = [queryVec.length];
    const where: string[] = ["v.dim = $1"];

    if (params.model) {
      args.push(params.model);
      where.push(`v.model = $${args.length}`);
    }
    if (!params.allRepos && params.repoId) {
      args.push(params.repoId);
      where.push(`(ep.repo_id = $${args.length} OR ep.repo_id IS NULL)`);
    }
    if (params.agentId) {
      args.push(params.agentId);
      where.push(`ep.agent_id = $${args.length}`);
    }
    if (params.maxSeq !== undefined) {
      args.push(params.maxSeq);
      where.push(`ep.end_seq <= $${args.length}`);
    }

    const res = await this.pool.query(
      `SELECT ep.*, v.vector_blob
       FROM episodes_vec v
       JOIN episode_summaries ep ON ep.episode_id = v.episode_id
       WHERE ${where.join(" AND ")}`,
      args
    );

    const nowMs = Date.now();
    const scored: EpisodeVectorHit[] = [];
    for (const r of res.rows) {
      const vec = bufferToFloat32(r.vector_blob as Uint8Array);
      const cosine = cosineSimilarity(queryVec, vec);
      const createdAt = toIsoString(r.created_at);
      const score = recencyWeightedScore({
        cosineSim: cosine,
        tsIso: createdAt,
        recencyWeight: params.recencyWeight,
        halfLifeDays: params.halfLifeDays,
        nowMs,
      });
      scored.push({
        episode_id: Number(r.episode_id),
        repo_id: r.repo_id ? String(r.repo_id) : null,
        branch: r.branch ? String(r.branch) : null,
        agent_id: String(r.agent_id),
        session_id: String(r.session_id),
        start_seq: Number(r.start_seq),
        end_seq: Number(r.end_seq),
        title: String(r.title),
        summary: String(r.summary),
        files: Array.isArray(r.files_touched) ? r.files_touched.map(String) : [],
        created_at: createdAt,
        cosine_score: cosine,
        score,
      });
    }

    scored.sort((a, b) => b.score - a.score || b.end_seq - a.end_seq);
    return scored.slice(0, limit);
  }

  async getEventsMissingVectors(model: string, limit = 100): Promise<CanonicalEvent[]> {
    const safeLimit = Math.max(1, Math.min(limit, 1000));
    const res = await this.pool.query(
      `SELECT e.*
       FROM events e
       LEFT JOIN events_vec v ON v.seq = e.seq AND v.model = $1
       WHERE v.seq IS NULL AND length(trim(e.searchable_text)) > 0
       ORDER BY e.seq ASC
       LIMIT $2`,
      [model, safeLimit]
    );
    return res.rows.map(mapPgEventRow);
  }

  async getEpisodesMissingVectors(model: string, limit = 100): Promise<EpisodeSummary[]> {
    const safeLimit = Math.max(1, Math.min(limit, 1000));
    const res = await this.pool.query(
      `SELECT ep.*
       FROM episode_summaries ep
       LEFT JOIN episodes_vec v ON v.episode_id = ep.episode_id AND v.model = $1
       WHERE v.episode_id IS NULL
       ORDER BY ep.episode_id ASC
       LIMIT $2`,
      [model, safeLimit]
    );
    return res.rows.map((r) => ({
      episode_id: Number(r.episode_id),
      repo_id: r.repo_id ? String(r.repo_id) : null,
      branch: r.branch ? String(r.branch) : null,
      agent_id: String(r.agent_id),
      session_id: String(r.session_id),
      start_seq: Number(r.start_seq),
      end_seq: Number(r.end_seq),
      title: String(r.title),
      summary: String(r.summary),
      files: Array.isArray(r.files_touched) ? r.files_touched.map(String) : [],
      created_at: toIsoString(r.created_at),
    }));
  }

  // ============================================================
  // Part 2 Pillar 3: Strange-Loop Retrieval Algorithms (L1.5)
  // ============================================================

  async saveRetrievalAlgorithm(input: SaveAlgorithmInput): Promise<RetrievalAlgorithm> {
    const scopeType: AlgorithmScopeType = input.scope_type ?? "global";
    const scopeId = scopeType === "global" ? "global" : (input.scope_id || "global");

    let version = input.version;
    if (version === undefined) {
      const vRes = await this.pool.query(
        "SELECT COALESCE(MAX(version), 0)::int AS max_v FROM retrieval_algorithms WHERE slug = $1",
        [input.slug]
      );
      version = Number(vRes.rows[0]?.max_v ?? 0) + 1;
    }

    const res = await this.pool.query(
      `INSERT INTO retrieval_algorithms (
        slug, version, parent_algo_id, scope_type, scope_id,
        title, intent_description, trigger_tags, params_schema,
        code, author_agent_id, origin_seqs, status, created_at, updated_at
      ) VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,$12,$13,now(),now())
      RETURNING *`,
      [
        input.slug,
        version,
        input.parent_algo_id ?? null,
        scopeType,
        scopeId,
        input.title,
        input.intent_description,
        input.trigger_tags ?? [],
        JSON.stringify(input.params_schema ?? {}),
        input.code,
        input.author_agent_id,
        input.origin_seqs ?? [],
        input.status ?? "candidate",
      ]
    );
    return mapPgAlgorithmRow(res.rows[0]!);
  }

  async getRetrievalAlgorithm(
    slug: string,
    version?: number
  ): Promise<RetrievalAlgorithm | null> {
    const res =
      version !== undefined
        ? await this.pool.query(
            "SELECT * FROM retrieval_algorithms WHERE slug = $1 AND version = $2",
            [slug, version]
          )
        : await this.pool.query(
            `SELECT * FROM retrieval_algorithms
             WHERE slug = $1
             ORDER BY
               CASE status
                 WHEN 'promoted' THEN 1
                 WHEN 'verified' THEN 2
                 WHEN 'candidate' THEN 3
                 ELSE 4
               END ASC,
               version DESC
             LIMIT 1`,
            [slug]
          );
    return res.rows[0] ? mapPgAlgorithmRow(res.rows[0]) : null;
  }

  async getRetrievalAlgorithmById(algoId: number): Promise<RetrievalAlgorithm | null> {
    const res = await this.pool.query(
      "SELECT * FROM retrieval_algorithms WHERE algo_id = $1",
      [algoId]
    );
    return res.rows[0] ? mapPgAlgorithmRow(res.rows[0]) : null;
  }

  async searchRetrievalAlgorithms(
    params: SearchAlgorithmsParams
  ): Promise<RetrievalAlgorithm[]> {
    const limit = Math.max(1, Math.min(params.limit ?? 10, 50));
    const allowedStatuses: AlgorithmStatus[] = ["promoted", "verified"];
    if (params.includeCandidates ?? true) allowedStatuses.push("candidate");
    if (params.includeDeprecated) allowedStatuses.push("deprecated");

    const args: unknown[] = [allowedStatuses];
    const where: string[] = ["status = ANY($1::text[])"];
    if (params.repoId) {
      args.push(params.repoId);
      where.push(`(scope_type = 'global' OR (scope_type = 'repo' AND scope_id = $${args.length}))`);
    }

    const queryText = params.query.trim();
    if (queryText) {
      args.push(queryText);
      const qIdx = args.length;
      where.push(
        `(fts_vec @@ websearch_to_tsquery('english', $${qIdx}) OR slug ILIKE '%' || $${qIdx} || '%' OR title ILIKE '%' || $${qIdx} || '%' OR intent_description ILIKE '%' || $${qIdx} || '%')`
      );
    }

    const res = await this.pool.query(
      `SELECT * FROM retrieval_algorithms WHERE ${where.join(" AND ")} ORDER BY helped_count DESC, version DESC LIMIT 100`,
      args
    );

    const ranked = res.rows
      .map((r) => {
        const algo = mapPgAlgorithmRow(r);
        return { algo, score: computeAlgorithmRankScore(algo, 0.5) };
      })
      .sort((a, b) => b.score - a.score || b.algo.version - a.algo.version);

    return ranked.slice(0, limit).map((x) => x.algo);
  }

  async listPromotedAlgorithms(
    repoId?: string | null,
    limit = 5
  ): Promise<RetrievalAlgorithm[]> {
    const safeLimit = Math.max(1, Math.min(limit, 20));
    const res = repoId
      ? await this.pool.query(
          `SELECT * FROM retrieval_algorithms
           WHERE status = 'promoted'
             AND (scope_type = 'global' OR (scope_type = 'repo' AND scope_id = $1))
           ORDER BY CASE scope_type WHEN 'repo' THEN 1 ELSE 2 END ASC, helped_count DESC, version DESC
           LIMIT $2`,
          [repoId, safeLimit]
        )
      : await this.pool.query(
          `SELECT * FROM retrieval_algorithms
           WHERE status = 'promoted' AND scope_type = 'global'
           ORDER BY helped_count DESC, version DESC
           LIMIT $1`,
          [safeLimit]
        );
    return res.rows.map(mapPgAlgorithmRow);
  }

  async updateAlgorithmStatus(algoId: number, status: AlgorithmStatus): Promise<void> {
    const target = await this.getRetrievalAlgorithmById(algoId);
    if (!target) throw new Error(`Retrieval algorithm #${algoId} not found.`);

    const client = await this.pool.connect();
    try {
      await client.query("BEGIN");
      if (status === "promoted") {
        await client.query(
          "UPDATE retrieval_algorithms SET status = 'deprecated', updated_at = now() WHERE slug = $1 AND algo_id != $2 AND status = 'promoted'",
          [target.slug, algoId]
        );
      }
      await client.query(
        "UPDATE retrieval_algorithms SET status = $1, updated_at = now() WHERE algo_id = $2",
        [status, algoId]
      );
      await client.query("COMMIT");
    } catch (err) {
      await client.query("ROLLBACK");
      throw err;
    } finally {
      client.release?.();
    }
  }

  async recordAlgorithmRun(run: Omit<AlgorithmRunRecord, "run_id">): Promise<number> {
    const client = await this.pool.connect();
    try {
      await client.query("BEGIN");
      const insertRes = await client.query(
        `INSERT INTO retrieval_algorithm_runs (
          algo_id, caller_agent_id, repo_id, params, watermark_seq,
          status, error_message, duration_ms, subcall_count,
          off_context_tokens, return_tokens, estimated_cost_usd,
          result_preview, feedback, feedback_note, ts
        ) VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,$12,$13,$14,$15,$16)
        RETURNING run_id`,
        [
          run.algo_id,
          run.caller_agent_id,
          run.repo_id ?? null,
          JSON.stringify(run.params ?? {}),
          run.watermark_seq,
          run.status,
          run.error_message ?? null,
          run.duration_ms,
          run.subcall_count,
          run.off_context_tokens,
          run.return_tokens,
          run.estimated_cost_usd,
          run.result_preview ? run.result_preview.slice(0, 1000) : null,
          run.feedback ?? null,
          run.feedback_note ?? null,
          run.ts || new Date().toISOString(),
        ]
      );
      const runId = Number(insertRes.rows[0]?.run_id ?? 0);

      const algoRes = await client.query(
        "SELECT * FROM retrieval_algorithms WHERE algo_id = $1",
        [run.algo_id]
      );
      if (algoRes.rows[0]) {
        const algo = mapPgAlgorithmRow(algoRes.rows[0]);
        const nextRuns = algo.run_count + 1;
        const nextErrors = algo.error_count + (run.status !== "ok" ? 1 : 0);
        const nextStatus = computeNextAlgorithmStatus({
          status: algo.status,
          run_count: nextRuns,
          helped_count: algo.helped_count,
          missed_count: algo.missed_count,
          error_count: nextErrors,
        });
        await client.query(
          `UPDATE retrieval_algorithms
           SET run_count = $1,
               error_count = $2,
               avg_duration_ms = $3,
               avg_subcalls = $4,
               avg_return_tokens = $5,
               avg_cost_usd = $6,
               status = $7,
               updated_at = now()
           WHERE algo_id = $8`,
          [
            nextRuns,
            nextErrors,
            (algo.avg_duration_ms * algo.run_count + run.duration_ms) / nextRuns,
            (algo.avg_subcalls * algo.run_count + run.subcall_count) / nextRuns,
            (algo.avg_return_tokens * algo.run_count + run.return_tokens) / nextRuns,
            (algo.avg_cost_usd * algo.run_count + run.estimated_cost_usd) / nextRuns,
            nextStatus,
            run.algo_id,
          ]
        );
      }

      await client.query("COMMIT");
      return runId;
    } catch (err) {
      await client.query("ROLLBACK");
      throw err;
    } finally {
      client.release?.();
    }
  }

  async recordAlgorithmFeedback(params: {
    runId: number;
    feedback: AlgorithmFeedback;
    note?: string;
  }): Promise<{ algo: RetrievalAlgorithm; statusChanged: boolean }> {
    const client = await this.pool.connect();
    try {
      await client.query("BEGIN");
      const runRes = await client.query(
        "SELECT * FROM retrieval_algorithm_runs WHERE run_id = $1",
        [params.runId]
      );
      if (!runRes.rows[0]) throw new Error(`Algorithm run #${params.runId} not found.`);
      const run = mapPgAlgorithmRunRow(runRes.rows[0]);

      await client.query(
        "UPDATE retrieval_algorithm_runs SET feedback = $1, feedback_note = $2 WHERE run_id = $3",
        [params.feedback, params.note ?? run.feedback_note ?? null, params.runId]
      );

      const algoRes = await client.query(
        "SELECT * FROM retrieval_algorithms WHERE algo_id = $1",
        [run.algo_id]
      );
      if (!algoRes.rows[0]) throw new Error(`Retrieval algorithm #${run.algo_id} not found.`);
      const algo = mapPgAlgorithmRow(algoRes.rows[0]);

      let helped = algo.helped_count;
      let missed = algo.missed_count;
      if (run.feedback === "helped") helped = Math.max(0, helped - 1);
      if (run.feedback === "missed" || run.feedback === "noisy") missed = Math.max(0, missed - 1);
      if (params.feedback === "helped") helped += 1;
      if (params.feedback === "missed" || params.feedback === "noisy") missed += 1;

      const nextStatus = computeNextAlgorithmStatus({
        status: algo.status,
        run_count: algo.run_count,
        helped_count: helped,
        missed_count: missed,
        error_count: algo.error_count,
      });

      if (nextStatus === "promoted" && algo.status !== "promoted") {
        await client.query(
          "UPDATE retrieval_algorithms SET status = 'deprecated', updated_at = now() WHERE slug = $1 AND algo_id != $2 AND status = 'promoted'",
          [algo.slug, algo.algo_id]
        );
      }

      const updRes = await client.query(
        `UPDATE retrieval_algorithms
         SET helped_count = $1, missed_count = $2, status = $3, updated_at = now()
         WHERE algo_id = $4
         RETURNING *`,
        [helped, missed, nextStatus, algo.algo_id]
      );
      await client.query("COMMIT");
      return {
        algo: mapPgAlgorithmRow(updRes.rows[0]!),
        statusChanged: nextStatus !== algo.status,
      };
    } catch (err) {
      await client.query("ROLLBACK");
      throw err;
    } finally {
      client.release?.();
    }
  }

  async listAlgorithmRuns(params: {
    algoId?: number;
    slug?: string;
    feedback?: AlgorithmFeedback;
    limit?: number;
  }): Promise<AlgorithmRunRecord[]> {
    const limit = Math.max(1, Math.min(params.limit ?? 50, 200));
    const where: string[] = [];
    const args: unknown[] = [];

    if (params.algoId !== undefined) {
      args.push(params.algoId);
      where.push(`r.algo_id = $${args.length}`);
    }
    if (params.slug) {
      args.push(params.slug);
      where.push(`a.slug = $${args.length}`);
    }
    if (params.feedback) {
      args.push(params.feedback);
      where.push(`r.feedback = $${args.length}`);
    }
    args.push(limit);

    const res = await this.pool.query(
      `SELECT r.*
       FROM retrieval_algorithm_runs r
       JOIN retrieval_algorithms a ON a.algo_id = r.algo_id
       ${where.length ? `WHERE ${where.join(" AND ")}` : ""}
       ORDER BY r.run_id DESC
       LIMIT $${args.length}`,
      args
    );
    return res.rows.map(mapPgAlgorithmRunRow);
  }

  async getCheckpoint(sourceKey: string): Promise<HarvesterCheckpoint | null> {
    const res = await this.pool.query(
      "SELECT * FROM harvester_checkpoints WHERE source_key = $1",
      [sourceKey]
    );
    const r = res.rows[0];
    if (!r) return null;
    return {
      source_key: String(r.source_key),
      byte_offset: Number(r.byte_offset),
      last_mtime_ms: Number(r.last_mtime_ms),
      updated_at: toIsoString(r.updated_at),
    };
  }

  async upsertCheckpoint(
    checkpoint: Omit<HarvesterCheckpoint, "updated_at">
  ): Promise<void> {
    await this.pool.query(
      `INSERT INTO harvester_checkpoints (source_key, byte_offset, last_mtime_ms, updated_at)
       VALUES ($1, $2, $3, now())
       ON CONFLICT (source_key) DO UPDATE SET
         byte_offset = EXCLUDED.byte_offset,
         last_mtime_ms = EXCLUDED.last_mtime_ms,
         updated_at = now()`,
      [checkpoint.source_key, checkpoint.byte_offset, checkpoint.last_mtime_ms]
    );
  }

  async listCheckpoints(): Promise<HarvesterCheckpoint[]> {
    const res = await this.pool.query(
      "SELECT * FROM harvester_checkpoints ORDER BY updated_at DESC"
    );
    return res.rows.map((r) => ({
      source_key: String(r.source_key),
      byte_offset: Number(r.byte_offset),
      last_mtime_ms: Number(r.last_mtime_ms),
      updated_at: toIsoString(r.updated_at),
    }));
  }

  async *exportEvents(options?: {
    afterSeq?: number;
    batchSize?: number;
  }): AsyncIterable<CanonicalEvent[]> {
    const batchSize = Math.max(1, Math.min(options?.batchSize ?? 500, 5000));
    let cursor = options?.afterSeq ?? 0;
    while (true) {
      const batch = await this.getEventsAfter(cursor, batchSize);
      if (batch.length === 0) break;
      yield batch;
      cursor = batch[batch.length - 1]!.seq!;
      if (batch.length < batchSize) break;
    }
  }
}
