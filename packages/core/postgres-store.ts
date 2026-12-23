import pg from "pg";
import { redactEvent } from "./redactor.js";
import { enforceSqlResultBudget, validateReadOnlySql } from "./sql-guard.js";
import type {
  GetHotCacheParams,
  GetIndexParams,
  IndexResult,
  InvalidateHotCacheReason,
  MemoryStore,
  ReadOnlySqlParams,
  ReadRangeParams,
  SearchParams,
  StoreStats,
} from "./store.js";
import type {
  CanonicalEvent,
  EpisodeSummary,
  ErrorResolution,
  EventType,
  FileHistoryEntry,
  HarvesterCheckpoint,
  HotCacheEntry,
  HotCacheStatus,
  HotCacheUpsert,
  ScopeType,
  SearchHit,
  SqlQueryResult,
  TrustLevel,
  Visibility,
} from "./types.js";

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
`;

export const POSTGRES_RLS_SQL = `
DO $$
BEGIN
  IF NOT EXISTS (SELECT 1 FROM pg_roles WHERE rolname = 'agent_reader') THEN
    CREATE ROLE agent_reader NOLOGIN;
  END IF;
END
$$;

GRANT SELECT ON events, sessions, episode_summaries, file_history_index, error_resolutions, hot_cache TO agent_reader;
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

export class PostgresMemoryStore implements MemoryStore {
  private readonly pool: QueryablePool;
  private readonly ownsPool: boolean;
  private readonly readOnlyRole?: string;
  private readonly defaultUserId: string;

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
    const values: unknown[] = [params.fromSeq, params.toSeq];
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
    const cleanSql = validateReadOnlySql(sql);
    const maxRows = Math.max(1, Math.min(params?.maxRows ?? 100, 500));
    const maxBytes = Math.max(1024, Math.min(params?.maxBytes ?? 32 * 1024, 128 * 1024));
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
