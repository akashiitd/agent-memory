import { DatabaseSync, type SQLInputValue } from "node:sqlite";
import { mkdirSync } from "node:fs";
import path from "node:path";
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
  normalizeVector,
  recencyWeightedScore,
} from "./vectors.js";

export const SQLITE_SCHEMA_SQL = `
-- ============================================================
-- L2: IMMUTABLE EVENT LOG (Lossless Source of Truth)
-- ============================================================

CREATE TABLE IF NOT EXISTS sessions (
  session_id   TEXT PRIMARY KEY,
  agent_id     TEXT NOT NULL,
  user_id      TEXT NOT NULL DEFAULT 'local',
  repo_id      TEXT,
  branch       TEXT,
  cwd          TEXT,
  started_at   TEXT NOT NULL,
  ended_at     TEXT,
  turn_count   INTEGER NOT NULL DEFAULT 0
);

CREATE TABLE IF NOT EXISTS events (
  seq               INTEGER PRIMARY KEY AUTOINCREMENT,
  external_event_id TEXT NOT NULL,
  ts                TEXT NOT NULL,
  user_id           TEXT NOT NULL DEFAULT 'local',
  visibility        TEXT NOT NULL DEFAULT 'private',
  agent_id          TEXT NOT NULL,
  session_id        TEXT NOT NULL,
  repo_id           TEXT,
  branch            TEXT,
  cwd               TEXT,
  event_type        TEXT NOT NULL,
  trust_level       TEXT NOT NULL DEFAULT 'agent',
  files_json        TEXT NOT NULL DEFAULT '[]',
  searchable_text   TEXT NOT NULL,
  raw_json          TEXT NOT NULL,
  UNIQUE(agent_id, external_event_id)
);

CREATE INDEX IF NOT EXISTS idx_events_scope   ON events (repo_id, branch, seq DESC);
CREATE INDEX IF NOT EXISTS idx_events_session ON events (session_id, seq ASC);
CREATE INDEX IF NOT EXISTS idx_events_agent   ON events (agent_id, seq DESC);
CREATE INDEX IF NOT EXISTS idx_events_type    ON events (event_type, seq DESC);

-- Full-Text Search (BM25 ranking built-in via SQLite FTS5)
CREATE VIRTUAL TABLE IF NOT EXISTS events_fts USING fts5(
  searchable_text,
  files_json,
  event_type,
  agent_id,
  repo_id,
  content='events',
  content_rowid='seq',
  tokenize='porter unicode61'
);

CREATE TRIGGER IF NOT EXISTS events_ai AFTER INSERT ON events BEGIN
  INSERT INTO events_fts(rowid, searchable_text, files_json, event_type, agent_id, repo_id)
  VALUES (new.seq, new.searchable_text, new.files_json, new.event_type, new.agent_id, coalesce(new.repo_id, ''));
END;

-- ============================================================
-- L1: HIGH-SCENT DERIVED INDEXES (1 Hop — Rebuildable)
-- ============================================================

CREATE TABLE IF NOT EXISTS episode_summaries (
  episode_id    INTEGER PRIMARY KEY AUTOINCREMENT,
  repo_id       TEXT,
  branch        TEXT,
  agent_id      TEXT NOT NULL,
  session_id    TEXT NOT NULL,
  start_seq     INTEGER NOT NULL,
  end_seq       INTEGER NOT NULL,
  title         TEXT NOT NULL,
  summary       TEXT NOT NULL,
  files_json    TEXT NOT NULL DEFAULT '[]',
  created_at    TEXT NOT NULL
);

CREATE INDEX IF NOT EXISTS idx_episodes_scope ON episode_summaries (repo_id, end_seq DESC);
CREATE INDEX IF NOT EXISTS idx_episodes_session ON episode_summaries (session_id, end_seq DESC);

CREATE VIRTUAL TABLE IF NOT EXISTS episodes_fts USING fts5(
  title,
  summary,
  files_json,
  content='episode_summaries',
  content_rowid='episode_id',
  tokenize='porter unicode61'
);

CREATE TRIGGER IF NOT EXISTS episodes_ai AFTER INSERT ON episode_summaries BEGIN
  INSERT INTO episodes_fts(rowid, title, summary, files_json)
  VALUES (new.episode_id, new.title, new.summary, new.files_json);
END;

CREATE TRIGGER IF NOT EXISTS episodes_ad AFTER DELETE ON episode_summaries BEGIN
  INSERT INTO episodes_fts(episodes_fts, rowid, title, summary, files_json)
  VALUES ('delete', old.episode_id, old.title, old.summary, old.files_json);
END;

CREATE TABLE IF NOT EXISTS file_history_index (
  id            INTEGER PRIMARY KEY AUTOINCREMENT,
  repo_id       TEXT NOT NULL,
  file_path     TEXT NOT NULL,
  agent_id      TEXT NOT NULL,
  episode_id    INTEGER,
  start_seq     INTEGER NOT NULL,
  end_seq       INTEGER NOT NULL,
  action_note   TEXT NOT NULL,
  ts            TEXT NOT NULL
);

CREATE INDEX IF NOT EXISTS idx_file_hist_lookup ON file_history_index (repo_id, file_path, end_seq DESC);

CREATE TABLE IF NOT EXISTS error_resolutions (
  id              INTEGER PRIMARY KEY AUTOINCREMENT,
  repo_id         TEXT,
  agent_id        TEXT NOT NULL,
  error_signature TEXT NOT NULL,
  fix_summary     TEXT NOT NULL,
  start_seq       INTEGER NOT NULL,
  end_seq         INTEGER NOT NULL,
  ts              TEXT NOT NULL
);

CREATE INDEX IF NOT EXISTS idx_err_res_repo ON error_resolutions (repo_id, end_seq DESC);

-- ============================================================
-- L0: SCOPED HOT CACHE (0 Hops — Linked & Invalidatable)
-- ============================================================

CREATE TABLE IF NOT EXISTS hot_cache (
  cache_key          TEXT PRIMARY KEY,
  scope_type         TEXT NOT NULL,
  scope_id           TEXT NOT NULL,
  label              TEXT NOT NULL,
  value              TEXT NOT NULL,
  source_seqs_json   TEXT NOT NULL,
  watched_files_json TEXT NOT NULL DEFAULT '[]',
  status             TEXT NOT NULL DEFAULT 'active',
  access_count       INTEGER NOT NULL DEFAULT 0,
  updated_at         TEXT NOT NULL,
  expires_at         TEXT
);

CREATE INDEX IF NOT EXISTS idx_hot_cache_scope ON hot_cache (scope_type, scope_id, status, access_count DESC);

-- ============================================================
-- HARVESTER CHECKPOINTS (Crash-Safe Log Tailing)
-- ============================================================

CREATE TABLE IF NOT EXISTS harvester_checkpoints (
  source_key    TEXT PRIMARY KEY,
  byte_offset   INTEGER NOT NULL DEFAULT 0,
  last_mtime_ms INTEGER NOT NULL DEFAULT 0,
  updated_at    TEXT NOT NULL
);

-- ============================================================
-- PART 2A: VECTOR INDEXES (Hybrid Semantic + Keyword Recall)
-- ============================================================

CREATE TABLE IF NOT EXISTS events_vec (
  seq         INTEGER PRIMARY KEY REFERENCES events(seq) ON DELETE CASCADE,
  model       TEXT NOT NULL,
  dim         INTEGER NOT NULL,
  vector_blob BLOB NOT NULL,
  updated_at  TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS episodes_vec (
  episode_id  INTEGER PRIMARY KEY REFERENCES episode_summaries(episode_id) ON DELETE CASCADE,
  model       TEXT NOT NULL,
  dim         INTEGER NOT NULL,
  vector_blob BLOB NOT NULL,
  updated_at  TEXT NOT NULL
);

-- ============================================================
-- PART 2B: STRANGE LOOP — RETRIEVAL ALGORITHM MEMORY (L1.5)
-- ============================================================

CREATE TABLE IF NOT EXISTS retrieval_algorithms (
  algo_id             INTEGER PRIMARY KEY AUTOINCREMENT,
  slug                TEXT NOT NULL,
  version             INTEGER NOT NULL DEFAULT 1,
  parent_algo_id      INTEGER REFERENCES retrieval_algorithms(algo_id),
  scope_type          TEXT NOT NULL DEFAULT 'global',
  scope_id            TEXT NOT NULL DEFAULT 'global',
  title               TEXT NOT NULL,
  intent_description  TEXT NOT NULL,
  trigger_tags_json   TEXT NOT NULL DEFAULT '[]',
  params_schema_json  TEXT NOT NULL DEFAULT '{}',
  code                TEXT NOT NULL,
  author_agent_id     TEXT NOT NULL,
  origin_seqs_json    TEXT NOT NULL DEFAULT '[]',
  status              TEXT NOT NULL DEFAULT 'candidate',
  run_count           INTEGER NOT NULL DEFAULT 0,
  helped_count        INTEGER NOT NULL DEFAULT 0,
  missed_count        INTEGER NOT NULL DEFAULT 0,
  error_count         INTEGER NOT NULL DEFAULT 0,
  avg_duration_ms     REAL NOT NULL DEFAULT 0,
  avg_subcalls        REAL NOT NULL DEFAULT 0,
  avg_return_tokens   REAL NOT NULL DEFAULT 0,
  avg_cost_usd        REAL NOT NULL DEFAULT 0,
  created_at          TEXT NOT NULL,
  updated_at          TEXT NOT NULL,
  UNIQUE(slug, version)
);

CREATE INDEX IF NOT EXISTS idx_algos_slug_status
  ON retrieval_algorithms (slug, status, version DESC);
CREATE INDEX IF NOT EXISTS idx_algos_scope_status
  ON retrieval_algorithms (scope_type, scope_id, status, helped_count DESC);

CREATE VIRTUAL TABLE IF NOT EXISTS retrieval_algorithms_fts USING fts5(
  slug,
  title,
  intent_description,
  trigger_tags_json,
  content='retrieval_algorithms',
  content_rowid='algo_id',
  tokenize='porter unicode61'
);

CREATE TRIGGER IF NOT EXISTS retrieval_algorithms_ai AFTER INSERT ON retrieval_algorithms BEGIN
  INSERT INTO retrieval_algorithms_fts(rowid, slug, title, intent_description, trigger_tags_json)
  VALUES (new.algo_id, new.slug, new.title, new.intent_description, new.trigger_tags_json);
END;

CREATE TRIGGER IF NOT EXISTS retrieval_algorithms_au AFTER UPDATE ON retrieval_algorithms BEGIN
  INSERT INTO retrieval_algorithms_fts(retrieval_algorithms_fts, rowid, slug, title, intent_description, trigger_tags_json)
  VALUES ('delete', old.algo_id, old.slug, old.title, old.intent_description, old.trigger_tags_json);
  INSERT INTO retrieval_algorithms_fts(rowid, slug, title, intent_description, trigger_tags_json)
  VALUES (new.algo_id, new.slug, new.title, new.intent_description, new.trigger_tags_json);
END;

CREATE TRIGGER IF NOT EXISTS retrieval_algorithms_ad AFTER DELETE ON retrieval_algorithms BEGIN
  INSERT INTO retrieval_algorithms_fts(retrieval_algorithms_fts, rowid, slug, title, intent_description, trigger_tags_json)
  VALUES ('delete', old.algo_id, old.slug, old.title, old.intent_description, old.trigger_tags_json);
END;

CREATE TABLE IF NOT EXISTS retrieval_algorithms_vec (
  algo_id     INTEGER PRIMARY KEY REFERENCES retrieval_algorithms(algo_id) ON DELETE CASCADE,
  model       TEXT NOT NULL,
  dim         INTEGER NOT NULL,
  vector_blob BLOB NOT NULL,
  updated_at  TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS retrieval_algorithm_runs (
  run_id              INTEGER PRIMARY KEY AUTOINCREMENT,
  algo_id             INTEGER NOT NULL REFERENCES retrieval_algorithms(algo_id) ON DELETE CASCADE,
  caller_agent_id     TEXT NOT NULL,
  repo_id             TEXT,
  params_json         TEXT NOT NULL DEFAULT '{}',
  watermark_seq       INTEGER NOT NULL,
  status              TEXT NOT NULL,
  error_message       TEXT,
  duration_ms         INTEGER NOT NULL,
  subcall_count       INTEGER NOT NULL DEFAULT 0,
  off_context_tokens  INTEGER NOT NULL DEFAULT 0,
  return_tokens       INTEGER NOT NULL DEFAULT 0,
  estimated_cost_usd  REAL NOT NULL DEFAULT 0,
  result_preview      TEXT,
  feedback            TEXT,
  feedback_note       TEXT,
  ts                  TEXT NOT NULL
);

CREATE INDEX IF NOT EXISTS idx_algo_runs_algo ON retrieval_algorithm_runs (algo_id, ts DESC);
CREATE INDEX IF NOT EXISTS idx_algo_runs_fb   ON retrieval_algorithm_runs (feedback, ts DESC);
`;

export function toSafeFts5Query(raw: string): string {
  const trimmed = raw.trim();
  if (!trimmed) return "";

  // Extract quoted phrases and standalone words
  const parts: string[] = [];
  const regex = /"([^"]+)"|(\S+)/g;
  let match: RegExpExecArray | null;
  while ((match = regex.exec(trimmed)) !== null) {
    const quoted = match[1];
    const word = match[2];
    if (quoted !== undefined) {
      const cleaned = quoted.replace(/"/g, " ").trim();
      if (cleaned) parts.push(`"${cleaned}"`);
    } else if (word !== undefined) {
      if (word === "OR" || word === "AND" || word === "NOT") {
        // Keep boolean operators only if between terms
        if (parts.length > 0) parts.push(word);
        continue;
      }
      // Escape punctuation-bearing tokens (paths like src/auth/token.ts, hyphens, colons)
      if (/^[A-Za-z0-9_]+\*?$/.test(word)) {
        parts.push(word);
      } else {
        const cleaned = word.replace(/"/g, " ").trim();
        if (cleaned) parts.push(`"${cleaned}"`);
      }
    }
  }

  // Remove trailing boolean operator if any
  while (
    parts.length > 0 &&
    (parts[parts.length - 1] === "OR" ||
      parts[parts.length - 1] === "AND" ||
      parts[parts.length - 1] === "NOT")
  ) {
    parts.pop();
  }

  return parts.join(" ");
}

function estimateTokens(text: string): number {
  return Math.ceil(text.length / 4);
}

function safeParseJsonArray<T>(raw: unknown): T[] {
  if (typeof raw !== "string") return [];
  try {
    const parsed = JSON.parse(raw);
    return Array.isArray(parsed) ? (parsed as T[]) : [];
  } catch {
    return [];
  }
}

function safeParseJsonObject(raw: unknown): Record<string, unknown> {
  if (typeof raw !== "string") return {};
  try {
    const parsed = JSON.parse(raw);
    return parsed && typeof parsed === "object" && !Array.isArray(parsed)
      ? (parsed as Record<string, unknown>)
      : {};
  } catch {
    return {};
  }
}

interface RawEventRow {
  seq: number;
  external_event_id: string;
  ts: string;
  user_id: string;
  visibility: string;
  agent_id: string;
  session_id: string;
  repo_id: string | null;
  branch: string | null;
  cwd: string | null;
  event_type: string;
  trust_level: string;
  files_json: string;
  searchable_text: string;
  raw_json: string;
}

function mapEventRow(row: RawEventRow): CanonicalEvent {
  return {
    seq: Number(row.seq),
    external_event_id: row.external_event_id,
    ts: row.ts,
    user_id: row.user_id,
    visibility: row.visibility as Visibility,
    agent_id: row.agent_id,
    session_id: row.session_id,
    repo_id: row.repo_id ?? null,
    branch: row.branch ?? null,
    cwd: row.cwd ?? null,
    event_type: row.event_type as EventType,
    trust_level: row.trust_level as TrustLevel,
    files_touched: safeParseJsonArray<string>(row.files_json),
    searchable_text: row.searchable_text,
    raw_payload: safeParseJsonObject(row.raw_json),
  };
}

export interface SqliteMemoryStoreOptions {
  dbPath: string;
  busyTimeoutMs?: number;
  sqliteVecPath?: string;
  onEventsAppended?: (events: CanonicalEvent[]) => void;
}

interface RawAlgorithmRow {
  algo_id: number;
  slug: string;
  version: number;
  parent_algo_id: number | null;
  scope_type: string;
  scope_id: string;
  title: string;
  intent_description: string;
  trigger_tags_json: string;
  params_schema_json: string;
  code: string;
  author_agent_id: string;
  origin_seqs_json: string;
  status: string;
  run_count: number;
  helped_count: number;
  missed_count: number;
  error_count: number;
  avg_duration_ms: number;
  avg_subcalls: number;
  avg_return_tokens: number;
  avg_cost_usd: number;
  created_at: string;
  updated_at: string;
}

function mapAlgorithmRow(r: RawAlgorithmRow): RetrievalAlgorithm {
  return {
    algo_id: Number(r.algo_id),
    slug: r.slug,
    version: Number(r.version),
    parent_algo_id: r.parent_algo_id === null ? null : Number(r.parent_algo_id),
    scope_type: r.scope_type as AlgorithmScopeType,
    scope_id: r.scope_id,
    title: r.title,
    intent_description: r.intent_description,
    trigger_tags: safeParseJsonArray<string>(r.trigger_tags_json),
    params_schema: safeParseJsonObject(r.params_schema_json),
    code: r.code,
    author_agent_id: r.author_agent_id,
    origin_seqs: safeParseJsonArray<number>(r.origin_seqs_json).map(Number),
    status: r.status as AlgorithmStatus,
    run_count: Number(r.run_count),
    helped_count: Number(r.helped_count),
    missed_count: Number(r.missed_count),
    error_count: Number(r.error_count),
    avg_duration_ms: Number(r.avg_duration_ms),
    avg_subcalls: Number(r.avg_subcalls),
    avg_return_tokens: Number(r.avg_return_tokens),
    avg_cost_usd: Number(r.avg_cost_usd),
    created_at: r.created_at,
    updated_at: r.updated_at,
  };
}

interface RawAlgorithmRunRow {
  run_id: number;
  algo_id: number;
  caller_agent_id: string;
  repo_id: string | null;
  params_json: string;
  watermark_seq: number;
  status: string;
  error_message: string | null;
  duration_ms: number;
  subcall_count: number;
  off_context_tokens: number;
  return_tokens: number;
  estimated_cost_usd: number;
  result_preview: string | null;
  feedback: string | null;
  feedback_note: string | null;
  ts: string;
}

function mapAlgorithmRunRow(r: RawAlgorithmRunRow): AlgorithmRunRecord {
  return {
    run_id: Number(r.run_id),
    algo_id: Number(r.algo_id),
    caller_agent_id: r.caller_agent_id,
    repo_id: r.repo_id ?? null,
    params: safeParseJsonObject(r.params_json),
    watermark_seq: Number(r.watermark_seq),
    status: r.status as "ok" | "error" | "timeout",
    error_message: r.error_message ?? null,
    duration_ms: Number(r.duration_ms),
    subcall_count: Number(r.subcall_count),
    off_context_tokens: Number(r.off_context_tokens),
    return_tokens: Number(r.return_tokens),
    estimated_cost_usd: Number(r.estimated_cost_usd),
    result_preview: r.result_preview ?? null,
    feedback: (r.feedback as AlgorithmFeedback | null) ?? null,
    feedback_note: r.feedback_note ?? null,
    ts: r.ts,
  };
}

function makeSnippet(text: string, maxLen = 220): string {
  const clean = text.replace(/\s+/g, " ").trim();
  return clean.length > maxLen ? `${clean.slice(0, maxLen - 1)}…` : clean;
}

export class SqliteMemoryStore implements MemoryStore {
  readonly dbPath: string;
  readonly sqliteVecLoaded: boolean;
  private readonly db: DatabaseSync;
  private readonly isMemoryDb: boolean;
  private readonly onEventsAppended?: (events: CanonicalEvent[]) => void;

  constructor(options: SqliteMemoryStoreOptions | string) {
    const opts = typeof options === "string" ? { dbPath: options } : options;
    this.dbPath = opts.dbPath;
    this.isMemoryDb = opts.dbPath === ":memory:";
    this.onEventsAppended = opts.onEventsAppended;

    if (!this.isMemoryDb) {
      mkdirSync(path.dirname(path.resolve(opts.dbPath)), { recursive: true });
    }

    const busyTimeout = opts.busyTimeoutMs ?? 5000;
    const vecExtPath = opts.sqliteVecPath ?? process.env.AGENT_MEMORY_SQLITE_VEC_PATH;
    this.db = new DatabaseSync(opts.dbPath, {
      timeout: busyTimeout,
      allowExtension: Boolean(vecExtPath),
    });

    let vecLoaded = false;
    if (vecExtPath) {
      try {
        this.db.loadExtension(vecExtPath);
        vecLoaded = true;
      } catch {
        vecLoaded = false;
      }
    }
    this.sqliteVecLoaded = vecLoaded;

    if (!this.isMemoryDb) {
      this.db.exec("PRAGMA journal_mode = WAL;");
    }
    this.db.exec("PRAGMA synchronous = NORMAL;");
    this.db.exec("PRAGMA foreign_keys = ON;");
    this.db.exec(`PRAGMA busy_timeout = ${Math.max(1000, Math.floor(busyTimeout))};`);
    this.db.exec(SQLITE_SCHEMA_SQL);
  }

  close(): void {
    this.db.close();
  }

  async getStats(): Promise<StoreStats> {
    const eventsRow = this.db
      .prepare("SELECT COUNT(*) as cnt, COALESCE(MAX(seq), 0) as latest FROM events")
      .get() as { cnt: number; latest: number };
    const sessionsRow = this.db
      .prepare("SELECT COUNT(*) as cnt FROM sessions")
      .get() as { cnt: number };
    const episodesRow = this.db
      .prepare("SELECT COUNT(*) as cnt FROM episode_summaries")
      .get() as { cnt: number };
    const fileHistRow = this.db
      .prepare("SELECT COUNT(*) as cnt FROM file_history_index")
      .get() as { cnt: number };
    const errRow = this.db
      .prepare("SELECT COUNT(*) as cnt FROM error_resolutions")
      .get() as { cnt: number };
    const activeL0Row = this.db
      .prepare("SELECT COUNT(*) as cnt FROM hot_cache WHERE status = 'active'")
      .get() as { cnt: number };
    const staleL0Row = this.db
      .prepare("SELECT COUNT(*) as cnt FROM hot_cache WHERE status = 'stale'")
      .get() as { cnt: number };
    const evVecRow = this.db
      .prepare("SELECT COUNT(*) as cnt FROM events_vec")
      .get() as { cnt: number };
    const epVecRow = this.db
      .prepare("SELECT COUNT(*) as cnt FROM episodes_vec")
      .get() as { cnt: number };
    const algoRow = this.db
      .prepare("SELECT COUNT(*) as cnt FROM retrieval_algorithms")
      .get() as { cnt: number };
    const promotedAlgoRow = this.db
      .prepare("SELECT COUNT(*) as cnt FROM retrieval_algorithms WHERE status = 'promoted'")
      .get() as { cnt: number };

    return {
      totalEvents: Number(eventsRow.cnt),
      totalSessions: Number(sessionsRow.cnt),
      totalEpisodes: Number(episodesRow.cnt),
      totalFileHistory: Number(fileHistRow.cnt),
      totalErrorResolutions: Number(errRow.cnt),
      activeHotCache: Number(activeL0Row.cnt),
      staleHotCache: Number(staleL0Row.cnt),
      latestSeq: Number(eventsRow.latest),
      totalEventVectors: Number(evVecRow.cnt),
      totalEpisodeVectors: Number(epVecRow.cnt),
      totalAlgorithms: Number(algoRow.cnt),
      promotedAlgorithms: Number(promotedAlgoRow.cnt),
    };
  }

  async appendEvents(events: CanonicalEvent[]): Promise<{ insertedSeqs: number[] }> {
    if (events.length === 0) return { insertedSeqs: [] };

    const insertEvent = this.db.prepare(`
      INSERT OR IGNORE INTO events (
        external_event_id, ts, user_id, visibility, agent_id, session_id,
        repo_id, branch, cwd, event_type, trust_level,
        files_json, searchable_text, raw_json
      ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
    `);

    const upsertSession = this.db.prepare(`
      INSERT INTO sessions (session_id, agent_id, user_id, repo_id, branch, cwd, started_at, ended_at, turn_count)
      VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)
      ON CONFLICT(session_id) DO UPDATE SET
        repo_id = COALESCE(excluded.repo_id, sessions.repo_id),
        branch = COALESCE(excluded.branch, sessions.branch),
        cwd = COALESCE(excluded.cwd, sessions.cwd),
        ended_at = CASE
          WHEN sessions.ended_at IS NULL OR excluded.ended_at > sessions.ended_at THEN excluded.ended_at
          ELSE sessions.ended_at
        END,
        turn_count = sessions.turn_count + excluded.turn_count
    `);

    const insertedSeqs: number[] = [];
    const appendedEvents: CanonicalEvent[] = [];

    this.db.exec("BEGIN IMMEDIATE");
    try {
      for (const rawEvent of events) {
        // Defense-in-depth: ALWAYS scrub secrets before writing to L2 / FTS5
        const safe = redactEvent(rawEvent);
        const ts = safe.ts || new Date().toISOString();
        const filesJson = JSON.stringify(safe.files_touched ?? []);
        const rawJson = JSON.stringify(safe.raw_payload ?? {});

        const result = insertEvent.run(
          safe.external_event_id,
          ts,
          safe.user_id || "local",
          safe.visibility || "private",
          safe.agent_id,
          safe.session_id,
          safe.repo_id ?? null,
          safe.branch ?? null,
          safe.cwd ?? null,
          safe.event_type,
          safe.trust_level || "agent",
          filesJson,
          safe.searchable_text ?? "",
          rawJson
        );

        if (Number(result.changes) > 0) {
          const seq = Number(result.lastInsertRowid);
          insertedSeqs.push(seq);
          const turnInc = safe.event_type === "user_msg" ? 1 : 0;
          upsertSession.run(
            safe.session_id,
            safe.agent_id,
            safe.user_id || "local",
            safe.repo_id ?? null,
            safe.branch ?? null,
            safe.cwd ?? null,
            ts,
            ts,
            turnInc
          );
          appendedEvents.push({ ...safe, seq, ts });
        }
      }
      this.db.exec("COMMIT");
    } catch (err) {
      this.db.exec("ROLLBACK");
      throw err;
    }

    if (appendedEvents.length > 0 && this.onEventsAppended) {
      try {
        this.onEventsAppended(appendedEvents);
      } catch {
        // Mirror hooks must never fail primary L2 ingestion
      }
    }

    return { insertedSeqs };
  }

  async readRange(params: ReadRangeParams): Promise<CanonicalEvent[]> {
    const limit = Math.max(1, Math.min(params.limit ?? 200, 1000));
    const effectiveToSeq =
      params.maxSeq !== undefined ? Math.min(params.toSeq, params.maxSeq) : params.toSeq;
    if (effectiveToSeq < params.fromSeq) return [];

    const where: string[] = ["seq >= ? AND seq <= ?"];
    const args: SQLInputValue[] = [params.fromSeq, effectiveToSeq];

    if (params.sessionId) {
      where.push("session_id = ?");
      args.push(params.sessionId);
    }

    args.push(limit);
    const rows = this.db
      .prepare(
        `SELECT * FROM events WHERE ${where.join(" AND ")} ORDER BY seq ASC LIMIT ?`
      )
      .all(...args) as unknown as RawEventRow[];

    return rows.map(mapEventRow);
  }

  async getEventsAfter(afterSeq: number, limit = 500): Promise<CanonicalEvent[]> {
    const rows = this.db
      .prepare("SELECT * FROM events WHERE seq > ? ORDER BY seq ASC LIMIT ?")
      .all(afterSeq, limit) as unknown as RawEventRow[];
    return rows.map(mapEventRow);
  }

  async getSessionEvents(sessionId: string, afterSeq = 0): Promise<CanonicalEvent[]> {
    const rows = this.db
      .prepare("SELECT * FROM events WHERE session_id = ? AND seq > ? ORDER BY seq ASC")
      .all(sessionId, afterSeq) as unknown as RawEventRow[];
    return rows.map(mapEventRow);
  }

  async queryReadOnlySql(
    sql: string,
    params?: ReadOnlySqlParams
  ): Promise<SqlQueryResult> {
    const validatedSql = validateReadOnlySql(sql);
    const cleanSql =
      params?.maxSeq !== undefined
        ? applyWatermarkClamping(validatedSql, params.maxSeq, "main")
        : validatedSql;
    const maxRows = Math.max(1, Math.min(params?.maxRows ?? 100, 2000));
    const maxBytes = Math.max(1024, Math.min(params?.maxBytes ?? 32 * 1024, 4 * 1024 * 1024));
    const timeoutMs = Math.max(250, Math.min(params?.timeoutMs ?? 3000, 10000));

    let roDb: DatabaseSync | null = null;
    let usingPrimary = false;
    try {
      const targetDb = this.isMemoryDb
        ? ((usingPrimary = true), this.db)
        : (roDb = new DatabaseSync(this.dbPath, {
            readOnly: true,
            timeout: timeoutMs,
          }));

      targetDb.exec("PRAGMA query_only = ON;");

      const stmt = targetDb.prepare(cleanSql);
      const columnMeta = stmt.columns();
      const columns = columnMeta.map((c) => c.name);

      // Fetch at most maxRows + 1 to detect truncation accurately
      const rawRows: unknown[][] = [];
      const iter = stmt.iterate();
      for (const rowObj of iter) {
        const record = rowObj as Record<string, unknown>;
        const arr = columns.map((col) => record[col]);
        rawRows.push(arr);
        if (rawRows.length > maxRows) break;
      }

      return enforceSqlResultBudget(columns, rawRows, maxRows, maxBytes);
    } finally {
      if (roDb) {
        roDb.close();
      } else if (usingPrimary) {
        try {
          this.db.exec("PRAGMA query_only = OFF;");
        } catch {
          // ignore
        }
      }
    }
  }

  // ============================================================
  // L0: Scoped Hot Cache
  // ============================================================

  async getHotCache(params: GetHotCacheParams): Promise<HotCacheEntry[]> {
    const nowIso = new Date().toISOString();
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

    const scopeClauses = scopes
      .map(() => "(scope_type = ? AND scope_id = ?)")
      .join(" OR ");
    const args: SQLInputValue[] = [];
    for (const s of scopes) {
      args.push(s.type, s.id);
    }

    const statusClause = params.includeStale
      ? "status IN ('active', 'stale')"
      : "status = 'active'";

    args.push(nowIso);

    const rows = this.db
      .prepare(
        `SELECT * FROM hot_cache
         WHERE (${scopeClauses})
           AND ${statusClause}
           AND (expires_at IS NULL OR expires_at > ?)
         ORDER BY
           CASE scope_type WHEN 'global' THEN 1 WHEN 'repo' THEN 2 ELSE 3 END ASC,
           access_count DESC,
           updated_at DESC`
      )
      .all(...args) as Array<{
      cache_key: string;
      scope_type: string;
      scope_id: string;
      label: string;
      value: string;
      source_seqs_json: string;
      watched_files_json: string;
      status: string;
      access_count: number;
      updated_at: string;
      expires_at: string | null;
    }>;

    const selected: HotCacheEntry[] = [];
    let usedTokens = 0;

    for (const row of rows) {
      const entry: HotCacheEntry = {
        cache_key: row.cache_key,
        scope_type: row.scope_type as ScopeType,
        scope_id: row.scope_id,
        label: row.label,
        value: row.value,
        source_seqs: safeParseJsonArray<number>(row.source_seqs_json),
        watched_files: safeParseJsonArray<string>(row.watched_files_json),
        status: row.status as HotCacheStatus,
        access_count: Number(row.access_count),
        updated_at: row.updated_at,
        expires_at: row.expires_at ?? null,
      };

      const entryTokens = estimateTokens(`${entry.label}: ${entry.value} [${entry.source_seqs.join(",")}]`);
      if (selected.length > 0 && usedTokens + entryTokens > maxTokens) {
        continue;
      }
      selected.push(entry);
      usedTokens += entryTokens;
    }

    // Increment access_count for returned entries so hot entries stay warm
    if (selected.length > 0) {
      const bump = this.db.prepare(
        "UPDATE hot_cache SET access_count = access_count + 1 WHERE cache_key = ?"
      );
      for (const entry of selected) {
        bump.run(entry.cache_key);
        entry.access_count += 1;
      }
    }

    return selected;
  }

  async upsertHotCache(entry: HotCacheUpsert): Promise<void> {
    const nowIso = new Date().toISOString();
    this.db
      .prepare(
        `INSERT INTO hot_cache (
          cache_key, scope_type, scope_id, label, value,
          source_seqs_json, watched_files_json, status, access_count, updated_at, expires_at
        ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, 0, ?, ?)
        ON CONFLICT(cache_key) DO UPDATE SET
          scope_type = excluded.scope_type,
          scope_id = excluded.scope_id,
          label = excluded.label,
          value = excluded.value,
          source_seqs_json = excluded.source_seqs_json,
          watched_files_json = excluded.watched_files_json,
          status = excluded.status,
          updated_at = excluded.updated_at,
          expires_at = excluded.expires_at`
      )
      .run(
        entry.cache_key,
        entry.scope_type,
        entry.scope_id,
        entry.label,
        entry.value,
        JSON.stringify(entry.source_seqs),
        JSON.stringify(entry.watched_files ?? []),
        entry.status ?? "active",
        nowIso,
        entry.expires_at ?? null
      );
  }

  async invalidateHotCache(reason: InvalidateHotCacheReason): Promise<number> {
    const targetStatus = reason.markStatus ?? "stale";
    const nowIso = new Date().toISOString();
    let count = 0;

    if (reason.cacheKey) {
      const res = this.db
        .prepare(
          "UPDATE hot_cache SET status = ?, updated_at = ? WHERE cache_key = ? AND status = 'active'"
        )
        .run(targetStatus, nowIso, reason.cacheKey);
      count += Number(res.changes);
    }

    if (reason.touchedFiles && reason.touchedFiles.length > 0) {
      const normalizedTouched = new Set(
        reason.touchedFiles.map((f) => f.replace(/\\/g, "/").replace(/^\.\//, ""))
      );

      // Select active entries that watch files and match repo scope (or global)
      const candidates = this.db
        .prepare(
          `SELECT cache_key, scope_type, scope_id, watched_files_json
           FROM hot_cache
           WHERE status = 'active' AND watched_files_json != '[]'`
        )
        .all() as Array<{
        cache_key: string;
        scope_type: string;
        scope_id: string;
        watched_files_json: string;
      }>;

      const markStmt = this.db.prepare(
        "UPDATE hot_cache SET status = ?, updated_at = ? WHERE cache_key = ?"
      );

      for (const row of candidates) {
        // Scope check: only invalidate matching repo/branch or global
        if (reason.repoId) {
          const matchesScope =
            row.scope_type === "global" ||
            (row.scope_type === "repo" && row.scope_id === reason.repoId) ||
            (row.scope_type === "branch" &&
              row.scope_id.startsWith(`${reason.repoId}::`));
          if (!matchesScope) continue;
        }

        const watched = safeParseJsonArray<string>(row.watched_files_json).map((w) =>
          w.replace(/\\/g, "/").replace(/^\.\//, "")
        );
        const hit = watched.some(
          (w) =>
            normalizedTouched.has(w) ||
            Array.from(normalizedTouched).some(
              (t) => t.endsWith(`/${w}`) || w.endsWith(`/${t}`)
            )
        );
        if (hit) {
          const res = markStmt.run(targetStatus, nowIso, row.cache_key);
          count += Number(res.changes);
        }
      }
    }

    return count;
  }

  async evictColdHotCache(
    scopeType: ScopeType,
    scopeId: string,
    keepTopK: number
  ): Promise<number> {
    const nowIso = new Date().toISOString();
    const rows = this.db
      .prepare(
        `SELECT cache_key FROM hot_cache
         WHERE scope_type = ? AND scope_id = ? AND status = 'active'
           AND (expires_at IS NULL OR expires_at > ?)
         ORDER BY access_count DESC, updated_at DESC`
      )
      .all(scopeType, scopeId, nowIso) as Array<{ cache_key: string }>;

    if (rows.length <= keepTopK) return 0;

    const toEvict = rows.slice(keepTopK);
    const stmt = this.db.prepare(
      "UPDATE hot_cache SET status = 'invalidated', updated_at = ? WHERE cache_key = ?"
    );
    let evicted = 0;
    for (const r of toEvict) {
      const res = stmt.run(nowIso, r.cache_key);
      evicted += Number(res.changes);
    }
    return evicted;
  }

  // ============================================================
  // L1: High-Scent Derived Indexes
  // ============================================================

  async getIndex(params: GetIndexParams): Promise<IndexResult> {
    const limit = Math.max(1, Math.min(params.limit ?? 20, 100));

    // Episodes
    const epWhere: string[] = [];
    const epArgs: SQLInputValue[] = [];
    if (!params.allRepos && params.repoId) {
      epWhere.push("(repo_id = ? OR repo_id IS NULL)");
      epArgs.push(params.repoId);
    }
    if (params.agentId) {
      epWhere.push("agent_id = ?");
      epArgs.push(params.agentId);
    }
    if (params.since) {
      epWhere.push("created_at >= ?");
      epArgs.push(params.since);
    }
    if (params.filePath) {
      epWhere.push("files_json LIKE ?");
      epArgs.push(`%${params.filePath}%`);
    }
    const epSql = `SELECT * FROM episode_summaries ${
      epWhere.length ? `WHERE ${epWhere.join(" AND ")}` : ""
    } ORDER BY end_seq DESC LIMIT ?`;
    epArgs.push(limit);

    const epRows = this.db.prepare(epSql).all(...epArgs) as Array<{
      episode_id: number;
      repo_id: string | null;
      branch: string | null;
      agent_id: string;
      session_id: string;
      start_seq: number;
      end_seq: number;
      title: string;
      summary: string;
      files_json: string;
      created_at: string;
    }>;

    const episodes: EpisodeSummary[] = epRows.map((r) => ({
      episode_id: Number(r.episode_id),
      repo_id: r.repo_id ?? null,
      branch: r.branch ?? null,
      agent_id: r.agent_id,
      session_id: r.session_id,
      start_seq: Number(r.start_seq),
      end_seq: Number(r.end_seq),
      title: r.title,
      summary: r.summary,
      files: safeParseJsonArray<string>(r.files_json),
      created_at: r.created_at,
    }));

    // File History
    const fhWhere: string[] = [];
    const fhArgs: SQLInputValue[] = [];
    if (!params.allRepos && params.repoId) {
      fhWhere.push("repo_id = ?");
      fhArgs.push(params.repoId);
    }
    if (params.filePath) {
      const normalizedPath = params.filePath.replace(/\\/g, "/").replace(/^\.\//, "");
      fhWhere.push("(file_path = ? OR file_path LIKE ?)");
      fhArgs.push(normalizedPath, `%${normalizedPath}`);
    }
    if (params.agentId) {
      fhWhere.push("agent_id = ?");
      fhArgs.push(params.agentId);
    }
    if (params.since) {
      fhWhere.push("ts >= ?");
      fhArgs.push(params.since);
    }
    const fhSql = `SELECT * FROM file_history_index ${
      fhWhere.length ? `WHERE ${fhWhere.join(" AND ")}` : ""
    } ORDER BY end_seq DESC LIMIT ?`;
    fhArgs.push(limit);

    const fhRows = this.db.prepare(fhSql).all(...fhArgs) as Array<{
      id: number;
      repo_id: string;
      file_path: string;
      agent_id: string;
      episode_id: number | null;
      start_seq: number;
      end_seq: number;
      action_note: string;
      ts: string;
    }>;

    const fileHistory: FileHistoryEntry[] = fhRows.map((r) => ({
      id: Number(r.id),
      repo_id: r.repo_id,
      file_path: r.file_path,
      agent_id: r.agent_id,
      episode_id: r.episode_id === null ? null : Number(r.episode_id),
      start_seq: Number(r.start_seq),
      end_seq: Number(r.end_seq),
      action_note: r.action_note,
      ts: r.ts,
    }));

    // Error Resolutions
    const erWhere: string[] = [];
    const erArgs: SQLInputValue[] = [];
    if (!params.allRepos && params.repoId) {
      erWhere.push("(repo_id = ? OR repo_id IS NULL)");
      erArgs.push(params.repoId);
    }
    if (params.agentId) {
      erWhere.push("agent_id = ?");
      erArgs.push(params.agentId);
    }
    if (params.since) {
      erWhere.push("ts >= ?");
      erArgs.push(params.since);
    }
    const erSql = `SELECT * FROM error_resolutions ${
      erWhere.length ? `WHERE ${erWhere.join(" AND ")}` : ""
    } ORDER BY end_seq DESC LIMIT ?`;
    erArgs.push(limit);

    const erRows = this.db.prepare(erSql).all(...erArgs) as Array<{
      id: number;
      repo_id: string | null;
      agent_id: string;
      error_signature: string;
      fix_summary: string;
      start_seq: number;
      end_seq: number;
      ts: string;
    }>;

    const errorResolutions: ErrorResolution[] = erRows.map((r) => ({
      id: Number(r.id),
      repo_id: r.repo_id ?? null,
      agent_id: r.agent_id,
      error_signature: r.error_signature,
      fix_summary: r.fix_summary,
      start_seq: Number(r.start_seq),
      end_seq: Number(r.end_seq),
      ts: r.ts,
    }));

    return { episodes, fileHistory, errorResolutions };
  }

  async insertEpisodeSummary(episode: Omit<EpisodeSummary, "episode_id">): Promise<number> {
    const res = this.db
      .prepare(
        `INSERT INTO episode_summaries (
          repo_id, branch, agent_id, session_id, start_seq, end_seq,
          title, summary, files_json, created_at
        ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)`
      )
      .run(
        episode.repo_id ?? null,
        episode.branch ?? null,
        episode.agent_id,
        episode.session_id,
        episode.start_seq,
        episode.end_seq,
        episode.title,
        episode.summary,
        JSON.stringify(episode.files ?? []),
        episode.created_at
      );
    return Number(res.lastInsertRowid);
  }

  async insertFileHistory(entries: Omit<FileHistoryEntry, "id">[]): Promise<void> {
    if (entries.length === 0) return;
    const stmt = this.db.prepare(
      `INSERT INTO file_history_index (
        repo_id, file_path, agent_id, episode_id, start_seq, end_seq, action_note, ts
      ) VALUES (?, ?, ?, ?, ?, ?, ?, ?)`
    );
    this.db.exec("BEGIN IMMEDIATE");
    try {
      for (const e of entries) {
        stmt.run(
          e.repo_id,
          e.file_path,
          e.agent_id,
          e.episode_id ?? null,
          e.start_seq,
          e.end_seq,
          e.action_note,
          e.ts
        );
      }
      this.db.exec("COMMIT");
    } catch (err) {
      this.db.exec("ROLLBACK");
      throw err;
    }
  }

  async insertErrorResolution(entry: Omit<ErrorResolution, "id">): Promise<number> {
    const res = this.db
      .prepare(
        `INSERT INTO error_resolutions (
          repo_id, agent_id, error_signature, fix_summary, start_seq, end_seq, ts
        ) VALUES (?, ?, ?, ?, ?, ?, ?)`
      )
      .run(
        entry.repo_id ?? null,
        entry.agent_id,
        entry.error_signature,
        entry.fix_summary,
        entry.start_seq,
        entry.end_seq,
        entry.ts
      );
    return Number(res.lastInsertRowid);
  }

  async clearL1Indexes(): Promise<void> {
    this.db.exec("BEGIN IMMEDIATE");
    try {
      this.db.exec("DELETE FROM file_history_index;");
      this.db.exec("DELETE FROM error_resolutions;");
      this.db.exec("DELETE FROM episode_summaries;");
      this.db.exec("INSERT INTO episodes_fts(episodes_fts) VALUES('rebuild');");
      this.db.exec("COMMIT");
    } catch (err) {
      this.db.exec("ROLLBACK");
      throw err;
    }
  }

  async getLatestEpisodeEndSeq(sessionId?: string): Promise<number> {
    const row = sessionId
      ? (this.db
          .prepare(
            "SELECT COALESCE(MAX(end_seq), 0) as max_seq FROM episode_summaries WHERE session_id = ?"
          )
          .get(sessionId) as { max_seq: number })
      : (this.db
          .prepare("SELECT COALESCE(MAX(end_seq), 0) as max_seq FROM episode_summaries")
          .get() as { max_seq: number });
    return Number(row.max_seq);
  }

  async getLatestBranchEpisode(
    repoId: string,
    branch?: string | null
  ): Promise<EpisodeSummary | null> {
    const row = branch
      ? (this.db
          .prepare(
            `SELECT * FROM episode_summaries
             WHERE repo_id = ? AND branch = ?
             ORDER BY end_seq DESC LIMIT 1`
          )
          .get(repoId, branch) as
          | {
              episode_id: number;
              repo_id: string | null;
              branch: string | null;
              agent_id: string;
              session_id: string;
              start_seq: number;
              end_seq: number;
              title: string;
              summary: string;
              files_json: string;
              created_at: string;
            }
          | undefined)
      : (this.db
          .prepare(
            `SELECT * FROM episode_summaries
             WHERE repo_id = ?
             ORDER BY end_seq DESC LIMIT 1`
          )
          .get(repoId) as
          | {
              episode_id: number;
              repo_id: string | null;
              branch: string | null;
              agent_id: string;
              session_id: string;
              start_seq: number;
              end_seq: number;
              title: string;
              summary: string;
              files_json: string;
              created_at: string;
            }
          | undefined);

    if (!row) return null;
    return {
      episode_id: Number(row.episode_id),
      repo_id: row.repo_id ?? null,
      branch: row.branch ?? null,
      agent_id: row.agent_id,
      session_id: row.session_id,
      start_seq: Number(row.start_seq),
      end_seq: Number(row.end_seq),
      title: row.title,
      summary: row.summary,
      files: safeParseJsonArray<string>(row.files_json),
      created_at: row.created_at,
    };
  }

  // ============================================================
  // L1 / L2 Full-Text Search (BM25)
  // ============================================================

  async search(params: SearchParams): Promise<SearchHit[]> {
    const limit = Math.max(1, Math.min(params.limit ?? 20, 100));
    const ftsQuery = toSafeFts5Query(params.query);
    if (!ftsQuery) return [];

    const where: string[] = ["events_fts MATCH ?"];
    const args: SQLInputValue[] = [ftsQuery];

    // Default read scoping: current repo + global (repo_id IS NULL)
    if (!params.allRepos && params.repoId) {
      where.push("(e.repo_id = ? OR e.repo_id IS NULL)");
      args.push(params.repoId);
    }

    if (params.agentId) {
      where.push("e.agent_id = ?");
      args.push(params.agentId);
    }

    if (params.eventTypes && params.eventTypes.length > 0) {
      const placeholders = params.eventTypes.map(() => "?").join(", ");
      where.push(`e.event_type IN (${placeholders})`);
      args.push(...params.eventTypes);
    }

    if (params.maxSeq !== undefined) {
      where.push("e.seq <= ?");
      args.push(params.maxSeq);
    }

    args.push(limit);

    const sql = `
      SELECT
        e.seq,
        e.ts,
        e.agent_id,
        e.session_id,
        e.repo_id,
        e.branch,
        e.event_type,
        e.trust_level,
        e.files_json,
        snippet(events_fts, 0, '[', ']', '...', 18) as snippet,
        bm25(events_fts) as score
      FROM events_fts
      JOIN events e ON e.seq = events_fts.rowid
      WHERE ${where.join(" AND ")}
      ORDER BY score ASC, e.seq DESC
      LIMIT ?
    `;

    let rows: Array<{
      seq: number;
      ts: string;
      agent_id: string;
      session_id: string;
      repo_id: string | null;
      branch: string | null;
      event_type: string;
      trust_level: string;
      files_json: string;
      snippet: string;
      score: number;
    }>;

    try {
      rows = this.db.prepare(sql).all(...args) as typeof rows;
    } catch {
      // Fallback: quote the entire raw query as a single literal phrase
      const fallbackArgs = [...args];
      fallbackArgs[0] = `"${params.query.replace(/"/g, " ").trim()}"`;
      try {
        rows = this.db.prepare(sql).all(...fallbackArgs) as typeof rows;
      } catch {
        return [];
      }
    }

    return rows.map((r) => ({
      seq: Number(r.seq),
      ts: r.ts,
      agent_id: r.agent_id,
      session_id: r.session_id,
      repo_id: r.repo_id ?? null,
      branch: r.branch ?? null,
      event_type: r.event_type as EventType,
      trust_level: r.trust_level as TrustLevel,
      files_touched: safeParseJsonArray<string>(r.files_json),
      snippet: r.snippet,
      score: Number(r.score),
    }));
  }

  async searchEpisodes(params: SearchParams): Promise<EpisodeSearchHit[]> {
    const limit = Math.max(1, Math.min(params.limit ?? 20, 100));
    const ftsQuery = toSafeFts5Query(params.query);
    if (!ftsQuery) return [];

    const where: string[] = ["episodes_fts MATCH ?"];
    const args: SQLInputValue[] = [ftsQuery];

    if (!params.allRepos && params.repoId) {
      where.push("(ep.repo_id = ? OR ep.repo_id IS NULL)");
      args.push(params.repoId);
    }
    if (params.agentId) {
      where.push("ep.agent_id = ?");
      args.push(params.agentId);
    }
    if (params.maxSeq !== undefined) {
      where.push("ep.end_seq <= ?");
      args.push(params.maxSeq);
    }
    args.push(limit);

    const sql = `
      SELECT
        ep.episode_id,
        ep.repo_id,
        ep.branch,
        ep.agent_id,
        ep.session_id,
        ep.start_seq,
        ep.end_seq,
        ep.title,
        ep.summary,
        ep.files_json,
        ep.created_at,
        snippet(episodes_fts, 1, '[', ']', '...', 18) as snippet,
        bm25(episodes_fts) as score
      FROM episodes_fts
      JOIN episode_summaries ep ON ep.episode_id = episodes_fts.rowid
      WHERE ${where.join(" AND ")}
      ORDER BY score ASC, ep.end_seq DESC
      LIMIT ?
    `;

    let rows: Array<{
      episode_id: number;
      repo_id: string | null;
      branch: string | null;
      agent_id: string;
      session_id: string;
      start_seq: number;
      end_seq: number;
      title: string;
      summary: string;
      files_json: string;
      created_at: string;
      snippet: string;
      score: number;
    }>;

    try {
      rows = this.db.prepare(sql).all(...args) as typeof rows;
    } catch {
      const fallbackArgs = [...args];
      fallbackArgs[0] = `"${params.query.replace(/"/g, " ").trim()}"`;
      try {
        rows = this.db.prepare(sql).all(...fallbackArgs) as typeof rows;
      } catch {
        return [];
      }
    }

    return rows.map((r) => ({
      episode_id: Number(r.episode_id),
      repo_id: r.repo_id ?? null,
      branch: r.branch ?? null,
      agent_id: r.agent_id,
      session_id: r.session_id,
      start_seq: Number(r.start_seq),
      end_seq: Number(r.end_seq),
      title: r.title,
      summary: r.summary,
      files: safeParseJsonArray<string>(r.files_json),
      created_at: r.created_at,
      snippet: r.snippet,
      score: Number(r.score),
    }));
  }

  // ============================================================
  // Part 2 Pillar 1: Vector Storage & Semantic Search
  // ============================================================

  async upsertEventVectors(
    entries: Array<{ seq: number; model: string; vector: Float32Array }>
  ): Promise<void> {
    if (entries.length === 0) return;
    const nowIso = new Date().toISOString();
    const stmt = this.db.prepare(`
      INSERT INTO events_vec (seq, model, dim, vector_blob, updated_at)
      VALUES (?, ?, ?, ?, ?)
      ON CONFLICT(seq) DO UPDATE SET
        model = excluded.model,
        dim = excluded.dim,
        vector_blob = excluded.vector_blob,
        updated_at = excluded.updated_at
    `);

    this.db.exec("BEGIN IMMEDIATE");
    try {
      for (const e of entries) {
        const norm = normalizeVector(e.vector);
        stmt.run(e.seq, e.model, norm.length, float32ToBuffer(norm), nowIso);
      }
      this.db.exec("COMMIT");
    } catch (err) {
      this.db.exec("ROLLBACK");
      throw err;
    }
  }

  async upsertEpisodeVectors(
    entries: Array<{ episodeId: number; model: string; vector: Float32Array }>
  ): Promise<void> {
    if (entries.length === 0) return;
    const nowIso = new Date().toISOString();
    const stmt = this.db.prepare(`
      INSERT INTO episodes_vec (episode_id, model, dim, vector_blob, updated_at)
      VALUES (?, ?, ?, ?, ?)
      ON CONFLICT(episode_id) DO UPDATE SET
        model = excluded.model,
        dim = excluded.dim,
        vector_blob = excluded.vector_blob,
        updated_at = excluded.updated_at
    `);

    this.db.exec("BEGIN IMMEDIATE");
    try {
      for (const e of entries) {
        const norm = normalizeVector(e.vector);
        stmt.run(e.episodeId, e.model, norm.length, float32ToBuffer(norm), nowIso);
      }
      this.db.exec("COMMIT");
    } catch (err) {
      this.db.exec("ROLLBACK");
      throw err;
    }
  }

  async upsertAlgorithmVector(entry: {
    algoId: number;
    model: string;
    vector: Float32Array;
  }): Promise<void> {
    const nowIso = new Date().toISOString();
    const norm = normalizeVector(entry.vector);
    this.db
      .prepare(`
        INSERT INTO retrieval_algorithms_vec (algo_id, model, dim, vector_blob, updated_at)
        VALUES (?, ?, ?, ?, ?)
        ON CONFLICT(algo_id) DO UPDATE SET
          model = excluded.model,
          dim = excluded.dim,
          vector_blob = excluded.vector_blob,
          updated_at = excluded.updated_at
      `)
      .run(entry.algoId, entry.model, norm.length, float32ToBuffer(norm), nowIso);
  }

  async vectorSearchEvents(params: VectorSearchParams): Promise<VectorSearchHit[]> {
    const limit = Math.max(1, Math.min(params.limit ?? 20, 200));
    const queryVec = normalizeVector(params.queryVector);
    if (queryVec.length === 0) return [];

    const where: string[] = ["v.dim = ?"];
    const args: SQLInputValue[] = [queryVec.length];

    if (params.model) {
      where.push("v.model = ?");
      args.push(params.model);
    }
    if (!params.allRepos && params.repoId) {
      where.push("(e.repo_id = ? OR e.repo_id IS NULL)");
      args.push(params.repoId);
    }
    if (params.agentId) {
      where.push("e.agent_id = ?");
      args.push(params.agentId);
    }
    if (params.eventTypes && params.eventTypes.length > 0) {
      const ph = params.eventTypes.map(() => "?").join(", ");
      where.push(`e.event_type IN (${ph})`);
      args.push(...params.eventTypes);
    }
    if (params.maxSeq !== undefined) {
      where.push("e.seq <= ?");
      args.push(params.maxSeq);
    }

    const sql = `
      SELECT
        e.seq, e.ts, e.agent_id, e.session_id, e.repo_id, e.branch,
        e.event_type, e.trust_level, e.files_json, e.searchable_text,
        v.vector_blob
      FROM events_vec v
      JOIN events e ON e.seq = v.seq
      WHERE ${where.join(" AND ")}
    `;

    const rows = this.db.prepare(sql).all(...args) as Array<{
      seq: number;
      ts: string;
      agent_id: string;
      session_id: string;
      repo_id: string | null;
      branch: string | null;
      event_type: string;
      trust_level: string;
      files_json: string;
      searchable_text: string;
      vector_blob: Uint8Array;
    }>;

    const nowMs = Date.now();
    const scored: VectorSearchHit[] = [];

    for (const r of rows) {
      const vec = bufferToFloat32(r.vector_blob);
      const cosine = cosineSimilarity(queryVec, vec);
      const score = recencyWeightedScore({
        cosineSim: cosine,
        tsIso: r.ts,
        recencyWeight: params.recencyWeight,
        halfLifeDays: params.halfLifeDays,
        nowMs,
      });
      scored.push({
        seq: Number(r.seq),
        ts: r.ts,
        agent_id: r.agent_id,
        session_id: r.session_id,
        repo_id: r.repo_id ?? null,
        branch: r.branch ?? null,
        event_type: r.event_type as EventType,
        trust_level: r.trust_level as TrustLevel,
        files_touched: safeParseJsonArray<string>(r.files_json),
        searchable_text: r.searchable_text,
        snippet: makeSnippet(r.searchable_text),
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

    const where: string[] = ["v.dim = ?"];
    const args: SQLInputValue[] = [queryVec.length];

    if (params.model) {
      where.push("v.model = ?");
      args.push(params.model);
    }
    if (!params.allRepos && params.repoId) {
      where.push("(ep.repo_id = ? OR ep.repo_id IS NULL)");
      args.push(params.repoId);
    }
    if (params.agentId) {
      where.push("ep.agent_id = ?");
      args.push(params.agentId);
    }
    if (params.maxSeq !== undefined) {
      where.push("ep.end_seq <= ?");
      args.push(params.maxSeq);
    }

    const sql = `
      SELECT
        ep.episode_id, ep.repo_id, ep.branch, ep.agent_id, ep.session_id,
        ep.start_seq, ep.end_seq, ep.title, ep.summary, ep.files_json, ep.created_at,
        v.vector_blob
      FROM episodes_vec v
      JOIN episode_summaries ep ON ep.episode_id = v.episode_id
      WHERE ${where.join(" AND ")}
    `;

    const rows = this.db.prepare(sql).all(...args) as Array<{
      episode_id: number;
      repo_id: string | null;
      branch: string | null;
      agent_id: string;
      session_id: string;
      start_seq: number;
      end_seq: number;
      title: string;
      summary: string;
      files_json: string;
      created_at: string;
      vector_blob: Uint8Array;
    }>;

    const nowMs = Date.now();
    const scored: EpisodeVectorHit[] = [];

    for (const r of rows) {
      const vec = bufferToFloat32(r.vector_blob);
      const cosine = cosineSimilarity(queryVec, vec);
      const score = recencyWeightedScore({
        cosineSim: cosine,
        tsIso: r.created_at,
        recencyWeight: params.recencyWeight,
        halfLifeDays: params.halfLifeDays,
        nowMs,
      });
      scored.push({
        episode_id: Number(r.episode_id),
        repo_id: r.repo_id ?? null,
        branch: r.branch ?? null,
        agent_id: r.agent_id,
        session_id: r.session_id,
        start_seq: Number(r.start_seq),
        end_seq: Number(r.end_seq),
        title: r.title,
        summary: r.summary,
        files: safeParseJsonArray<string>(r.files_json),
        created_at: r.created_at,
        cosine_score: cosine,
        score,
      });
    }

    scored.sort((a, b) => b.score - a.score || b.end_seq - a.end_seq);
    return scored.slice(0, limit);
  }

  async getEventsMissingVectors(model: string, limit = 100): Promise<CanonicalEvent[]> {
    const safeLimit = Math.max(1, Math.min(limit, 1000));
    const rows = this.db
      .prepare(`
        SELECT e.*
        FROM events e
        LEFT JOIN events_vec v ON v.seq = e.seq AND v.model = ?
        WHERE v.seq IS NULL AND length(trim(e.searchable_text)) > 0
        ORDER BY e.seq ASC
        LIMIT ?
      `)
      .all(model, safeLimit) as unknown as RawEventRow[];
    return rows.map(mapEventRow);
  }

  async getEpisodesMissingVectors(model: string, limit = 100): Promise<EpisodeSummary[]> {
    const safeLimit = Math.max(1, Math.min(limit, 1000));
    const rows = this.db
      .prepare(`
        SELECT ep.*
        FROM episode_summaries ep
        LEFT JOIN episodes_vec v ON v.episode_id = ep.episode_id AND v.model = ?
        WHERE v.episode_id IS NULL
        ORDER BY ep.episode_id ASC
        LIMIT ?
      `)
      .all(model, safeLimit) as Array<{
      episode_id: number;
      repo_id: string | null;
      branch: string | null;
      agent_id: string;
      session_id: string;
      start_seq: number;
      end_seq: number;
      title: string;
      summary: string;
      files_json: string;
      created_at: string;
    }>;

    return rows.map((r) => ({
      episode_id: Number(r.episode_id),
      repo_id: r.repo_id ?? null,
      branch: r.branch ?? null,
      agent_id: r.agent_id,
      session_id: r.session_id,
      start_seq: Number(r.start_seq),
      end_seq: Number(r.end_seq),
      title: r.title,
      summary: r.summary,
      files: safeParseJsonArray<string>(r.files_json),
      created_at: r.created_at,
    }));
  }

  // ============================================================
  // Part 2 Pillar 3: Strange-Loop Retrieval Algorithms (L1.5)
  // ============================================================

  async saveRetrievalAlgorithm(input: SaveAlgorithmInput): Promise<RetrievalAlgorithm> {
    const nowIso = new Date().toISOString();
    const scopeType: AlgorithmScopeType = input.scope_type ?? "global";
    const scopeId = scopeType === "global" ? "global" : (input.scope_id || "global");

    let version = input.version;
    if (version === undefined) {
      const row = this.db
        .prepare("SELECT COALESCE(MAX(version), 0) as max_v FROM retrieval_algorithms WHERE slug = ?")
        .get(input.slug) as { max_v: number };
      version = Number(row.max_v) + 1;
    }

    const res = this.db
      .prepare(`
        INSERT INTO retrieval_algorithms (
          slug, version, parent_algo_id, scope_type, scope_id,
          title, intent_description, trigger_tags_json, params_schema_json,
          code, author_agent_id, origin_seqs_json, status,
          created_at, updated_at
        ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
      `)
      .run(
        input.slug,
        version,
        input.parent_algo_id ?? null,
        scopeType,
        scopeId,
        input.title,
        input.intent_description,
        JSON.stringify(input.trigger_tags ?? []),
        JSON.stringify(input.params_schema ?? {}),
        input.code,
        input.author_agent_id,
        JSON.stringify(input.origin_seqs ?? []),
        input.status ?? "candidate",
        nowIso,
        nowIso
      );

    const algoId = Number(res.lastInsertRowid);
    const saved = await this.getRetrievalAlgorithmById(algoId);
    if (!saved) {
      throw new Error(`Failed to reload saved retrieval algorithm #${algoId}`);
    }
    return saved;
  }

  async getRetrievalAlgorithm(
    slug: string,
    version?: number
  ): Promise<RetrievalAlgorithm | null> {
    if (version !== undefined) {
      const row = this.db
        .prepare("SELECT * FROM retrieval_algorithms WHERE slug = ? AND version = ?")
        .get(slug, version) as RawAlgorithmRow | undefined;
      return row ? mapAlgorithmRow(row) : null;
    }

    // Prefer latest promoted -> latest verified -> latest candidate -> latest overall
    const row = this.db
      .prepare(`
        SELECT * FROM retrieval_algorithms
        WHERE slug = ?
        ORDER BY
          CASE status
            WHEN 'promoted' THEN 1
            WHEN 'verified' THEN 2
            WHEN 'candidate' THEN 3
            ELSE 4
          END ASC,
          version DESC
        LIMIT 1
      `)
      .get(slug) as RawAlgorithmRow | undefined;
    return row ? mapAlgorithmRow(row) : null;
  }

  async getRetrievalAlgorithmById(algoId: number): Promise<RetrievalAlgorithm | null> {
    const row = this.db
      .prepare("SELECT * FROM retrieval_algorithms WHERE algo_id = ?")
      .get(algoId) as RawAlgorithmRow | undefined;
    return row ? mapAlgorithmRow(row) : null;
  }

  async searchRetrievalAlgorithms(
    params: SearchAlgorithmsParams
  ): Promise<RetrievalAlgorithm[]> {
    const limit = Math.max(1, Math.min(params.limit ?? 10, 50));
    const allowedStatuses: AlgorithmStatus[] = ["promoted", "verified"];
    if (params.includeCandidates ?? true) allowedStatuses.push("candidate");
    if (params.includeDeprecated) allowedStatuses.push("deprecated");

    const statusPlaceholders = allowedStatuses.map(() => "?").join(", ");
    const scopeClause = params.repoId
      ? "(a.scope_type = 'global' OR (a.scope_type = 'repo' AND a.scope_id = ?))"
      : "1 = 1";

    const queryText = params.query.trim();
    const relevanceById = new Map<number, number>();
    const algosById = new Map<number, RetrievalAlgorithm>();

    // 1. FTS5 search if query text is present
    if (queryText) {
      const ftsQuery = toSafeFts5Query(queryText);
      if (ftsQuery) {
        const ftsArgs: SQLInputValue[] = [ftsQuery, ...allowedStatuses];
        if (params.repoId) ftsArgs.push(params.repoId);
        const ftsSql = `
          SELECT a.*, bm25(retrieval_algorithms_fts) as fts_score
          FROM retrieval_algorithms_fts
          JOIN retrieval_algorithms a ON a.algo_id = retrieval_algorithms_fts.rowid
          WHERE retrieval_algorithms_fts MATCH ?
            AND a.status IN (${statusPlaceholders})
            AND ${scopeClause}
          ORDER BY fts_score ASC
          LIMIT 50
        `;
        try {
          const rows = this.db.prepare(ftsSql).all(...ftsArgs) as unknown as Array<
            RawAlgorithmRow & { fts_score: number }
          >;
          for (const r of rows) {
            const algo = mapAlgorithmRow(r);
            algosById.set(algo.algo_id, algo);
            // BM25 is negative/smaller-is-better in SQLite; map to (0, 1]
            const normFts = 1 / (1 + Math.max(0, 10 + Number(r.fts_score)));
            relevanceById.set(algo.algo_id, Math.max(relevanceById.get(algo.algo_id) ?? 0, normFts));
          }
        } catch {
          // Ignore FTS syntax issues; fall through to token/vector scan
        }
      }
    }

    // 2. Vector similarity over retrieval_algorithms_vec (if queryVector supplied)
    if (params.queryVector && params.queryVector.length > 0) {
      const qv = normalizeVector(params.queryVector);
      const vecArgs: SQLInputValue[] = [qv.length, ...allowedStatuses];
      if (params.repoId) vecArgs.push(params.repoId);
      const vecRows = this.db
        .prepare(`
          SELECT a.*, v.vector_blob
          FROM retrieval_algorithms_vec v
          JOIN retrieval_algorithms a ON a.algo_id = v.algo_id
          WHERE v.dim = ?
            AND a.status IN (${statusPlaceholders})
            AND ${scopeClause}
        `)
        .all(...vecArgs) as unknown as Array<RawAlgorithmRow & { vector_blob: Uint8Array }>;

      for (const r of vecRows) {
        const algo = mapAlgorithmRow(r);
        algosById.set(algo.algo_id, algo);
        const sim = Math.max(0, cosineSimilarity(qv, bufferToFloat32(r.vector_blob)));
        relevanceById.set(
          algo.algo_id,
          Math.max(relevanceById.get(algo.algo_id) ?? 0, sim)
        );
      }
    }

    // 3. Fallback scan for empty query or substring/tag match when FTS/vec missed
    if (algosById.size === 0) {
      const scanArgs: SQLInputValue[] = [...allowedStatuses];
      if (params.repoId) scanArgs.push(params.repoId);
      const allRows = this.db
        .prepare(`
          SELECT a.* FROM retrieval_algorithms a
          WHERE a.status IN (${statusPlaceholders})
            AND ${scopeClause}
          ORDER BY a.helped_count DESC, a.version DESC
          LIMIT 100
        `)
        .all(...scanArgs) as unknown as RawAlgorithmRow[];

      const terms = queryText
        .toLowerCase()
        .split(/[^a-z0-9_-]+/)
        .filter((t) => t.length >= 2);

      for (const r of allRows) {
        const algo = mapAlgorithmRow(r);
        if (terms.length === 0) {
          algosById.set(algo.algo_id, algo);
          relevanceById.set(algo.algo_id, 0.5);
        } else {
          const hay = `${algo.slug} ${algo.title} ${algo.intent_description} ${algo.trigger_tags.join(" ")}`.toLowerCase();
          const matched = terms.filter((t) => hay.includes(t)).length;
          if (matched > 0) {
            algosById.set(algo.algo_id, algo);
            relevanceById.set(algo.algo_id, matched / terms.length);
          }
        }
      }
    }

    const ranked = Array.from(algosById.values())
      .map((algo) => ({
        algo,
        score: computeAlgorithmRankScore(algo, relevanceById.get(algo.algo_id) ?? 0),
      }))
      .sort((a, b) => b.score - a.score || b.algo.version - a.algo.version);

    return ranked.slice(0, limit).map((x) => x.algo);
  }

  async listPromotedAlgorithms(
    repoId?: string | null,
    limit = 5
  ): Promise<RetrievalAlgorithm[]> {
    const safeLimit = Math.max(1, Math.min(limit, 20));
    const args: SQLInputValue[] = [];
    let scopeSql = "scope_type = 'global'";
    if (repoId) {
      scopeSql = "(scope_type = 'global' OR (scope_type = 'repo' AND scope_id = ?))";
      args.push(repoId);
    }
    args.push(safeLimit);

    const rows = this.db
      .prepare(`
        SELECT * FROM retrieval_algorithms
        WHERE status = 'promoted' AND ${scopeSql}
        ORDER BY
          CASE scope_type WHEN 'repo' THEN 1 ELSE 2 END ASC,
          helped_count DESC,
          version DESC
        LIMIT ?
      `)
      .all(...args) as unknown as RawAlgorithmRow[];

    return rows.map(mapAlgorithmRow);
  }

  async updateAlgorithmStatus(algoId: number, status: AlgorithmStatus): Promise<void> {
    const nowIso = new Date().toISOString();
    const target = await this.getRetrievalAlgorithmById(algoId);
    if (!target) {
      throw new Error(`Retrieval algorithm #${algoId} not found.`);
    }

    this.db.exec("BEGIN IMMEDIATE");
    try {
      if (status === "promoted") {
        // Supersede any other promoted versions of the same slug
        this.db
          .prepare(
            "UPDATE retrieval_algorithms SET status = 'deprecated', updated_at = ? WHERE slug = ? AND algo_id != ? AND status = 'promoted'"
          )
          .run(nowIso, target.slug, algoId);
      }
      this.db
        .prepare("UPDATE retrieval_algorithms SET status = ?, updated_at = ? WHERE algo_id = ?")
        .run(status, nowIso, algoId);
      this.db.exec("COMMIT");
    } catch (err) {
      this.db.exec("ROLLBACK");
      throw err;
    }
  }

  async recordAlgorithmRun(run: Omit<AlgorithmRunRecord, "run_id">): Promise<number> {
    const nowIso = run.ts || new Date().toISOString();

    this.db.exec("BEGIN IMMEDIATE");
    try {
      const insertRes = this.db
        .prepare(`
          INSERT INTO retrieval_algorithm_runs (
            algo_id, caller_agent_id, repo_id, params_json, watermark_seq,
            status, error_message, duration_ms, subcall_count,
            off_context_tokens, return_tokens, estimated_cost_usd,
            result_preview, feedback, feedback_note, ts
          ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
        `)
        .run(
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
          nowIso
        );

      const runId = Number(insertRes.lastInsertRowid);
      const algoRow = this.db
        .prepare("SELECT * FROM retrieval_algorithms WHERE algo_id = ?")
        .get(run.algo_id) as RawAlgorithmRow | undefined;

      if (algoRow) {
        const prevRuns = Number(algoRow.run_count);
        const nextRuns = prevRuns + 1;
        const isErr = run.status !== "ok" ? 1 : 0;
        const nextErrors = Number(algoRow.error_count) + isErr;
        const avgDuration = (Number(algoRow.avg_duration_ms) * prevRuns + run.duration_ms) / nextRuns;
        const avgSubcalls = (Number(algoRow.avg_subcalls) * prevRuns + run.subcall_count) / nextRuns;
        const avgRetTokens =
          (Number(algoRow.avg_return_tokens) * prevRuns + run.return_tokens) / nextRuns;
        const avgCost =
          (Number(algoRow.avg_cost_usd) * prevRuns + run.estimated_cost_usd) / nextRuns;

        const nextStatus = computeNextAlgorithmStatus({
          status: algoRow.status as AlgorithmStatus,
          run_count: nextRuns,
          helped_count: Number(algoRow.helped_count),
          missed_count: Number(algoRow.missed_count),
          error_count: nextErrors,
        });

        this.db
          .prepare(`
            UPDATE retrieval_algorithms
            SET run_count = ?,
                error_count = ?,
                avg_duration_ms = ?,
                avg_subcalls = ?,
                avg_return_tokens = ?,
                avg_cost_usd = ?,
                status = ?,
                updated_at = ?
            WHERE algo_id = ?
          `)
          .run(
            nextRuns,
            nextErrors,
            avgDuration,
            avgSubcalls,
            avgRetTokens,
            avgCost,
            nextStatus,
            nowIso,
            run.algo_id
          );
      }

      this.db.exec("COMMIT");
      return runId;
    } catch (err) {
      this.db.exec("ROLLBACK");
      throw err;
    }
  }

  async recordAlgorithmFeedback(params: {
    runId: number;
    feedback: AlgorithmFeedback;
    note?: string;
  }): Promise<{ algo: RetrievalAlgorithm; statusChanged: boolean }> {
    const nowIso = new Date().toISOString();

    this.db.exec("BEGIN IMMEDIATE");
    try {
      const runRow = this.db
        .prepare("SELECT * FROM retrieval_algorithm_runs WHERE run_id = ?")
        .get(params.runId) as RawAlgorithmRunRow | undefined;
      if (!runRow) {
        throw new Error(`Algorithm run #${params.runId} not found.`);
      }

      const prevFeedback = runRow.feedback as AlgorithmFeedback | null;
      this.db
        .prepare(
          "UPDATE retrieval_algorithm_runs SET feedback = ?, feedback_note = ? WHERE run_id = ?"
        )
        .run(params.feedback, params.note ?? runRow.feedback_note ?? null, params.runId);

      const algoRow = this.db
        .prepare("SELECT * FROM retrieval_algorithms WHERE algo_id = ?")
        .get(runRow.algo_id) as RawAlgorithmRow | undefined;
      if (!algoRow) {
        throw new Error(`Retrieval algorithm #${runRow.algo_id} not found.`);
      }

      let helped = Number(algoRow.helped_count);
      let missed = Number(algoRow.missed_count);

      // Adjust counters cleanly if feedback was previously set on this run
      if (prevFeedback === "helped") helped = Math.max(0, helped - 1);
      if (prevFeedback === "missed" || prevFeedback === "noisy") missed = Math.max(0, missed - 1);

      if (params.feedback === "helped") helped += 1;
      if (params.feedback === "missed" || params.feedback === "noisy") missed += 1;

      const prevStatus = algoRow.status as AlgorithmStatus;
      const nextStatus = computeNextAlgorithmStatus({
        status: prevStatus,
        run_count: Number(algoRow.run_count),
        helped_count: helped,
        missed_count: missed,
        error_count: Number(algoRow.error_count),
      });

      if (nextStatus === "promoted" && prevStatus !== "promoted") {
        this.db
          .prepare(
            "UPDATE retrieval_algorithms SET status = 'deprecated', updated_at = ? WHERE slug = ? AND algo_id != ? AND status = 'promoted'"
          )
          .run(nowIso, algoRow.slug, algoRow.algo_id);
      }

      this.db
        .prepare(`
          UPDATE retrieval_algorithms
          SET helped_count = ?, missed_count = ?, status = ?, updated_at = ?
          WHERE algo_id = ?
        `)
        .run(helped, missed, nextStatus, nowIso, algoRow.algo_id);

      const updatedRow = this.db
        .prepare("SELECT * FROM retrieval_algorithms WHERE algo_id = ?")
        .get(algoRow.algo_id) as unknown as RawAlgorithmRow;

      this.db.exec("COMMIT");
      return {
        algo: mapAlgorithmRow(updatedRow),
        statusChanged: nextStatus !== prevStatus,
      };
    } catch (err) {
      this.db.exec("ROLLBACK");
      throw err;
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
    const args: SQLInputValue[] = [];

    if (params.algoId !== undefined) {
      where.push("r.algo_id = ?");
      args.push(params.algoId);
    }
    if (params.slug) {
      where.push("a.slug = ?");
      args.push(params.slug);
    }
    if (params.feedback) {
      where.push("r.feedback = ?");
      args.push(params.feedback);
    }
    args.push(limit);

    const rows = this.db
      .prepare(`
        SELECT r.*
        FROM retrieval_algorithm_runs r
        JOIN retrieval_algorithms a ON a.algo_id = r.algo_id
        ${where.length ? `WHERE ${where.join(" AND ")}` : ""}
        ORDER BY r.run_id DESC
        LIMIT ?
      `)
      .all(...args) as unknown as RawAlgorithmRunRow[];

    return rows.map(mapAlgorithmRunRow);
  }

  // ============================================================
  // Harvester Checkpoints
  // ============================================================

  async getCheckpoint(sourceKey: string): Promise<HarvesterCheckpoint | null> {
    const row = this.db
      .prepare("SELECT * FROM harvester_checkpoints WHERE source_key = ?")
      .get(sourceKey) as
      | {
          source_key: string;
          byte_offset: number;
          last_mtime_ms: number;
          updated_at: string;
        }
      | undefined;

    if (!row) return null;
    return {
      source_key: row.source_key,
      byte_offset: Number(row.byte_offset),
      last_mtime_ms: Number(row.last_mtime_ms),
      updated_at: row.updated_at,
    };
  }

  async upsertCheckpoint(
    checkpoint: Omit<HarvesterCheckpoint, "updated_at">
  ): Promise<void> {
    const nowIso = new Date().toISOString();
    this.db
      .prepare(
        `INSERT INTO harvester_checkpoints (source_key, byte_offset, last_mtime_ms, updated_at)
         VALUES (?, ?, ?, ?)
         ON CONFLICT(source_key) DO UPDATE SET
           byte_offset = excluded.byte_offset,
           last_mtime_ms = excluded.last_mtime_ms,
           updated_at = excluded.updated_at`
      )
      .run(
        checkpoint.source_key,
        checkpoint.byte_offset,
        checkpoint.last_mtime_ms,
        nowIso
      );
  }

  async listCheckpoints(): Promise<HarvesterCheckpoint[]> {
    const rows = this.db
      .prepare("SELECT * FROM harvester_checkpoints ORDER BY updated_at DESC")
      .all() as Array<{
      source_key: string;
      byte_offset: number;
      last_mtime_ms: number;
      updated_at: string;
    }>;
    return rows.map((r) => ({
      source_key: r.source_key,
      byte_offset: Number(r.byte_offset),
      last_mtime_ms: Number(r.last_mtime_ms),
      updated_at: r.updated_at,
    }));
  }

  // ============================================================
  // Export (for SQLite -> PostgreSQL migration / backup)
  // ============================================================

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
