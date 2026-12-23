import type {
  CanonicalEvent,
  EpisodeSummary,
  ErrorResolution,
  EventType,
  FileHistoryEntry,
  HarvesterCheckpoint,
  HotCacheEntry,
  HotCacheUpsert,
  SearchHit,
  SqlQueryResult,
} from "./types.js";

export interface GetHotCacheParams {
  repoId?: string | null;
  branch?: string | null;
  maxTokens?: number;
  includeStale?: boolean;
}

export interface InvalidateHotCacheReason {
  cacheKey?: string;
  repoId?: string | null;
  touchedFiles?: string[];
  markStatus?: "stale" | "invalidated";
}

export interface GetIndexParams {
  repoId?: string | null;
  filePath?: string;
  agentId?: string;
  since?: string;
  limit?: number;
  allRepos?: boolean;
}

export interface IndexResult {
  episodes: EpisodeSummary[];
  fileHistory: FileHistoryEntry[];
  errorResolutions: ErrorResolution[];
}

export interface SearchParams {
  query: string;
  repoId?: string | null;
  allRepos?: boolean;
  agentId?: string;
  eventTypes?: EventType[];
  limit?: number;
}

export interface ReadRangeParams {
  fromSeq: number;
  toSeq: number;
  sessionId?: string;
  limit?: number;
}

export interface ReadOnlySqlParams {
  maxRows?: number;
  maxBytes?: number;
  timeoutMs?: number;
  userId?: string;
}

export interface StoreStats {
  totalEvents: number;
  totalSessions: number;
  totalEpisodes: number;
  totalFileHistory: number;
  totalErrorResolutions: number;
  activeHotCache: number;
  staleHotCache: number;
  latestSeq: number;
}

/**
 * Storage-agnostic MemoryStore interface.
 * v1: SqliteMemoryStore (WAL + FTS5)
 * v2: PostgresMemoryStore (tsvector + pg_trgm + TEXT[] + JSONB + RLS)
 */
export interface MemoryStore {
  // Lifecycle
  close(): Promise<void> | void;
  getStats(): Promise<StoreStats>;

  // L2: Append-only event log
  appendEvents(events: CanonicalEvent[]): Promise<{ insertedSeqs: number[] }>;
  readRange(params: ReadRangeParams): Promise<CanonicalEvent[]>;
  getEventsAfter(afterSeq: number, limit?: number): Promise<CanonicalEvent[]>;
  getSessionEvents(sessionId: string, afterSeq?: number): Promise<CanonicalEvent[]>;
  queryReadOnlySql(sql: string, params?: ReadOnlySqlParams): Promise<SqlQueryResult>;

  // L0: Scoped Hot Cache
  getHotCache(params: GetHotCacheParams): Promise<HotCacheEntry[]>;
  upsertHotCache(entry: HotCacheUpsert): Promise<void>;
  invalidateHotCache(reason: InvalidateHotCacheReason): Promise<number>;
  evictColdHotCache(scopeType: "global" | "repo" | "branch", scopeId: string, keepTopK: number): Promise<number>;

  // L1: High-Scent Derived Indexes
  getIndex(params: GetIndexParams): Promise<IndexResult>;
  insertEpisodeSummary(episode: Omit<EpisodeSummary, "episode_id">): Promise<number>;
  insertFileHistory(entries: Omit<FileHistoryEntry, "id">[]): Promise<void>;
  insertErrorResolution(entry: Omit<ErrorResolution, "id">): Promise<number>;
  clearL1Indexes(): Promise<void>;
  getLatestEpisodeEndSeq(sessionId?: string): Promise<number>;
  getLatestBranchEpisode(repoId: string, branch?: string | null): Promise<EpisodeSummary | null>;

  // L1 / L2 Full-Text Search
  search(params: SearchParams): Promise<SearchHit[]>;

  // Harvester Checkpoints (crash-safe log tailing)
  getCheckpoint(sourceKey: string): Promise<HarvesterCheckpoint | null>;
  upsertCheckpoint(checkpoint: Omit<HarvesterCheckpoint, "updated_at">): Promise<void>;
  listCheckpoints(): Promise<HarvesterCheckpoint[]>;

  // Migration / Export / Import
  exportEvents(options?: { afterSeq?: number; batchSize?: number }): AsyncIterable<CanonicalEvent[]>;
}
