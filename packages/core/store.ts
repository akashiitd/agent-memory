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
  HotCacheUpsert,
  RetrievalAlgorithm,
  SearchHit,
  SqlQueryResult,
  VectorSearchHit,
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
  maxSeq?: number;
  limit?: number;
}

export interface ReadRangeParams {
  fromSeq: number;
  toSeq: number;
  sessionId?: string;
  maxSeq?: number;
  limit?: number;
}

export interface ReadOnlySqlParams {
  maxRows?: number;
  maxBytes?: number;
  timeoutMs?: number;
  userId?: string;
  maxSeq?: number;
}

export interface VectorSearchParams {
  queryVector: Float32Array;
  model?: string;
  repoId?: string | null;
  allRepos?: boolean;
  agentId?: string;
  eventTypes?: EventType[];
  recencyWeight?: number;
  halfLifeDays?: number;
  maxSeq?: number;
  limit?: number;
}

export interface SaveAlgorithmInput {
  slug: string;
  title: string;
  intent_description: string;
  code: string;
  params_schema?: Record<string, unknown>;
  trigger_tags?: string[];
  scope_type?: AlgorithmScopeType;
  scope_id?: string;
  author_agent_id: string;
  origin_seqs?: number[];
  parent_algo_id?: number | null;
  status?: AlgorithmStatus;
  version?: number;
}

export interface SearchAlgorithmsParams {
  query: string;
  queryVector?: Float32Array;
  repoId?: string | null;
  includeCandidates?: boolean;
  includeDeprecated?: boolean;
  limit?: number;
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
  totalEventVectors?: number;
  totalEpisodeVectors?: number;
  totalAlgorithms?: number;
  promotedAlgorithms?: number;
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
  searchEpisodes(params: SearchParams): Promise<EpisodeSearchHit[]>;

  // Part 2 Pillar 1: Vector Storage & Semantic Search
  upsertEventVectors(
    entries: Array<{ seq: number; model: string; vector: Float32Array }>
  ): Promise<void>;
  upsertEpisodeVectors(
    entries: Array<{ episodeId: number; model: string; vector: Float32Array }>
  ): Promise<void>;
  upsertAlgorithmVector(entry: {
    algoId: number;
    model: string;
    vector: Float32Array;
  }): Promise<void>;
  vectorSearchEvents(params: VectorSearchParams): Promise<VectorSearchHit[]>;
  vectorSearchEpisodes(params: VectorSearchParams): Promise<EpisodeVectorHit[]>;
  getEventsMissingVectors(model: string, limit?: number): Promise<CanonicalEvent[]>;
  getEpisodesMissingVectors(model: string, limit?: number): Promise<EpisodeSummary[]>;

  // Part 2 Pillar 3: Strange-Loop Retrieval Algorithms (L1.5)
  saveRetrievalAlgorithm(input: SaveAlgorithmInput): Promise<RetrievalAlgorithm>;
  getRetrievalAlgorithm(slug: string, version?: number): Promise<RetrievalAlgorithm | null>;
  getRetrievalAlgorithmById(algoId: number): Promise<RetrievalAlgorithm | null>;
  searchRetrievalAlgorithms(params: SearchAlgorithmsParams): Promise<RetrievalAlgorithm[]>;
  listPromotedAlgorithms(repoId?: string | null, limit?: number): Promise<RetrievalAlgorithm[]>;
  updateAlgorithmStatus(algoId: number, status: AlgorithmStatus): Promise<void>;
  recordAlgorithmRun(run: Omit<AlgorithmRunRecord, "run_id">): Promise<number>;
  recordAlgorithmFeedback(params: {
    runId: number;
    feedback: AlgorithmFeedback;
    note?: string;
  }): Promise<{ algo: RetrievalAlgorithm; statusChanged: boolean }>;
  listAlgorithmRuns(params: {
    algoId?: number;
    slug?: string;
    feedback?: AlgorithmFeedback;
    limit?: number;
  }): Promise<AlgorithmRunRecord[]>;

  // Harvester Checkpoints (crash-safe log tailing)
  getCheckpoint(sourceKey: string): Promise<HarvesterCheckpoint | null>;
  upsertCheckpoint(checkpoint: Omit<HarvesterCheckpoint, "updated_at">): Promise<void>;
  listCheckpoints(): Promise<HarvesterCheckpoint[]>;

  // Migration / Export / Import
  exportEvents(options?: { afterSeq?: number; batchSize?: number }): AsyncIterable<CanonicalEvent[]>;
}
