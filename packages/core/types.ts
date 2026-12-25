export type EventType =
  | "user_msg"
  | "agent_msg"
  | "tool_call"
  | "tool_result"
  | "file_diff"
  | "git_commit"
  | "test_run"
  | "decision"
  | "note";

export type TrustLevel = "user" | "verified_tool" | "agent" | "untrusted_external";

export type Visibility = "private" | "team";

export type ScopeType = "global" | "repo" | "branch";

export type HotCacheStatus = "active" | "stale" | "invalidated";

export const TRUST_PRIORITY: Record<TrustLevel, number> = {
  user: 4,
  verified_tool: 3,
  agent: 2,
  untrusted_external: 1,
};

export interface CanonicalEvent {
  seq?: number;
  external_event_id: string;
  ts: string;
  user_id: string;
  visibility: Visibility;
  agent_id: string;
  session_id: string;
  repo_id: string | null;
  branch: string | null;
  cwd: string | null;
  event_type: EventType;
  trust_level: TrustLevel;
  files_touched: string[];
  searchable_text: string;
  raw_payload: Record<string, unknown>;
}

export interface SessionRecord {
  session_id: string;
  agent_id: string;
  user_id: string;
  repo_id: string | null;
  branch: string | null;
  cwd: string | null;
  started_at: string;
  ended_at: string | null;
  turn_count: number;
}

export interface HotCacheEntry {
  cache_key: string;
  scope_type: ScopeType;
  scope_id: string;
  label: string;
  value: string;
  source_seqs: number[];
  watched_files: string[];
  status: HotCacheStatus;
  access_count: number;
  updated_at: string;
  expires_at: string | null;
}

export interface HotCacheUpsert {
  cache_key: string;
  scope_type: ScopeType;
  scope_id: string;
  label: string;
  value: string;
  source_seqs: number[];
  watched_files?: string[];
  status?: HotCacheStatus;
  expires_at?: string | null;
}

export interface EpisodeSummary {
  episode_id?: number;
  repo_id: string | null;
  branch: string | null;
  agent_id: string;
  session_id: string;
  start_seq: number;
  end_seq: number;
  title: string;
  summary: string;
  files: string[];
  created_at: string;
}

export interface FileHistoryEntry {
  id?: number;
  repo_id: string;
  file_path: string;
  agent_id: string;
  episode_id: number | null;
  start_seq: number;
  end_seq: number;
  action_note: string;
  ts: string;
}

export interface ErrorResolution {
  id?: number;
  repo_id: string | null;
  agent_id: string;
  error_signature: string;
  fix_summary: string;
  start_seq: number;
  end_seq: number;
  ts: string;
}

export interface SearchHit {
  seq: number;
  ts: string;
  agent_id: string;
  session_id: string;
  repo_id: string | null;
  branch: string | null;
  event_type: EventType;
  trust_level: TrustLevel;
  files_touched: string[];
  snippet: string;
  score: number;
}

export interface SqlQueryResult {
  columns: string[];
  rows: unknown[][];
  truncated: boolean;
}

export interface HarvesterCheckpoint {
  source_key: string;
  byte_offset: number;
  last_mtime_ms: number;
  updated_at: string;
}

export interface RepoContext {
  repoId: string | null;
  branch: string | null;
  repoRoot: string | null;
}

// ============================================================
// PART 2: Hybrid Vector Search, RLM Sandbox & Strange Loop
// ============================================================

export interface VectorSearchHit {
  seq: number;
  ts: string;
  agent_id: string;
  session_id: string;
  repo_id: string | null;
  branch: string | null;
  event_type: EventType;
  trust_level: TrustLevel;
  files_touched: string[];
  searchable_text: string;
  snippet: string;
  cosine_score: number;
  score: number;
}

export interface EpisodeVectorHit {
  episode_id: number;
  repo_id: string | null;
  branch: string | null;
  agent_id: string;
  session_id: string;
  start_seq: number;
  end_seq: number;
  title: string;
  summary: string;
  files: string[];
  created_at: string;
  cosine_score: number;
  score: number;
}

export interface EpisodeSearchHit extends EpisodeSummary {
  episode_id: number;
  snippet: string;
  score: number;
}

export type AlgorithmStatus = "candidate" | "verified" | "promoted" | "deprecated";
export type AlgorithmScopeType = "global" | "repo";
export type AlgorithmFeedback = "helped" | "missed" | "noisy";

export interface RetrievalAlgorithm {
  algo_id: number;
  slug: string;
  version: number;
  parent_algo_id: number | null;
  scope_type: AlgorithmScopeType;
  scope_id: string;
  title: string;
  intent_description: string;
  trigger_tags: string[];
  params_schema: Record<string, unknown>;
  code: string;
  author_agent_id: string;
  origin_seqs: number[];
  status: AlgorithmStatus;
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

export interface AlgorithmRunRecord {
  run_id: number;
  algo_id: number;
  caller_agent_id: string;
  repo_id: string | null;
  params: Record<string, unknown>;
  watermark_seq: number;
  status: "ok" | "error" | "timeout";
  error_message: string | null;
  duration_ms: number;
  subcall_count: number;
  off_context_tokens: number;
  return_tokens: number;
  estimated_cost_usd: number;
  result_preview: string | null;
  feedback: AlgorithmFeedback | null;
  feedback_note: string | null;
  ts: string;
}

export interface StateSummaryEntry {
  type: string;
  count?: number;
  est_tokens: number;
  preview?: string;
}

export interface RlmTelemetry {
  duration_ms: number;
  subcall_count: number;
  off_context_tokens: number;
  return_tokens: number;
  estimated_cost_usd: number;
  sql_queries: number;
  search_calls: number;
  vec_search_calls: number;
}

export interface RlmExecResult {
  rlm_session_id: string;
  ok: boolean;
  result: unknown;
  truncated: boolean;
  warning?: string;
  error?: string;
  logs: string[];
  state_summary: Record<string, StateSummaryEntry>;
  telemetry: RlmTelemetry;
}
