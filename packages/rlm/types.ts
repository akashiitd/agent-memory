import type {
  AlgorithmFeedback,
  AlgorithmRunRecord,
  EventType,
  RetrievalAlgorithm,
  RlmExecResult,
} from "../core/index.js";

export interface EmbeddingProvider {
  readonly model: string;
  readonly dim?: number;
  embed(texts: string[]): Promise<Float32Array[]>;
}

export interface SubModelCallOptions {
  schema?: Record<string, unknown>;
  system?: string;
  maxTokens?: number;
  temperature?: number;
}

export interface SubModelCallResult<T = unknown> {
  output: T;
  inputTokens: number;
  outputTokens: number;
  estimatedCostUsd: number;
}

export interface SubModelProvider {
  readonly model: string;
  run<T = string>(prompt: string, opts?: SubModelCallOptions): Promise<SubModelCallResult<T>>;
}

export interface RlmBudgetConfig {
  defaultTimeoutMs?: number;
  maxTimeoutMs?: number;
  maxReturnBytes?: number;
  maxStateBytes?: number;
  maxSessions?: number;
  sessionTtlMs?: number;
  maxConcurrency?: number;
  defaultMaxSubCalls?: number;
  hardMaxSubCalls?: number;
  maxSubCallInputChars?: number;
  maxEstimatedCostUsd?: number;
  maxRecursionDepth?: number;
  maxSqlRows?: number;
  maxSqlBytes?: number;
  workerMaxOldGenMb?: number;
  workerMaxYoungGenMb?: number;
}

export interface RlmExecuteParams {
  code: string;
  rlmSessionId?: string;
  repoId?: string | null;
  cwd?: string | null;
  timeoutMs?: number;
  maxSubCalls?: number;
  resetState?: boolean;
  params?: Record<string, unknown>;
  watermarkSeq?: number;
  recursionDepth?: number;
}

export interface AlgoRunnerHooks {
  searchAlgorithms(
    query: string,
    opts?: { repoId?: string | null; limit?: number }
  ): Promise<RetrievalAlgorithm[]>;
  runAlgorithm(
    slug: string,
    params?: Record<string, unknown>,
    ctx?: {
      rlmSessionId?: string;
      repoId?: string | null;
      watermarkSeq?: number;
      recursionDepth?: number;
      callerAgentId?: string;
    }
  ): Promise<{ runId: number; result: unknown; exec: RlmExecResult }>;
}

export interface ThreadSearchOpts {
  target?: "events" | "episodes";
  repoId?: string | null;
  allRepos?: boolean;
  agentId?: string;
  eventTypes?: EventType[];
  limit?: number;
}

export interface ThreadVecSearchOpts {
  target?: "events" | "episodes";
  repoId?: string | null;
  allRepos?: boolean;
  agentId?: string;
  eventTypes?: EventType[];
  recencyWeight?: number;
  halfLifeDays?: number;
  limit?: number;
}

export interface ReplayCheckpoint {
  checkpointId: string;
  watermarkSeq: number;
  params: Record<string, unknown>;
  repoId?: string | null;
  expectedTerms?: string[];
  feedback?: AlgorithmFeedback | null;
  feedbackNote?: string | null;
  sourceRunId?: number;
}

export interface ReplayVersionMetrics {
  algoId: number;
  slug: string;
  version: number;
  checkpointsEvaluated: number;
  passedCount: number;
  hitRate: number;
  errorCount: number;
  avgDurationMs: number;
  avgSubcalls: number;
  avgReturnTokens: number;
  avgCostUsd: number;
  details: Array<{
    checkpointId: string;
    watermarkSeq: number;
    ok: boolean;
    passed: boolean;
    durationMs: number;
    subcalls: number;
    returnTokens: number;
    costUsd: number;
    error?: string;
    preview: string;
  }>;
}

export interface ReplayComparisonResult {
  slug: string;
  baseline: ReplayVersionMetrics;
  candidate: ReplayVersionMetrics;
  winner: "candidate" | "baseline" | "tie";
  shouldPromoteCandidate: boolean;
  reason: string;
  promoted: boolean;
  checkpoints: ReplayCheckpoint[];
}

export type AlgorithmRunSummary = AlgorithmRunRecord;
