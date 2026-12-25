import { createHash } from "node:crypto";
import type {
  AlgorithmFeedback,
  AlgorithmScopeType,
  AlgorithmStatus,
  CanonicalEvent,
  MemoryStore,
  RetrievalAlgorithm,
  RlmExecResult,
} from "../core/index.js";
import type { RlmExecutor } from "./repl.js";
import { validateSandboxCode } from "./sandbox-worker.js";
import { SEED_RETRIEVAL_ALGORITHMS } from "./seed-algorithms.js";
import type { EmbeddingProvider } from "./types.js";

const SLUG_REGEX = /^[a-z0-9][a-z0-9_-]{1,79}$/;

export interface AlgorithmManagerOptions {
  store: MemoryStore;
  executor: RlmExecutor;
  embeddingProvider?: EmbeddingProvider | null;
  logProvenanceEvent?: (event: CanonicalEvent) => Promise<void>;
}

export interface SaveAlgorithmRequest {
  slug: string;
  title: string;
  intent_description: string;
  code: string;
  params_schema?: Record<string, unknown>;
  trigger_tags?: string[];
  scope_type?: AlgorithmScopeType;
  repo_id?: string | null;
  author_agent_id: string;
  origin_seqs?: number[];
  parent_version?: number;
  status?: AlgorithmStatus;
  skipProvenanceLog?: boolean;
}

export interface RunAlgorithmRequest {
  slug: string;
  version?: number;
  params?: Record<string, unknown>;
  rlmSessionId?: string;
  repoId?: string | null;
  cwd?: string | null;
  callerAgentId?: string;
  timeoutMs?: number;
  maxSubCalls?: number;
  watermarkSeq?: number;
  recursionDepth?: number;
  recordRun?: boolean;
}

export interface RunAlgorithmOutcome {
  runId: number;
  algo: RetrievalAlgorithm;
  result: unknown;
  exec: RlmExecResult;
}

export class AlgorithmManager {
  private readonly store: MemoryStore;
  private readonly executor: RlmExecutor;
  private embeddingProvider: EmbeddingProvider | null;
  private readonly logProvenanceEvent?: (event: CanonicalEvent) => Promise<void>;
  private seeded = false;

  constructor(options: AlgorithmManagerOptions) {
    this.store = options.store;
    this.executor = options.executor;
    this.embeddingProvider = options.embeddingProvider ?? null;
    this.logProvenanceEvent = options.logProvenanceEvent;

    // Wire Strange-Loop hooks into the RLM sandbox so scripts can compose saved algorithms
    this.executor.setAlgoHooks({
      searchAlgorithms: (query, opts) =>
        this.searchAlgorithms({
          query,
          repoId: opts?.repoId,
          includeCandidates: true,
          limit: opts?.limit ?? 10,
        }),
      runAlgorithm: async (slug, params, ctx) => {
        const out = await this.runAlgorithm({
          slug,
          params,
          rlmSessionId: ctx?.rlmSessionId,
          repoId: ctx?.repoId,
          watermarkSeq: ctx?.watermarkSeq,
          recursionDepth: ctx?.recursionDepth,
          callerAgentId: ctx?.callerAgentId ?? "rlm-sandbox",
          recordRun: ctx?.watermarkSeq === undefined,
        });
        return { runId: out.runId, result: out.result, exec: out.exec };
      },
    });
  }

  /**
   * Hot-swaps the embedding provider used for semantic algorithm indexing & discovery.
   */
  setEmbeddingProvider(provider: EmbeddingProvider | null): void {
    this.embeddingProvider = provider;
  }

  /**
   * Idempotently seeds the 4 built-in starter retrieval algorithms on first boot.
   */
  async seedBuiltInAlgorithms(): Promise<{ seededCount: number }> {
    if (this.seeded) return { seededCount: 0 };
    let seededCount = 0;

    for (const seed of SEED_RETRIEVAL_ALGORITHMS) {
      const existing = await this.store.getRetrievalAlgorithm(seed.slug);
      if (existing) continue;

      const saved = await this.store.saveRetrievalAlgorithm({
        ...seed,
        author_agent_id: "seed",
        status: "verified",
      });
      await this.tryEmbedAlgorithm(saved);
      seededCount += 1;
    }

    this.seeded = true;
    return { seededCount };
  }

  private async tryEmbedAlgorithm(algo: RetrievalAlgorithm): Promise<void> {
    if (!this.embeddingProvider) return;
    try {
      const text = `${algo.slug}\n${algo.title}\n${algo.intent_description}\n${algo.trigger_tags.join(", ")}`;
      const [vec] = await this.embeddingProvider.embed([text]);
      if (vec) {
        await this.store.upsertAlgorithmVector({
          algoId: algo.algo_id,
          model: this.embeddingProvider.model,
          vector: vec,
        });
      }
    } catch {
      // Embedding is best-effort; FTS5 discovery remains available
    }
  }

  async saveAlgorithm(req: SaveAlgorithmRequest): Promise<RetrievalAlgorithm> {
    const slug = req.slug.trim().toLowerCase();
    if (!SLUG_REGEX.test(slug)) {
      throw new Error(
        `Invalid algorithm slug '${req.slug}'. Use 2-80 lowercase letters, digits, hyphens, or underscores.`
      );
    }

    const validation = validateSandboxCode(req.code);
    if (!validation.valid) {
      throw new Error(`Retrieval algorithm rejected: ${validation.error}`);
    }

    let parentAlgoId: number | null = null;
    if (req.parent_version !== undefined) {
      const parent = await this.store.getRetrievalAlgorithm(slug, req.parent_version);
      if (!parent) {
        throw new Error(
          `Parent algorithm '${slug}' v${req.parent_version} not found.`
        );
      }
      parentAlgoId = parent.algo_id;
    } else {
      // Auto-link latest version as parent if evolving an existing slug
      const latest = await this.store.getRetrievalAlgorithm(slug);
      if (latest) {
        parentAlgoId = latest.algo_id;
      }
    }

    const scopeType: AlgorithmScopeType = req.scope_type ?? (req.repo_id ? "repo" : "global");
    const scopeId = scopeType === "repo" ? (req.repo_id || "global") : "global";

    const saved = await this.store.saveRetrievalAlgorithm({
      slug,
      title: req.title.trim(),
      intent_description: req.intent_description.trim(),
      code: req.code,
      params_schema: req.params_schema ?? {},
      trigger_tags: req.trigger_tags ?? [],
      scope_type: scopeType,
      scope_id: scopeId,
      author_agent_id: req.author_agent_id,
      origin_seqs: req.origin_seqs ?? [],
      parent_algo_id: parentAlgoId,
      status: req.status ?? "candidate",
    });

    await this.tryEmbedAlgorithm(saved);

    // Record L2 provenance event so algorithm evolution is auditable in L2
    if (!req.skipProvenanceLog) {
      const ts = new Date().toISOString();
      const event: CanonicalEvent = {
        external_event_id: `algo:save:${saved.slug}:v${saved.version}:${createHash("sha256")
          .update(`${saved.algo_id}:${ts}`)
          .digest("hex")
          .slice(0, 12)}`,
        ts,
        user_id: "local",
        visibility: "private",
        agent_id: req.author_agent_id,
        session_id: `${req.author_agent_id}:algo:${ts.slice(0, 10)}`,
        repo_id: scopeType === "repo" ? scopeId : (req.repo_id ?? null),
        branch: null,
        cwd: null,
        event_type: "decision",
        trust_level: "agent",
        files_touched: [],
        searchable_text: `Saved retrieval algorithm '${saved.slug}' v${saved.version} (${saved.status}): ${saved.title} — ${saved.intent_description}`,
        raw_payload: {
          source: "strange_loop:algo_save",
          algo_id: saved.algo_id,
          slug: saved.slug,
          version: saved.version,
          parent_algo_id: saved.parent_algo_id,
          origin_seqs: saved.origin_seqs,
        },
      };

      if (this.logProvenanceEvent) {
        await this.logProvenanceEvent(event);
      } else {
        await this.store.appendEvents([event]);
      }
    }

    return saved;
  }

  async searchAlgorithms(params: {
    query: string;
    repoId?: string | null;
    includeCandidates?: boolean;
    includeDeprecated?: boolean;
    limit?: number;
  }): Promise<RetrievalAlgorithm[]> {
    let queryVector: Float32Array | undefined;
    if (this.embeddingProvider && params.query.trim()) {
      try {
        const [vec] = await this.embeddingProvider.embed([params.query]);
        if (vec) queryVector = vec;
      } catch {
        // Fallback to FTS5 / token search
      }
    }

    return this.store.searchRetrievalAlgorithms({
      query: params.query,
      queryVector,
      repoId: params.repoId,
      includeCandidates: params.includeCandidates ?? true,
      includeDeprecated: params.includeDeprecated ?? false,
      limit: params.limit ?? 10,
    });
  }

  async runAlgorithm(req: RunAlgorithmRequest): Promise<RunAlgorithmOutcome> {
    const algo = await this.store.getRetrievalAlgorithm(req.slug, req.version);
    if (!algo) {
      throw new Error(
        req.version !== undefined
          ? `Retrieval algorithm '${req.slug}' v${req.version} not found.`
          : `Retrieval algorithm '${req.slug}' not found.`
      );
    }

    const stats = await this.store.getStats();
    const watermarkSeq = req.watermarkSeq ?? stats.latestSeq;

    const exec = await this.executor.execute({
      code: algo.code,
      params: req.params ?? {},
      rlmSessionId: req.rlmSessionId,
      repoId: req.repoId ?? (algo.scope_type === "repo" ? algo.scope_id : null),
      cwd: req.cwd,
      timeoutMs: req.timeoutMs,
      maxSubCalls: req.maxSubCalls,
      watermarkSeq: req.watermarkSeq,
      recursionDepth: req.recursionDepth ?? 0,
    });

    const isTimeout = Boolean(!exec.ok && exec.error && /timed out/i.test(exec.error));
    const runStatus: "ok" | "error" | "timeout" = exec.ok
      ? "ok"
      : isTimeout
        ? "timeout"
        : "error";

    let resultPreview: string | null = null;
    if (exec.ok) {
      try {
        const s = typeof exec.result === "string" ? exec.result : JSON.stringify(exec.result);
        resultPreview = s.slice(0, 1000);
      } catch {
        resultPreview = String(exec.result).slice(0, 1000);
      }
    }

    let runId = 0;
    if (req.recordRun !== false) {
      runId = await this.store.recordAlgorithmRun({
        algo_id: algo.algo_id,
        caller_agent_id: req.callerAgentId ?? "unknown",
        repo_id: req.repoId ?? null,
        params: req.params ?? {},
        watermark_seq: watermarkSeq,
        status: runStatus,
        error_message: exec.ok ? null : (exec.error ?? "Execution failed"),
        duration_ms: exec.telemetry.duration_ms,
        subcall_count: exec.telemetry.subcall_count,
        off_context_tokens: exec.telemetry.off_context_tokens,
        return_tokens: exec.telemetry.return_tokens,
        estimated_cost_usd: exec.telemetry.estimated_cost_usd,
        result_preview: resultPreview,
        feedback: null,
        feedback_note: null,
        ts: new Date().toISOString(),
      });
    }

    return {
      runId,
      algo,
      result: exec.result,
      exec,
    };
  }

  async recordFeedback(params: {
    runId: number;
    feedback: AlgorithmFeedback;
    note?: string;
  }): Promise<{ algo: RetrievalAlgorithm; statusChanged: boolean }> {
    return this.store.recordAlgorithmFeedback(params);
  }
}
