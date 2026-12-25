import { Worker } from "node:worker_threads";
import type { EventType, MemoryStore, RlmExecResult } from "../core/index.js";
import { SANDBOX_WORKER_SOURCE } from "./sandbox-worker.js";
import {
  ReplSessionManager,
  buildStateSummary,
  estimateValueTokens,
} from "./session-manager.js";
import { SubModelExecutionGuard } from "./sub-model.js";
import type {
  AlgoRunnerHooks,
  EmbeddingProvider,
  RlmBudgetConfig,
  RlmExecuteParams,
  SubModelCallOptions,
  SubModelProvider,
  ThreadSearchOpts,
  ThreadVecSearchOpts,
} from "./types.js";

export interface RlmExecutorOptions {
  store: MemoryStore;
  embeddingProvider?: EmbeddingProvider | null;
  subModelProvider?: SubModelProvider | null;
  sessionManager?: ReplSessionManager;
  algoHooks?: AlgoRunnerHooks;
  budget?: RlmBudgetConfig;
}

interface WorkerRpcRequest {
  type: "rpc_req";
  id: number;
  method: string;
  argsJson: string;
}

interface WorkerDoneMessage {
  type: "done";
  outcomeJson: string;
}

const KNOWN_MEMORY_TABLES = [
  "events",
  "sessions",
  "episode_summaries",
  "file_history_index",
  "error_resolutions",
  "hot_cache",
  "events_vec",
  "episodes_vec",
  "retrieval_algorithms",
  "retrieval_algorithm_runs",
] as const;

const KNOWN_TABLE_COLUMNS: Record<string, string[]> = {
  events: [
    "seq",
    "external_event_id",
    "ts",
    "user_id",
    "visibility",
    "agent_id",
    "session_id",
    "repo_id",
    "branch",
    "cwd",
    "event_type",
    "trust_level",
    "files_json",
    "searchable_text",
    "raw_json",
  ],
  sessions: [
    "session_id",
    "agent_id",
    "user_id",
    "repo_id",
    "branch",
    "cwd",
    "started_at",
    "ended_at",
    "turn_count",
  ],
  episode_summaries: [
    "episode_id",
    "repo_id",
    "branch",
    "agent_id",
    "session_id",
    "start_seq",
    "end_seq",
    "title",
    "summary",
    "files_json",
    "created_at",
  ],
  file_history_index: [
    "id",
    "repo_id",
    "file_path",
    "agent_id",
    "episode_id",
    "start_seq",
    "end_seq",
    "action_note",
    "ts",
  ],
  error_resolutions: [
    "id",
    "repo_id",
    "agent_id",
    "error_signature",
    "fix_summary",
    "start_seq",
    "end_seq",
    "ts",
  ],
  hot_cache: [
    "cache_key",
    "scope_type",
    "scope_id",
    "label",
    "value",
    "source_seqs_json",
    "watched_files_json",
    "status",
    "access_count",
    "updated_at",
    "expires_at",
  ],
  events_vec: ["seq", "model", "dim", "vector_blob", "updated_at"],
  episodes_vec: ["episode_id", "model", "dim", "vector_blob", "updated_at"],
  retrieval_algorithms: [
    "algo_id",
    "slug",
    "version",
    "parent_algo_id",
    "scope_type",
    "scope_id",
    "title",
    "intent_description",
    "trigger_tags_json",
    "params_schema_json",
    "code",
    "author_agent_id",
    "origin_seqs_json",
    "status",
    "run_count",
    "helped_count",
    "missed_count",
    "error_count",
    "avg_duration_ms",
    "avg_subcalls",
    "avg_return_tokens",
    "avg_cost_usd",
    "created_at",
    "updated_at",
  ],
  retrieval_algorithm_runs: [
    "run_id",
    "algo_id",
    "caller_agent_id",
    "repo_id",
    "params_json",
    "watermark_seq",
    "status",
    "error_message",
    "duration_ms",
    "subcall_count",
    "off_context_tokens",
    "return_tokens",
    "estimated_cost_usd",
    "result_preview",
    "feedback",
    "feedback_note",
    "ts",
  ],
};

/**
 * Stateful Off-Context JS REPL + Parallel Sub-Model Map-Reduce Engine.
 * Executes model-generated JS inside an isolated worker_threads Worker + node:vm context.
 */
export class RlmExecutor {
  readonly store: MemoryStore;
  readonly sessionManager: ReplSessionManager;
  private embeddingProvider: EmbeddingProvider | null;
  private subModelProvider: SubModelProvider | null;
  private algoHooks?: AlgoRunnerHooks;
  private readonly budget: Required<RlmBudgetConfig>;

  constructor(options: RlmExecutorOptions) {
    this.store = options.store;
    this.embeddingProvider = options.embeddingProvider ?? null;
    this.subModelProvider = options.subModelProvider ?? null;
    this.algoHooks = options.algoHooks;

    this.budget = {
      defaultTimeoutMs: options.budget?.defaultTimeoutMs ?? 30_000,
      maxTimeoutMs: options.budget?.maxTimeoutMs ?? 60_000,
      maxReturnBytes: options.budget?.maxReturnBytes ?? 8 * 1024,
      maxStateBytes: options.budget?.maxStateBytes ?? 32 * 1024 * 1024,
      maxSessions: options.budget?.maxSessions ?? 32,
      sessionTtlMs: options.budget?.sessionTtlMs ?? 30 * 60 * 1000,
      maxConcurrency: options.budget?.maxConcurrency ?? 8,
      defaultMaxSubCalls: options.budget?.defaultMaxSubCalls ?? 32,
      hardMaxSubCalls: options.budget?.hardMaxSubCalls ?? 64,
      maxSubCallInputChars: options.budget?.maxSubCallInputChars ?? 48_000,
      maxEstimatedCostUsd: options.budget?.maxEstimatedCostUsd ?? 0.25,
      maxRecursionDepth: options.budget?.maxRecursionDepth ?? 3,
      maxSqlRows: options.budget?.maxSqlRows ?? 2000,
      maxSqlBytes: options.budget?.maxSqlBytes ?? 4 * 1024 * 1024,
      workerMaxOldGenMb: options.budget?.workerMaxOldGenMb ?? 256,
      workerMaxYoungGenMb: options.budget?.workerMaxYoungGenMb ?? 64,
    };

    this.sessionManager =
      options.sessionManager ??
      new ReplSessionManager({
        maxSessions: this.budget.maxSessions,
        ttlMs: this.budget.sessionTtlMs,
        maxStateBytes: this.budget.maxStateBytes,
      });
  }

  setAlgoHooks(hooks: AlgoRunnerHooks): void {
    this.algoHooks = hooks;
  }

  setEmbeddingProvider(provider: EmbeddingProvider | null): void {
    this.embeddingProvider = provider;
  }

  setSubModelProvider(provider: SubModelProvider | null): void {
    this.subModelProvider = provider;
  }

  get hasEmbeddingProvider(): boolean {
    return this.embeddingProvider !== null;
  }

  get hasSubModelProvider(): boolean {
    return this.subModelProvider !== null;
  }

  async execute(params: RlmExecuteParams): Promise<RlmExecResult> {
    const startMs = Date.now();
    const sessionId = this.sessionManager.resolveSessionId(params.rlmSessionId);

    if (params.resetState) {
      this.sessionManager.resetSession(sessionId);
    }

    const recursionDepth = params.recursionDepth ?? 0;
    if (recursionDepth > this.budget.maxRecursionDepth) {
      const preState = this.sessionManager.getStateObject(sessionId);
      const { summary, totalTokens } = buildStateSummary(preState);
      return {
        rlm_session_id: sessionId,
        ok: false,
        result: null,
        truncated: false,
        error: `Algorithm recursion depth limit exceeded (max ${this.budget.maxRecursionDepth}).`,
        logs: [],
        state_summary: summary,
        telemetry: {
          duration_ms: Date.now() - startMs,
          subcall_count: 0,
          off_context_tokens: totalTokens,
          return_tokens: 0,
          estimated_cost_usd: 0,
          sql_queries: 0,
          search_calls: 0,
          vec_search_calls: 0,
        },
      };
    }

    const timeoutMs = Math.max(
      100,
      Math.min(params.timeoutMs ?? this.budget.defaultTimeoutMs, this.budget.maxTimeoutMs)
    );
    const initialStateJson = this.sessionManager.getStateJson(sessionId);
    const paramsJson = JSON.stringify(params.params ?? {});

    const subModelGuard = new SubModelExecutionGuard(this.subModelProvider, {
      maxConcurrency: this.budget.maxConcurrency,
      maxSubCalls: params.maxSubCalls ?? this.budget.defaultMaxSubCalls,
      hardMaxSubCalls: this.budget.hardMaxSubCalls,
      maxInputChars: this.budget.maxSubCallInputChars,
      maxEstimatedCostUsd: this.budget.maxEstimatedCostUsd,
    });

    let sqlQueries = 0;
    let searchCalls = 0;
    let vecSearchCalls = 0;
    let fetchedOffContextTokens = 0;
    let nestedSubcalls = 0;
    let nestedCostUsd = 0;

    const handleRpc = async (method: string, args: Record<string, unknown>): Promise<unknown> => {
      switch (method) {
        case "threads.query": {
          sqlQueries += 1;
          const sql = String(args.sql ?? "");
          const opts = (args.opts as { maxRows?: number } | undefined) ?? {};
          const requestedRows =
            typeof opts.maxRows === "number" && Number.isFinite(opts.maxRows)
              ? Math.max(1, Math.min(opts.maxRows, this.budget.maxSqlRows))
              : this.budget.maxSqlRows;
          const res = await this.store.queryReadOnlySql(sql, {
            maxRows: requestedRows,
            maxBytes: this.budget.maxSqlBytes,
            timeoutMs: Math.min(5000, timeoutMs),
            maxSeq: params.watermarkSeq,
          });
          // Convert array rows into ergonomic object rows for JS filtering
          const objectRows = res.rows.map((rowArr) => {
            const obj: Record<string, unknown> = {};
            for (let i = 0; i < res.columns.length; i++) {
              obj[res.columns[i]!] = rowArr[i];
            }
            return obj;
          });
          const payload = {
            columns: res.columns,
            rows: objectRows,
            truncated: res.truncated,
          };
          fetchedOffContextTokens += estimateValueTokens(payload);
          return payload;
        }

        case "threads.search": {
          searchCalls += 1;
          const query = String(args.query ?? "");
          const opts = (args.opts as ThreadSearchOpts | undefined) ?? {};
          const limit = Math.max(1, Math.min(Number(opts.limit ?? 50), 100));
          const repoId = opts.repoId !== undefined ? opts.repoId : (params.repoId ?? null);
          if (opts.target === "episodes") {
            const hits = await this.store.searchEpisodes({
              query,
              repoId,
              allRepos: Boolean(opts.allRepos),
              agentId: opts.agentId,
              maxSeq: params.watermarkSeq,
              limit,
            });
            fetchedOffContextTokens += estimateValueTokens(hits);
            return hits;
          }
          const hits = await this.store.search({
            query,
            repoId,
            allRepos: Boolean(opts.allRepos),
            agentId: opts.agentId,
            eventTypes: opts.eventTypes as EventType[] | undefined,
            maxSeq: params.watermarkSeq,
            limit,
          });
          fetchedOffContextTokens += estimateValueTokens(hits);
          return hits;
        }

        case "threads.vecSearch": {
          vecSearchCalls += 1;
          if (!this.embeddingProvider) {
            return {
              available: false,
              hits: [],
              note: "Embeddings not configured; use threads.search() or threads.query().",
            };
          }
          const query = String(args.query ?? "").trim();
          if (!query) {
            return { available: true, hits: [] };
          }
          const opts = (args.opts as ThreadVecSearchOpts | undefined) ?? {};
          const limit = Math.max(1, Math.min(Number(opts.limit ?? 30), 200));
          const repoId = opts.repoId !== undefined ? opts.repoId : (params.repoId ?? null);
          const [queryVector] = await this.embeddingProvider.embed([query]);
          if (!queryVector) {
            return { available: true, hits: [] };
          }

          if (opts.target === "episodes") {
            const hits = await this.store.vectorSearchEpisodes({
              queryVector,
              model: this.embeddingProvider.model,
              repoId,
              allRepos: Boolean(opts.allRepos),
              agentId: opts.agentId,
              recencyWeight: opts.recencyWeight,
              halfLifeDays: opts.halfLifeDays,
              maxSeq: params.watermarkSeq,
              limit,
            });
            fetchedOffContextTokens += estimateValueTokens(hits);
            return { available: true, hits };
          }

          const hits = await this.store.vectorSearchEvents({
            queryVector,
            model: this.embeddingProvider.model,
            repoId,
            allRepos: Boolean(opts.allRepos),
            agentId: opts.agentId,
            eventTypes: opts.eventTypes as EventType[] | undefined,
            recencyWeight: opts.recencyWeight,
            halfLifeDays: opts.halfLifeDays,
            maxSeq: params.watermarkSeq,
            limit,
          });
          fetchedOffContextTokens += estimateValueTokens(hits);
          return { available: true, hits };
        }

        case "threads.readRange": {
          const fromSeq = Math.floor(Number(args.fromSeq ?? 1));
          const toSeq = Math.floor(Number(args.toSeq ?? fromSeq));
          const opts =
            (args.opts as { sessionId?: string; includeRaw?: boolean } | undefined) ?? {};
          const events = await this.store.readRange({
            fromSeq: Math.min(fromSeq, toSeq),
            toSeq: Math.max(fromSeq, toSeq),
            sessionId: opts.sessionId,
            maxSeq: params.watermarkSeq,
            limit: 200,
          });
          const shaped = events.map((ev) => {
            if (opts.includeRaw) return ev;
            const { raw_payload: _raw, ...rest } = ev;
            return rest;
          });
          fetchedOffContextTokens += estimateValueTokens(shaped);
          return shaped;
        }

        case "threads.describe": {
          const descriptions: Array<{ table: string; columns: string[]; rowCount: number }> = [];
          for (const table of KNOWN_MEMORY_TABLES) {
            try {
              const cntRes = await this.store.queryReadOnlySql(
                `SELECT COUNT(*) AS cnt FROM ${table}`,
                {
                  maxRows: 1,
                  maxBytes: 4096,
                  maxSeq: params.watermarkSeq,
                }
              );
              const rowCount = Number(cntRes.rows[0]?.[0] ?? 0);
              descriptions.push({
                table,
                columns: KNOWN_TABLE_COLUMNS[table] ?? [],
                rowCount,
              });
            } catch {
              // Skip if table unavailable
            }
          }
          return descriptions;
        }

        case "infer.run": {
          const prompt = String(args.prompt ?? "");
          const opts = (args.opts as SubModelCallOptions | undefined) ?? {};
          return subModelGuard.run(prompt, opts);
        }

        case "algos.search": {
          const query = String(args.query ?? "");
          const opts = (args.opts as { repoId?: string | null; limit?: number } | undefined) ?? {};
          const repoId = opts.repoId !== undefined ? opts.repoId : (params.repoId ?? null);
          const list = this.algoHooks
            ? await this.algoHooks.searchAlgorithms(query, { repoId, limit: opts.limit })
            : await this.store.searchRetrievalAlgorithms({
                query,
                repoId,
                includeCandidates: true,
                limit: opts.limit ?? 10,
              });
          return list.map((a) => ({
            algo_id: a.algo_id,
            slug: a.slug,
            version: a.version,
            title: a.title,
            intent_description: a.intent_description,
            params_schema: a.params_schema,
            status: a.status,
            helped_count: a.helped_count,
            missed_count: a.missed_count,
            avg_cost_usd: a.avg_cost_usd,
          }));
        }

        case "algos.run": {
          if (recursionDepth >= this.budget.maxRecursionDepth) {
            throw new Error(
              `Algorithm recursion depth limit reached (max ${this.budget.maxRecursionDepth}).`
            );
          }
          if (!this.algoHooks) {
            throw new Error("Algorithm runner hooks are not configured on this RlmExecutor.");
          }
          const slug = String(args.slug ?? "").trim();
          if (!slug) throw new Error("algos.run() requires a non-empty algorithm slug.");
          const algoParams =
            args.params && typeof args.params === "object"
              ? (args.params as Record<string, unknown>)
              : {};
          const runOut = await this.algoHooks.runAlgorithm(slug, algoParams, {
            rlmSessionId: `${sessionId}:nested:${recursionDepth + 1}`,
            repoId: params.repoId ?? null,
            watermarkSeq: params.watermarkSeq,
            recursionDepth: recursionDepth + 1,
            callerAgentId: "rlm-sandbox",
          });
          nestedSubcalls += runOut.exec.telemetry.subcall_count;
          nestedCostUsd += runOut.exec.telemetry.estimated_cost_usd;
          fetchedOffContextTokens += runOut.exec.telemetry.off_context_tokens;
          if (!runOut.exec.ok) {
            throw new Error(runOut.exec.error ?? `Nested algorithm '${slug}' failed.`);
          }
          return runOut.result;
        }

        default:
          throw new Error(`Unknown sandbox RPC method: ${method}`);
      }
    };

    const worker = new Worker(SANDBOX_WORKER_SOURCE, {
      eval: true,
      workerData: {
        code: params.code,
        initialStateJson,
        paramsJson,
      },
      resourceLimits: {
        maxOldGenerationSizeMb: this.budget.workerMaxOldGenMb,
        maxYoungGenerationSizeMb: this.budget.workerMaxYoungGenMb,
      },
    });

    type RawOutcome = {
      ok: boolean;
      resultJson?: string;
      stateJson?: string;
      error?: string;
      logs?: string[];
      timedOut?: boolean;
    };

    const outcome = await new Promise<RawOutcome>((resolve) => {
      let settled = false;
      const finish = (val: RawOutcome) => {
        if (settled) return;
        settled = true;
        clearTimeout(timer);
        resolve(val);
      };

      const timer = setTimeout(() => {
        void worker.terminate();
        finish({
          ok: false,
          timedOut: true,
          error: `RLM execution timed out after ${timeoutMs}ms (worker terminated; state rolled back).`,
          logs: [],
        });
      }, timeoutMs);
      timer.unref?.();

      worker.on("message", (msg: WorkerRpcRequest | WorkerDoneMessage) => {
        if (!msg || typeof msg !== "object") return;
        if (msg.type === "done") {
          try {
            const parsed = JSON.parse(msg.outcomeJson) as RawOutcome;
            finish(parsed);
          } catch (e) {
            finish({
              ok: false,
              error: `Failed to parse worker outcome: ${e instanceof Error ? e.message : String(e)}`,
              logs: [],
            });
          }
          return;
        }

        if (msg.type === "rpc_req") {
          void (async () => {
            try {
              const parsedArgs = JSON.parse(msg.argsJson || "{}") as Record<string, unknown>;
              const data = await handleRpc(msg.method, parsedArgs);
              if (!settled) {
                worker.postMessage({
                  type: "rpc_res",
                  id: msg.id,
                  ok: true,
                  dataJson: JSON.stringify(data === undefined ? null : data),
                });
              }
            } catch (err) {
              if (!settled) {
                worker.postMessage({
                  type: "rpc_res",
                  id: msg.id,
                  ok: false,
                  error: err instanceof Error ? err.message : String(err),
                });
              }
            }
          })();
        }
      });

      worker.on("error", (err) => {
        finish({
          ok: false,
          error: `Sandbox worker error: ${err instanceof Error ? err.message : String(err)}`,
          logs: [],
        });
      });

      worker.on("exit", (exitCode) => {
        if (!settled) {
          finish({
            ok: false,
            error:
              exitCode === 0
                ? "Sandbox worker exited before returning a result."
                : `Sandbox worker terminated abnormally (exit code ${exitCode}; likely out of memory or killed).`,
            logs: [],
          });
        }
      });
    });

    // Always terminate the worker once settled
    try {
      await worker.terminate();
    } catch {
      // ignore
    }

    const durationMs = Date.now() - startMs;
    const totalSubcalls = subModelGuard.subcallCount + nestedSubcalls;
    const totalCost = subModelGuard.estimatedCostUsd + nestedCostUsd;

    if (!outcome.ok) {
      // Transactional rollback: preserve pre-turn state untouched
      const preState = this.sessionManager.getStateObject(sessionId);
      const { summary, totalTokens } = buildStateSummary(preState);
      return {
        rlm_session_id: sessionId,
        ok: false,
        result: null,
        truncated: false,
        error: outcome.error ?? "Unknown RLM execution error.",
        logs: outcome.logs ?? [],
        state_summary: summary,
        telemetry: {
          duration_ms: durationMs,
          subcall_count: totalSubcalls,
          off_context_tokens: Math.max(totalTokens, fetchedOffContextTokens),
          return_tokens: 0,
          estimated_cost_usd: totalCost,
          sql_queries: sqlQueries,
          search_calls: searchCalls,
          vec_search_calls: vecSearchCalls,
        },
      };
    }

    // Commit updated state (enforcing 32 MB cap; rolls back automatically if exceeded)
    const nextStateJson = outcome.stateJson ?? "{}";
    try {
      this.sessionManager.commitStateJson(sessionId, nextStateJson);
    } catch (err) {
      const preState = this.sessionManager.getStateObject(sessionId);
      const { summary, totalTokens } = buildStateSummary(preState);
      return {
        rlm_session_id: sessionId,
        ok: false,
        result: null,
        truncated: false,
        error: err instanceof Error ? err.message : String(err),
        logs: outcome.logs ?? [],
        state_summary: summary,
        telemetry: {
          duration_ms: durationMs,
          subcall_count: totalSubcalls,
          off_context_tokens: Math.max(totalTokens, fetchedOffContextTokens),
          return_tokens: 0,
          estimated_cost_usd: totalCost,
          sql_queries: sqlQueries,
          search_calls: searchCalls,
          vec_search_calls: vecSearchCalls,
        },
      };
    }

    const committedState = this.sessionManager.getStateObject(sessionId);
    const { summary: stateSummary, totalTokens: stateTokens } = buildStateSummary(committedState);

    // Enforce root return cap (8 KB) to protect root agent's context window
    const rawResultJson = outcome.resultJson ?? "null";
    const resultBytes = Buffer.byteLength(rawResultJson, "utf8");
    let finalResult: unknown;
    let truncated = false;
    let warning: string | undefined;
    let returnTokens = Math.ceil(rawResultJson.length / 4);

    if (resultBytes > this.budget.maxReturnBytes) {
      truncated = true;
      const previewBudget = Math.max(512, this.budget.maxReturnBytes - 512);
      const previewStr = rawResultJson.slice(0, previewBudget);
      finalResult = {
        _truncated: true,
        original_bytes: resultBytes,
        max_bytes: this.budget.maxReturnBytes,
        preview: `${previewStr}...[TRUNCATED]`,
      };
      warning = `Return payload (${resultBytes} bytes) exceeded the ${this.budget.maxReturnBytes}-byte root context cap and was truncated. Keep raw rows in \`state\` and distill them off-context before returning.`;
      returnTokens = estimateValueTokens(finalResult);
    } else {
      try {
        finalResult = JSON.parse(rawResultJson);
      } catch {
        finalResult = rawResultJson;
      }
    }

    return {
      rlm_session_id: sessionId,
      ok: true,
      result: finalResult,
      truncated,
      ...(warning ? { warning } : {}),
      logs: outcome.logs ?? [],
      state_summary: stateSummary,
      telemetry: {
        duration_ms: durationMs,
        subcall_count: totalSubcalls,
        off_context_tokens: Math.max(stateTokens, fetchedOffContextTokens),
        return_tokens: returnTokens,
        estimated_cost_usd: totalCost,
        sql_queries: sqlQueries,
        search_calls: searchCalls,
        vec_search_calls: vecSearchCalls,
      },
    };
  }
}
