import type { MemoryStore } from "../core/index.js";
import type { AlgorithmManager } from "./algorithms.js";
import type {
  ReplayCheckpoint,
  ReplayComparisonResult,
  ReplayVersionMetrics,
  SubModelProvider,
} from "./types.js";

const STOP_WORDS = new Set([
  "missed",
  "rule",
  "about",
  "should",
  "have",
  "found",
  "need",
  "needs",
  "with",
  "that",
  "this",
  "from",
  "into",
  "when",
  "what",
  "were",
  "been",
  "also",
  "very",
  "more",
  "less",
  "only",
  "just",
  "than",
  "then",
  "they",
  "them",
  "their",
  "there",
  "here",
  "your",
  "ours",
  "noisy",
  "helped",
  "good",
  "great",
  "worked",
  "missing",
  "expected",
  "include",
  "including",
]);

/**
 * Extracts deterministic expected terms from a feedback note (e.g.
 * `Missed rule about "runnable example"` -> `["runnable example"]`, or
 * `Missed rule about runnable example` -> `["runnable", "example"]`).
 */
export function extractExpectedTermsFromNote(note?: string | null): string[] {
  if (!note || !note.trim()) return [];
  const quoted: string[] = [];
  const quoteRegex = /["'`]([^"'`]{2,80})["'`]/g;
  let m: RegExpExecArray | null;
  while ((m = quoteRegex.exec(note)) !== null) {
    const phrase = m[1]!.trim();
    if (phrase) quoted.push(phrase);
  }
  if (quoted.length > 0) return quoted;

  const words = note
    .toLowerCase()
    .split(/[^a-z0-9_/-]+/)
    .filter((w) => w.length >= 4 && !STOP_WORDS.has(w));
  return Array.from(new Set(words)).slice(0, 6);
}

function isSubstantiveResult(result: unknown): boolean {
  if (result === null || result === undefined) return false;
  if (typeof result === "string") return result.trim().length > 0;
  if (Array.isArray(result)) return result.length > 0;
  if (typeof result === "object") {
    const obj = result as Record<string, unknown>;
    const vals = Object.values(obj);
    if (vals.length === 0) return false;
    // Check if every array field is empty and no non-empty string field carries content
    const hasArrayItems = vals.some((v) => Array.isArray(v) && v.length > 0);
    const hasNonEmptyScalar = vals.some(
      (v) =>
        (typeof v === "string" && v.trim().length > 8) ||
        (typeof v === "object" && v !== null && !Array.isArray(v) && Object.keys(v).length > 0)
    );
    return hasArrayItems || hasNonEmptyScalar;
  }
  return Boolean(result);
}

export interface ReplayEvalOptions {
  slug: string;
  baselineVersion: number;
  candidateVersion: number;
  checkpoints?: ReplayCheckpoint[];
  autoPromote?: boolean;
  judgeProvider?: SubModelProvider | null;
  scorer?: (params: {
    checkpoint: ReplayCheckpoint;
    result: unknown;
    ok: boolean;
  }) => Promise<boolean> | boolean;
  timeoutMs?: number;
}

/**
 * Closed-loop replay evaluator (Part 2 Section 5.6).
 * Replays baseline (v1) and candidate (v2) clamped strictly to each checkpoint's
 * historical `watermark_seq` so there is zero future leakage.
 */
export class ReplayEvaluator {
  constructor(
    private readonly store: MemoryStore,
    private readonly manager: AlgorithmManager
  ) {}

  async loadCheckpointsFromHistory(slug: string, limit = 25): Promise<ReplayCheckpoint[]> {
    const runs = await this.store.listAlgorithmRuns({ slug, limit: Math.max(limit * 2, 50) });
    const withFeedback = runs.filter((r) => r.feedback !== null);
    const sourceRuns = withFeedback.length > 0 ? withFeedback : runs;

    return sourceRuns.slice(0, limit).map((r) => ({
      checkpointId: `run_${r.run_id}`,
      watermarkSeq: r.watermark_seq,
      params: r.params,
      repoId: r.repo_id,
      expectedTerms:
        r.feedback === "missed" || r.feedback === "noisy"
          ? extractExpectedTermsFromNote(r.feedback_note)
          : undefined,
      feedback: r.feedback,
      feedbackNote: r.feedback_note,
      sourceRunId: r.run_id,
    }));
  }

  private async scoreCheckpoint(
    checkpoint: ReplayCheckpoint,
    result: unknown,
    ok: boolean,
    opts: Pick<ReplayEvalOptions, "scorer" | "judgeProvider">
  ): Promise<boolean> {
    if (!ok) return false;
    if (opts.scorer) {
      return Boolean(await opts.scorer({ checkpoint, result, ok }));
    }

    const serialized =
      typeof result === "string" ? result : JSON.stringify(result ?? null) ?? "";
    const lower = serialized.toLowerCase();

    if (checkpoint.expectedTerms && checkpoint.expectedTerms.length > 0) {
      const matched = checkpoint.expectedTerms.filter((t) =>
        lower.includes(t.toLowerCase())
      ).length;
      if (matched === checkpoint.expectedTerms.length) return true;
      if (!opts.judgeProvider) return false;
    }

    if (opts.judgeProvider && checkpoint.feedbackNote) {
      try {
        const judged = await opts.judgeProvider.run<{ passed: boolean }>(
          `Evaluate whether the retrieval output satisfies the user requirement.\nRequirement: ${checkpoint.feedbackNote}\nOutput:\n${serialized.slice(0, 3000)}`,
          {
            schema: {
              type: "object",
              properties: { passed: { type: "boolean" } },
              required: ["passed"],
            },
          }
        );
        return Boolean(judged.output?.passed);
      } catch {
        // Fallback to deterministic substantive check
      }
    }

    return isSubstantiveResult(result);
  }

  private async evaluateVersion(
    slug: string,
    version: number,
    checkpoints: ReplayCheckpoint[],
    opts: Pick<ReplayEvalOptions, "scorer" | "judgeProvider" | "timeoutMs">
  ): Promise<ReplayVersionMetrics> {
    const algo = await this.store.getRetrievalAlgorithm(slug, version);
    if (!algo) {
      throw new Error(`Retrieval algorithm '${slug}' v${version} not found.`);
    }

    const details: ReplayVersionMetrics["details"] = [];
    let passedCount = 0;
    let errorCount = 0;
    let totalDuration = 0;
    let totalSubcalls = 0;
    let totalReturnTokens = 0;
    let totalCost = 0;

    for (const cp of checkpoints) {
      const out = await this.manager.runAlgorithm({
        slug,
        version,
        params: cp.params,
        repoId: cp.repoId ?? null,
        rlmSessionId: `replay_${slug}_v${version}_${cp.checkpointId}`,
        watermarkSeq: cp.watermarkSeq,
        timeoutMs: opts.timeoutMs,
        callerAgentId: "replay-eval",
        recordRun: false,
      });

      const ok = out.exec.ok;
      if (!ok) errorCount += 1;

      const passed = await this.scoreCheckpoint(cp, out.result, ok, opts);
      if (passed) passedCount += 1;

      totalDuration += out.exec.telemetry.duration_ms;
      totalSubcalls += out.exec.telemetry.subcall_count;
      totalReturnTokens += out.exec.telemetry.return_tokens;
      totalCost += out.exec.telemetry.estimated_cost_usd;

      const preview = ok
        ? (typeof out.result === "string"
            ? out.result
            : JSON.stringify(out.result ?? null) ?? ""
          ).slice(0, 240)
        : (out.exec.error ?? "error");

      details.push({
        checkpointId: cp.checkpointId,
        watermarkSeq: cp.watermarkSeq,
        ok,
        passed,
        durationMs: out.exec.telemetry.duration_ms,
        subcalls: out.exec.telemetry.subcall_count,
        returnTokens: out.exec.telemetry.return_tokens,
        costUsd: out.exec.telemetry.estimated_cost_usd,
        ...(ok ? {} : { error: out.exec.error }),
        preview,
      });
    }

    const n = Math.max(1, checkpoints.length);
    return {
      algoId: algo.algo_id,
      slug: algo.slug,
      version: algo.version,
      checkpointsEvaluated: checkpoints.length,
      passedCount,
      hitRate: checkpoints.length > 0 ? passedCount / checkpoints.length : 0,
      errorCount,
      avgDurationMs: totalDuration / n,
      avgSubcalls: totalSubcalls / n,
      avgReturnTokens: totalReturnTokens / n,
      avgCostUsd: totalCost / n,
      details,
    };
  }

  async compareVersions(opts: ReplayEvalOptions): Promise<ReplayComparisonResult> {
    const checkpoints =
      opts.checkpoints && opts.checkpoints.length > 0
        ? opts.checkpoints
        : await this.loadCheckpointsFromHistory(opts.slug);

    if (checkpoints.length === 0) {
      throw new Error(
        `No historical run checkpoints found for '${opts.slug}'. Run the algorithm and record feedback (or supply explicit checkpoints) first.`
      );
    }

    const baseline = await this.evaluateVersion(
      opts.slug,
      opts.baselineVersion,
      checkpoints,
      opts
    );
    const candidate = await this.evaluateVersion(
      opts.slug,
      opts.candidateVersion,
      checkpoints,
      opts
    );

    let winner: "candidate" | "baseline" | "tie" = "tie";
    let shouldPromoteCandidate = false;
    let reason = "Candidate and baseline tied on hit rate and resource efficiency.";

    if (candidate.hitRate > baseline.hitRate && candidate.errorCount <= baseline.errorCount) {
      winner = "candidate";
      shouldPromoteCandidate = true;
      reason = `v${candidate.version} improved hit rate (${(candidate.hitRate * 100).toFixed(0)}% vs ${(baseline.hitRate * 100).toFixed(0)}%).`;
    } else if (baseline.hitRate > candidate.hitRate) {
      winner = "baseline";
      reason = `v${baseline.version} achieved higher hit rate (${(baseline.hitRate * 100).toFixed(0)}% vs ${(candidate.hitRate * 100).toFixed(0)}%).`;
    } else if (candidate.errorCount < baseline.errorCount) {
      winner = "candidate";
      shouldPromoteCandidate = true;
      reason = `v${candidate.version} matched hit rate with fewer errors (${candidate.errorCount} vs ${baseline.errorCount}).`;
    } else if (candidate.errorCount > baseline.errorCount) {
      winner = "baseline";
      reason = `v${baseline.version} matched hit rate with fewer errors (${baseline.errorCount} vs ${candidate.errorCount}).`;
    } else {
      // Equal hit rate and errors: compare cost, sub-calls, and root return tokens
      const cheaperCost = candidate.avgCostUsd < baseline.avgCostUsd - 1e-6;
      const fewerSubcalls = candidate.avgSubcalls < baseline.avgSubcalls;
      const leanerTokens = candidate.avgReturnTokens < baseline.avgReturnTokens * 0.9;

      if (cheaperCost || fewerSubcalls || leanerTokens) {
        winner = "candidate";
        shouldPromoteCandidate = true;
        reason = `v${candidate.version} matched hit rate (${(candidate.hitRate * 100).toFixed(0)}%) with lower resource cost/tokens.`;
      } else if (
        baseline.avgCostUsd < candidate.avgCostUsd - 1e-6 ||
        baseline.avgSubcalls < candidate.avgSubcalls ||
        baseline.avgReturnTokens < candidate.avgReturnTokens * 0.9
      ) {
        winner = "baseline";
        reason = `v${baseline.version} matched hit rate with lower resource cost/tokens.`;
      }
    }

    let promoted = false;
    if (opts.autoPromote && shouldPromoteCandidate) {
      await this.store.updateAlgorithmStatus(candidate.algoId, "promoted");
      promoted = true;
    }

    return {
      slug: opts.slug,
      baseline,
      candidate,
      winner,
      shouldPromoteCandidate,
      reason,
      promoted,
      checkpoints,
    };
  }
}
