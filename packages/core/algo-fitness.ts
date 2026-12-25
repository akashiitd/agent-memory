import type { AlgorithmStatus, RetrievalAlgorithm } from "./types.js";

/**
 * Computes lifecycle transitions per Part 2 Section 5.4:
 * - candidate -> verified: helped_count >= 2 && error_rate < 0.2 && helped/(helped+missed) >= 0.65
 * - verified -> promoted:  helped_count >= 3 && error_rate < 0.2 && helped/(helped+missed) >= 0.75
 * - any non-deprecated -> deprecated: (missed_count + error_count) >= 3 && helped_ratio < 0.35
 */
export function computeNextAlgorithmStatus(algo: {
  status: AlgorithmStatus;
  run_count: number;
  helped_count: number;
  missed_count: number;
  error_count: number;
}): AlgorithmStatus {
  const { status, run_count, helped_count, missed_count, error_count } = algo;
  if (status === "deprecated") return "deprecated";

  const feedbackTotal = helped_count + missed_count;
  const helpedRatio = feedbackTotal > 0 ? helped_count / feedbackTotal : 0;
  const totalOutcomes = helped_count + missed_count + error_count;
  const overallHelpedRatio = totalOutcomes > 0 ? helped_count / totalOutcomes : 0;
  const errorRate = run_count > 0 ? error_count / run_count : 0;

  if (missed_count + error_count >= 3 && overallHelpedRatio < 0.35) {
    return "deprecated";
  }

  if (
    status === "verified" &&
    helped_count >= 3 &&
    errorRate < 0.2 &&
    helpedRatio >= 0.75
  ) {
    return "promoted";
  }

  if (
    status === "candidate" &&
    helped_count >= 2 &&
    errorRate < 0.2 &&
    helpedRatio >= 0.65
  ) {
    return "verified";
  }

  return status;
}

/**
 * Computes a combined ranking score (higher is better) combining text/vector relevance
 * with empirical win rate, status boost, and cost efficiency.
 */
export function computeAlgorithmRankScore(
  algo: RetrievalAlgorithm,
  relevanceScore: number
): number {
  const statusBoost =
    algo.status === "promoted"
      ? 0.35
      : algo.status === "verified"
        ? 0.2
        : algo.status === "candidate"
          ? 0.05
          : -0.5;

  const feedbackTotal = algo.helped_count + algo.missed_count;
  // Bayesian smoothed win rate with prior 0.5
  const winRate = (algo.helped_count + 1) / (feedbackTotal + 2);
  const errorPenalty = algo.run_count > 0 ? (algo.error_count / algo.run_count) * 0.4 : 0;
  const costPenalty = Math.min(0.15, algo.avg_cost_usd * 0.5);

  return relevanceScore + statusBoost + winRate * 0.3 - errorPenalty - costPenalty;
}
