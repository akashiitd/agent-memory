import { mkdirSync, writeFileSync } from "node:fs";
import path from "node:path";
import type {
  CanonicalEvent,
  EpisodeSummary,
  HotCacheEntry,
  MemoryStore,
  RetrievalAlgorithm,
} from "../core/index.js";
import {
  createEmbeddingProviderFromEnv,
  type EmbeddingProvider,
} from "../rlm/index.js";

export type EpisodeSummarizer = (
  events: CanonicalEvent[]
) => Promise<{ title: string; summary: string }> | { title: string; summary: string };

export interface BackgroundIndexerOptions {
  store: MemoryStore;
  idleMs?: number;
  batchThreshold?: number;
  keepTopKHotCache?: number;
  summarizer?: EpisodeSummarizer;
  embeddingProvider?: EmbeddingProvider | null;
  l0ContextRepos?: Map<string, string>; // repo_id -> abs repo root for optional .agent-memory/l0-context.md
}

const ERROR_SIGNATURE_REGEX =
  /\b(?:[A-Z][a-zA-Z0-9]*Error|Exception|FAIL(?:ED)?|ECONNREFUSED|ENOENT|ETIMEDOUT|AssertionError|TypeError|ReferenceError|SyntaxError|SQLITE_[A-Z_]+|TS\d{4}|ERR_[A-Z0-9_]+)\b[^\n]{0,120}/i;

const PASS_SIGNATURE_REGEX =
  /\b(?:PASS(?:ED)?|all tests passed|0 failed|fixed|resolved|succeeded|build succeeded|compiled successfully)\b/i;

function firstSentence(text: string, maxLen = 120): string {
  const clean = text.replace(/\s+/g, " ").trim();
  if (!clean) return "";
  const dot = clean.search(/[.!?\n]/);
  const candidate = dot > 12 && dot < maxLen ? clean.slice(0, dot + 1) : clean;
  return candidate.length > maxLen ? `${candidate.slice(0, maxLen - 1)}…` : candidate;
}

/**
 * Zero-cost deterministic high-scent episode summarizer.
 * Preserves entity names, file paths, error signatures, commits, and decisions.
 */
export function defaultRuleBasedSummarizer(events: CanonicalEvent[]): {
  title: string;
  summary: string;
} {
  const decision = [...events].reverse().find((e) => e.event_type === "decision");
  const commit = [...events].reverse().find((e) => e.event_type === "git_commit");
  const lastAgent = [...events].reverse().find((e) => e.event_type === "agent_msg");
  const firstUser = events.find((e) => e.event_type === "user_msg");
  const lastTest = [...events].reverse().find((e) => e.event_type === "test_run");
  const lastTool = [...events].reverse().find((e) => e.event_type === "tool_result");

  const files = Array.from(new Set(events.flatMap((e) => e.files_touched)));
  const fileSuffix =
    files.length > 0
      ? ` [files: ${files.slice(0, 4).join(", ")}${files.length > 4 ? ` +${files.length - 4}` : ""}]`
      : "";

  let titleSource =
    decision?.searchable_text ||
    commit?.searchable_text ||
    lastAgent?.searchable_text ||
    firstUser?.searchable_text ||
    lastTool?.searchable_text ||
    events[0]?.searchable_text ||
    `Session activity (${events.length} events)`;

  const title = firstSentence(titleSource, 100);

  const parts: string[] = [];
  if (firstUser && firstUser.searchable_text.trim()) {
    parts.push(`Task: ${firstSentence(firstUser.searchable_text, 120)}`);
  }
  if (decision && decision.searchable_text.trim()) {
    parts.push(`Decision: ${firstSentence(decision.searchable_text, 160)}`);
  }
  if (commit && commit.searchable_text.trim()) {
    parts.push(`Commit: ${firstSentence(commit.searchable_text, 120)}`);
  }
  if (lastTest && lastTest.searchable_text.trim()) {
    parts.push(`Tests: ${firstSentence(lastTest.searchable_text, 120)}`);
  }
  if (parts.length === 0 && lastAgent?.searchable_text.trim()) {
    parts.push(firstSentence(lastAgent.searchable_text, 200));
  }
  if (parts.length === 0 && lastTool?.searchable_text.trim()) {
    parts.push(firstSentence(lastTool.searchable_text, 200));
  }
  if (parts.length === 0) {
    parts.push(`${events.length} events recorded by ${events[0]?.agent_id ?? "agent"}`);
  }

  const summary = `${parts.join(" | ")}${fileSuffix}`;
  return { title, summary };
}

function extractErrorResolutions(
  events: CanonicalEvent[]
): Array<{ errorSignature: string; fixSummary: string; startSeq: number; endSeq: number; ts: string }> {
  const results: Array<{
    errorSignature: string;
    fixSummary: string;
    startSeq: number;
    endSeq: number;
    ts: string;
  }> = [];

  let openError: { signature: string; startSeq: number } | null = null;

  for (const ev of events) {
    const seq = ev.seq ?? 0;
    const text = ev.searchable_text;
    const isErrorEvent =
      (ev.event_type === "test_run" || ev.event_type === "tool_result") &&
      (ERROR_SIGNATURE_REGEX.test(text) ||
        ev.raw_payload.exitCode === 1 ||
        ev.raw_payload.isError === true ||
        ev.raw_payload.success === false);

    if (isErrorEvent && !openError) {
      const m = ERROR_SIGNATURE_REGEX.exec(text);
      openError = {
        signature: (m ? m[0] : firstSentence(text, 100)).trim(),
        startSeq: seq,
      };
      continue;
    }

    if (openError) {
      const isResolution =
        ev.event_type === "git_commit" ||
        ev.event_type === "decision" ||
        ((ev.event_type === "test_run" ||
          ev.event_type === "tool_result" ||
          ev.event_type === "agent_msg") &&
          PASS_SIGNATURE_REGEX.test(text) &&
          !isErrorEvent);

      if (isResolution) {
        results.push({
          errorSignature: openError.signature,
          fixSummary: firstSentence(text, 180),
          startSeq: openError.startSeq,
          endSeq: seq,
          ts: ev.ts,
        });
        openError = null;
      }
    }
  }

  return results;
}

function estimateTokens(text: string): number {
  return Math.ceil(text.length / 4);
}

/**
 * Renders the L0 Hot Cache into a compact Markdown block strictly budgeted
 * to ~600-800 tokens across the 3 sections (Section 7.2):
 *  1. Global User Preferences (~150 tokens)
 *  2. Repo Rules & Commands (~350 tokens)
 *  3. Latest Cross-Agent Branch Handoff (~250 tokens)
 */
export function renderL0Markdown(params: {
  entries: HotCacheEntry[];
  latestEpisode?: EpisodeSummary | null;
  promotedAlgorithms?: RetrievalAlgorithm[];
  repoId?: string | null;
  branch?: string | null;
  maxTokens?: number;
}): string {
  const maxTokens = params.maxTokens ?? 780;
  const globalEntries = params.entries.filter((e) => e.scope_type === "global");
  const repoEntries = params.entries.filter((e) => e.scope_type === "repo");
  const branchEntries = params.entries.filter(
    (e) => e.scope_type === "branch" && !e.cache_key.endsWith(":handoff")
  );
  const handoffEntry = params.entries.find(
    (e) => e.scope_type === "branch" && e.cache_key.endsWith(":handoff")
  );

  const lines: string[] = [];
  const scopeDesc = params.repoId
    ? `${params.repoId}${params.branch ? ` @ ${params.branch}` : ""}`
    : "global";
  lines.push(`# Shared Agent Memory (L0 Hot Cache — ${scopeDesc})`);
  lines.push("");

  const renderSection = (
    heading: string,
    items: HotCacheEntry[],
    sectionBudget: number
  ): void => {
    if (items.length === 0) return;
    lines.push(`## ${heading}`);
    let used = 0;
    for (const item of items) {
      const seqRef =
        item.source_seqs.length > 0 ? ` [seq ${item.source_seqs.join(", ")}]` : "";
      const line = `- **${item.label}**: ${item.value}${seqRef}`;
      const t = estimateTokens(line);
      if (used > 0 && used + t > sectionBudget) break;
      lines.push(line);
      used += t;
    }
    lines.push("");
  };

  renderSection("Global User Preferences", globalEntries, Math.min(150, maxTokens));
  renderSection("Repo Rules & Commands", repoEntries, Math.min(350, maxTokens));

  // Section 3: Latest Cross-Agent Branch Handoff
  const handoffLines: string[] = [];
  if (handoffEntry) {
    const seqRef =
      handoffEntry.source_seqs.length > 0
        ? ` [seq ${handoffEntry.source_seqs[0]}..${handoffEntry.source_seqs[handoffEntry.source_seqs.length - 1]}]`
        : "";
    handoffLines.push(`- **${handoffEntry.label}**: ${handoffEntry.value}${seqRef}`);
  } else if (params.latestEpisode) {
    const ep = params.latestEpisode;
    const files = ep.files.length > 0 ? ` (${ep.files.slice(0, 4).join(", ")})` : "";
    handoffLines.push(
      `- [${ep.created_at} | ${ep.agent_id} | seq ${ep.start_seq}..${ep.end_seq}] **${ep.title}**${files}: ${ep.summary}`
    );
  }

  for (const b of branchEntries) {
    const seqRef =
      b.source_seqs.length > 0 ? ` [seq ${b.source_seqs.join(", ")}]` : "";
    handoffLines.push(`- **${b.label}**: ${b.value}${seqRef}`);
  }

  if (handoffLines.length > 0) {
    lines.push("## Latest Cross-Agent Branch Handoff");
    let used = 0;
    for (const hl of handoffLines) {
      const t = estimateTokens(hl);
      if (used > 0 && used + t > 250) break;
      lines.push(hl);
      used += t;
    }
    lines.push("");
  }

  // Section 4 (Part 2 Strange Loop): Promoted Retrieval Algorithm Hints (~80 tokens max)
  if (params.promotedAlgorithms && params.promotedAlgorithms.length > 0) {
    lines.push("## Verified Retrieval Algorithms (L1.5 — 1-Call Recipes)");
    let used = 0;
    for (const algo of params.promotedAlgorithms) {
      const totalFb = algo.helped_count + algo.missed_count;
      const pct =
        totalFb > 0 ? `, ${Math.round((algo.helped_count / totalFb) * 100)}% helpful` : "";
      const shortIntent = firstSentence(algo.intent_description, 96);
      const line = `- \`${algo.slug}\` (v${algo.version}${pct}): ${shortIntent}`;
      const t = estimateTokens(line);
      if (used > 0 && used + t > 85) break;
      lines.push(line);
      used += t;
    }
    lines.push("");
  }

  if (lines.length <= 2) {
    lines.push("_No active L0 entries yet. Use `memory_index` or `memory_search` to inspect L1/L2 history._");
  }

  let output = lines.join("\n").trim();
  const maxChars = maxTokens * 4;
  if (output.length > maxChars) {
    output = `${output.slice(0, maxChars - 16)}\n...(truncated)`;
  }
  return output;
}

export interface OpenAICompatibleSummarizerConfig {
  endpointUrl: string; // e.g. http://127.0.0.1:1234/v1/chat/completions or https://api.openai.com/v1/chat/completions
  model: string;
  apiKey?: string;
  timeoutMs?: number;
}

/**
 * Optional OpenAI-compatible LLM episode summarizer (works with local LM Studio,
 * Ollama, LiteLLM, or OpenAI). Always falls back cleanly to the zero-cost
 * deterministic rule-based summarizer if unreachable or malformed.
 */
export function createOpenAICompatibleSummarizer(
  config: OpenAICompatibleSummarizerConfig
): EpisodeSummarizer {
  const timeoutMs = config.timeoutMs ?? 8000;
  return async (events: CanonicalEvent[]) => {
    const fallback = defaultRuleBasedSummarizer(events);
    try {
      const files = Array.from(new Set(events.flatMap((e) => e.files_touched))).slice(0, 10);
      const excerpt = events
        .slice(-12)
        .map((e) => `[${e.event_type}] ${e.searchable_text.replace(/\s+/g, " ").slice(0, 260)}`)
        .join("\n");

      const headers: Record<string, string> = { "content-type": "application/json" };
      if (config.apiKey) headers.authorization = `Bearer ${config.apiKey}`;

      const resp = await fetch(config.endpointUrl, {
        method: "POST",
        headers,
        signal: AbortSignal.timeout(timeoutMs),
        body: JSON.stringify({
          model: config.model,
          temperature: 0.1,
          max_tokens: 180,
          messages: [
            {
              role: "system",
              content:
                'Summarize a coding agent episode as strict JSON: {"title":"<=90 chars","summary":"1-2 concise high-scent sentences mentioning exact files, errors, and outcome"}. Output JSON only.',
            },
            {
              role: "user",
              content: `Agent: ${events[0]?.agent_id ?? "agent"}\nFiles: ${files.join(", ") || "none"}\nEvents:\n${excerpt}`,
            },
          ],
        }),
      });
      if (!resp.ok) return fallback;
      const data = (await resp.json()) as {
        choices?: Array<{ message?: { content?: string } }>;
      };
      const raw = data.choices?.[0]?.message?.content?.trim();
      if (!raw) return fallback;
      const jsonMatch = /\{[\s\S]*\}/.exec(raw);
      if (!jsonMatch) return fallback;
      const parsed = JSON.parse(jsonMatch[0]) as { title?: unknown; summary?: unknown };
      if (typeof parsed.title === "string" && typeof parsed.summary === "string") {
        return {
          title: parsed.title.trim().slice(0, 120) || fallback.title,
          summary: parsed.summary.trim().slice(0, 400) || fallback.summary,
        };
      }
      return fallback;
    } catch {
      return fallback;
    }
  };
}

export function createSummarizerFromEnv(): EpisodeSummarizer {
  const endpointUrl = process.env.AGENT_MEMORY_SUMMARIZER_URL;
  const model = process.env.AGENT_MEMORY_SUMMARIZER_MODEL;
  if (endpointUrl && model) {
    return createOpenAICompatibleSummarizer({
      endpointUrl,
      model,
      apiKey: process.env.AGENT_MEMORY_SUMMARIZER_API_KEY,
    });
  }
  return defaultRuleBasedSummarizer;
}

export class BackgroundIndexer {
  private readonly store: MemoryStore;
  private readonly idleMs: number;
  private readonly batchThreshold: number;
  private readonly keepTopKHotCache: number;
  private readonly summarizer: EpisodeSummarizer;
  private embeddingProvider: EmbeddingProvider | null;
  private readonly l0ContextRepos: Map<string, string>;

  private readonly pendingCounts = new Map<string, number>();
  private readonly idleTimers = new Map<string, ReturnType<typeof setTimeout>>();

  constructor(options: BackgroundIndexerOptions) {
    this.store = options.store;
    this.idleMs = options.idleMs ?? 60_000;
    this.batchThreshold = options.batchThreshold ?? 25;
    this.keepTopKHotCache = options.keepTopKHotCache ?? 15;
    this.summarizer = options.summarizer ?? createSummarizerFromEnv();
    this.embeddingProvider =
      options.embeddingProvider !== undefined
        ? options.embeddingProvider
        : createEmbeddingProviderFromEnv();
    this.l0ContextRepos = options.l0ContextRepos ?? new Map();
  }

  registerL0ContextRepo(repoId: string, repoRoot: string): void {
    this.l0ContextRepos.set(repoId, repoRoot);
  }

  setEmbeddingProvider(provider: EmbeddingProvider | null): void {
    this.embeddingProvider = provider;
  }

  /**
   * Called by WriteQueue right after events commit to L2.
   * Performs immediate L0 watched-file invalidation and schedules/triggers L1 indexing.
   */
  async onEventsCommitted(events: CanonicalEvent[]): Promise<void> {
    if (events.length === 0) return;

    // 1. Watched-file L0 invalidation for file_diff / git_commit events
    const touchedByRepo = new Map<string, Set<string>>();
    for (const ev of events) {
      if (
        (ev.event_type === "file_diff" || ev.event_type === "git_commit") &&
        ev.files_touched.length > 0
      ) {
        const key = ev.repo_id ?? "__global__";
        let set = touchedByRepo.get(key);
        if (!set) {
          set = new Set();
          touchedByRepo.set(key, set);
        }
        for (const f of ev.files_touched) set.add(f);
      }
    }

    for (const [repoKey, fileSet] of touchedByRepo.entries()) {
      await this.store.invalidateHotCache({
        repoId: repoKey === "__global__" ? null : repoKey,
        touchedFiles: Array.from(fileSet),
        markStatus: "stale",
      });
    }

    // 2. Group committed events by session to check L1 indexing triggers
    const bySession = new Map<string, CanonicalEvent[]>();
    for (const ev of events) {
      const list = bySession.get(ev.session_id) ?? [];
      list.push(ev);
      bySession.set(ev.session_id, list);
    }

    for (const [sessionId, sessionEvents] of bySession.entries()) {
      const newCount = (this.pendingCounts.get(sessionId) ?? 0) + sessionEvents.length;
      this.pendingCounts.set(sessionId, newCount);

      const hasImmediateTrigger = sessionEvents.some(
        (e) => e.event_type === "git_commit" || e.event_type === "decision"
      );

      if (hasImmediateTrigger || newCount >= this.batchThreshold) {
        this.clearIdleTimer(sessionId);
        await this.indexSession(sessionId);
      } else {
        this.resetIdleTimer(sessionId);
      }
    }

    // 3. Optional async embedding pass for newly committed events (best-effort)
    if (this.embeddingProvider) {
      const embeddable = events.filter(
        (ev) => ev.seq !== undefined && ev.searchable_text.trim().length > 0
      );
      if (embeddable.length > 0) {
        void this.embedEventsBestEffort(embeddable);
      }
    }
  }

  private async embedEventsBestEffort(events: CanonicalEvent[]): Promise<void> {
    if (!this.embeddingProvider) return;
    try {
      const texts = events.map((ev) => {
        const files = ev.files_touched.length ? ` [files: ${ev.files_touched.join(", ")}]` : "";
        return `[${ev.event_type}] ${ev.searchable_text}${files}`;
      });
      const vectors = await this.embeddingProvider.embed(texts);
      await this.store.upsertEventVectors(
        events.map((ev, idx) => ({
          seq: ev.seq!,
          model: this.embeddingProvider!.model,
          vector: vectors[idx]!,
        }))
      );
    } catch {
      // Never disrupt L2 ingestion if local/remote embedding server is offline
    }
  }

  private clearIdleTimer(sessionId: string): void {
    const existing = this.idleTimers.get(sessionId);
    if (existing) {
      clearTimeout(existing);
      this.idleTimers.delete(sessionId);
    }
  }

  private resetIdleTimer(sessionId: string): void {
    this.clearIdleTimer(sessionId);
    const timer = setTimeout(() => {
      this.idleTimers.delete(sessionId);
      void this.indexSession(sessionId);
    }, this.idleMs);
    timer.unref?.();
    this.idleTimers.set(sessionId, timer);
  }

  /**
   * Indexes all unindexed events for a single session into L1 & updates L0 branch handoff.
   */
  async indexSession(sessionId: string): Promise<EpisodeSummary | null> {
    this.pendingCounts.delete(sessionId);
    const lastEndSeq = await this.store.getLatestEpisodeEndSeq(sessionId);
    const events = await this.store.getSessionEvents(sessionId, lastEndSeq);
    if (events.length === 0) return null;

    return this.indexEventSlice(events);
  }

  private async indexEventSlice(events: CanonicalEvent[]): Promise<EpisodeSummary> {
    const first = events[0]!;
    const last = events[events.length - 1]!;
    const startSeq = first.seq!;
    const endSeq = last.seq!;

    const files = Array.from(new Set(events.flatMap((e) => e.files_touched)));
    const repoId = [...events].reverse().find((e) => e.repo_id)?.repo_id ?? null;
    const branch = [...events].reverse().find((e) => e.branch)?.branch ?? null;
    const { title, summary } = await this.summarizer(events);

    const episode: Omit<EpisodeSummary, "episode_id"> = {
      repo_id: repoId,
      branch,
      agent_id: first.agent_id,
      session_id: first.session_id,
      start_seq: startSeq,
      end_seq: endSeq,
      title,
      summary,
      files,
      created_at: last.ts,
    };

    const episodeId = await this.store.insertEpisodeSummary(episode);

    if (this.embeddingProvider) {
      try {
        const [epVec] = await this.embeddingProvider.embed([`${title}\n${summary}`]);
        if (epVec) {
          await this.store.upsertEpisodeVectors([
            { episodeId, model: this.embeddingProvider.model, vector: epVec },
          ]);
        }
      } catch {
        // Best-effort embedding
      }
    }

    // Populate file_history_index for every file touched in this episode
    if (repoId && files.length > 0) {
      await this.store.insertFileHistory(
        files.map((filePath) => ({
          repo_id: repoId,
          file_path: filePath,
          agent_id: first.agent_id,
          episode_id: episodeId,
          start_seq: startSeq,
          end_seq: endSeq,
          action_note: title,
          ts: last.ts,
        }))
      );
    }

    // Detect error -> resolution sequences
    const resolutions = extractErrorResolutions(events);
    for (const r of resolutions) {
      await this.store.insertErrorResolution({
        repo_id: repoId,
        agent_id: first.agent_id,
        error_signature: r.errorSignature,
        fix_summary: r.fixSummary,
        start_seq: r.startSeq,
        end_seq: r.endSeq,
        ts: r.ts,
      });
    }

    // Update L0 Latest Cross-Agent Branch Handoff
    if (repoId) {
      const effectiveBranch = branch ?? "default";
      const scopeId = `${repoId}::${effectiveBranch}`;
      await this.store.upsertHotCache({
        cache_key: `branch:${scopeId}:handoff`,
        scope_type: "branch",
        scope_id: scopeId,
        label: `Latest handoff (${first.agent_id})`,
        value: `${title}${files.length ? ` [${files.slice(0, 3).join(", ")}]` : ""}`,
        source_seqs: [startSeq, endSeq],
        watched_files: [],
        status: "active",
      });

      await this.store.evictColdHotCache("repo", repoId, this.keepTopKHotCache);

      // Optional read-only generated file channel (.agent-memory/l0-context.md)
      const repoRoot = this.l0ContextRepos.get(repoId);
      if (repoRoot) {
        await this.writeL0ContextFile(repoRoot, repoId, branch);
      }
    }

    return { ...episode, episode_id: episodeId };
  }

  /**
   * Flushes all sessions that have unindexed events beyond the latest L1 watermark.
   */
  async indexPendingEvents(): Promise<{ episodesCreated: number }> {
    const watermark = await this.store.getLatestEpisodeEndSeq();
    const pending: CanonicalEvent[] = [];
    let cursor = watermark;
    while (true) {
      const batch = await this.store.getEventsAfter(cursor, 500);
      if (batch.length === 0) break;
      pending.push(...batch);
      cursor = batch[batch.length - 1]!.seq!;
      if (batch.length < 500) break;
    }
    if (pending.length === 0) return { episodesCreated: 0 };

    const bySession = new Map<string, CanonicalEvent[]>();
    for (const ev of pending) {
      const list = bySession.get(ev.session_id) ?? [];
      list.push(ev);
      bySession.set(ev.session_id, list);
    }

    let episodesCreated = 0;
    for (const sessionEvents of bySession.values()) {
      // Split large sessions into episode chunks (on git_commit / decision or batchThreshold)
      let chunk: CanonicalEvent[] = [];
      for (const ev of sessionEvents) {
        chunk.push(ev);
        if (
          ev.event_type === "git_commit" ||
          ev.event_type === "decision" ||
          chunk.length >= this.batchThreshold
        ) {
          await this.indexEventSlice(chunk);
          episodesCreated += 1;
          chunk = [];
        }
      }
      if (chunk.length > 0) {
        await this.indexEventSlice(chunk);
        episodesCreated += 1;
      }
    }

    return { episodesCreated };
  }

  /**
   * Rebuild Guarantee (Section 7.1):
   * Truncates all L1 tables and replays L2 from seq = 1.
   */
  async rebuildIndex(): Promise<{ eventsReplayed: number; episodesCreated: number }> {
    for (const timer of this.idleTimers.values()) clearTimeout(timer);
    this.idleTimers.clear();
    this.pendingCounts.clear();

    await this.store.clearL1Indexes();

    const bySession = new Map<string, CanonicalEvent[]>();
    let eventsReplayed = 0;

    for await (const batch of this.store.exportEvents({ afterSeq: 0, batchSize: 1000 })) {
      for (const ev of batch) {
        eventsReplayed += 1;
        const list = bySession.get(ev.session_id) ?? [];
        list.push(ev);
        bySession.set(ev.session_id, list);
      }
    }

    let episodesCreated = 0;
    for (const sessionEvents of bySession.values()) {
      let chunk: CanonicalEvent[] = [];
      for (const ev of sessionEvents) {
        chunk.push(ev);
        if (
          ev.event_type === "git_commit" ||
          ev.event_type === "decision" ||
          chunk.length >= this.batchThreshold
        ) {
          await this.indexEventSlice(chunk);
          episodesCreated += 1;
          chunk = [];
        }
      }
      if (chunk.length > 0) {
        await this.indexEventSlice(chunk);
        episodesCreated += 1;
      }
    }

    return { eventsReplayed, episodesCreated };
  }

  /**
   * Generates a tiny read-only `.agent-memory/l0-context.md` file inside a repo
   * for file-driven instruction systems (AGENTS.md, CLAUDE.md, copilot-instructions.md).
   */
  async writeL0ContextFile(
    repoRoot: string,
    repoId: string,
    branch?: string | null
  ): Promise<string> {
    const entries = await this.store.getHotCache({ repoId, branch, maxTokens: 750 });
    const latestEpisode = await this.store.getLatestBranchEpisode(repoId, branch);
    const promotedAlgorithms = await this.store.listPromotedAlgorithms(repoId, 4);
    const markdown = renderL0Markdown({
      entries,
      latestEpisode,
      promotedAlgorithms,
      repoId,
      branch,
    });
    const outDir = path.join(repoRoot, ".agent-memory");
    mkdirSync(outDir, { recursive: true });
    const outFile = path.join(outDir, "l0-context.md");
    writeFileSync(
      outFile,
      `<!-- AUTO-GENERATED READ-ONLY BY memoryd (shared-agent-memory). DO NOT EDIT. -->\n\n${markdown}\n`,
      "utf8"
    );
    return outFile;
  }

  stop(): void {
    for (const timer of this.idleTimers.values()) clearTimeout(timer);
    this.idleTimers.clear();
  }
}
