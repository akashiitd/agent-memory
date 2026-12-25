import {
  bufferToFloat32,
  cosineSimilarity,
  float32ToBuffer,
  normalizeVector,
  recencyWeightedScore,
  type MemoryStore,
} from "../core/index.js";
import type { EmbeddingProvider } from "./types.js";

export {
  bufferToFloat32,
  cosineSimilarity,
  float32ToBuffer,
  normalizeVector,
  recencyWeightedScore,
};

export interface OpenAICompatibleEmbeddingConfig {
  endpointUrl: string; // e.g. http://127.0.0.1:11434/v1/embeddings or https://api.openai.com/v1/embeddings
  model: string;
  apiKey?: string;
  dim?: number;
  timeoutMs?: number;
  maxCharsPerInput?: number;
}

/**
 * Zero-dependency OpenAI-compatible EmbeddingProvider using native Node fetch.
 * Works with Ollama, LM Studio, OpenAI, OpenRouter, LiteLLM, vLLM, etc.
 */
export function createOpenAICompatibleEmbeddingProvider(
  config: OpenAICompatibleEmbeddingConfig
): EmbeddingProvider {
  const timeoutMs = config.timeoutMs ?? 60_000;
  const maxChars = config.maxCharsPerInput ?? 8_000;
  let inferredDim = config.dim;

  return {
    get model(): string {
      return config.model;
    },
    get dim(): number | undefined {
      return inferredDim;
    },
    async embed(texts: string[]): Promise<Float32Array[]> {
      if (texts.length === 0) return [];
      const sanitized = texts.map((t) => {
        const clean = t.trim();
        return clean.length > maxChars ? clean.slice(0, maxChars) : clean || " ";
      });

      const headers: Record<string, string> = { "content-type": "application/json" };
      if (config.apiKey) headers.authorization = `Bearer ${config.apiKey}`;

      const body: Record<string, unknown> = {
        model: config.model,
        input: sanitized,
      };
      if (config.dim) {
        body.dimensions = config.dim;
      }

      const resp = await fetch(config.endpointUrl, {
        method: "POST",
        headers,
        signal: AbortSignal.timeout(timeoutMs),
        body: JSON.stringify(body),
      });

      if (!resp.ok) {
        const errText = await resp.text().catch(() => "");
        throw new Error(
          `Embedding request failed (${resp.status} ${resp.statusText}): ${errText.slice(0, 300)}`
        );
      }

      const payload = (await resp.json()) as {
        data?: Array<{ index?: number; embedding?: number[] }>;
      };
      if (!Array.isArray(payload.data) || payload.data.length !== sanitized.length) {
        throw new Error(
          `Embedding response count mismatch: expected ${sanitized.length}, got ${payload.data?.length ?? 0}`
        );
      }

      const sorted = [...payload.data].sort((a, b) => (a.index ?? 0) - (b.index ?? 0));
      const vectors: Float32Array[] = sorted.map((item) => {
        if (!Array.isArray(item.embedding) || item.embedding.length === 0) {
          throw new Error("Embedding response contained an empty vector.");
        }
        const norm = normalizeVector(item.embedding);
        if (inferredDim === undefined) inferredDim = norm.length;
        return norm;
      });

      return vectors;
    },
  };
}

/**
 * Reads AGENT_MEMORY_EMBED_URL / AGENT_MEMORY_EMBED_MODEL from env.
 * Returns null when unconfigured (graceful offline fallback).
 */
export function createEmbeddingProviderFromEnv(): EmbeddingProvider | null {
  const endpointUrl = process.env.AGENT_MEMORY_EMBED_URL?.trim();
  const model = process.env.AGENT_MEMORY_EMBED_MODEL?.trim();
  if (!endpointUrl || !model) return null;

  const rawDim = process.env.AGENT_MEMORY_EMBED_DIM?.trim();
  const parsedDim = rawDim ? Number(rawDim) : undefined;
  return createOpenAICompatibleEmbeddingProvider({
    endpointUrl,
    model,
    apiKey: process.env.AGENT_MEMORY_EMBED_API_KEY?.trim() || undefined,
    dim: parsedDim && Number.isFinite(parsedDim) && parsedDim > 0 ? parsedDim : undefined,
  });
}

export interface BackfillEmbeddingsOptions {
  batchSize?: number;
  maxEvents?: number;
  maxEpisodes?: number;
}

export interface BackfillEmbeddingsResult {
  model: string;
  eventsEmbedded: number;
  episodesEmbedded: number;
}

/**
 * Backfills missing event & episode embeddings in batches for the given EmbeddingProvider.
 */
export async function backfillEmbeddings(
  store: MemoryStore,
  provider: EmbeddingProvider,
  options?: BackfillEmbeddingsOptions
): Promise<BackfillEmbeddingsResult> {
  const batchSize = Math.max(1, Math.min(options?.batchSize ?? 32, 128));
  const maxEvents = options?.maxEvents ?? Number.POSITIVE_INFINITY;
  const maxEpisodes = options?.maxEpisodes ?? Number.POSITIVE_INFINITY;

  let eventsEmbedded = 0;
  while (eventsEmbedded < maxEvents) {
    const remaining = Number.isFinite(maxEvents)
      ? Math.min(batchSize, maxEvents - eventsEmbedded)
      : batchSize;
    const missing = await store.getEventsMissingVectors(provider.model, remaining);
    if (missing.length === 0) break;

    const texts = missing.map((ev) => {
      const files = ev.files_touched.length ? ` [files: ${ev.files_touched.join(", ")}]` : "";
      return `[${ev.event_type}] ${ev.searchable_text}${files}`;
    });
    const vectors = await provider.embed(texts);
    await store.upsertEventVectors(
      missing.map((ev, i) => ({
        seq: ev.seq!,
        model: provider.model,
        vector: vectors[i]!,
      }))
    );
    eventsEmbedded += missing.length;
    if (missing.length < remaining) break;
  }

  let episodesEmbedded = 0;
  while (episodesEmbedded < maxEpisodes) {
    const remaining = Number.isFinite(maxEpisodes)
      ? Math.min(batchSize, maxEpisodes - episodesEmbedded)
      : batchSize;
    const missingEps = await store.getEpisodesMissingVectors(provider.model, remaining);
    if (missingEps.length === 0) break;

    const texts = missingEps.map((ep) => {
      const files = ep.files.length ? ` [files: ${ep.files.join(", ")}]` : "";
      return `${ep.title}\n${ep.summary}${files}`;
    });
    const vectors = await provider.embed(texts);
    await store.upsertEpisodeVectors(
      missingEps.map((ep, i) => ({
        episodeId: ep.episode_id!,
        model: provider.model,
        vector: vectors[i]!,
      }))
    );
    episodesEmbedded += missingEps.length;
    if (missingEps.length < remaining) break;
  }

  return {
    model: provider.model,
    eventsEmbedded,
    episodesEmbedded,
  };
}
