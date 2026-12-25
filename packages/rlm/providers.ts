import { chmodSync, existsSync, mkdirSync, readFileSync, writeFileSync } from "node:fs";
import os from "node:os";
import path from "node:path";
import { createOpenAICompatibleEmbeddingProvider } from "./embeddings.js";
import {
  createAnthropicSubModelProvider,
  createOpenAICompatibleSubModelProvider,
} from "./sub-model.js";
import type { EmbeddingProvider, SubModelProvider } from "./types.js";

export type ProviderId =
  | "lmstudio"
  | "ollama"
  | "openai"
  | "gemini"
  | "anthropic"
  | "openrouter"
  | "groq"
  | "mistral"
  | "deepseek"
  | "xai"
  | "voyage"
  | "litellm"
  | "openai-compatible"
  | "none";

export interface ProviderPreset {
  id: ProviderId;
  label: string;
  kind: "local" | "closed" | "proxy" | "offline";
  protocol: "openai-compatible" | "anthropic" | "none";
  defaultBaseUrl: string;
  baseUrlEnvVars: string[];
  apiKeyEnvVars: string[];
  requiresApiKey: boolean;
  supportsRlm: boolean;
  supportsEmbed: boolean;
  defaultRlmModel: string | null;
  defaultEmbedModel: string | null;
  recommendedRlmModels: string[];
  recommendedEmbedModels: string[];
  defaultInputCostPerM: number;
  defaultOutputCostPerM: number;
}

export const PROVIDER_CATALOG: Record<ProviderId, ProviderPreset> = {
  lmstudio: {
    id: "lmstudio",
    label: "LM Studio (Local)",
    kind: "local",
    protocol: "openai-compatible",
    defaultBaseUrl: "http://127.0.0.1:1234/v1",
    baseUrlEnvVars: ["LMSTUDIO_BASE_URL"],
    apiKeyEnvVars: ["LMSTUDIO_API_KEY"],
    requiresApiKey: false,
    supportsRlm: true,
    supportsEmbed: true,
    defaultRlmModel: "qwen3-30b-a3b",
    defaultEmbedModel: "text-embedding-qwen3-embedding-0.6b",
    recommendedRlmModels: [
      "qwen3-30b-a3b",
      "qwen2.5-14b-instruct",
      "qwen2.5-7b-instruct",
      "qwen3-8b",
    ],
    recommendedEmbedModels: [
      "text-embedding-qwen3-embedding-0.6b",
      "text-embedding-nomic-embed-text-v1.5",
      "text-embedding-bge-m3",
    ],
    defaultInputCostPerM: 0,
    defaultOutputCostPerM: 0,
  },
  ollama: {
    id: "ollama",
    label: "Ollama (Local)",
    kind: "local",
    protocol: "openai-compatible",
    defaultBaseUrl: "http://127.0.0.1:11434/v1",
    baseUrlEnvVars: ["OLLAMA_BASE_URL"],
    apiKeyEnvVars: ["OLLAMA_API_KEY"],
    requiresApiKey: false,
    supportsRlm: true,
    supportsEmbed: true,
    defaultRlmModel: "qwen2.5:14b",
    defaultEmbedModel: "qwen3-embedding:0.6b",
    recommendedRlmModels: ["qwen2.5:14b", "qwen3:8b", "qwen2.5:7b", "llama3.1:8b"],
    recommendedEmbedModels: ["qwen3-embedding:0.6b", "nomic-embed-text", "mxbai-embed-large"],
    defaultInputCostPerM: 0,
    defaultOutputCostPerM: 0,
  },
  openai: {
    id: "openai",
    label: "OpenAI",
    kind: "closed",
    protocol: "openai-compatible",
    defaultBaseUrl: "https://api.openai.com/v1",
    baseUrlEnvVars: ["OPENAI_BASE_URL"],
    apiKeyEnvVars: ["OPENAI_API_KEY"],
    requiresApiKey: true,
    supportsRlm: true,
    supportsEmbed: true,
    defaultRlmModel: "gpt-4.1-mini",
    defaultEmbedModel: "text-embedding-3-small",
    recommendedRlmModels: ["gpt-4.1-mini", "gpt-4.1-nano", "gpt-4o-mini"],
    recommendedEmbedModels: ["text-embedding-3-small", "text-embedding-3-large"],
    defaultInputCostPerM: 0.4,
    defaultOutputCostPerM: 1.6,
  },
  gemini: {
    id: "gemini",
    label: "Google Gemini",
    kind: "closed",
    protocol: "openai-compatible",
    defaultBaseUrl: "https://generativelanguage.googleapis.com/v1beta/openai",
    baseUrlEnvVars: ["GEMINI_BASE_URL"],
    apiKeyEnvVars: ["GEMINI_API_KEY", "GOOGLE_API_KEY"],
    requiresApiKey: true,
    supportsRlm: true,
    supportsEmbed: true,
    defaultRlmModel: "gemini-2.5-flash",
    defaultEmbedModel: "gemini-embedding-001",
    recommendedRlmModels: ["gemini-2.5-flash", "gemini-2.5-flash-lite", "gemini-2.0-flash"],
    recommendedEmbedModels: ["gemini-embedding-001", "text-embedding-004"],
    defaultInputCostPerM: 0.15,
    defaultOutputCostPerM: 0.6,
  },
  anthropic: {
    id: "anthropic",
    label: "Anthropic Claude",
    kind: "closed",
    protocol: "anthropic",
    defaultBaseUrl: "https://api.anthropic.com",
    baseUrlEnvVars: ["ANTHROPIC_BASE_URL"],
    apiKeyEnvVars: ["ANTHROPIC_API_KEY", "ANTHROPIC_AUTH_TOKEN"],
    requiresApiKey: true,
    supportsRlm: true,
    supportsEmbed: false,
    defaultRlmModel: "claude-haiku-4-5",
    defaultEmbedModel: null,
    recommendedRlmModels: ["claude-haiku-4-5", "claude-3-5-haiku-latest", "claude-sonnet-4-5"],
    recommendedEmbedModels: [],
    defaultInputCostPerM: 0.8,
    defaultOutputCostPerM: 4.0,
  },
  openrouter: {
    id: "openrouter",
    label: "OpenRouter",
    kind: "proxy",
    protocol: "openai-compatible",
    defaultBaseUrl: "https://openrouter.ai/api/v1",
    baseUrlEnvVars: ["OPENROUTER_BASE_URL"],
    apiKeyEnvVars: ["OPENROUTER_API_KEY"],
    requiresApiKey: true,
    supportsRlm: true,
    supportsEmbed: true,
    defaultRlmModel: "google/gemini-2.5-flash",
    defaultEmbedModel: "openai/text-embedding-3-small",
    recommendedRlmModels: [
      "google/gemini-2.5-flash",
      "openai/gpt-4.1-mini",
      "anthropic/claude-haiku-4.5",
      "qwen/qwen3-30b-a3b",
    ],
    recommendedEmbedModels: ["openai/text-embedding-3-small", "qwen/qwen3-embedding-0.6b"],
    defaultInputCostPerM: 0.2,
    defaultOutputCostPerM: 0.8,
  },
  groq: {
    id: "groq",
    label: "Groq",
    kind: "closed",
    protocol: "openai-compatible",
    defaultBaseUrl: "https://api.groq.com/openai/v1",
    baseUrlEnvVars: ["GROQ_BASE_URL"],
    apiKeyEnvVars: ["GROQ_API_KEY"],
    requiresApiKey: true,
    supportsRlm: true,
    supportsEmbed: false,
    defaultRlmModel: "llama-3.3-70b-versatile",
    defaultEmbedModel: null,
    recommendedRlmModels: ["llama-3.3-70b-versatile", "llama-3.1-8b-instant", "qwen/qwen3-32b"],
    recommendedEmbedModels: [],
    defaultInputCostPerM: 0.59,
    defaultOutputCostPerM: 0.79,
  },
  mistral: {
    id: "mistral",
    label: "Mistral AI",
    kind: "closed",
    protocol: "openai-compatible",
    defaultBaseUrl: "https://api.mistral.ai/v1",
    baseUrlEnvVars: ["MISTRAL_BASE_URL"],
    apiKeyEnvVars: ["MISTRAL_API_KEY"],
    requiresApiKey: true,
    supportsRlm: true,
    supportsEmbed: true,
    defaultRlmModel: "mistral-small-latest",
    defaultEmbedModel: "mistral-embed",
    recommendedRlmModels: ["mistral-small-latest", "codestral-latest", "ministral-8b-latest"],
    recommendedEmbedModels: ["mistral-embed", "codestral-embed"],
    defaultInputCostPerM: 0.1,
    defaultOutputCostPerM: 0.3,
  },
  deepseek: {
    id: "deepseek",
    label: "DeepSeek",
    kind: "closed",
    protocol: "openai-compatible",
    defaultBaseUrl: "https://api.deepseek.com/v1",
    baseUrlEnvVars: ["DEEPSEEK_BASE_URL"],
    apiKeyEnvVars: ["DEEPSEEK_API_KEY"],
    requiresApiKey: true,
    supportsRlm: true,
    supportsEmbed: false,
    defaultRlmModel: "deepseek-chat",
    defaultEmbedModel: null,
    recommendedRlmModels: ["deepseek-chat", "deepseek-reasoner"],
    recommendedEmbedModels: [],
    defaultInputCostPerM: 0.27,
    defaultOutputCostPerM: 1.1,
  },
  xai: {
    id: "xai",
    label: "xAI Grok",
    kind: "closed",
    protocol: "openai-compatible",
    defaultBaseUrl: "https://api.x.ai/v1",
    baseUrlEnvVars: ["XAI_BASE_URL"],
    apiKeyEnvVars: ["XAI_API_KEY"],
    requiresApiKey: true,
    supportsRlm: true,
    supportsEmbed: false,
    defaultRlmModel: "grok-3-mini",
    defaultEmbedModel: null,
    recommendedRlmModels: ["grok-3-mini", "grok-3-mini-fast"],
    recommendedEmbedModels: [],
    defaultInputCostPerM: 0.3,
    defaultOutputCostPerM: 0.5,
  },
  voyage: {
    id: "voyage",
    label: "Voyage AI (Embeddings)",
    kind: "closed",
    protocol: "openai-compatible",
    defaultBaseUrl: "https://api.voyageai.com/v1",
    baseUrlEnvVars: ["VOYAGE_BASE_URL"],
    apiKeyEnvVars: ["VOYAGE_API_KEY"],
    requiresApiKey: true,
    supportsRlm: false,
    supportsEmbed: true,
    defaultRlmModel: null,
    defaultEmbedModel: "voyage-code-3",
    recommendedRlmModels: [],
    recommendedEmbedModels: ["voyage-code-3", "voyage-3.5-lite", "voyage-3.5"],
    defaultInputCostPerM: 0.06,
    defaultOutputCostPerM: 0,
  },
  litellm: {
    id: "litellm",
    label: "LiteLLM Proxy",
    kind: "proxy",
    protocol: "openai-compatible",
    defaultBaseUrl: "http://127.0.0.1:4000/v1",
    baseUrlEnvVars: ["LITELLM_BASE_URL"],
    apiKeyEnvVars: ["LITELLM_API_KEY", "OPENAI_API_KEY"],
    requiresApiKey: false,
    supportsRlm: true,
    supportsEmbed: true,
    defaultRlmModel: "gpt-4.1-mini",
    defaultEmbedModel: "text-embedding-3-small",
    recommendedRlmModels: ["gpt-4.1-mini", "gemini-2.5-flash", "claude-haiku-4-5"],
    recommendedEmbedModels: ["text-embedding-3-small", "gemini-embedding-001"],
    defaultInputCostPerM: 0.2,
    defaultOutputCostPerM: 0.8,
  },
  "openai-compatible": {
    id: "openai-compatible",
    label: "Custom OpenAI-Compatible Endpoint",
    kind: "proxy",
    protocol: "openai-compatible",
    defaultBaseUrl: "",
    baseUrlEnvVars: ["AGENT_MEMORY_RLM_MODEL_URL", "OPENAI_BASE_URL"],
    apiKeyEnvVars: ["AGENT_MEMORY_RLM_API_KEY", "OPENAI_API_KEY"],
    requiresApiKey: false,
    supportsRlm: true,
    supportsEmbed: true,
    defaultRlmModel: null,
    defaultEmbedModel: null,
    recommendedRlmModels: [],
    recommendedEmbedModels: [],
    defaultInputCostPerM: 0.15,
    defaultOutputCostPerM: 0.6,
  },
  none: {
    id: "none",
    label: "Offline (Disabled)",
    kind: "offline",
    protocol: "none",
    defaultBaseUrl: "",
    baseUrlEnvVars: [],
    apiKeyEnvVars: [],
    requiresApiKey: false,
    supportsRlm: true,
    supportsEmbed: true,
    defaultRlmModel: null,
    defaultEmbedModel: null,
    recommendedRlmModels: [],
    recommendedEmbedModels: [],
    defaultInputCostPerM: 0,
    defaultOutputCostPerM: 0,
  },
};

export const ALL_PROVIDER_IDS = Object.keys(PROVIDER_CATALOG) as ProviderId[];

export function normalizeProviderId(raw: string): ProviderId {
  const cleaned = raw.trim().toLowerCase().replace(/\s+/g, "-");
  if (cleaned === "offline" || cleaned === "disabled" || cleaned === "off") return "none";
  if (cleaned === "lm-studio" || cleaned === "lm_studio") return "lmstudio";
  if (cleaned === "google" || cleaned === "google-gemini") return "gemini";
  if (cleaned === "claude") return "anthropic";
  if (cleaned === "grok") return "xai";
  if (cleaned === "custom" || cleaned === "openai_compatible") return "openai-compatible";
  if (cleaned in PROVIDER_CATALOG) {
    return cleaned as ProviderId;
  }
  throw new Error(
    `Unknown provider '${raw}'. Supported providers: ${ALL_PROVIDER_IDS.join(", ")}`
  );
}

export interface ProviderRoleConfig {
  provider: ProviderId;
  model?: string;
  baseUrl?: string;
  apiKey?: string; // Stored only if user explicitly passes --api-key; prefer apiKeyEnv
  apiKeyEnv?: string; // Env var name (e.g. GEMINI_API_KEY, OPENAI_API_KEY)
  dim?: number; // Embeddings only
  inputCostPerM?: number;
  outputCostPerM?: number;
}

export interface ProviderProfile {
  rlm?: ProviderRoleConfig;
  embed?: ProviderRoleConfig;
}

export interface MemoryProviderConfigFile {
  rlm?: ProviderRoleConfig;
  embed?: ProviderRoleConfig;
  profiles?: Record<string, ProviderProfile>;
  updatedAt?: string;
}

export const DEFAULT_CONFIG_PATH = path.join(os.homedir(), ".agent-memory", "config.json");

export function resolveConfigPath(explicitPath?: string): string {
  return explicitPath || process.env.AGENT_MEMORY_CONFIG?.trim() || DEFAULT_CONFIG_PATH;
}

export function loadProviderConfigFile(configPath?: string): MemoryProviderConfigFile {
  const target = resolveConfigPath(configPath);
  if (!existsSync(target)) return {};
  try {
    const raw = readFileSync(target, "utf8").trim();
    if (!raw) return {};
    const parsed = JSON.parse(raw) as MemoryProviderConfigFile;
    return parsed && typeof parsed === "object" ? parsed : {};
  } catch {
    return {};
  }
}

export function saveProviderConfigFile(
  config: MemoryProviderConfigFile,
  configPath?: string
): string {
  const target = resolveConfigPath(configPath);
  mkdirSync(path.dirname(target), { recursive: true });
  const payload: MemoryProviderConfigFile = {
    ...config,
    updatedAt: new Date().toISOString(),
  };
  writeFileSync(target, `${JSON.stringify(payload, null, 2)}\n`, {
    encoding: "utf8",
    mode: 0o600,
  });
  try {
    chmodSync(target, 0o600);
  } catch {
    // ignore on platforms without chmod
  }
  return target;
}

function buildChatCompletionsUrl(baseUrl: string): string {
  const clean = baseUrl.replace(/\/+$/, "");
  if (clean.endsWith("/chat/completions")) return clean;
  return `${clean}/chat/completions`;
}

function buildEmbeddingsUrl(baseUrl: string): string {
  const clean = baseUrl.replace(/\/+$/, "");
  if (clean.endsWith("/embeddings")) return clean;
  return `${clean}/embeddings`;
}

function resolveApiKey(
  preset: ProviderPreset,
  roleConfig: ProviderRoleConfig,
  extraEnvVars: string[] = []
): { key: string | undefined; source: string | null } {
  if (roleConfig.apiKey && roleConfig.apiKey.trim()) {
    return { key: roleConfig.apiKey.trim(), source: "config" };
  }
  const candidates = [
    ...(roleConfig.apiKeyEnv ? [roleConfig.apiKeyEnv] : []),
    ...extraEnvVars,
    ...preset.apiKeyEnvVars,
  ];
  for (const envName of candidates) {
    const val = process.env[envName]?.trim();
    if (val) return { key: val, source: `env:${envName}` };
  }
  return { key: undefined, source: null };
}

function resolveBaseUrl(preset: ProviderPreset, roleConfig: ProviderRoleConfig): string {
  if (roleConfig.baseUrl && roleConfig.baseUrl.trim()) {
    return roleConfig.baseUrl.trim();
  }
  for (const envName of preset.baseUrlEnvVars) {
    const val = process.env[envName]?.trim();
    if (val) return val;
  }
  return preset.defaultBaseUrl;
}

/**
 * Instantiates a SubModelProvider from a ProviderRoleConfig.
 * Returns null when provider is 'none' or unconfigured.
 */
export function buildSubModelProvider(
  roleConfig?: ProviderRoleConfig | null
): SubModelProvider | null {
  if (!roleConfig || roleConfig.provider === "none") return null;
  const preset = PROVIDER_CATALOG[roleConfig.provider];
  if (!preset || !preset.supportsRlm) {
    throw new Error(
      `Provider '${roleConfig.provider}' does not support RLM sub-model chat completions.`
    );
  }

  const model = roleConfig.model?.trim() || preset.defaultRlmModel;
  if (!model) {
    throw new Error(
      `Provider '${roleConfig.provider}' requires an explicit model name.`
    );
  }

  const baseUrl = resolveBaseUrl(preset, roleConfig);
  if (!baseUrl) {
    throw new Error(
      `Provider '${roleConfig.provider}' requires an explicit baseUrl / endpoint URL.`
    );
  }

  const { key, source } = resolveApiKey(preset, roleConfig, [
    "AGENT_MEMORY_RLM_API_KEY",
    "AGENT_MEMORY_SUMMARIZER_API_KEY",
  ]);
  if (preset.requiresApiKey && !key) {
    throw new Error(
      `Provider '${roleConfig.provider}' requires an API key. Set ${preset.apiKeyEnvVars.join(" or ")} in your environment (or pass --api-key-env / --api-key).`
    );
  }

  const inputCost = roleConfig.inputCostPerM ?? preset.defaultInputCostPerM;
  const outputCost = roleConfig.outputCostPerM ?? preset.defaultOutputCostPerM;

  if (preset.protocol === "anthropic") {
    const authMode = source === "env:ANTHROPIC_AUTH_TOKEN" ? "bearer" : "api-key";
    return createAnthropicSubModelProvider({
      baseUrl,
      model,
      apiKey: key ?? "",
      authMode,
      inputCostPerMillionUsd: inputCost,
      outputCostPerMillionUsd: outputCost,
    });
  }

  return createOpenAICompatibleSubModelProvider({
    endpointUrl: buildChatCompletionsUrl(baseUrl),
    model,
    apiKey: key,
    inputCostPerMillionUsd: inputCost,
    outputCostPerMillionUsd: outputCost,
  });
}

/**
 * Instantiates an EmbeddingProvider from a ProviderRoleConfig.
 * Returns null when provider is 'none' or unconfigured.
 */
export function buildEmbeddingProvider(
  roleConfig?: ProviderRoleConfig | null
): EmbeddingProvider | null {
  if (!roleConfig || roleConfig.provider === "none") return null;
  const preset = PROVIDER_CATALOG[roleConfig.provider];
  if (!preset || !preset.supportsEmbed) {
    throw new Error(
      `Provider '${roleConfig.provider}' does not provide an embeddings API. Pair it with lmstudio, ollama, openai, gemini, mistral, openrouter, or voyage for embeddings.`
    );
  }

  const model = roleConfig.model?.trim() || preset.defaultEmbedModel;
  if (!model) {
    throw new Error(
      `Embedding provider '${roleConfig.provider}' requires an explicit model name.`
    );
  }

  const baseUrl = resolveBaseUrl(preset, roleConfig);
  if (!baseUrl) {
    throw new Error(
      `Embedding provider '${roleConfig.provider}' requires an explicit baseUrl / endpoint URL.`
    );
  }

  const { key } = resolveApiKey(preset, roleConfig, ["AGENT_MEMORY_EMBED_API_KEY"]);
  if (preset.requiresApiKey && !key) {
    throw new Error(
      `Embedding provider '${roleConfig.provider}' requires an API key. Set ${preset.apiKeyEnvVars.join(" or ")} in your environment.`
    );
  }

  return createOpenAICompatibleEmbeddingProvider({
    endpointUrl: buildEmbeddingsUrl(baseUrl),
    model,
    apiKey: key,
    dim: roleConfig.dim,
  });
}

/**
 * Resolves RLM role config from env vars (if present) or saved config.json.
 */
export function resolveRlmRoleConfigFromEnvAndFile(
  configFile: MemoryProviderConfigFile
): ProviderRoleConfig | null {
  const envProvider = process.env.AGENT_MEMORY_RLM_PROVIDER?.trim();
  const envUrl =
    process.env.AGENT_MEMORY_RLM_MODEL_URL?.trim() ||
    process.env.AGENT_MEMORY_SUMMARIZER_URL?.trim();
  const envModel =
    process.env.AGENT_MEMORY_RLM_MODEL?.trim() ||
    process.env.AGENT_MEMORY_SUMMARIZER_MODEL?.trim();

  if (envProvider) {
    const id = normalizeProviderId(envProvider);
    const inCost = Number(process.env.AGENT_MEMORY_RLM_INPUT_COST_PER_M);
    const outCost = Number(process.env.AGENT_MEMORY_RLM_OUTPUT_COST_PER_M);
    return {
      provider: id,
      model: envModel || undefined,
      baseUrl: envUrl || undefined,
      inputCostPerM: Number.isFinite(inCost) && inCost >= 0 ? inCost : undefined,
      outputCostPerM: Number.isFinite(outCost) && outCost >= 0 ? outCost : undefined,
    };
  }

  if (envUrl && envModel) {
    const inCost = Number(process.env.AGENT_MEMORY_RLM_INPUT_COST_PER_M);
    const outCost = Number(process.env.AGENT_MEMORY_RLM_OUTPUT_COST_PER_M);
    return {
      provider: "openai-compatible",
      model: envModel,
      baseUrl: envUrl,
      inputCostPerM: Number.isFinite(inCost) && inCost >= 0 ? inCost : undefined,
      outputCostPerM: Number.isFinite(outCost) && outCost >= 0 ? outCost : undefined,
    };
  }

  return configFile.rlm ?? null;
}

/**
 * Resolves Embedding role config from env vars (if present) or saved config.json.
 */
export function resolveEmbedRoleConfigFromEnvAndFile(
  configFile: MemoryProviderConfigFile
): ProviderRoleConfig | null {
  const envProvider = process.env.AGENT_MEMORY_EMBED_PROVIDER?.trim();
  const envUrl = process.env.AGENT_MEMORY_EMBED_URL?.trim();
  const envModel = process.env.AGENT_MEMORY_EMBED_MODEL?.trim();
  const rawDim = process.env.AGENT_MEMORY_EMBED_DIM?.trim();
  const dim = rawDim && Number.isFinite(Number(rawDim)) && Number(rawDim) > 0
    ? Number(rawDim)
    : undefined;

  if (envProvider) {
    const id = normalizeProviderId(envProvider);
    return {
      provider: id,
      model: envModel || undefined,
      baseUrl: envUrl || undefined,
      dim,
    };
  }

  if (envUrl && envModel) {
    return {
      provider: "openai-compatible",
      model: envModel,
      baseUrl: envUrl,
      dim,
    };
  }

  return configFile.embed ?? null;
}

export interface RedactedRoleStatus {
  provider: ProviderId;
  label: string;
  active: boolean;
  model: string | null;
  baseUrl: string | null;
  apiKeyConfigured: boolean;
  apiKeySource: string | null;
  error?: string;
}

export interface ProviderStatusReport {
  configPath: string;
  rlm: RedactedRoleStatus;
  embed: RedactedRoleStatus;
  profiles: string[];
  catalog: Array<{
    id: ProviderId;
    label: string;
    kind: ProviderPreset["kind"];
    protocol: ProviderPreset["protocol"];
    defaultBaseUrl: string;
    supportsRlm: boolean;
    supportsEmbed: boolean;
    defaultRlmModel: string | null;
    defaultEmbedModel: string | null;
    recommendedRlmModels: string[];
    recommendedEmbedModels: string[];
    apiKeyEnvVars: string[];
    envKeyDetected: boolean;
  }>;
}

export type ProviderChangeListener = (state: {
  subModelProvider: SubModelProvider | null;
  embeddingProvider: EmbeddingProvider | null;
}) => void;

export interface ProviderManagerOptions {
  configPath?: string;
  initialRlmConfig?: ProviderRoleConfig | null;
  initialEmbedConfig?: ProviderRoleConfig | null;
  initialSubModelProvider?: SubModelProvider | null;
  initialEmbeddingProvider?: EmbeddingProvider | null;
  persistChanges?: boolean;
}

/**
 * Runtime hot-swappable ProviderManager.
 * Allows switching between LM Studio, Ollama, OpenAI, Gemini, Anthropic, OpenRouter,
 * Groq, Mistral, DeepSeek, xAI, Voyage, LiteLLM, or Offline mode without restarting memoryd.
 */
export class ProviderManager {
  readonly configPath: string;
  private readonly persistChanges: boolean;
  private configFile: MemoryProviderConfigFile;
  private rlmConfig: ProviderRoleConfig | null;
  private embedConfig: ProviderRoleConfig | null;
  private subModelProvider: SubModelProvider | null;
  private embeddingProvider: EmbeddingProvider | null;
  private rlmError: string | undefined;
  private embedError: string | undefined;
  private readonly listeners = new Set<ProviderChangeListener>();

  constructor(options?: ProviderManagerOptions) {
    this.configPath = resolveConfigPath(options?.configPath);
    this.persistChanges = options?.persistChanges ?? true;
    this.configFile = loadProviderConfigFile(this.configPath);

    this.rlmConfig =
      options?.initialRlmConfig !== undefined
        ? options.initialRlmConfig
        : null;
    this.embedConfig =
      options?.initialEmbedConfig !== undefined
        ? options.initialEmbedConfig
        : null;

    if (options?.initialSubModelProvider !== undefined) {
      this.subModelProvider = options.initialSubModelProvider;
    } else {
      this.subModelProvider = this.safeBuildSubModel(this.rlmConfig);
    }

    if (options?.initialEmbeddingProvider !== undefined) {
      this.embeddingProvider = options.initialEmbeddingProvider;
    } else {
      this.embeddingProvider = this.safeBuildEmbed(this.embedConfig);
    }
  }

  static fromEnvAndConfig(options?: {
    configPath?: string;
    persistChanges?: boolean;
  }): ProviderManager {
    const configPath = resolveConfigPath(options?.configPath);
    const configFile = loadProviderConfigFile(configPath);
    const rlmConfig = resolveRlmRoleConfigFromEnvAndFile(configFile);
    const embedConfig = resolveEmbedRoleConfigFromEnvAndFile(configFile);
    return new ProviderManager({
      configPath,
      initialRlmConfig: rlmConfig,
      initialEmbedConfig: embedConfig,
      persistChanges: options?.persistChanges ?? true,
    });
  }

  private safeBuildSubModel(cfg: ProviderRoleConfig | null): SubModelProvider | null {
    this.rlmError = undefined;
    try {
      return buildSubModelProvider(cfg);
    } catch (err) {
      this.rlmError = err instanceof Error ? err.message : String(err);
      return null;
    }
  }

  private safeBuildEmbed(cfg: ProviderRoleConfig | null): EmbeddingProvider | null {
    this.embedError = undefined;
    try {
      return buildEmbeddingProvider(cfg);
    } catch (err) {
      this.embedError = err instanceof Error ? err.message : String(err);
      return null;
    }
  }

  getSubModelProvider(): SubModelProvider | null {
    return this.subModelProvider;
  }

  getEmbeddingProvider(): EmbeddingProvider | null {
    return this.embeddingProvider;
  }

  onChange(listener: ProviderChangeListener): () => void {
    this.listeners.add(listener);
    return () => this.listeners.delete(listener);
  }

  private notify(): void {
    for (const fn of this.listeners) {
      fn({
        subModelProvider: this.subModelProvider,
        embeddingProvider: this.embeddingProvider,
      });
    }
  }

  /**
   * Switches active RLM sub-model and/or embedding provider live and persists to config.json.
   */
  switchProvider(params: {
    rlm?: ProviderRoleConfig | null;
    embed?: ProviderRoleConfig | null;
    persist?: boolean;
  }): ProviderStatusReport {
    if (params.rlm !== undefined) {
      const nextCfg =
        params.rlm === null
          ? { provider: "none" as ProviderId }
          : { ...params.rlm, provider: normalizeProviderId(params.rlm.provider) };
      // Validate strictly when explicitly switching so user gets immediate feedback
      const nextProvider = buildSubModelProvider(nextCfg);
      this.rlmConfig = nextCfg.provider === "none" ? null : nextCfg;
      this.subModelProvider = nextProvider;
      this.rlmError = undefined;
      this.configFile.rlm = this.rlmConfig ?? undefined;
    }

    if (params.embed !== undefined) {
      const nextCfg =
        params.embed === null
          ? { provider: "none" as ProviderId }
          : { ...params.embed, provider: normalizeProviderId(params.embed.provider) };
      const nextProvider = buildEmbeddingProvider(nextCfg);
      this.embedConfig = nextCfg.provider === "none" ? null : nextCfg;
      this.embeddingProvider = nextProvider;
      this.embedError = undefined;
      this.configFile.embed = this.embedConfig ?? undefined;
    }

    if (params.persist ?? this.persistChanges) {
      saveProviderConfigFile(this.configFile, this.configPath);
    }

    this.notify();
    return this.getStatus();
  }

  saveProfile(name: string, profile?: ProviderProfile): ProviderStatusReport {
    const cleanName = name.trim();
    if (!cleanName) throw new Error("Profile name must not be empty.");
    if (!this.configFile.profiles) this.configFile.profiles = {};
    this.configFile.profiles[cleanName] = profile ?? {
      rlm: this.rlmConfig ?? { provider: "none" },
      embed: this.embedConfig ?? { provider: "none" },
    };
    if (this.persistChanges) {
      saveProviderConfigFile(this.configFile, this.configPath);
    }
    return this.getStatus();
  }

  applyProfile(name: string): ProviderStatusReport {
    const profile = this.configFile.profiles?.[name.trim()];
    if (!profile) {
      const available = Object.keys(this.configFile.profiles ?? {});
      throw new Error(
        `Profile '${name}' not found.${available.length ? ` Available: ${available.join(", ")}` : ""}`
      );
    }
    return this.switchProvider({
      rlm: profile.rlm ?? null,
      embed: profile.embed ?? null,
    });
  }

  async testActiveProviders(role: "rlm" | "embed" | "both" = "both"): Promise<{
    rlm?: { ok: boolean; model?: string; latencyMs: number; output?: unknown; error?: string };
    embed?: { ok: boolean; model?: string; dim?: number; latencyMs: number; error?: string };
  }> {
    const report: {
      rlm?: { ok: boolean; model?: string; latencyMs: number; output?: unknown; error?: string };
      embed?: { ok: boolean; model?: string; dim?: number; latencyMs: number; error?: string };
    } = {};

    if (role === "rlm" || role === "both") {
      const t0 = Date.now();
      if (!this.subModelProvider) {
        report.rlm = {
          ok: false,
          latencyMs: 0,
          error: this.rlmError ?? "No RLM sub-model provider configured.",
        };
      } else {
        try {
          const res = await this.subModelProvider.run<{ ok: boolean; ping: string }>(
            'Return JSON {"ok": true, "ping": "pong"}',
            {
              schema: {
                type: "object",
                properties: { ok: { type: "boolean" }, ping: { type: "string" } },
                required: ["ok", "ping"],
              },
              maxTokens: 512,
              temperature: 0,
            }
          );
          report.rlm = {
            ok: true,
            model: this.subModelProvider.model,
            latencyMs: Date.now() - t0,
            output: res.output,
          };
        } catch (err) {
          report.rlm = {
            ok: false,
            model: this.subModelProvider.model,
            latencyMs: Date.now() - t0,
            error: err instanceof Error ? err.message : String(err),
          };
        }
      }
    }

    if (role === "embed" || role === "both") {
      const t0 = Date.now();
      if (!this.embeddingProvider) {
        report.embed = {
          ok: false,
          latencyMs: 0,
          error: this.embedError ?? "No embedding provider configured.",
        };
      } else {
        try {
          const [vec] = await this.embeddingProvider.embed(["shared agent memory connectivity test"]);
          report.embed = {
            ok: Boolean(vec && vec.length > 0),
            model: this.embeddingProvider.model,
            dim: vec?.length,
            latencyMs: Date.now() - t0,
          };
        } catch (err) {
          report.embed = {
            ok: false,
            model: this.embeddingProvider.model,
            latencyMs: Date.now() - t0,
            error: err instanceof Error ? err.message : String(err),
          };
        }
      }
    }

    return report;
  }

  private describeRole(
    cfg: ProviderRoleConfig | null,
    activeInstance: { model: string } | null,
    role: "rlm" | "embed",
    err?: string
  ): RedactedRoleStatus {
    if (!cfg || cfg.provider === "none") {
      if (activeInstance) {
        return {
          provider: "openai-compatible",
          label: "Custom Programmatic Provider",
          active: true,
          model: activeInstance.model,
          baseUrl: null,
          apiKeyConfigured: false,
          apiKeySource: "programmatic",
        };
      }
      return {
        provider: "none",
        label: PROVIDER_CATALOG.none.label,
        active: false,
        model: null,
        baseUrl: null,
        apiKeyConfigured: false,
        apiKeySource: null,
        ...(err ? { error: err } : {}),
      };
    }

    const preset = PROVIDER_CATALOG[cfg.provider];
    const baseUrl = resolveBaseUrl(preset, cfg) || null;
    const { key, source } = resolveApiKey(
      preset,
      cfg,
      role === "rlm"
        ? ["AGENT_MEMORY_RLM_API_KEY", "AGENT_MEMORY_SUMMARIZER_API_KEY"]
        : ["AGENT_MEMORY_EMBED_API_KEY"]
    );
    return {
      provider: cfg.provider,
      label: preset.label,
      active: Boolean(activeInstance),
      model: activeInstance?.model ?? cfg.model ?? (role === "rlm" ? preset.defaultRlmModel : preset.defaultEmbedModel),
      baseUrl,
      apiKeyConfigured: Boolean(key),
      apiKeySource: source,
      ...(err ? { error: err } : {}),
    };
  }

  getStatus(): ProviderStatusReport {
    return {
      configPath: this.configPath,
      rlm: this.describeRole(this.rlmConfig, this.subModelProvider, "rlm", this.rlmError),
      embed: this.describeRole(
        this.embedConfig,
        this.embeddingProvider,
        "embed",
        this.embedError
      ),
      profiles: Object.keys(this.configFile.profiles ?? {}),
      catalog: ALL_PROVIDER_IDS.filter((id) => id !== "none").map((id) => {
        const p = PROVIDER_CATALOG[id];
        return {
          id: p.id,
          label: p.label,
          kind: p.kind,
          protocol: p.protocol,
          defaultBaseUrl: p.defaultBaseUrl,
          supportsRlm: p.supportsRlm,
          supportsEmbed: p.supportsEmbed,
          defaultRlmModel: p.defaultRlmModel,
          defaultEmbedModel: p.defaultEmbedModel,
          recommendedRlmModels: p.recommendedRlmModels,
          recommendedEmbedModels: p.recommendedEmbedModels,
          apiKeyEnvVars: p.apiKeyEnvVars,
          envKeyDetected: p.apiKeyEnvVars.some((e) => Boolean(process.env[e]?.trim())),
        };
      }),
    };
  }
}
