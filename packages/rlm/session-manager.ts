import { randomUUID } from "node:crypto";
import type { StateSummaryEntry } from "../core/index.js";

export interface ReplSessionManagerOptions {
  maxSessions?: number;
  ttlMs?: number;
  maxStateBytes?: number;
}

interface StoredReplSession {
  id: string;
  stateJson: string;
  sizeBytes: number;
  lastAccessMs: number;
}

export function estimateValueTokens(value: unknown): number {
  if (value === undefined || value === null) return 0;
  if (typeof value === "string") return Math.ceil(value.length / 4);
  try {
    return Math.ceil(JSON.stringify(value).length / 4);
  } catch {
    return 0;
  }
}

export function buildStateSummary(
  stateObj: Record<string, unknown>
): { summary: Record<string, StateSummaryEntry>; totalTokens: number } {
  const summary: Record<string, StateSummaryEntry> = {};
  let totalTokens = 0;

  for (const [key, val] of Object.entries(stateObj)) {
    const tokens = estimateValueTokens(val);
    totalTokens += tokens;

    if (Array.isArray(val)) {
      summary[key] = {
        type: "Array",
        count: val.length,
        est_tokens: tokens,
      };
    } else if (val === null) {
      summary[key] = { type: "null", est_tokens: 1 };
    } else if (typeof val === "object") {
      const objKeys = Object.keys(val as Record<string, unknown>);
      summary[key] = {
        type: "Object",
        count: objKeys.length,
        est_tokens: tokens,
        preview: objKeys.slice(0, 6).join(", "),
      };
    } else if (typeof val === "string") {
      summary[key] = {
        type: "string",
        count: val.length,
        est_tokens: tokens,
        preview: val.length > 80 ? `${val.slice(0, 77)}...` : val,
      };
    } else {
      summary[key] = {
        type: typeof val,
        est_tokens: tokens,
        preview: String(val).slice(0, 80),
      };
    }
  }

  return { summary, totalTokens };
}

/**
 * Manages persistent off-context `state` snapshots per `rlm_session_id`.
 * Enforces LRU eviction (default 32 sessions), idle TTL (default 30 min),
 * and per-session serialized size cap (default 32 MB).
 */
export class ReplSessionManager {
  private readonly maxSessions: number;
  private readonly ttlMs: number;
  private readonly maxStateBytes: number;
  private readonly sessions = new Map<string, StoredReplSession>();

  constructor(options?: ReplSessionManagerOptions) {
    this.maxSessions = Math.max(1, options?.maxSessions ?? 32);
    this.ttlMs = Math.max(1000, options?.ttlMs ?? 30 * 60 * 1000);
    this.maxStateBytes = Math.max(4096, options?.maxStateBytes ?? 32 * 1024 * 1024);
  }

  resolveSessionId(requestedId?: string): string {
    const clean = requestedId?.trim();
    return clean || `rlm_${randomUUID().slice(0, 12)}`;
  }

  evictExpired(nowMs = Date.now()): void {
    for (const [id, entry] of this.sessions.entries()) {
      if (nowMs - entry.lastAccessMs > this.ttlMs) {
        this.sessions.delete(id);
      }
    }
  }

  getStateJson(sessionId: string): string {
    const now = Date.now();
    this.evictExpired(now);
    const entry = this.sessions.get(sessionId);
    if (!entry) return "{}";
    // Refresh LRU order
    entry.lastAccessMs = now;
    this.sessions.delete(sessionId);
    this.sessions.set(sessionId, entry);
    return entry.stateJson;
  }

  getStateObject(sessionId: string): Record<string, unknown> {
    try {
      const parsed = JSON.parse(this.getStateJson(sessionId));
      return parsed && typeof parsed === "object" && !Array.isArray(parsed)
        ? (parsed as Record<string, unknown>)
        : {};
    } catch {
      return {};
    }
  }

  commitStateJson(sessionId: string, stateJson: string): void {
    const sizeBytes = Buffer.byteLength(stateJson, "utf8");
    if (sizeBytes > this.maxStateBytes) {
      throw new Error(
        `Persistent REPL state (${(sizeBytes / (1024 * 1024)).toFixed(2)} MB) exceeds maxStateBytes (${(this.maxStateBytes / (1024 * 1024)).toFixed(2)} MB). Clean up intermediate arrays on \`state\` before returning.`
      );
    }

    const now = Date.now();
    this.evictExpired(now);

    if (this.sessions.has(sessionId)) {
      this.sessions.delete(sessionId);
    } else if (this.sessions.size >= this.maxSessions) {
      // Evict least-recently-used (oldest Map entry)
      const oldestKey = this.sessions.keys().next().value;
      if (oldestKey !== undefined) {
        this.sessions.delete(oldestKey);
      }
    }

    this.sessions.set(sessionId, {
      id: sessionId,
      stateJson,
      sizeBytes,
      lastAccessMs: now,
    });
  }

  resetSession(sessionId: string): void {
    this.sessions.delete(sessionId);
  }

  get size(): number {
    this.evictExpired();
    return this.sessions.size;
  }
}
