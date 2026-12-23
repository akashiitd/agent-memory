import { closeSync, openSync, readSync } from "node:fs";
import os from "node:os";
import path from "node:path";
import {
  normalizeGitRemoteUrl,
  normalizeTouchedFiles,
  resolveRepoContext,
  type CanonicalEvent,
  type MemoryStore,
} from "../core/index.js";
import {
  extractFilePathsFromArgs,
  makeDeterministicEventId,
  tailJsonlDirectory,
  type JsonlLineContext,
  type TailResult,
} from "./tailer.js";

export interface CodexHarvesterOptions {
  sessionsDir?: string;
  store: MemoryStore;
  ingest?: (events: CanonicalEvent[]) => Promise<{ insertedSeqs: number[] }>;
}

interface CodexFileMeta {
  sessionId?: string;
  cwd?: string | null;
  repoId?: string | null;
  branch?: string | null;
  repoRoot?: string | null;
}

function hydrateCodexHeader(filePath: string, fileState: Record<string, unknown>): void {
  // Read first 16 KB to capture session_meta even when resuming mid-file from a checkpoint
  try {
    const fd = openSync(filePath, "r");
    const buf = Buffer.alloc(16 * 1024);
    let readBytes = 0;
    try {
      readBytes = readSync(fd, buf, 0, buf.length, 0);
    } finally {
      closeSync(fd);
    }
    const text = buf.subarray(0, readBytes).toString("utf8");
    for (const line of text.split("\n")) {
      if (!line.trim()) continue;
      try {
        const obj = JSON.parse(line) as Record<string, unknown>;
        if (obj.type === "session_meta" && obj.payload && typeof obj.payload === "object") {
          applySessionMeta(obj.payload as Record<string, unknown>, fileState);
          break;
        }
      } catch {
        break;
      }
    }
  } catch {
    // ignore
  }
}

function applySessionMeta(
  payload: Record<string, unknown>,
  fileState: Record<string, unknown>
): void {
  const meta = (fileState.codexMeta as CodexFileMeta | undefined) ?? {};
  const sessionId =
    typeof payload.session_id === "string"
      ? payload.session_id
      : typeof payload.id === "string"
        ? payload.id
        : meta.sessionId;
  const cwd = typeof payload.cwd === "string" ? payload.cwd : (meta.cwd ?? null);
  const git =
    payload.git && typeof payload.git === "object"
      ? (payload.git as Record<string, unknown>)
      : null;

  let repoId = meta.repoId ?? null;
  let branch = meta.branch ?? null;
  let repoRoot = meta.repoRoot ?? null;

  if (git && typeof git.repository_url === "string" && git.repository_url) {
    repoId = normalizeGitRemoteUrl(git.repository_url);
  }
  if (git && typeof git.branch === "string" && git.branch) {
    branch = git.branch;
  }
  if (cwd && (!repoId || !repoRoot)) {
    const resolved = resolveRepoContext(cwd);
    repoId = repoId ?? resolved.repoId;
    branch = branch ?? resolved.branch;
    repoRoot = resolved.repoRoot;
  }

  fileState.codexMeta = { sessionId, cwd, repoId, branch, repoRoot };
}

export function mapCodexLine(ctx: JsonlLineContext): CanonicalEvent | null {
  const { parsed, filePath, byteOffset, rawLine, fileState } = ctx;
  const type = typeof parsed.type === "string" ? parsed.type : "";
  const payload =
    parsed.payload && typeof parsed.payload === "object"
      ? (parsed.payload as Record<string, unknown>)
      : null;

  if (type === "session_meta" && payload) {
    applySessionMeta(payload, fileState);
    return null;
  }
  if (!payload) return null;

  const meta = (fileState.codexMeta as CodexFileMeta | undefined) ?? {};
  const sessionId =
    meta.sessionId ?? `codex:${path.basename(filePath, ".jsonl")}`;
  const ts =
    typeof parsed.timestamp === "string" && parsed.timestamp
      ? parsed.timestamp
      : new Date().toISOString();
  const externalId = makeDeterministicEventId("codex", filePath, byteOffset, rawLine);

  const payloadType = typeof payload.type === "string" ? payload.type : "";

  if (type === "event_msg") {
    if (payloadType === "user_message" && typeof payload.message === "string" && payload.message.trim()) {
      return {
        external_event_id: externalId,
        ts,
        user_id: "local",
        visibility: "private",
        agent_id: "codex",
        session_id: sessionId,
        repo_id: meta.repoId ?? null,
        branch: meta.branch ?? null,
        cwd: meta.cwd ?? null,
        event_type: "user_msg",
        trust_level: "user",
        files_touched: [],
        searchable_text: payload.message.trim(),
        raw_payload: parsed,
      };
    }

    if (payloadType === "agent_message" && typeof payload.message === "string" && payload.message.trim()) {
      return {
        external_event_id: externalId,
        ts,
        user_id: "local",
        visibility: "private",
        agent_id: "codex",
        session_id: sessionId,
        repo_id: meta.repoId ?? null,
        branch: meta.branch ?? null,
        cwd: meta.cwd ?? null,
        event_type: "agent_msg",
        trust_level: "agent",
        files_touched: [],
        searchable_text: payload.message.trim(),
        raw_payload: parsed,
      };
    }

    if (payloadType === "patch_apply_end") {
      const changes =
        payload.changes && typeof payload.changes === "object"
          ? Object.keys(payload.changes as Record<string, unknown>)
          : [];
      const files = normalizeTouchedFiles(changes, meta.repoRoot, meta.cwd);
      const summary = [
        `Applied patch (${payload.success === false ? "failed" : "success"})`,
        files.length ? `files: ${files.join(", ")}` : "",
        typeof payload.stdout === "string" ? payload.stdout.slice(0, 600) : "",
        typeof payload.stderr === "string" ? payload.stderr.slice(0, 600) : "",
      ]
        .filter(Boolean)
        .join(" | ");

      return {
        external_event_id: externalId,
        ts,
        user_id: "local",
        visibility: "private",
        agent_id: "codex",
        session_id: sessionId,
        repo_id: meta.repoId ?? null,
        branch: meta.branch ?? null,
        cwd: meta.cwd ?? null,
        event_type: "file_diff",
        trust_level: "verified_tool",
        files_touched: files,
        searchable_text: summary,
        raw_payload: parsed,
      };
    }
  }

  if (type === "response_item") {
    if (payloadType === "function_call" || payloadType === "custom_tool_call") {
      const name = typeof payload.name === "string" ? payload.name : "tool";
      const rawArgs =
        typeof payload.arguments === "string"
          ? payload.arguments
          : typeof payload.input === "string"
            ? payload.input
            : JSON.stringify(payload.arguments ?? payload.input ?? "");
      let parsedArgs: unknown = null;
      try {
        parsedArgs = JSON.parse(rawArgs);
      } catch {
        parsedArgs = null;
      }
      const files = extractFilePathsFromArgs(parsedArgs, meta.repoRoot, meta.cwd);
      return {
        external_event_id: externalId,
        ts,
        user_id: "local",
        visibility: "private",
        agent_id: "codex",
        session_id: sessionId,
        repo_id: meta.repoId ?? null,
        branch: meta.branch ?? null,
        cwd: meta.cwd ?? null,
        event_type: "tool_call",
        trust_level: "agent",
        files_touched: files,
        searchable_text: `${name} ${rawArgs.slice(0, 1500)}`.trim(),
        raw_payload: parsed,
      };
    }

    if (payloadType === "function_call_output" || payloadType === "custom_tool_call_output") {
      const output =
        typeof payload.output === "string"
          ? payload.output
          : JSON.stringify(payload.output ?? "");
      if (!output.trim()) return null;
      return {
        external_event_id: externalId,
        ts,
        user_id: "local",
        visibility: "private",
        agent_id: "codex",
        session_id: sessionId,
        repo_id: meta.repoId ?? null,
        branch: meta.branch ?? null,
        cwd: meta.cwd ?? null,
        event_type: "tool_result",
        trust_level: "verified_tool",
        files_touched: [],
        searchable_text: output.slice(0, 8000),
        raw_payload: parsed,
      };
    }
  }

  return null;
}

export async function harvestCodex(options: CodexHarvesterOptions): Promise<TailResult> {
  const rootDir =
    options.sessionsDir ?? path.join(os.homedir(), ".codex", "sessions");
  return tailJsonlDirectory({
    sourcePrefix: "codex",
    rootDir,
    store: options.store,
    ingest: options.ingest,
    onFileHeader: hydrateCodexHeader,
    mapLine: mapCodexLine,
  });
}
