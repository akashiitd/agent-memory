import { createHash } from "node:crypto";
import { existsSync, readFileSync, statSync } from "node:fs";
import os from "node:os";
import path from "node:path";
import {
  normalizeTouchedFiles,
  resolveRepoContext,
  type CanonicalEvent,
  type MemoryStore,
} from "../core/index.js";
import { findFilesRecursive, type TailResult } from "./tailer.js";

export interface CopilotHarvesterOptions {
  workspaceStorageDir?: string;
  store: MemoryStore;
  ingest?: (events: CanonicalEvent[]) => Promise<{ insertedSeqs: number[] }>;
}

function getDefaultVscodeWorkspaceStorage(): string {
  const platform = process.platform;
  if (platform === "darwin") {
    return path.join(
      os.homedir(),
      "Library",
      "Application Support",
      "Code",
      "User",
      "workspaceStorage"
    );
  }
  if (platform === "win32") {
    return path.join(
      process.env.APPDATA ?? path.join(os.homedir(), "AppData", "Roaming"),
      "Code",
      "User",
      "workspaceStorage"
    );
  }
  return path.join(os.homedir(), ".config", "Code", "User", "workspaceStorage");
}

function resolveWorkspaceCwd(chatSessionFile: string): string | null {
  // Expected path: .../workspaceStorage/<hash>/chatSessions/<session>.json
  const wsDir = path.dirname(path.dirname(chatSessionFile));
  const wsJson = path.join(wsDir, "workspace.json");
  if (!existsSync(wsJson)) return null;
  try {
    const data = JSON.parse(readFileSync(wsJson, "utf8")) as { folder?: string };
    if (typeof data.folder === "string" && data.folder.startsWith("file://")) {
      return decodeURIComponent(new URL(data.folder).pathname);
    }
  } catch {
    // ignore
  }
  return null;
}

function extractCopilotRequestEvents(
  sessionObj: Record<string, unknown>,
  filePath: string,
  cwd: string | null
): CanonicalEvent[] {
  const repoCtx = cwd ? resolveRepoContext(cwd) : { repoId: null, branch: null, repoRoot: null };
  const sessionId =
    typeof sessionObj.sessionId === "string"
      ? sessionObj.sessionId
      : `copilot:${path.basename(filePath, ".json")}`;
  const requests = Array.isArray(sessionObj.requests) ? sessionObj.requests : [];
  const events: CanonicalEvent[] = [];

  for (let i = 0; i < requests.length; i++) {
    const req = requests[i];
    if (!req || typeof req !== "object") continue;
    const r = req as Record<string, unknown>;
    const reqId = typeof r.requestId === "string" ? r.requestId : `req_${i}`;
    const ts =
      typeof r.timestamp === "number"
        ? new Date(r.timestamp).toISOString()
        : typeof r.timestamp === "string"
          ? r.timestamp
          : new Date().toISOString();

    const messageObj =
      r.message && typeof r.message === "object"
        ? (r.message as Record<string, unknown>)
        : null;
    const userText =
      typeof messageObj?.text === "string"
        ? messageObj.text.trim()
        : typeof r.message === "string"
          ? r.message.trim()
          : "";

    if (userText) {
      const idHash = createHash("sha256")
        .update(`${filePath}:${reqId}:user:${userText}`)
        .digest("hex")
        .slice(0, 24);
      events.push({
        external_event_id: `github-copilot:${sessionId}:${idHash}`,
        ts,
        user_id: "local",
        visibility: "private",
        agent_id: "github-copilot",
        session_id: sessionId,
        repo_id: repoCtx.repoId,
        branch: repoCtx.branch,
        cwd,
        event_type: "user_msg",
        trust_level: "user",
        files_touched: [],
        searchable_text: userText,
        raw_payload: { requestId: reqId, message: userText },
      });
    }

    // Response blocks & edited files
    const responseArr = Array.isArray(r.response) ? r.response : [];
    const responseTexts: string[] = [];
    const touched: string[] = [];

    for (const part of responseArr) {
      if (!part || typeof part !== "object") continue;
      const p = part as Record<string, unknown>;
      if (typeof p.value === "string" && p.value.trim()) {
        responseTexts.push(p.value.trim());
      } else if (
        p.value &&
        typeof p.value === "object" &&
        typeof (p.value as { value?: unknown }).value === "string"
      ) {
        responseTexts.push((p.value as { value: string }).value.trim());
      }
      if (p.uri && typeof p.uri === "object") {
        const fsPath = (p.uri as { fsPath?: unknown; path?: unknown }).fsPath ??
          (p.uri as { path?: unknown }).path;
        if (typeof fsPath === "string") touched.push(fsPath);
      }
    }

    const respText = responseTexts.join("\n").trim();
    const files = normalizeTouchedFiles(touched, repoCtx.repoRoot, cwd);
    if (respText || files.length > 0) {
      const idHash = createHash("sha256")
        .update(`${filePath}:${reqId}:resp:${respText.slice(0, 256)}:${files.join(",")}`)
        .digest("hex")
        .slice(0, 24);
      events.push({
        external_event_id: `github-copilot:${sessionId}:${idHash}`,
        ts,
        user_id: "local",
        visibility: "private",
        agent_id: "github-copilot",
        session_id: sessionId,
        repo_id: repoCtx.repoId,
        branch: repoCtx.branch,
        cwd,
        event_type: files.length > 0 ? "file_diff" : "agent_msg",
        trust_level: "agent",
        files_touched: files,
        searchable_text: (respText || `Edited ${files.join(", ")}`).slice(0, 8000),
        raw_payload: { requestId: reqId, files, responseLength: respText.length },
      });
    }
  }

  return events;
}

/**
 * Passive harvester for GitHub Copilot VS Code workspace chat sessions.
 * Uses file mtime + size checkpoints so unchanged sessions are skipped in O(1),
 * and deterministic external_event_ids guarantee zero duplicates on re-scan.
 */
export async function harvestCopilotSessions(
  options: CopilotHarvesterOptions
): Promise<TailResult> {
  const rootDir =
    options.workspaceStorageDir ?? getDefaultVscodeWorkspaceStorage();
  const ingestFn = options.ingest ?? ((evts) => options.store.appendEvents(evts));

  const files = findFilesRecursive(
    rootDir,
    (fullPath, name) =>
      name.endsWith(".json") &&
      fullPath.split(path.sep).includes("chatSessions"),
    4
  );

  let filesScanned = 0;
  let linesProcessed = 0;
  let eventsInserted = 0;

  for (const filePath of files) {
    let stat;
    try {
      stat = statSync(filePath);
    } catch {
      continue;
    }

    const sourceKey = `github-copilot:${filePath}`;
    const mtimeMs = Math.floor(stat.mtimeMs);
    const cp = await options.store.getCheckpoint(sourceKey);
    if (cp && cp.last_mtime_ms === mtimeMs && cp.byte_offset === stat.size) {
      continue;
    }

    filesScanned += 1;
    let parsed: Record<string, unknown>;
    try {
      const obj = JSON.parse(readFileSync(filePath, "utf8"));
      if (!obj || typeof obj !== "object" || Array.isArray(obj)) continue;
      parsed = obj as Record<string, unknown>;
    } catch {
      continue;
    }

    const cwd = resolveWorkspaceCwd(filePath);
    const events = extractCopilotRequestEvents(parsed, filePath, cwd);
    linesProcessed += events.length;

    if (events.length > 0) {
      const { insertedSeqs } = await ingestFn(events);
      eventsInserted += insertedSeqs.length;
    }

    await options.store.upsertCheckpoint({
      source_key: sourceKey,
      byte_offset: stat.size,
      last_mtime_ms: mtimeMs,
    });
  }

  return { filesScanned, linesProcessed, eventsInserted };
}
