import os from "node:os";
import path from "node:path";
import {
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

export interface ClaudeCodeHarvesterOptions {
  projectsDir?: string;
  store: MemoryStore;
  ingest?: (events: CanonicalEvent[]) => Promise<{ insertedSeqs: number[] }>;
}

function extractTextFromContent(content: unknown): {
  text: string;
  toolUses: Array<{ name: string; input: Record<string, unknown> }>;
  toolResults: Array<{ text: string; isError: boolean }>;
} {
  if (typeof content === "string") {
    return { text: content, toolUses: [], toolResults: [] };
  }
  if (!Array.isArray(content)) {
    return { text: "", toolUses: [], toolResults: [] };
  }

  const textParts: string[] = [];
  const toolUses: Array<{ name: string; input: Record<string, unknown> }> = [];
  const toolResults: Array<{ text: string; isError: boolean }> = [];

  for (const block of content) {
    if (!block || typeof block !== "object") continue;
    const b = block as Record<string, unknown>;
    if (b.type === "text" && typeof b.text === "string") {
      textParts.push(b.text);
    } else if (b.type === "tool_use" && typeof b.name === "string") {
      toolUses.push({
        name: b.name,
        input:
          b.input && typeof b.input === "object"
            ? (b.input as Record<string, unknown>)
            : {},
      });
    } else if (b.type === "tool_result") {
      const inner =
        typeof b.content === "string"
          ? b.content
          : Array.isArray(b.content)
            ? b.content
                .map((c) =>
                  c && typeof c === "object" && typeof (c as { text?: unknown }).text === "string"
                    ? (c as { text: string }).text
                    : ""
                )
                .filter(Boolean)
                .join("\n")
            : "";
      if (inner) {
        toolResults.push({ text: inner, isError: Boolean(b.is_error) });
      }
    }
  }

  return { text: textParts.join("\n").trim(), toolUses, toolResults };
}

export function mapClaudeCodeLine(ctx: JsonlLineContext): CanonicalEvent[] | null {
  const { parsed, filePath, byteOffset, rawLine } = ctx;
  const lineType = typeof parsed.type === "string" ? parsed.type : "";
  if (lineType !== "user" && lineType !== "assistant") {
    return null;
  }

  const message =
    parsed.message && typeof parsed.message === "object"
      ? (parsed.message as Record<string, unknown>)
      : null;
  if (!message) return null;

  const cwd = typeof parsed.cwd === "string" ? parsed.cwd : null;
  const repoCtx = cwd ? resolveRepoContext(cwd) : { repoId: null, branch: null, repoRoot: null };
  const branch =
    typeof parsed.gitBranch === "string" && parsed.gitBranch
      ? parsed.gitBranch
      : repoCtx.branch;
  const sessionId =
    typeof parsed.sessionId === "string" && parsed.sessionId
      ? parsed.sessionId
      : `claude:${path.basename(filePath, ".jsonl")}`;
  const ts =
    typeof parsed.timestamp === "string" && parsed.timestamp
      ? parsed.timestamp
      : new Date().toISOString();
  const baseId =
    typeof parsed.uuid === "string" && parsed.uuid
      ? `claude-code:${sessionId}:${parsed.uuid}`
      : makeDeterministicEventId("claude-code", filePath, byteOffset, rawLine);

  const { text, toolUses, toolResults } = extractTextFromContent(message.content);
  const events: CanonicalEvent[] = [];

  if (lineType === "user") {
    if (text) {
      events.push({
        external_event_id: `${baseId}:msg`,
        ts,
        user_id: "local",
        visibility: "private",
        agent_id: "claude-code",
        session_id: sessionId,
        repo_id: repoCtx.repoId,
        branch,
        cwd,
        event_type: "user_msg",
        trust_level: "user",
        files_touched: [],
        searchable_text: text,
        raw_payload: parsed,
      });
    }
    for (let i = 0; i < toolResults.length; i++) {
      const tr = toolResults[i]!;
      events.push({
        external_event_id: `${baseId}:tr:${i}`,
        ts,
        user_id: "local",
        visibility: "private",
        agent_id: "claude-code",
        session_id: sessionId,
        repo_id: repoCtx.repoId,
        branch,
        cwd,
        event_type: "tool_result",
        trust_level: "verified_tool",
        files_touched: [],
        searchable_text: tr.text.slice(0, 8000),
        raw_payload: { isError: tr.isError, content: tr.text.slice(0, 8000) },
      });
    }
  } else if (lineType === "assistant") {
    if (text) {
      events.push({
        external_event_id: `${baseId}:msg`,
        ts,
        user_id: "local",
        visibility: "private",
        agent_id: "claude-code",
        session_id: sessionId,
        repo_id: repoCtx.repoId,
        branch,
        cwd,
        event_type: "agent_msg",
        trust_level: "agent",
        files_touched: [],
        searchable_text: text,
        raw_payload: parsed,
      });
    }
    for (let i = 0; i < toolUses.length; i++) {
      const tu = toolUses[i]!;
      const files = extractFilePathsFromArgs(tu.input, repoCtx.repoRoot, cwd);
      const isEdit = /edit|write|patch|create/i.test(tu.name);
      events.push({
        external_event_id: `${baseId}:tu:${i}`,
        ts,
        user_id: "local",
        visibility: "private",
        agent_id: "claude-code",
        session_id: sessionId,
        repo_id: repoCtx.repoId,
        branch,
        cwd,
        event_type: isEdit && files.length > 0 ? "file_diff" : "tool_call",
        trust_level: "agent",
        files_touched: files,
        searchable_text: `${tu.name} ${files.join(", ")} ${JSON.stringify(tu.input).slice(0, 1200)}`.trim(),
        raw_payload: { tool: tu.name, input: tu.input },
      });
    }
  }

  return events.length > 0 ? events : null;
}

export async function harvestClaudeCode(
  options: ClaudeCodeHarvesterOptions
): Promise<TailResult> {
  const rootDir =
    options.projectsDir ?? path.join(os.homedir(), ".claude", "projects");
  return tailJsonlDirectory({
    sourcePrefix: "claude-code",
    rootDir,
    store: options.store,
    ingest: options.ingest,
    mapLine: mapClaudeCodeLine,
  });
}
