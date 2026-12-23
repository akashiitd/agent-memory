import { closeSync, existsSync, openSync, readSync, statSync } from "node:fs";
import os from "node:os";
import path from "node:path";
import { DatabaseSync } from "node:sqlite";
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

export interface PiHarvesterOptions {
  sessionsDir?: string;
  agentId?: "pi-cli" | "pi-roam";
  store: MemoryStore;
  ingest?: (events: CanonicalEvent[]) => Promise<{ insertedSeqs: number[] }>;
}

interface PiSessionMeta {
  sessionId?: string;
  cwd?: string | null;
  repoId?: string | null;
  branch?: string | null;
  repoRoot?: string | null;
}

function hydratePiHeader(filePath: string, fileState: Record<string, unknown>): void {
  try {
    const fd = openSync(filePath, "r");
    const buf = Buffer.alloc(8 * 1024);
    let readBytes = 0;
    try {
      readBytes = readSync(fd, buf, 0, buf.length, 0);
    } finally {
      closeSync(fd);
    }
    const firstLine = buf.subarray(0, readBytes).toString("utf8").split("\n")[0];
    if (!firstLine) return;
    const obj = JSON.parse(firstLine) as Record<string, unknown>;
    if (obj.type === "session") {
      applyPiSessionHeader(obj, fileState);
    }
  } catch {
    // ignore
  }
}

function applyPiSessionHeader(
  obj: Record<string, unknown>,
  fileState: Record<string, unknown>
): void {
  const cwd = typeof obj.cwd === "string" ? obj.cwd : null;
  const repoCtx = cwd ? resolveRepoContext(cwd) : { repoId: null, branch: null, repoRoot: null };
  fileState.piMeta = {
    sessionId: typeof obj.id === "string" ? obj.id : undefined,
    cwd,
    repoId: repoCtx.repoId,
    branch: repoCtx.branch,
    repoRoot: repoCtx.repoRoot,
  } satisfies PiSessionMeta;
}

function extractPiContent(content: unknown): {
  text: string;
  toolCalls: Array<{ name: string; args: Record<string, unknown> }>;
} {
  if (typeof content === "string") {
    return { text: content.trim(), toolCalls: [] };
  }
  if (!Array.isArray(content)) {
    return { text: "", toolCalls: [] };
  }

  const texts: string[] = [];
  const toolCalls: Array<{ name: string; args: Record<string, unknown> }> = [];

  for (const part of content) {
    if (!part || typeof part !== "object") continue;
    const p = part as Record<string, unknown>;
    if (p.type === "text" && typeof p.text === "string") {
      texts.push(p.text);
    } else if (
      (p.type === "toolCall" || p.type === "tool_use") &&
      typeof p.name === "string"
    ) {
      const argsObj =
        p.arguments && typeof p.arguments === "object"
          ? (p.arguments as Record<string, unknown>)
          : p.input && typeof p.input === "object"
            ? (p.input as Record<string, unknown>)
            : {};
      toolCalls.push({ name: p.name, args: argsObj });
    }
  }

  return { text: texts.join("\n").trim(), toolCalls };
}

export function createPiLineMapper(agentId: "pi-cli" | "pi-roam" = "pi-cli") {
  return function mapPiLine(ctx: JsonlLineContext): CanonicalEvent[] | null {
    const { parsed, filePath, byteOffset, rawLine, fileState } = ctx;
    const type = typeof parsed.type === "string" ? parsed.type : "";

    if (type === "session") {
      applyPiSessionHeader(parsed, fileState);
      return null;
    }

    if (type !== "message") return null;
    const msg =
      parsed.message && typeof parsed.message === "object"
        ? (parsed.message as Record<string, unknown>)
        : null;
    if (!msg) return null;

    const role = typeof msg.role === "string" ? msg.role : "";
    if (role !== "user" && role !== "assistant" && role !== "toolResult") {
      return null;
    }

    const meta = (fileState.piMeta as PiSessionMeta | undefined) ?? {};
    const sessionId =
      meta.sessionId ?? `${agentId}:${path.basename(filePath, ".jsonl")}`;
    const ts =
      typeof parsed.timestamp === "string"
        ? parsed.timestamp
        : typeof msg.timestamp === "number"
          ? new Date(msg.timestamp).toISOString()
          : new Date().toISOString();

    const baseId =
      typeof parsed.id === "string" && parsed.id
        ? `${agentId}:${sessionId}:${parsed.id}`
        : makeDeterministicEventId(agentId, filePath, byteOffset, rawLine);

    const { text, toolCalls } = extractPiContent(msg.content);
    const events: CanonicalEvent[] = [];

    if (role === "user" && text) {
      events.push({
        external_event_id: `${baseId}:user`,
        ts,
        user_id: "local",
        visibility: "private",
        agent_id: agentId,
        session_id: sessionId,
        repo_id: meta.repoId ?? null,
        branch: meta.branch ?? null,
        cwd: meta.cwd ?? null,
        event_type: "user_msg",
        trust_level: "user",
        files_touched: [],
        searchable_text: text,
        raw_payload: parsed,
      });
    } else if (role === "assistant") {
      if (text) {
        events.push({
          external_event_id: `${baseId}:assistant`,
          ts,
          user_id: "local",
          visibility: "private",
          agent_id: agentId,
          session_id: sessionId,
          repo_id: meta.repoId ?? null,
          branch: meta.branch ?? null,
          cwd: meta.cwd ?? null,
          event_type: "agent_msg",
          trust_level: "agent",
          files_touched: [],
          searchable_text: text,
          raw_payload: parsed,
        });
      }
      for (let i = 0; i < toolCalls.length; i++) {
        const tc = toolCalls[i]!;
        const files = extractFilePathsFromArgs(tc.args, meta.repoRoot, meta.cwd);
        const isEdit = /edit|write|patch/i.test(tc.name);
        events.push({
          external_event_id: `${baseId}:tc:${i}`,
          ts,
          user_id: "local",
          visibility: "private",
          agent_id: agentId,
          session_id: sessionId,
          repo_id: meta.repoId ?? null,
          branch: meta.branch ?? null,
          cwd: meta.cwd ?? null,
          event_type: isEdit && files.length > 0 ? "file_diff" : "tool_call",
          trust_level: "agent",
          files_touched: files,
          searchable_text: `${tc.name} ${files.join(", ")} ${JSON.stringify(tc.args).slice(0, 1200)}`.trim(),
          raw_payload: { tool: tc.name, arguments: tc.args },
        });
      }
    } else if (role === "toolResult" && text) {
      const toolName = typeof msg.toolName === "string" ? msg.toolName : "tool";
      const isTest = /bash|test|vitest|jest|pytest/i.test(toolName) &&
        /\b(?:PASS|FAIL|tests? passed|tests? failed)\b/i.test(text);
      events.push({
        external_event_id: `${baseId}:tr`,
        ts,
        user_id: "local",
        visibility: "private",
        agent_id: agentId,
        session_id: sessionId,
        repo_id: meta.repoId ?? null,
        branch: meta.branch ?? null,
        cwd: meta.cwd ?? null,
        event_type: isTest ? "test_run" : "tool_result",
        trust_level: "verified_tool",
        files_touched: [],
        searchable_text: `${toolName}: ${text.slice(0, 8000)}`,
        raw_payload: {
          toolName,
          isError: Boolean(msg.isError),
          output: text.slice(0, 8000),
        },
      });
    }

    return events.length > 0 ? events : null;
  };
}

export async function harvestPiSessions(
  options: PiHarvesterOptions
): Promise<TailResult> {
  const agentId = options.agentId ?? "pi-cli";
  const rootDir =
    options.sessionsDir ?? path.join(os.homedir(), ".pi", "agent", "sessions");
  return tailJsonlDirectory({
    sourcePrefix: agentId,
    rootDir,
    store: options.store,
    ingest: options.ingest,
    onFileHeader: hydratePiHeader,
    mapLine: createPiLineMapper(agentId),
  });
}

export interface PiRoamHarvesterOptions {
  searchDbPath?: string;
  store: MemoryStore;
  ingest?: (events: CanonicalEvent[]) => Promise<{ insertedSeqs: number[] }>;
}

function getDefaultPiRoamSearchDb(): string {
  if (process.platform === "darwin") {
    return path.join(
      os.homedir(),
      "Library",
      "Application Support",
      "Pi",
      "pis",
      "default",
      "server",
      "search.sqlite"
    );
  }
  return path.join(
    os.homedir(),
    ".local",
    "share",
    "Pi",
    "pis",
    "default",
    "server",
    "search.sqlite"
  );
}

/**
 * Strictly read-only passive harvester for Pi Roam's local transcript index (`search.sqlite`).
 * Uses an incremental `rowid` checkpoint in `harvester_checkpoints` (`byte_offset = lastRowId`)
 * so each poll only reads newly committed Pi Roam messages and never modifies Pi Roam's files.
 */
export async function harvestPiRoam(
  options: PiRoamHarvesterOptions
): Promise<TailResult> {
  const dbPath = options.searchDbPath ?? getDefaultPiRoamSearchDb();
  if (!existsSync(dbPath)) {
    return { filesScanned: 0, linesProcessed: 0, eventsInserted: 0 };
  }

  let stat;
  try {
    stat = statSync(dbPath);
  } catch {
    return { filesScanned: 0, linesProcessed: 0, eventsInserted: 0 };
  }

  const sourceKey = `pi-roam:${dbPath}`;
  const cp = await options.store.getCheckpoint(sourceKey);
  const lastRowId = cp?.byte_offset ?? 0;

  const ingestFn = options.ingest ?? ((evts) => options.store.appendEvents(evts));
  const events: CanonicalEvent[] = [];
  let maxRowId = lastRowId;

  let roamDb: DatabaseSync | null = null;
  try {
    roamDb = new DatabaseSync(dbPath, { readOnly: true, timeout: 3000 });
    roamDb.exec("PRAGMA query_only = ON;");

    const hasDeleted = Boolean(
      roamDb
        .prepare("SELECT 1 FROM sqlite_master WHERE type='table' AND name='deleted_sessions'")
        .get()
    );

    const sql = hasDeleted
      ? `SELECT m.rowid, m.session, m.conversation, m.entry, m.role, m.messageAt, m.text
         FROM messages m
         LEFT JOIN deleted_sessions d ON d.session = m.session
         WHERE m.rowid > ? AND d.session IS NULL
         ORDER BY m.rowid ASC
         LIMIT 1000`
      : `SELECT rowid, session, conversation, entry, role, messageAt, text
         FROM messages
         WHERE rowid > ?
         ORDER BY rowid ASC
         LIMIT 1000`;

    const rows = roamDb.prepare(sql).all(lastRowId) as Array<{
      rowid: number;
      session: string;
      conversation: string;
      entry: number;
      role: string;
      messageAt: number;
      text: string;
    }>;

    if (rows.length === 0) {
      return { filesScanned: 0, linesProcessed: 0, eventsInserted: 0 };
    }

    for (const row of rows) {
      maxRowId = Math.max(maxRowId, Number(row.rowid));
      const text = (row.text ?? "").trim();
      if (!text) continue;

      const isUser = row.role === "user";
      const ts =
        typeof row.messageAt === "number" && Number.isFinite(row.messageAt)
          ? new Date(row.messageAt).toISOString()
          : new Date().toISOString();

      events.push({
        external_event_id: `pi-roam:${row.session}:${row.entry}`,
        ts,
        user_id: "local",
        visibility: "private",
        agent_id: "pi-roam",
        session_id: `pi-roam:${row.session}`,
        repo_id: null,
        branch: null,
        cwd: null,
        event_type: isUser ? "user_msg" : "agent_msg",
        trust_level: isUser ? "user" : "agent",
        files_touched: [],
        searchable_text: text.slice(0, 8000),
        raw_payload: {
          session: row.session,
          conversation: row.conversation,
          entry: row.entry,
          role: row.role,
          messageAt: row.messageAt,
        },
      });
    }
  } finally {
    roamDb?.close();
  }

  let eventsInserted = 0;
  if (events.length > 0) {
    const { insertedSeqs } = await ingestFn(events);
    eventsInserted = insertedSeqs.length;
  }

  await options.store.upsertCheckpoint({
    source_key: sourceKey,
    byte_offset: maxRowId,
    last_mtime_ms: Math.floor(stat.mtimeMs),
  });

  return {
    filesScanned: 1,
    linesProcessed: events.length,
    eventsInserted,
  };
}
