import { createHash } from "node:crypto";
import { existsSync, statSync } from "node:fs";
import os from "node:os";
import path from "node:path";
import { DatabaseSync } from "node:sqlite";
import {
  resolveRepoContext,
  type CanonicalEvent,
  type MemoryStore,
} from "../core/index.js";
import type { TailResult } from "./tailer.js";

export interface AntigravityHarvesterOptions {
  dbPath?: string;
  store: MemoryStore;
  ingest?: (events: CanonicalEvent[]) => Promise<{ insertedSeqs: number[] }>;
}

function parseAntigravityTimestamp(val: string | number | null | undefined): string {
  if (val === null || val === undefined || val === "") {
    return new Date().toISOString();
  }
  const num = typeof val === "number" ? val : /^\d+$/.test(String(val).trim()) ? Number(val) : NaN;
  if (Number.isFinite(num)) {
    if (num <= 0) return new Date().toISOString();
    let ms = num;
    if (num > 1e16) ms = Math.floor(num / 1e6);       // nanoseconds -> ms
    else if (num > 1e13) ms = Math.floor(num / 1e3);  // microseconds -> ms
    else if (num < 1e11) ms = num * 1000;             // seconds -> ms
    const d = new Date(ms);
    return Number.isNaN(d.getTime()) ? new Date().toISOString() : d.toISOString();
  }
  const parsed = new Date(String(val));
  return Number.isNaN(parsed.getTime()) ? new Date().toISOString() : parsed.toISOString();
}

function normalizeWorkspaceUri(rawWorkspace: string | null | undefined): string | null {
  if (!rawWorkspace) return null;
  const trimmed = rawWorkspace.trim();
  if (!trimmed) return null;

  // Handle JSON array of URIs or plain file:// URI or path
  let first = trimmed;
  if (trimmed.startsWith("[")) {
    try {
      const arr = JSON.parse(trimmed);
      if (Array.isArray(arr) && typeof arr[0] === "string") {
        first = arr[0];
      }
    } catch {
      // keep raw
    }
  } else if (trimmed.includes(",")) {
    first = trimmed.split(",")[0]!.trim();
  }

  if (first.startsWith("file://")) {
    try {
      return decodeURIComponent(new URL(first).pathname);
    } catch {
      return first.replace(/^file:\/\//, "");
    }
  }
  return first;
}

/**
 * Passive harvester for Antigravity's local SQLite store:
 *   ~/.gemini/antigravity/conversation_summaries.db
 * Opens the database strictly read-only, reads incremental chunks from
 * `conversations_fts` (and falls back to `conversation_summaries`),
 * and stores progress in `harvester_checkpoints`.
 */
export async function harvestAntigravity(
  options: AntigravityHarvesterOptions
): Promise<TailResult> {
  const dbPath =
    options.dbPath ??
    path.join(os.homedir(), ".gemini", "antigravity", "conversation_summaries.db");

  if (!existsSync(dbPath)) {
    return { filesScanned: 0, linesProcessed: 0, eventsInserted: 0 };
  }

  const stat = statSync(dbPath);
  const mtimeMs = Math.floor(stat.mtimeMs);
  const sourceKey = `antigravity:${dbPath}`;
  const cp = await options.store.getCheckpoint(sourceKey);
  if (cp && cp.last_mtime_ms === mtimeMs && cp.byte_offset === stat.size) {
    return { filesScanned: 0, linesProcessed: 0, eventsInserted: 0 };
  }

  const ingestFn = options.ingest ?? ((evts) => options.store.appendEvents(evts));
  const events: CanonicalEvent[] = [];

  let agDb: DatabaseSync | null = null;
  try {
    agDb = new DatabaseSync(dbPath, { readOnly: true, timeout: 3000 });
    agDb.exec("PRAGMA query_only = ON;");

    const tables = agDb
      .prepare("SELECT name FROM sqlite_master WHERE type IN ('table', 'view')")
      .all() as Array<{ name: string }>;
    const tableSet = new Set(tables.map((t) => t.name));

    if (tableSet.has("conversations_fts")) {
      const rows = agDb
        .prepare(
          `SELECT conversation_id, chunk_index, CAST(last_modified_time AS TEXT) AS last_modified_time, title, workspace, user_body, agent_body
           FROM conversations_fts`
        )
        .all() as Array<{
        conversation_id: string;
        chunk_index: number;
        last_modified_time: string | number | null;
        title: string | null;
        workspace: string | null;
        user_body: string | null;
        agent_body: string | null;
      }>;

      for (const row of rows) {
        const cwd = normalizeWorkspaceUri(row.workspace);
        const repoCtx = cwd
          ? resolveRepoContext(cwd)
          : { repoId: null, branch: null, repoRoot: null };
        const ts = parseAntigravityTimestamp(row.last_modified_time);

        const sessionId = `antigravity:${row.conversation_id}`;

        if (row.user_body && row.user_body.trim()) {
          const digest = createHash("sha256")
            .update(`${row.conversation_id}:${row.chunk_index}:user:${row.user_body}`)
            .digest("hex")
            .slice(0, 24);
          events.push({
            external_event_id: `antigravity:${digest}`,
            ts,
            user_id: "local",
            visibility: "private",
            agent_id: "antigravity",
            session_id: sessionId,
            repo_id: repoCtx.repoId,
            branch: repoCtx.branch,
            cwd,
            event_type: "user_msg",
            trust_level: "user",
            files_touched: [],
            searchable_text: `${row.title ? `[${row.title}] ` : ""}${row.user_body.trim()}`.slice(
              0,
              8000
            ),
            raw_payload: {
              conversation_id: row.conversation_id,
              chunk_index: row.chunk_index,
              title: row.title,
              workspace: row.workspace,
            },
          });
        }

        if (row.agent_body && row.agent_body.trim()) {
          const digest = createHash("sha256")
            .update(`${row.conversation_id}:${row.chunk_index}:agent:${row.agent_body}`)
            .digest("hex")
            .slice(0, 24);
          events.push({
            external_event_id: `antigravity:${digest}`,
            ts,
            user_id: "local",
            visibility: "private",
            agent_id: "antigravity",
            session_id: sessionId,
            repo_id: repoCtx.repoId,
            branch: repoCtx.branch,
            cwd,
            event_type: "agent_msg",
            trust_level: "agent",
            files_touched: [],
            searchable_text: `${row.title ? `[${row.title}] ` : ""}${row.agent_body.trim()}`.slice(
              0,
              8000
            ),
            raw_payload: {
              conversation_id: row.conversation_id,
              chunk_index: row.chunk_index,
              title: row.title,
              workspace: row.workspace,
            },
          });
        }
      }
    } else if (tableSet.has("conversation_summaries")) {
      const rows = agDb
        .prepare(
          `SELECT conversation_id, title, preview, workspace_uris, CAST(last_modified_time AS TEXT) AS last_modified_time
           FROM conversation_summaries`
        )
        .all() as Array<{
        conversation_id: string;
        title: string;
        preview: string;
        workspace_uris: string;
        last_modified_time: string;
      }>;

      for (const row of rows) {
        const text = `${row.title} — ${row.preview}`.trim();
        if (!text || text === "—") continue;
        const cwd = normalizeWorkspaceUri(row.workspace_uris);
        const repoCtx = cwd
          ? resolveRepoContext(cwd)
          : { repoId: null, branch: null, repoRoot: null };
        const ts = parseAntigravityTimestamp(row.last_modified_time);
        const digest = createHash("sha256")
          .update(`${row.conversation_id}:summary:${text}`)
          .digest("hex")
          .slice(0, 24);

        events.push({
          external_event_id: `antigravity:${digest}`,
          ts,
          user_id: "local",
          visibility: "private",
          agent_id: "antigravity",
          session_id: `antigravity:${row.conversation_id}`,
          repo_id: repoCtx.repoId,
          branch: repoCtx.branch,
          cwd,
          event_type: "note",
          trust_level: "agent",
          files_touched: [],
          searchable_text: text.slice(0, 4000),
          raw_payload: {
            conversation_id: row.conversation_id,
            title: row.title,
            workspace_uris: row.workspace_uris,
          },
        });
      }
    }
  } finally {
    agDb?.close();
  }

  let eventsInserted = 0;
  if (events.length > 0) {
    const { insertedSeqs } = await ingestFn(events);
    eventsInserted = insertedSeqs.length;
  }

  await options.store.upsertCheckpoint({
    source_key: sourceKey,
    byte_offset: stat.size,
    last_mtime_ms: mtimeMs,
  });

  return {
    filesScanned: 1,
    linesProcessed: events.length,
    eventsInserted,
  };
}
