import { createHash } from "node:crypto";
import {
  closeSync,
  existsSync,
  openSync,
  readdirSync,
  readSync,
  statSync,
} from "node:fs";
import path from "node:path";
import {
  normalizeTouchedFiles,
  type CanonicalEvent,
  type MemoryStore,
} from "../core/index.js";

export interface JsonlLineContext {
  filePath: string;
  byteOffset: number;
  lineIndex: number;
  rawLine: string;
  parsed: Record<string, unknown>;
  fileState: Record<string, unknown>;
}

export type JsonlLineMapper = (
  ctx: JsonlLineContext
) => CanonicalEvent | CanonicalEvent[] | null;

export interface TailResult {
  filesScanned: number;
  linesProcessed: number;
  eventsInserted: number;
}

export function makeDeterministicEventId(
  agentId: string,
  filePath: string,
  byteOffset: number,
  rawLine: string
): string {
  const digest = createHash("sha256")
    .update(`${filePath}:${byteOffset}:${rawLine}`)
    .digest("hex")
    .slice(0, 32);
  return `${agentId}:${digest}`;
}

export function findFilesRecursive(
  rootDir: string,
  predicate: (fullPath: string, name: string) => boolean,
  maxDepth = 8
): string[] {
  const out: string[] = [];
  if (!existsSync(rootDir)) return out;

  const walk = (dir: string, depth: number): void => {
    if (depth > maxDepth) return;
    let entries;
    try {
      entries = readdirSync(dir, { withFileTypes: true });
    } catch {
      return;
    }
    for (const entry of entries) {
      const full = path.join(dir, entry.name);
      if (entry.isDirectory()) {
        walk(full, depth + 1);
      } else if (entry.isFile() && predicate(full, entry.name)) {
        out.push(full);
      }
    }
  };

  walk(rootDir, 0);
  out.sort();
  return out;
}

/**
 * Extracts likely file paths from tool arguments or structured payloads.
 */
export function extractFilePathsFromArgs(
  obj: unknown,
  repoRoot?: string | null,
  cwd?: string | null
): string[] {
  if (!obj || typeof obj !== "object") return [];
  const found: string[] = [];

  const scan = (val: unknown, depth: number): void => {
    if (depth > 4 || !val || typeof val !== "object") return;
    if (Array.isArray(val)) {
      for (const item of val) scan(item, depth + 1);
      return;
    }
    for (const [k, v] of Object.entries(val as Record<string, unknown>)) {
      if (
        typeof v === "string" &&
        /(?:^|_)(?:file_?path|path|target_file|filename|files?)$/i.test(k) &&
        v.length > 0 &&
        v.length < 400 &&
        !v.includes("\n")
      ) {
        found.push(v);
      } else if (
        Array.isArray(v) &&
        /(?:files|paths|file_paths|targets)$/i.test(k)
      ) {
        for (const item of v) {
          if (typeof item === "string" && item.length > 0 && item.length < 400) {
            found.push(item);
          }
        }
      } else if (v && typeof v === "object") {
        scan(v, depth + 1);
      }
    }
  };

  scan(obj, 0);
  return normalizeTouchedFiles(found, repoRoot, cwd);
}

/**
 * Crash-safe incremental byte-offset JSONL directory tailer.
 * Stores progress in `harvester_checkpoints` so restarting or re-running from byte 0
 * is strictly idempotent.
 */
export async function tailJsonlDirectory(params: {
  sourcePrefix: string;
  rootDir: string;
  store: MemoryStore;
  mapLine: JsonlLineMapper;
  ingest?: (events: CanonicalEvent[]) => Promise<{ insertedSeqs: number[] }>;
  onFileHeader?: (filePath: string, fileState: Record<string, unknown>) => void;
  maxBytesPerPass?: number;
}): Promise<TailResult> {
  const files = findFilesRecursive(params.rootDir, (_p, name) =>
    name.endsWith(".jsonl")
  );

  const ingestFn = params.ingest ?? ((evts) => params.store.appendEvents(evts));
  const maxBytesPerPass = params.maxBytesPerPass ?? 8 * 1024 * 1024;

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

    const sourceKey = `${params.sourcePrefix}:${filePath}`;
    const checkpoint = await params.store.getCheckpoint(sourceKey);

    // Handle file truncation/rotation safely
    let startOffset =
      checkpoint && checkpoint.byte_offset <= stat.size
        ? checkpoint.byte_offset
        : 0;

    if (stat.size <= startOffset) continue;
    filesScanned += 1;

    const fileState: Record<string, unknown> = {};
    if (params.onFileHeader) {
      params.onFileHeader(filePath, fileState);
    }

    // Read in chunks up to maxBytesPerPass
    const remaining = stat.size - startOffset;
    const toRead = Math.min(remaining, maxBytesPerPass);
    const buf = Buffer.alloc(toRead);
    const fd = openSync(filePath, "r");
    try {
      readSync(fd, buf, 0, toRead, startOffset);
    } finally {
      closeSync(fd);
    }

    const chunk = buf.toString("utf8");
    const lastNewline = chunk.lastIndexOf("\n");
    if (lastNewline === -1) {
      // Incomplete line still being written by agent — wait for next poll
      continue;
    }

    const completeSlice = chunk.slice(0, lastNewline);
    const consumedBytes = Buffer.byteLength(chunk.slice(0, lastNewline + 1), "utf8");

    const lines = completeSlice.split("\n");
    const batch: CanonicalEvent[] = [];
    let runningOffset = startOffset;

    for (let idx = 0; idx < lines.length; idx++) {
      const rawLine = lines[idx]!;
      const lineBytePos = runningOffset;
      runningOffset += Buffer.byteLength(rawLine, "utf8") + 1;

      if (!rawLine.trim()) continue;
      linesProcessed += 1;

      let parsed: Record<string, unknown>;
      try {
        const obj = JSON.parse(rawLine);
        if (!obj || typeof obj !== "object" || Array.isArray(obj)) continue;
        parsed = obj as Record<string, unknown>;
      } catch {
        continue;
      }

      const mapped = params.mapLine({
        filePath,
        byteOffset: lineBytePos,
        lineIndex: idx,
        rawLine,
        parsed,
        fileState,
      });

      if (!mapped) continue;
      if (Array.isArray(mapped)) {
        batch.push(...mapped);
      } else {
        batch.push(mapped);
      }
    }

    if (batch.length > 0) {
      const { insertedSeqs } = await ingestFn(batch);
      eventsInserted += insertedSeqs.length;
    }

    await params.store.upsertCheckpoint({
      source_key: sourceKey,
      byte_offset: startOffset + consumedBytes,
      last_mtime_ms: Math.floor(stat.mtimeMs),
    });
  }

  return { filesScanned, linesProcessed, eventsInserted };
}
