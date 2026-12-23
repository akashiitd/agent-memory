import {
  appendFileSync,
  existsSync,
  mkdirSync,
  openSync,
  readdirSync,
  readSync,
  closeSync,
  statSync,
} from "node:fs";
import os from "node:os";
import path from "node:path";
import { redactEvent } from "./redactor.js";
import type { MemoryStore } from "./store.js";
import type { CanonicalEvent } from "./types.js";

/**
 * Optional Multi-Machine SQLite Sync (Section 10.6):
 * Mirrors newly ingested events to append-only per-machine JSONL segment files:
 *   <syncDir>/<machineId>/<yyyy-mm-dd>.jsonl
 * Any peer machine can sync the directory via Git, Syncthing, or S3 and tail
 * other machines' segments idempotently with zero merge conflicts.
 */
export class JsonlSyncMirror {
  readonly syncDir: string;
  readonly machineId: string;

  constructor(syncDir: string, machineId?: string) {
    this.syncDir = path.resolve(syncDir);
    this.machineId = (machineId || os.hostname()).replace(/[^a-zA-Z0-9._-]/g, "_");
  }

  mirrorEvents(events: CanonicalEvent[]): string | null {
    if (events.length === 0) return null;
    const machineDir = path.join(this.syncDir, this.machineId);
    mkdirSync(machineDir, { recursive: true });

    const day = new Date().toISOString().slice(0, 10);
    const segmentFile = path.join(machineDir, `${day}.jsonl`);

    const lines = events
      .map((ev) => {
        const safe = redactEvent(ev);
        // Strip local autoincrement seq so peers assign their own local seq
        const { seq: _localSeq, ...portable } = safe;
        return JSON.stringify(portable);
      })
      .join("\n");

    appendFileSync(segmentFile, `${lines}\n`, "utf8");
    return segmentFile;
  }

  /**
   * Tails all peer machines' JSONL segment files and ingests new lines idempotently.
   */
  async ingestPeerSegments(
    store: MemoryStore
  ): Promise<{ filesScanned: number; eventsInserted: number }> {
    if (!existsSync(this.syncDir)) {
      return { filesScanned: 0, eventsInserted: 0 };
    }

    let filesScanned = 0;
    let eventsInserted = 0;

    for (const entry of readdirSync(this.syncDir, { withFileTypes: true })) {
      if (!entry.isDirectory() || entry.name === this.machineId) continue;
      const peerDir = path.join(this.syncDir, entry.name);
      const files = readdirSync(peerDir)
        .filter((f) => f.endsWith(".jsonl"))
        .sort();

      for (const file of files) {
        const fullPath = path.join(peerDir, file);
        const stat = statSync(fullPath);
        const sourceKey = `sync:${entry.name}/${file}`;
        const checkpoint = await store.getCheckpoint(sourceKey);
        const startOffset =
          checkpoint && checkpoint.byte_offset <= stat.size
            ? checkpoint.byte_offset
            : 0;

        if (stat.size <= startOffset) continue;
        filesScanned += 1;

        const len = stat.size - startOffset;
        const buf = Buffer.alloc(len);
        const fd = openSync(fullPath, "r");
        try {
          readSync(fd, buf, 0, len, startOffset);
        } finally {
          closeSync(fd);
        }

        const chunk = buf.toString("utf8");
        const lastNewline = chunk.lastIndexOf("\n");
        if (lastNewline === -1) continue;

        const completeText = chunk.slice(0, lastNewline);
        const consumedBytes = Buffer.byteLength(chunk.slice(0, lastNewline + 1), "utf8");

        const batch: CanonicalEvent[] = [];
        for (const line of completeText.split("\n")) {
          if (!line.trim()) continue;
          try {
            const parsed = JSON.parse(line) as CanonicalEvent;
            if (parsed.agent_id && parsed.external_event_id && parsed.event_type) {
              batch.push(parsed);
            }
          } catch {
            // skip malformed line
          }
        }

        if (batch.length > 0) {
          const { insertedSeqs } = await store.appendEvents(batch);
          eventsInserted += insertedSeqs.length;
        }

        await store.upsertCheckpoint({
          source_key: sourceKey,
          byte_offset: startOffset + consumedBytes,
          last_mtime_ms: Math.floor(stat.mtimeMs),
        });
      }
    }

    return { filesScanned, eventsInserted };
  }
}
