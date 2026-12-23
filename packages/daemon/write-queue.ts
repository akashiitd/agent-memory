import type { CanonicalEvent, MemoryStore } from "../core/index.js";

interface QueuedBatch {
  events: CanonicalEvent[];
  resolve: (result: { insertedSeqs: number[] }) => void;
  reject: (err: unknown) => void;
}

export interface WriteQueueOptions {
  store: MemoryStore;
  onCommitted?: (committed: CanonicalEvent[]) => Promise<void> | void;
  flushDelayMs?: number;
}

/**
 * Serialized single-writer batch queue for SQLite (and safe batching for Postgres).
 * Prevents concurrent write lock contention across HTTP /ingest, MCP memory_log,
 * and background passive harvesters while coalescing bursts into atomic transactions.
 */
export class WriteQueue {
  private readonly store: MemoryStore;
  private readonly onCommitted?: (committed: CanonicalEvent[]) => Promise<void> | void;
  private readonly flushDelayMs: number;
  private pending: QueuedBatch[] = [];
  private flushPromise: Promise<void> | null = null;
  private timer: ReturnType<typeof setTimeout> | null = null;
  private closed = false;

  constructor(options: WriteQueueOptions) {
    this.store = options.store;
    this.onCommitted = options.onCommitted;
    this.flushDelayMs = options.flushDelayMs ?? 10;
  }

  enqueue(events: CanonicalEvent[]): Promise<{ insertedSeqs: number[] }> {
    if (this.closed) {
      return Promise.reject(new Error("WriteQueue is closed."));
    }
    if (events.length === 0) {
      return Promise.resolve({ insertedSeqs: [] });
    }

    return new Promise((resolve, reject) => {
      this.pending.push({ events, resolve, reject });
      this.scheduleFlush();
    });
  }

  private scheduleFlush(): void {
    if (this.flushPromise || this.timer) return;
    if (this.flushDelayMs <= 0) {
      void this.startFlush();
      return;
    }
    this.timer = setTimeout(() => {
      this.timer = null;
      void this.startFlush();
    }, this.flushDelayMs);
  }

  private startFlush(): Promise<void> {
    if (this.flushPromise) return this.flushPromise;
    this.flushPromise = this.flushLoop().finally(() => {
      this.flushPromise = null;
      if (this.pending.length > 0) {
        this.scheduleFlush();
      }
    });
    return this.flushPromise;
  }

  private async flushLoop(): Promise<void> {
    while (this.pending.length > 0) {
      const batch = this.pending.splice(0, this.pending.length);
      const committedAll: CanonicalEvent[] = [];

      for (const item of batch) {
        try {
          const res = await this.store.appendEvents(item.events);
          item.resolve(res);

          if (res.insertedSeqs.length > 0) {
            // Fetch the actual committed events with assigned seq numbers
            const minSeq = Math.min(...res.insertedSeqs);
            const maxSeq = Math.max(...res.insertedSeqs);
            const seqSet = new Set(res.insertedSeqs);
            const committed = (
              await this.store.readRange({
                fromSeq: minSeq,
                toSeq: maxSeq,
                limit: Math.max(res.insertedSeqs.length * 2, 50),
              })
            ).filter((e) => e.seq !== undefined && seqSet.has(e.seq));
            committedAll.push(...committed);
          }
        } catch (err) {
          item.reject(err);
        }
      }

      if (committedAll.length > 0 && this.onCommitted) {
        try {
          await this.onCommitted(committedAll);
        } catch {
          // Indexer errors must never break the write pipeline
        }
      }
    }
  }

  async drain(): Promise<void> {
    if (this.timer) {
      clearTimeout(this.timer);
      this.timer = null;
    }
    while (this.flushPromise || this.pending.length > 0) {
      if (this.flushPromise) {
        await this.flushPromise;
      } else {
        await this.startFlush();
      }
    }
  }

  async close(): Promise<void> {
    this.closed = true;
    await this.drain();
  }
}
