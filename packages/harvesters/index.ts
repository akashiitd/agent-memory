import type { CanonicalEvent, MemoryStore } from "../core/index.js";
import { harvestAntigravity } from "./antigravity.js";
import { harvestClaudeCode } from "./claude-code.js";
import { harvestCodex } from "./codex.js";
import { harvestCopilotSessions } from "./copilot.js";
import { harvestPiRoam, harvestPiSessions } from "./pi.js";
import type { TailResult } from "./tailer.js";

export * from "./tailer.js";
export * from "./claude-code.js";
export * from "./codex.js";
export * from "./pi.js";
export * from "./copilot.js";
export * from "./antigravity.js";
export * from "./git-hook.js";

export interface HarvesterManagerOptions {
  store: MemoryStore;
  ingest?: (events: CanonicalEvent[]) => Promise<{ insertedSeqs: number[] }>;
  pollIntervalMs?: number;
  claudeProjectsDir?: string;
  codexSessionsDir?: string;
  piSessionsDir?: string;
  piRoamSearchDbPath?: string;
  copilotWorkspaceStorageDir?: string;
  antigravityDbPath?: string;
}

export interface HarvestAllSummary {
  claudeCode: TailResult;
  codex: TailResult;
  piCli: TailResult;
  piRoam: TailResult;
  copilot: TailResult;
  antigravity: TailResult;
  totalInserted: number;
}

export class HarvesterManager {
  private readonly options: HarvesterManagerOptions;
  private timer: ReturnType<typeof setInterval> | null = null;
  private running = false;

  constructor(options: HarvesterManagerOptions) {
    this.options = options;
  }

  async harvestOnce(): Promise<HarvestAllSummary> {
    const empty: TailResult = { filesScanned: 0, linesProcessed: 0, eventsInserted: 0 };

    const safeRun = async (fn: () => Promise<TailResult>): Promise<TailResult> => {
      try {
        return await fn();
      } catch {
        return empty;
      }
    };

    const claudeCode = await safeRun(() =>
      harvestClaudeCode({
        store: this.options.store,
        ingest: this.options.ingest,
        projectsDir: this.options.claudeProjectsDir,
      })
    );

    const codex = await safeRun(() =>
      harvestCodex({
        store: this.options.store,
        ingest: this.options.ingest,
        sessionsDir: this.options.codexSessionsDir,
      })
    );

    const piCli = await safeRun(() =>
      harvestPiSessions({
        store: this.options.store,
        ingest: this.options.ingest,
        sessionsDir: this.options.piSessionsDir,
        agentId: "pi-cli",
      })
    );

    const piRoam = await safeRun(() =>
      harvestPiRoam({
        store: this.options.store,
        ingest: this.options.ingest,
        searchDbPath: this.options.piRoamSearchDbPath,
      })
    );

    const copilot = await safeRun(() =>
      harvestCopilotSessions({
        store: this.options.store,
        ingest: this.options.ingest,
        workspaceStorageDir: this.options.copilotWorkspaceStorageDir,
      })
    );

    const antigravity = await safeRun(() =>
      harvestAntigravity({
        store: this.options.store,
        ingest: this.options.ingest,
        dbPath: this.options.antigravityDbPath,
      })
    );

    return {
      claudeCode,
      codex,
      piCli,
      piRoam,
      copilot,
      antigravity,
      totalInserted:
        claudeCode.eventsInserted +
        codex.eventsInserted +
        piCli.eventsInserted +
        piRoam.eventsInserted +
        copilot.eventsInserted +
        antigravity.eventsInserted,
    };
  }

  start(): void {
    if (this.timer) return;
    const interval = this.options.pollIntervalMs ?? 15_000;
    const tick = async (): Promise<void> => {
      if (this.running) return;
      this.running = true;
      try {
        await this.harvestOnce();
      } finally {
        this.running = false;
      }
    };

    void tick();
    this.timer = setInterval(() => void tick(), interval);
    this.timer.unref?.();
  }

  stop(): void {
    if (this.timer) {
      clearInterval(this.timer);
      this.timer = null;
    }
  }
}
