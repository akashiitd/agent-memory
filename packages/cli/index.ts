#!/usr/bin/env node
import { randomBytes } from "node:crypto";
import {
  chmodSync,
  createReadStream,
  createWriteStream,
  existsSync,
  mkdirSync,
  readFileSync,
  rmSync,
  writeFileSync,
} from "node:fs";
import os from "node:os";
import path from "node:path";
import readline from "node:readline";
import { StdioServerTransport } from "@modelcontextprotocol/sdk/server/stdio.js";
import {
  JsonlSyncMirror,
  PostgresMemoryStore,
  SqliteMemoryStore,
  resolveRepoContext,
  type CanonicalEvent,
  type MemoryStore,
} from "../core/index.js";
import {
  BackgroundIndexer,
  MemoryDaemon,
  WriteQueue,
  createMemoryMcpServer,
  renderL0Markdown,
} from "../daemon/index.js";
import {
  HarvesterManager,
  captureGitCommitEvent,
  installGitPostCommitHook,
} from "../harvesters/index.js";

const DEFAULT_HOME_DIR = path.join(os.homedir(), ".agent-memory");
const DEFAULT_DB_PATH = path.join(DEFAULT_HOME_DIR, "memory.db");
const DEFAULT_PID_PATH = path.join(DEFAULT_HOME_DIR, "memoryd.pid");
const DEFAULT_TOKEN_PATH = path.join(DEFAULT_HOME_DIR, "token");

interface ParsedArgs {
  command: string;
  positional: string[];
  flags: Record<string, string | boolean>;
}

function parseArgs(argv: string[]): ParsedArgs {
  const [command = "help", ...rest] = argv;
  const positional: string[] = [];
  const flags: Record<string, string | boolean> = {};

  for (let i = 0; i < rest.length; i++) {
    const arg = rest[i]!;
    if (arg.startsWith("--")) {
      const eq = arg.indexOf("=");
      if (eq !== -1) {
        flags[arg.slice(2, eq)] = arg.slice(eq + 1);
      } else {
        const key = arg.slice(2);
        const next = rest[i + 1];
        if (next && !next.startsWith("--")) {
          flags[key] = next;
          i++;
        } else {
          flags[key] = true;
        }
      }
    } else {
      positional.push(arg);
    }
  }

  return { command, positional, flags };
}

function strFlag(flags: Record<string, string | boolean>, key: string): string | undefined {
  const v = flags[key];
  return typeof v === "string" ? v : undefined;
}

function boolFlag(flags: Record<string, string | boolean>, key: string): boolean {
  return flags[key] === true || flags[key] === "true";
}

async function openStore(
  flags: Record<string, string | boolean>,
  syncMirror?: JsonlSyncMirror | null
): Promise<MemoryStore> {
  const pgUrl = strFlag(flags, "postgres") ?? process.env.AGENT_MEMORY_POSTGRES_URL;
  if (pgUrl) {
    const pgStore = new PostgresMemoryStore({
      connectionString: pgUrl,
      readOnlyRole: strFlag(flags, "pg-ro-role") ?? process.env.AGENT_MEMORY_PG_RO_ROLE,
    });
    await pgStore.initialize();
    return pgStore;
  }

  const dbPath = strFlag(flags, "db") ?? process.env.AGENT_MEMORY_DB ?? DEFAULT_DB_PATH;
  return new SqliteMemoryStore({
    dbPath,
    onEventsAppended: syncMirror ? (evts) => syncMirror.mirrorEvents(evts) : undefined,
  });
}

function printHelp(): void {
  console.log(`agent-mem — Shared Cross-Agent Memory CLI (L0 / L1 / L2)

Usage:
  agent-mem start [--port 4789] [--host 127.0.0.1] [--db <path>] [--postgres <url>] [--sync-dir <dir>] [--no-harvest]
  agent-mem stop
  agent-mem status [--daemon-url http://127.0.0.1:4789] [--db <path>]
  agent-mem mcp-stdio [--db <path>] [--postgres <url>] [--cwd <dir>]
  agent-mem l0 [--cwd <dir>] [--repo-id <id>] [--branch <name>] [--write-file] [--daemon-url <url>]
  agent-mem search <query> [--cwd <dir>] [--all-repos] [--agent <id>] [--limit <n>]
  agent-mem index [--cwd <dir>] [--file <path>] [--agent <id>] [--all-repos]
  agent-mem harvest [--db <path>]
  agent-mem rebuild-index [--db <path>]
  agent-mem git-commit [--cwd <dir>] [--ref HEAD] [--daemon-url http://127.0.0.1:4789]
  agent-mem install-git-hook [--cwd <dir>] [--daemon-url http://127.0.0.1:4789]
  agent-mem export [--out <file.jsonl>] [--db <path>]
  agent-mem import <file.jsonl> [--db <path>] [--postgres <url>]
  agent-mem init-token [--token-file <path>]
`);
}

async function cmdStart(flags: Record<string, string | boolean>): Promise<void> {
  mkdirSync(DEFAULT_HOME_DIR, { recursive: true });
  const syncDir = strFlag(flags, "sync-dir") ?? process.env.AGENT_MEMORY_SYNC_DIR;
  const syncMirror = syncDir ? new JsonlSyncMirror(syncDir) : null;
  const store = await openStore(flags, syncMirror);

  const host = strFlag(flags, "host") ?? "127.0.0.1";
  const port = Number(strFlag(flags, "port") ?? process.env.AGENT_MEMORY_PORT ?? "4789");
  const defaultCwd = strFlag(flags, "cwd") ?? process.cwd();

  const daemon = new MemoryDaemon({
    store,
    host,
    port,
    defaultCwd,
  });

  const info = await daemon.start();
  writeFileSync(DEFAULT_PID_PATH, String(process.pid), "utf8");

  let harvesters: HarvesterManager | null = null;
  if (!boolFlag(flags, "no-harvest")) {
    harvesters = new HarvesterManager({
      store,
      ingest: (evts) => daemon.writeQueue.enqueue(evts),
      pollIntervalMs: Number(strFlag(flags, "harvest-interval-ms") ?? "15000"),
    });
    harvesters.start();
  }

  let syncTimer: ReturnType<typeof setInterval> | null = null;
  if (syncMirror) {
    void syncMirror.ingestPeerSegments(store);
    syncTimer = setInterval(() => void syncMirror.ingestPeerSegments(store), 20_000);
    syncTimer.unref?.();
  }

  console.error(
    `memoryd listening on ${info.url} (MCP: ${info.url}/mcp, ingest: ${info.url}/ingest, l0: ${info.url}/l0)`
  );

  const shutdown = async (): Promise<void> => {
    console.error("\nShutting down memoryd...");
    harvesters?.stop();
    if (syncTimer) clearInterval(syncTimer);
    await daemon.stop();
    await store.close();
    try {
      rmSync(DEFAULT_PID_PATH, { force: true });
    } catch {
      // ignore
    }
    process.exit(0);
  };

  process.on("SIGINT", () => void shutdown());
  process.on("SIGTERM", () => void shutdown());
}

async function cmdStop(): Promise<void> {
  if (!existsSync(DEFAULT_PID_PATH)) {
    console.log("memoryd is not running (no PID file found).");
    return;
  }
  const pid = Number(readFileSync(DEFAULT_PID_PATH, "utf8").trim());
  if (!Number.isFinite(pid) || pid <= 0) {
    rmSync(DEFAULT_PID_PATH, { force: true });
    console.log("Removed invalid PID file.");
    return;
  }
  try {
    process.kill(pid, "SIGTERM");
    console.log(`Sent SIGTERM to memoryd (pid ${pid}).`);
  } catch (err) {
    console.log(
      `Could not signal pid ${pid} (${err instanceof Error ? err.message : String(err)}); cleaning stale PID file.`
    );
    rmSync(DEFAULT_PID_PATH, { force: true });
  }
}

async function cmdStatus(flags: Record<string, string | boolean>): Promise<void> {
  const daemonUrl = strFlag(flags, "daemon-url") ?? "http://127.0.0.1:4789";
  try {
    const resp = await fetch(`${daemonUrl}/health`);
    if (resp.ok) {
      const data = (await resp.json()) as Record<string, unknown>;
      console.log(JSON.stringify({ daemon: "running", url: daemonUrl, ...data }, null, 2));
      return;
    }
  } catch {
    // Daemon offline — inspect local store directly
  }

  const store = await openStore(flags);
  try {
    const stats = await store.getStats();
    console.log(JSON.stringify({ daemon: "stopped", stats }, null, 2));
  } finally {
    await store.close();
  }
}

async function cmdMcpStdio(flags: Record<string, string | boolean>): Promise<void> {
  const store = await openStore(flags);
  const indexer = new BackgroundIndexer({ store });
  const writeQueue = new WriteQueue({
    store,
    onCommitted: (evts) => indexer.onEventsCommitted(evts),
  });
  const server = createMemoryMcpServer({
    store,
    writeQueue,
    indexer,
    defaultCwd: strFlag(flags, "cwd") ?? process.cwd(),
  });
  const transport = new StdioServerTransport();
  await server.connect(transport);

  process.on("SIGINT", async () => {
    indexer.stop();
    await writeQueue.close();
    await store.close();
    process.exit(0);
  });
}

async function cmdL0(flags: Record<string, string | boolean>): Promise<void> {
  const cwd = strFlag(flags, "cwd") ?? process.cwd();
  const daemonUrl = strFlag(flags, "daemon-url");

  if (daemonUrl && !boolFlag(flags, "write-file")) {
    const url = new URL("/l0", daemonUrl);
    url.searchParams.set("cwd", cwd);
    const repoId = strFlag(flags, "repo-id");
    const branch = strFlag(flags, "branch");
    if (repoId) url.searchParams.set("repo_id", repoId);
    if (branch) url.searchParams.set("branch", branch);

    const headers: Record<string, string> = {};
    if (existsSync(DEFAULT_TOKEN_PATH)) {
      const token = readFileSync(DEFAULT_TOKEN_PATH, "utf8").trim();
      if (token) headers.authorization = `Bearer ${token}`;
    }

    try {
      const resp = await fetch(url, { headers });
      if (resp.ok) {
        process.stdout.write(`${await resp.text()}\n`);
        return;
      }
    } catch {
      // fallback to local store
    }
  }

  const store = await openStore(flags);
  try {
    const ctx = resolveRepoContext(cwd);
    const repoId = strFlag(flags, "repo-id") ?? ctx.repoId;
    const branch = strFlag(flags, "branch") ?? ctx.branch;

    if (boolFlag(flags, "write-file") && repoId) {
      const indexer = new BackgroundIndexer({ store });
      const file = await indexer.writeL0ContextFile(ctx.repoRoot ?? cwd, repoId, branch);
      console.log(`Wrote L0 context file: ${file}`);
      return;
    }

    const entries = await store.getHotCache({ repoId, branch, maxTokens: 750 });
    const latestEpisode = repoId
      ? await store.getLatestBranchEpisode(repoId, branch)
      : null;
    console.log(renderL0Markdown({ entries, latestEpisode, repoId, branch }));
  } finally {
    await store.close();
  }
}

async function cmdSearch(
  positional: string[],
  flags: Record<string, string | boolean>
): Promise<void> {
  const query = positional.join(" ").trim();
  if (!query) {
    console.error("Error: search requires a query string.");
    process.exit(1);
  }
  const cwd = strFlag(flags, "cwd") ?? process.cwd();
  const ctx = resolveRepoContext(cwd);
  const store = await openStore(flags);
  try {
    const hits = await store.search({
      query,
      repoId: strFlag(flags, "repo-id") ?? ctx.repoId,
      allRepos: boolFlag(flags, "all-repos"),
      agentId: strFlag(flags, "agent"),
      limit: Number(strFlag(flags, "limit") ?? "20"),
    });
    for (const h of hits) {
      const files = h.files_touched.length ? ` [${h.files_touched.join(", ")}]` : "";
      console.log(
        `[seq ${h.seq} | ${h.agent_id} | ${h.event_type} | ${h.trust_level}] ${h.ts}${files}\n  ${h.snippet}\n`
      );
    }
    if (hits.length === 0) console.log("No hits found.");
  } finally {
    await store.close();
  }
}

async function cmdIndex(flags: Record<string, string | boolean>): Promise<void> {
  const cwd = strFlag(flags, "cwd") ?? process.cwd();
  const ctx = resolveRepoContext(cwd);
  const store = await openStore(flags);
  try {
    const idx = await store.getIndex({
      repoId: strFlag(flags, "repo-id") ?? ctx.repoId,
      filePath: strFlag(flags, "file"),
      agentId: strFlag(flags, "agent"),
      allRepos: boolFlag(flags, "all-repos"),
      limit: Number(strFlag(flags, "limit") ?? "20"),
    });
    console.log(JSON.stringify(idx, null, 2));
  } finally {
    await store.close();
  }
}

async function cmdHarvest(flags: Record<string, string | boolean>): Promise<void> {
  const store = await openStore(flags);
  const indexer = new BackgroundIndexer({ store });
  try {
    const manager = new HarvesterManager({ store });
    const summary = await manager.harvestOnce();
    const indexed = await indexer.indexPendingEvents();
    console.log(JSON.stringify({ harvest: summary, indexed }, null, 2));
  } finally {
    indexer.stop();
    await store.close();
  }
}

async function cmdRebuildIndex(flags: Record<string, string | boolean>): Promise<void> {
  const store = await openStore(flags);
  const indexer = new BackgroundIndexer({ store });
  try {
    const result = await indexer.rebuildIndex();
    console.log(JSON.stringify({ ok: true, ...result }, null, 2));
  } finally {
    indexer.stop();
    await store.close();
  }
}

async function cmdGitCommit(flags: Record<string, string | boolean>): Promise<void> {
  const cwd = strFlag(flags, "cwd") ?? process.cwd();
  const ref = strFlag(flags, "ref") ?? "HEAD";
  const daemonUrl = strFlag(flags, "daemon-url") ?? "http://127.0.0.1:4789";

  const event = captureGitCommitEvent(cwd, ref);

  // Try daemon first so WriteQueue + L1/L0 invalidation run live
  const headers: Record<string, string> = { "content-type": "application/json" };
  if (existsSync(DEFAULT_TOKEN_PATH)) {
    const token = readFileSync(DEFAULT_TOKEN_PATH, "utf8").trim();
    if (token) headers.authorization = `Bearer ${token}`;
  }

  try {
    const resp = await fetch(`${daemonUrl}/ingest`, {
      method: "POST",
      headers,
      body: JSON.stringify(event),
    });
    if (resp.ok) {
      console.log(JSON.stringify(await resp.json()));
      return;
    }
  } catch {
    // Fallback directly to local SQLite store when daemon is offline
  }

  const store = await openStore(flags);
  const indexer = new BackgroundIndexer({ store });
  try {
    const { insertedSeqs } = await store.appendEvents([event]);
    if (insertedSeqs.length > 0) {
      await indexer.onEventsCommitted([{ ...event, seq: insertedSeqs[0] }]);
    }
    console.log(JSON.stringify({ ok: true, insertedSeqs, mode: "direct" }));
  } finally {
    indexer.stop();
    await store.close();
  }
}

async function cmdInstallGitHook(flags: Record<string, string | boolean>): Promise<void> {
  const cwd = strFlag(flags, "cwd") ?? process.cwd();
  const daemonUrl = strFlag(flags, "daemon-url") ?? "http://127.0.0.1:4789";
  const cliBin = strFlag(flags, "cli-bin") ?? "agent-mem";
  const res = installGitPostCommitHook(cwd, { daemonUrl, cliBin });
  console.log(
    res.alreadyInstalled
      ? `Git post-commit hook already installed at ${res.hookPath}`
      : `Installed git post-commit hook at ${res.hookPath}`
  );
}

async function cmdExport(flags: Record<string, string | boolean>): Promise<void> {
  const outPath = strFlag(flags, "out");
  const store = await openStore(flags);
  try {
    const stream = outPath ? createWriteStream(outPath, "utf8") : process.stdout;
    let count = 0;
    for await (const batch of store.exportEvents({ batchSize: 1000 })) {
      for (const ev of batch) {
        const { seq: _seq, ...portable } = ev;
        stream.write(`${JSON.stringify(portable)}\n`);
        count += 1;
      }
    }
    if (outPath) {
      await new Promise<void>((resolve, reject) => {
        (stream as ReturnType<typeof createWriteStream>).end((err?: Error | null) =>
          err ? reject(err) : resolve()
        );
      });
      console.error(`Exported ${count} events to ${outPath}`);
    }
  } finally {
    await store.close();
  }
}

async function cmdImport(
  positional: string[],
  flags: Record<string, string | boolean>
): Promise<void> {
  const filePath = positional[0];
  if (!filePath || !existsSync(filePath)) {
    console.error("Error: import requires an existing JSONL file path.");
    process.exit(1);
  }

  const store = await openStore(flags);
  const indexer = new BackgroundIndexer({ store });
  try {
    const rl = readline.createInterface({
      input: createReadStream(filePath, "utf8"),
      crlfDelay: Infinity,
    });

    let batch: CanonicalEvent[] = [];
    let readCount = 0;
    let insertedCount = 0;

    for await (const line of rl) {
      if (!line.trim()) continue;
      const ev = JSON.parse(line) as CanonicalEvent;
      batch.push(ev);
      readCount += 1;

      if (batch.length >= 500) {
        const { insertedSeqs } = await store.appendEvents(batch);
        insertedCount += insertedSeqs.length;
        batch = [];
      }
    }
    if (batch.length > 0) {
      const { insertedSeqs } = await store.appendEvents(batch);
      insertedCount += insertedSeqs.length;
    }

    if (boolFlag(flags, "rebuild-index")) {
      await indexer.rebuildIndex();
    }

    console.log(
      JSON.stringify({ ok: true, read: readCount, inserted: insertedCount }, null, 2)
    );
  } finally {
    indexer.stop();
    await store.close();
  }
}

function cmdInitToken(flags: Record<string, string | boolean>): void {
  const tokenFile = strFlag(flags, "token-file") ?? DEFAULT_TOKEN_PATH;
  mkdirSync(path.dirname(tokenFile), { recursive: true });
  const token = randomBytes(32).toString("hex");
  writeFileSync(tokenFile, `${token}\n`, { mode: 0o600 });
  chmodSync(tokenFile, 0o600);
  console.log(`Generated Bearer token at ${tokenFile} (chmod 600).`);
}

async function main(): Promise<void> {
  const { command, positional, flags } = parseArgs(process.argv.slice(2));

  switch (command) {
    case "start":
      await cmdStart(flags);
      break;
    case "stop":
      await cmdStop();
      break;
    case "status":
      await cmdStatus(flags);
      break;
    case "mcp-stdio":
      await cmdMcpStdio(flags);
      break;
    case "l0":
      await cmdL0(flags);
      break;
    case "search":
      await cmdSearch(positional, flags);
      break;
    case "index":
      await cmdIndex(flags);
      break;
    case "harvest":
      await cmdHarvest(flags);
      break;
    case "rebuild-index":
      await cmdRebuildIndex(flags);
      break;
    case "git-commit":
      await cmdGitCommit(flags);
      break;
    case "install-git-hook":
      await cmdInstallGitHook(flags);
      break;
    case "export":
      await cmdExport(flags);
      break;
    case "import":
      await cmdImport(positional, flags);
      break;
    case "init-token":
      cmdInitToken(flags);
      break;
    case "help":
    case "--help":
    case "-h":
    default:
      printHelp();
      break;
  }
}

main().catch((err) => {
  console.error(err instanceof Error ? err.message : String(err));
  process.exit(1);
});
