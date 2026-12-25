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
import {
  AlgorithmManager,
  PROVIDER_CATALOG,
  ProviderManager,
  ReplayEvaluator,
  RlmExecutor,
  backfillEmbeddings,
  normalizeProviderId,
  type ProviderRoleConfig,
} from "../rlm/index.js";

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
  agent-mem rlm [--code <js> | --file <script.js>] [--session <id>] [--cwd <dir>] [--repo-id <id>] [--db <path>]
  agent-mem embed-backfill [--batch-size 32] [--max-events <n>] [--max-episodes <n>] [--db <path>]
  agent-mem algo list [--query <q>] [--repo-id <id>] [--all] [--db <path>]
  agent-mem algo run <slug> [--version <n>] [--params <json>] [--cwd <dir>] [--repo-id <id>] [--db <path>]
  agent-mem algo eval <slug> --compare v1,v2 [--promote] [--db <path>]
  agent-mem provider list
  agent-mem provider use <provider> [--role rlm|embed|both] [--model <id>] [--embed-model <id>] [--url <baseUrl>] [--api-key-env <ENV>] [--save-profile <name>]
  agent-mem provider profile save <name> | use <name>
  agent-mem provider test [--role rlm|embed|both]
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
    configPath: strFlag(flags, "config"),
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
  const providerManager = ProviderManager.fromEnvAndConfig({
    configPath: strFlag(flags, "config"),
  });
  const indexer = new BackgroundIndexer({
    store,
    embeddingProvider: providerManager.getEmbeddingProvider(),
  });
  const writeQueue = new WriteQueue({
    store,
    onCommitted: (evts) => indexer.onEventsCommitted(evts),
  });
  const server = createMemoryMcpServer({
    store,
    writeQueue,
    indexer,
    providerManager,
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
    const promotedAlgorithms = await store.listPromotedAlgorithms(repoId, 4);
    console.log(
      renderL0Markdown({ entries, latestEpisode, promotedAlgorithms, repoId, branch })
    );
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

async function cmdRlm(
  positional: string[],
  flags: Record<string, string | boolean>
): Promise<void> {
  const fileFlag = strFlag(flags, "file");
  const codeFlag = strFlag(flags, "code");
  let code = codeFlag ?? positional.join(" ").trim();
  if (fileFlag) {
    if (!existsSync(fileFlag)) {
      console.error(`Error: script file not found: ${fileFlag}`);
      process.exit(1);
    }
    code = readFileSync(fileFlag, "utf8");
  }
  if (!code) {
    console.error("Error: rlm requires --code <js>, --file <path>, or positional JS code.");
    process.exit(1);
  }

  const cwd = strFlag(flags, "cwd") ?? process.cwd();
  const ctx = resolveRepoContext(cwd);
  const repoId = strFlag(flags, "repo-id") ?? ctx.repoId;
  const store = await openStore(flags);
  try {
    const providerManager = ProviderManager.fromEnvAndConfig({
      configPath: strFlag(flags, "config"),
    });
    const embeddingProvider = providerManager.getEmbeddingProvider();
    const subModelProvider = providerManager.getSubModelProvider();
    const executor = new RlmExecutor({ store, embeddingProvider, subModelProvider });
    const manager = new AlgorithmManager({ store, executor, embeddingProvider });
    await manager.seedBuiltInAlgorithms();

    const result = await executor.execute({
      code,
      rlmSessionId: strFlag(flags, "session"),
      repoId,
      cwd,
      timeoutMs: strFlag(flags, "timeout-ms") ? Number(strFlag(flags, "timeout-ms")) : undefined,
      maxSubCalls: strFlag(flags, "max-subcalls") ? Number(strFlag(flags, "max-subcalls")) : undefined,
    });
    console.log(JSON.stringify(result, null, 2));
    if (!result.ok) process.exitCode = 1;
  } finally {
    await store.close();
  }
}

async function cmdEmbedBackfill(flags: Record<string, string | boolean>): Promise<void> {
  const providerManager = ProviderManager.fromEnvAndConfig({
    configPath: strFlag(flags, "config"),
  });
  const provider = providerManager.getEmbeddingProvider();
  if (!provider) {
    console.error(
      "Error: Embeddings not configured. Run `agent-mem provider use lmstudio --role embed` (or openai / gemini / ollama / voyage) or set AGENT_MEMORY_EMBED_URL & AGENT_MEMORY_EMBED_MODEL."
    );
    process.exit(1);
  }
  const store = await openStore(flags);
  try {
    const res = await backfillEmbeddings(store, provider, {
      batchSize: strFlag(flags, "batch-size") ? Number(strFlag(flags, "batch-size")) : 32,
      maxEvents: strFlag(flags, "max-events") ? Number(strFlag(flags, "max-events")) : undefined,
      maxEpisodes: strFlag(flags, "max-episodes") ? Number(strFlag(flags, "max-episodes")) : undefined,
    });
    console.log(JSON.stringify({ ok: true, ...res }, null, 2));
  } finally {
    await store.close();
  }
}

function parseVersionToken(raw: string): number {
  const cleaned = raw.trim().replace(/^v/i, "");
  const n = Number(cleaned);
  if (!Number.isInteger(n) || n < 1) {
    throw new Error(`Invalid version specifier '${raw}'. Expected e.g. v1 or 1.`);
  }
  return n;
}

async function cmdAlgo(
  positional: string[],
  flags: Record<string, string | boolean>
): Promise<void> {
  const sub = positional[0] ?? "list";
  const cwd = strFlag(flags, "cwd") ?? process.cwd();
  const ctx = resolveRepoContext(cwd);
  const repoId = strFlag(flags, "repo-id") ?? ctx.repoId;
  const store = await openStore(flags);

  try {
    const providerManager = ProviderManager.fromEnvAndConfig({
      configPath: strFlag(flags, "config"),
    });
    const embeddingProvider = providerManager.getEmbeddingProvider();
    const subModelProvider = providerManager.getSubModelProvider();
    const executor = new RlmExecutor({ store, embeddingProvider, subModelProvider });
    const manager = new AlgorithmManager({ store, executor, embeddingProvider });
    await manager.seedBuiltInAlgorithms();

    if (sub === "list") {
      const query = strFlag(flags, "query") ?? positional.slice(1).join(" ");
      const list = await manager.searchAlgorithms({
        query,
        repoId: boolFlag(flags, "all") ? null : repoId,
        includeCandidates: true,
        includeDeprecated: boolFlag(flags, "all"),
        limit: Number(strFlag(flags, "limit") ?? "20"),
      });
      console.log(
        JSON.stringify(
          {
            count: list.length,
            algorithms: list.map((a) => ({
              algo_id: a.algo_id,
              slug: a.slug,
              version: a.version,
              status: a.status,
              scope: `${a.scope_type}:${a.scope_id}`,
              title: a.title,
              intent_description: a.intent_description,
              runs: a.run_count,
              helped: a.helped_count,
              missed: a.missed_count,
              errors: a.error_count,
            })),
          },
          null,
          2
        )
      );
      return;
    }

    if (sub === "run") {
      const slug = positional[1];
      if (!slug) {
        console.error("Error: algo run requires <slug>.");
        process.exit(1);
      }
      const rawParams = strFlag(flags, "params");
      const parsedParams = rawParams ? (JSON.parse(rawParams) as Record<string, unknown>) : {};
      const versionStr = strFlag(flags, "version");
      const out = await manager.runAlgorithm({
        slug,
        version: versionStr ? parseVersionToken(versionStr) : undefined,
        params: parsedParams,
        repoId,
        cwd,
        callerAgentId: strFlag(flags, "agent") ?? "cli",
      });
      console.log(
        JSON.stringify(
          {
            run_id: out.runId,
            slug: out.algo.slug,
            version: out.algo.version,
            status: out.algo.status,
            ok: out.exec.ok,
            result: out.result,
            error: out.exec.error,
            telemetry: out.exec.telemetry,
          },
          null,
          2
        )
      );
      if (!out.exec.ok) process.exitCode = 1;
      return;
    }

    if (sub === "eval") {
      const slug = positional[1];
      const compare = strFlag(flags, "compare");
      if (!slug || !compare) {
        console.error("Error: algo eval requires <slug> --compare v1,v2");
        process.exit(1);
      }
      const parts = compare.split(",").map((p) => p.trim()).filter(Boolean);
      if (parts.length !== 2) {
        console.error("Error: --compare must specify exactly two versions, e.g. --compare v1,v2");
        process.exit(1);
      }
      const baselineVersion = parseVersionToken(parts[0]!);
      const candidateVersion = parseVersionToken(parts[1]!);

      const evaluator = new ReplayEvaluator(store, manager);
      const comparison = await evaluator.compareVersions({
        slug,
        baselineVersion,
        candidateVersion,
        autoPromote: boolFlag(flags, "promote"),
        judgeProvider: subModelProvider,
      });
      console.log(JSON.stringify(comparison, null, 2));
      return;
    }

    console.error(`Unknown algo subcommand '${sub}'. Expected: list | run | eval`);
    process.exit(1);
  } finally {
    await store.close();
  }
}

async function notifyDaemonProviderSwitch(
  daemonUrl: string,
  body: Record<string, unknown>
): Promise<boolean> {
  const headers: Record<string, string> = { "content-type": "application/json" };
  if (existsSync(DEFAULT_TOKEN_PATH)) {
    const token = readFileSync(DEFAULT_TOKEN_PATH, "utf8").trim();
    if (token) headers.authorization = `Bearer ${token}`;
  }
  try {
    const resp = await fetch(`${daemonUrl}/providers/switch`, {
      method: "POST",
      headers,
      signal: AbortSignal.timeout(2000),
      body: JSON.stringify(body),
    });
    return resp.ok;
  } catch {
    return false;
  }
}

async function cmdProvider(
  positional: string[],
  flags: Record<string, string | boolean>
): Promise<void> {
  const sub = positional[0] ?? "list";
  const configPath = strFlag(flags, "config");
  const daemonUrl = strFlag(flags, "daemon-url") ?? "http://127.0.0.1:4789";
  const manager = ProviderManager.fromEnvAndConfig({ configPath });

  if (sub === "list" || sub === "status") {
    console.log(JSON.stringify(manager.getStatus(), null, 2));
    return;
  }

  if (sub === "use" || sub === "set") {
    const rawProvider = positional[1];
    if (!rawProvider) {
      console.error(
        "Error: provider use requires <provider> (e.g. lmstudio, ollama, openai, gemini, anthropic, openrouter, groq, mistral, deepseek, xai, voyage, litellm, none)."
      );
      process.exit(1);
    }
    const providerId = normalizeProviderId(rawProvider);
    const preset = PROVIDER_CATALOG[providerId];
    const requestedRole = (strFlag(flags, "role") ?? "both").toLowerCase();
    if (requestedRole !== "rlm" && requestedRole !== "embed" && requestedRole !== "both") {
      console.error("Error: --role must be 'rlm', 'embed', or 'both'.");
      process.exit(1);
    }

    const baseUrl = strFlag(flags, "url") ?? strFlag(flags, "base-url");
    const apiKey = strFlag(flags, "api-key");
    const apiKeyEnv = strFlag(flags, "api-key-env");
    const dimRaw = strFlag(flags, "dim");
    const dim = dimRaw ? Number(dimRaw) : undefined;

    let rlmCfg: ProviderRoleConfig | undefined;
    let embedCfg: ProviderRoleConfig | undefined;

    if (requestedRole === "rlm" || (requestedRole === "both" && preset.supportsRlm)) {
      rlmCfg = {
        provider: providerId,
        model: strFlag(flags, "model") ?? undefined,
        baseUrl: baseUrl ?? undefined,
        apiKey: apiKey ?? undefined,
        apiKeyEnv: apiKeyEnv ?? undefined,
      };
    }

    if (requestedRole === "embed" || (requestedRole === "both" && preset.supportsEmbed)) {
      embedCfg = {
        provider: providerId,
        model: strFlag(flags, "embed-model") ?? (requestedRole === "embed" ? strFlag(flags, "model") : undefined),
        baseUrl: baseUrl ?? undefined,
        apiKey: apiKey ?? undefined,
        apiKeyEnv: apiKeyEnv ?? undefined,
        dim: dim && Number.isFinite(dim) && dim > 0 ? dim : undefined,
      };
    }

    if (!rlmCfg && !embedCfg) {
      console.error(
        `Error: Provider '${providerId}' does not support role '${requestedRole}'.`
      );
      process.exit(1);
    }

    const status = manager.switchProvider({
      rlm: rlmCfg,
      embed: embedCfg,
      persist: true,
    });

    const saveProfileName = strFlag(flags, "save-profile");
    if (saveProfileName) {
      manager.saveProfile(saveProfileName);
    }

    const hotSwapped = await notifyDaemonProviderSwitch(daemonUrl, {
      ...(rlmCfg !== undefined ? { rlm: rlmCfg } : {}),
      ...(embedCfg !== undefined ? { embed: embedCfg } : {}),
      ...(saveProfileName ? { save_profile: saveProfileName } : {}),
      persist: false,
    });

    console.log(
      JSON.stringify(
        {
          ok: true,
          hot_swapped_daemon: hotSwapped,
          configPath: status.configPath,
          rlm: status.rlm,
          embed: status.embed,
          profiles: manager.getStatus().profiles,
        },
        null,
        2
      )
    );
    return;
  }

  if (sub === "profile") {
    const action = positional[1];
    const name = positional[2];
    if (!action || !name) {
      console.error("Usage: agent-mem provider profile save <name> | use <name>");
      process.exit(1);
    }
    if (action === "save") {
      const status = manager.saveProfile(name);
      console.log(JSON.stringify({ ok: true, saved: name, profiles: status.profiles }, null, 2));
      return;
    }
    if (action === "use") {
      const status = manager.applyProfile(name);
      const hotSwapped = await notifyDaemonProviderSwitch(daemonUrl, { profile: name });
      console.log(
        JSON.stringify(
          {
            ok: true,
            profile: name,
            hot_swapped_daemon: hotSwapped,
            rlm: status.rlm,
            embed: status.embed,
          },
          null,
          2
        )
      );
      return;
    }
    console.error(`Unknown profile action '${action}'. Expected: save | use`);
    process.exit(1);
  }

  if (sub === "test") {
    const rawRole = (strFlag(flags, "role") ?? "both").toLowerCase();
    const role = rawRole === "rlm" || rawRole === "embed" ? rawRole : "both";
    const results = await manager.testActiveProviders(role);
    console.log(JSON.stringify({ ok: true, results }, null, 2));
    const failed =
      (results.rlm && !results.rlm.ok) || (results.embed && !results.embed.ok);
    if (failed) process.exitCode = 1;
    return;
  }

  console.error(`Unknown provider subcommand '${sub}'. Expected: list | use | profile | test`);
  process.exit(1);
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
    case "rlm":
      await cmdRlm(positional, flags);
      break;
    case "embed-backfill":
      await cmdEmbedBackfill(flags);
      break;
    case "algo":
      await cmdAlgo(positional, flags);
      break;
    case "provider":
      await cmdProvider(positional, flags);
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
