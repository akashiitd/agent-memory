import { createHash, randomUUID, timingSafeEqual } from "node:crypto";
import { existsSync, readFileSync } from "node:fs";
import http, { type IncomingMessage, type ServerResponse } from "node:http";
import type { AddressInfo } from "node:net";
import os from "node:os";
import path from "node:path";
import { StreamableHTTPServerTransport } from "@modelcontextprotocol/sdk/server/streamableHttp.js";
import type { McpServer } from "@modelcontextprotocol/sdk/server/mcp.js";
import { isInitializeRequest } from "@modelcontextprotocol/sdk/types.js";
import {
  normalizeTouchedFiles,
  resolveRepoContext,
  type CanonicalEvent,
  type EventType,
  type MemoryStore,
  type TrustLevel,
} from "../core/index.js";
import {
  AlgorithmManager,
  ProviderManager,
  RlmExecutor,
  type EmbeddingProvider,
  type ProviderRoleConfig,
  type RlmBudgetConfig,
  type SubModelProvider,
} from "../rlm/index.js";
import { BackgroundIndexer, renderL0Markdown } from "./indexer.js";
import { createMemoryMcpServer } from "./mcp.js";
import { WriteQueue } from "./write-queue.js";

export interface MemoryDaemonOptions {
  store: MemoryStore;
  host?: string;
  port?: number;
  bearerToken?: string | null;
  tokenFilePath?: string;
  configPath?: string;
  defaultCwd?: string;
  idleMs?: number;
  batchThreshold?: number;
  allowNonLocalhost?: boolean;
  providerManager?: ProviderManager;
  embeddingProvider?: EmbeddingProvider | null;
  subModelProvider?: SubModelProvider | null;
  rlmBudget?: RlmBudgetConfig;
}

const DEFAULT_TOKEN_PATH = path.join(os.homedir(), ".agent-memory", "token");

function loadTokenFromFile(filePath: string): string | null {
  try {
    if (!existsSync(filePath)) return null;
    const val = readFileSync(filePath, "utf8").trim();
    return val || null;
  } catch {
    return null;
  }
}

function constantTimeTokenMatch(provided: string, expected: string): boolean {
  const a = Buffer.from(provided);
  const b = Buffer.from(expected);
  if (a.length !== b.length) return false;
  return timingSafeEqual(a, b);
}

async function readJsonBody(req: IncomingMessage, maxBytes = 4 * 1024 * 1024): Promise<unknown> {
  return new Promise((resolve, reject) => {
    const chunks: Buffer[] = [];
    let total = 0;

    req.on("data", (chunk: Buffer) => {
      total += chunk.length;
      if (total > maxBytes) {
        reject(new Error("Request body exceeds size limit."));
        req.destroy();
        return;
      }
      chunks.push(chunk);
    });
    req.on("end", () => {
      const raw = Buffer.concat(chunks).toString("utf8").trim();
      if (!raw) {
        resolve(undefined);
        return;
      }
      try {
        resolve(JSON.parse(raw));
      } catch {
        reject(new Error("Invalid JSON request body."));
      }
    });
    req.on("error", reject);
  });
}

function sendJson(res: ServerResponse, status: number, body: unknown): void {
  const data = JSON.stringify(body);
  res.writeHead(status, {
    "content-type": "application/json; charset=utf-8",
    "content-length": Buffer.byteLength(data),
  });
  res.end(data);
}

function normalizeIncomingEvent(input: Record<string, unknown>): CanonicalEvent {
  const agentId = String(input.agent_id ?? "unknown");
  const eventType = String(input.event_type ?? "note") as EventType;
  const ts = typeof input.ts === "string" && input.ts ? input.ts : new Date().toISOString();
  const cwd = typeof input.cwd === "string" && input.cwd ? input.cwd : null;
  const repoCtx = cwd ? resolveRepoContext(cwd) : { repoId: null, branch: null, repoRoot: null };

  const repoId =
    typeof input.repo_id === "string" && input.repo_id ? input.repo_id : repoCtx.repoId;
  const branch =
    typeof input.branch === "string" && input.branch ? input.branch : repoCtx.branch;
  const sessionId =
    typeof input.session_id === "string" && input.session_id
      ? input.session_id
      : `${agentId}:ingest:${ts.slice(0, 10)}`;
  const searchableText = String(input.searchable_text ?? input.text ?? "");
  const rawFiles = Array.isArray(input.files_touched)
    ? input.files_touched.map(String)
    : [];
  const filesTouched = normalizeTouchedFiles(rawFiles, repoCtx.repoRoot, cwd);
  const externalEventId =
    typeof input.external_event_id === "string" && input.external_event_id
      ? input.external_event_id
      : `ingest:${agentId}:${createHash("sha256")
          .update(`${ts}|${sessionId}|${eventType}|${searchableText}`)
          .digest("hex")
          .slice(0, 24)}`;

  const trustLevel = (
    typeof input.trust_level === "string" ? input.trust_level : "agent"
  ) as TrustLevel;

  const rawPayload =
    input.raw_payload && typeof input.raw_payload === "object" && !Array.isArray(input.raw_payload)
      ? (input.raw_payload as Record<string, unknown>)
      : { source: "http:ingest" };

  return {
    external_event_id: externalEventId,
    ts,
    user_id: typeof input.user_id === "string" ? input.user_id : "local",
    visibility: input.visibility === "team" ? "team" : "private",
    agent_id: agentId,
    session_id: sessionId,
    repo_id: repoId,
    branch,
    cwd,
    event_type: eventType,
    trust_level: trustLevel,
    files_touched: filesTouched,
    searchable_text: searchableText,
    raw_payload: rawPayload,
  };
}

/**
 * Local memoryd HTTP daemon.
 * Exposes:
 *   - /mcp     (Streamable HTTP MCP server: 6 tools + L0 resources)
 *   - /ingest  (POST passive/active event ingestion)
 *   - /l0      (GET compact L0 hot cache for SessionStart / before_agent_start hooks)
 *   - /health  (GET daemon health & store stats)
 */
export class MemoryDaemon {
  readonly store: MemoryStore;
  readonly indexer: BackgroundIndexer;
  readonly writeQueue: WriteQueue;
  readonly providerManager: ProviderManager;
  readonly rlmExecutor: RlmExecutor;
  readonly algorithmManager: AlgorithmManager;

  private readonly host: string;
  private readonly requestedPort: number;
  private readonly bearerToken: string | null;
  private readonly defaultCwd?: string;
  private readonly startedAt = Date.now();
  private readonly mcpSessions = new Map<
    string,
    { server: McpServer; transport: StreamableHTTPServerTransport }
  >();
  private httpServer: http.Server | null = null;
  private boundPort: number | null = null;

  constructor(options: MemoryDaemonOptions) {
    const host = options.host ?? "127.0.0.1";
    if (
      !options.allowNonLocalhost &&
      host !== "127.0.0.1" &&
      host !== "::1" &&
      host !== "localhost"
    ) {
      throw new Error(
        `Security safeguard: memoryd refuses to bind to non-localhost address '${host}'.`
      );
    }

    this.store = options.store;
    this.host = host;
    this.requestedPort = options.port ?? 4789;
    this.defaultCwd = options.defaultCwd;
    this.bearerToken =
      options.bearerToken !== undefined
        ? options.bearerToken
        : loadTokenFromFile(options.tokenFilePath ?? DEFAULT_TOKEN_PATH);

    if (options.providerManager) {
      this.providerManager = options.providerManager;
    } else if (
      options.embeddingProvider !== undefined ||
      options.subModelProvider !== undefined
    ) {
      this.providerManager = new ProviderManager({
        configPath: options.configPath,
        initialEmbeddingProvider: options.embeddingProvider ?? null,
        initialSubModelProvider: options.subModelProvider ?? null,
        persistChanges: Boolean(options.configPath),
      });
    } else {
      this.providerManager = ProviderManager.fromEnvAndConfig({
        configPath: options.configPath,
      });
    }

    this.indexer = new BackgroundIndexer({
      store: this.store,
      idleMs: options.idleMs,
      batchThreshold: options.batchThreshold,
      embeddingProvider: this.providerManager.getEmbeddingProvider(),
    });

    this.writeQueue = new WriteQueue({
      store: this.store,
      onCommitted: (events) => this.indexer.onEventsCommitted(events),
    });

    this.rlmExecutor = new RlmExecutor({
      store: this.store,
      embeddingProvider: this.providerManager.getEmbeddingProvider(),
      subModelProvider: this.providerManager.getSubModelProvider(),
      budget: options.rlmBudget,
    });

    this.algorithmManager = new AlgorithmManager({
      store: this.store,
      executor: this.rlmExecutor,
      embeddingProvider: this.providerManager.getEmbeddingProvider(),
      logProvenanceEvent: async (ev) => {
        await this.writeQueue.enqueue([ev]);
      },
    });

    // Live hot-swap wiring: switching providers updates REPL, algorithms, indexer, and MCP instantly
    this.providerManager.onChange(({ subModelProvider, embeddingProvider }) => {
      this.rlmExecutor.setSubModelProvider(subModelProvider);
      this.rlmExecutor.setEmbeddingProvider(embeddingProvider);
      this.algorithmManager.setEmbeddingProvider(embeddingProvider);
      this.indexer.setEmbeddingProvider(embeddingProvider);
    });
  }

  get embeddingProvider(): EmbeddingProvider | null {
    return this.providerManager.getEmbeddingProvider();
  }

  get subModelProvider(): SubModelProvider | null {
    return this.providerManager.getSubModelProvider();
  }

  get url(): string {
    const port = this.boundPort ?? this.requestedPort;
    return `http://${this.host}:${port}`;
  }

  get port(): number {
    return this.boundPort ?? this.requestedPort;
  }

  private checkAuth(req: IncomingMessage): boolean {
    if (!this.bearerToken) return true;
    const header = req.headers.authorization;
    if (!header || !header.startsWith("Bearer ")) return false;
    const provided = header.slice("Bearer ".length).trim();
    return constantTimeTokenMatch(provided, this.bearerToken);
  }

  async start(): Promise<{ host: string; port: number; url: string }> {
    if (this.httpServer) {
      return { host: this.host, port: this.port, url: this.url };
    }

    await this.algorithmManager.seedBuiltInAlgorithms();

    this.httpServer = http.createServer((req, res) => {
      void this.handleHttpRequest(req, res).catch((err) => {
        if (!res.headersSent) {
          sendJson(res, 500, {
            error: err instanceof Error ? err.message : String(err),
          });
        }
      });
    });

    await new Promise<void>((resolve, reject) => {
      this.httpServer!.once("error", reject);
      this.httpServer!.listen(this.requestedPort, this.host, () => {
        this.httpServer!.off("error", reject);
        const addr = this.httpServer!.address() as AddressInfo | null;
        this.boundPort = addr?.port ?? this.requestedPort;
        resolve();
      });
    });

    return { host: this.host, port: this.port, url: this.url };
  }

  async stop(): Promise<void> {
    this.indexer.stop();
    await this.writeQueue.close();

    for (const { transport, server } of this.mcpSessions.values()) {
      try {
        await transport.close();
        await server.close();
      } catch {
        // ignore close errors
      }
    }
    this.mcpSessions.clear();

    if (this.httpServer) {
      await new Promise<void>((resolve) => {
        this.httpServer!.close(() => resolve());
      });
      this.httpServer = null;
      this.boundPort = null;
    }
  }

  private async handleHttpRequest(
    req: IncomingMessage,
    res: ServerResponse
  ): Promise<void> {
    const parsedUrl = new URL(req.url ?? "/", `http://${this.host}:${this.port}`);
    const pathname = parsedUrl.pathname;

    // Health check does not expose sensitive data
    if (pathname === "/health" && req.method === "GET") {
      const stats = await this.store.getStats();
      sendJson(res, 200, {
        status: "ok",
        service: "memoryd",
        version: "0.1.0",
        uptimeMs: Date.now() - this.startedAt,
        authRequired: Boolean(this.bearerToken),
        stats,
      });
      return;
    }

    if (!this.checkAuth(req)) {
      sendJson(res, 401, { error: "Unauthorized: valid Bearer token required." });
      return;
    }

    if (pathname === "/l0" && req.method === "GET") {
      await this.handleL0Get(parsedUrl, res);
      return;
    }

    if (pathname === "/ingest" && req.method === "POST") {
      await this.handleIngestPost(req, res);
      return;
    }

    if (pathname === "/mcp") {
      await this.handleMcpRequest(req, res);
      return;
    }

    if (pathname === "/rlm/execute" && req.method === "POST") {
      await this.handleRlmExecutePost(req, res);
      return;
    }

    if (pathname === "/algos" && req.method === "GET") {
      await this.handleAlgosGet(parsedUrl, res);
      return;
    }

    const algoRunMatch = /^\/algos\/([^/]+)\/run$/.exec(pathname);
    if (algoRunMatch && req.method === "POST") {
      const slug = decodeURIComponent(algoRunMatch[1]!);
      await this.handleAlgoRunPost(slug, req, res);
      return;
    }

    if (pathname === "/providers" && req.method === "GET") {
      sendJson(res, 200, this.providerManager.getStatus());
      return;
    }

    if (pathname === "/providers/switch" && req.method === "POST") {
      await this.handleProvidersSwitchPost(req, res);
      return;
    }

    if (pathname === "/providers/test" && req.method === "POST") {
      await this.handleProvidersTestPost(req, res);
      return;
    }

    sendJson(res, 404, { error: `Not found: ${req.method} ${pathname}` });
  }

  private async handleProvidersSwitchPost(
    req: IncomingMessage,
    res: ServerResponse
  ): Promise<void> {
    let body: unknown;
    try {
      body = await readJsonBody(req);
    } catch (err) {
      sendJson(res, 400, { error: err instanceof Error ? err.message : "Bad request" });
      return;
    }
    if (!body || typeof body !== "object") {
      sendJson(res, 400, { error: "Expected JSON body with `rlm`, `embed`, or `profile`." });
      return;
    }
    const payload = body as {
      rlm?: ProviderRoleConfig | null;
      embed?: ProviderRoleConfig | null;
      profile?: string;
      save_profile?: string;
      persist?: boolean;
    };

    try {
      let status;
      if (typeof payload.profile === "string" && payload.profile.trim()) {
        status = this.providerManager.applyProfile(payload.profile);
      } else {
        status = this.providerManager.switchProvider({
          rlm: payload.rlm,
          embed: payload.embed,
          persist: payload.persist,
        });
      }
      if (typeof payload.save_profile === "string" && payload.save_profile.trim()) {
        status = this.providerManager.saveProfile(payload.save_profile);
      }
      sendJson(res, 200, { ok: true, ...status });
    } catch (err) {
      sendJson(res, 400, { ok: false, error: err instanceof Error ? err.message : String(err) });
    }
  }

  private async handleProvidersTestPost(
    req: IncomingMessage,
    res: ServerResponse
  ): Promise<void> {
    let body: unknown;
    try {
      body = await readJsonBody(req);
    } catch {
      body = {};
    }
    const roleRaw =
      body && typeof body === "object" && typeof (body as { role?: unknown }).role === "string"
        ? (body as { role: string }).role
        : "both";
    const role = roleRaw === "rlm" || roleRaw === "embed" ? roleRaw : "both";
    const report = await this.providerManager.testActiveProviders(role);
    sendJson(res, 200, { ok: true, results: report });
  }

  private async handleRlmExecutePost(
    req: IncomingMessage,
    res: ServerResponse
  ): Promise<void> {
    let body: unknown;
    try {
      body = await readJsonBody(req);
    } catch (err) {
      sendJson(res, 400, { error: err instanceof Error ? err.message : "Bad request" });
      return;
    }
    if (!body || typeof body !== "object" || typeof (body as { code?: unknown }).code !== "string") {
      sendJson(res, 400, { error: "Expected JSON body with string `code`." });
      return;
    }
    const payload = body as Record<string, unknown>;
    const cwd =
      typeof payload.cwd === "string" && payload.cwd ? payload.cwd : this.defaultCwd;
    const ctx = cwd ? resolveRepoContext(cwd) : { repoId: null, branch: null, repoRoot: null };
    const repoId =
      typeof payload.repo_id === "string" && payload.repo_id ? payload.repo_id : ctx.repoId;

    const exec = await this.rlmExecutor.execute({
      code: String(payload.code),
      rlmSessionId:
        typeof payload.rlm_session_id === "string" ? payload.rlm_session_id : undefined,
      repoId,
      cwd: cwd ?? null,
      timeoutMs: typeof payload.timeout_ms === "number" ? payload.timeout_ms : undefined,
      maxSubCalls: typeof payload.max_subcalls === "number" ? payload.max_subcalls : undefined,
      resetState: payload.reset_state === true,
    });
    sendJson(res, exec.ok ? 200 : 422, exec);
  }

  private async handleAlgosGet(parsedUrl: URL, res: ServerResponse): Promise<void> {
    await this.algorithmManager.seedBuiltInAlgorithms();
    const query = parsedUrl.searchParams.get("query") ?? "";
    const cwd = parsedUrl.searchParams.get("cwd") ?? this.defaultCwd ?? undefined;
    const ctx = cwd ? resolveRepoContext(cwd) : { repoId: null, branch: null, repoRoot: null };
    const repoId = parsedUrl.searchParams.get("repo_id") ?? ctx.repoId;
    const includeCandidates = parsedUrl.searchParams.get("include_candidates") !== "false";
    const includeDeprecated = parsedUrl.searchParams.get("include_deprecated") === "true";
    const limit = Number(parsedUrl.searchParams.get("limit") ?? "20");

    const algorithms = await this.algorithmManager.searchAlgorithms({
      query,
      repoId,
      includeCandidates,
      includeDeprecated,
      limit: Number.isFinite(limit) ? limit : 20,
    });
    sendJson(res, 200, { count: algorithms.length, algorithms });
  }

  private async handleAlgoRunPost(
    slug: string,
    req: IncomingMessage,
    res: ServerResponse
  ): Promise<void> {
    await this.algorithmManager.seedBuiltInAlgorithms();
    let body: unknown;
    try {
      body = await readJsonBody(req);
    } catch (err) {
      sendJson(res, 400, { error: err instanceof Error ? err.message : "Bad request" });
      return;
    }
    const payload = (body && typeof body === "object" ? body : {}) as Record<string, unknown>;
    const cwd =
      typeof payload.cwd === "string" && payload.cwd ? payload.cwd : this.defaultCwd;
    const ctx = cwd ? resolveRepoContext(cwd) : { repoId: null, branch: null, repoRoot: null };
    const repoId =
      typeof payload.repo_id === "string" && payload.repo_id ? payload.repo_id : ctx.repoId;

    try {
      const out = await this.algorithmManager.runAlgorithm({
        slug,
        version: typeof payload.version === "number" ? payload.version : undefined,
        params:
          payload.params && typeof payload.params === "object"
            ? (payload.params as Record<string, unknown>)
            : {},
        rlmSessionId:
          typeof payload.rlm_session_id === "string" ? payload.rlm_session_id : undefined,
        repoId,
        cwd: cwd ?? null,
        callerAgentId:
          typeof payload.caller_agent_id === "string" ? payload.caller_agent_id : "http",
      });
      sendJson(res, out.exec.ok ? 200 : 422, {
        run_id: out.runId,
        slug: out.algo.slug,
        version: out.algo.version,
        status: out.algo.status,
        ok: out.exec.ok,
        result: out.result,
        truncated: out.exec.truncated,
        warning: out.exec.warning,
        error: out.exec.error,
        state_summary: out.exec.state_summary,
        telemetry: out.exec.telemetry,
      });
    } catch (err) {
      sendJson(res, 404, { error: err instanceof Error ? err.message : String(err) });
    }
  }

  private async handleL0Get(parsedUrl: URL, res: ServerResponse): Promise<void> {
    const cwd = parsedUrl.searchParams.get("cwd") ?? this.defaultCwd ?? undefined;
    const explicitRepo = parsedUrl.searchParams.get("repo_id");
    const explicitBranch = parsedUrl.searchParams.get("branch");
    const format = parsedUrl.searchParams.get("format") ?? "markdown";

    const ctx = cwd ? resolveRepoContext(cwd) : { repoId: null, branch: null, repoRoot: null };
    const repoId = explicitRepo ?? ctx.repoId;
    const branch = explicitBranch ?? ctx.branch;

    const entries = await this.store.getHotCache({ repoId, branch, maxTokens: 750 });
    const latestEpisode = repoId
      ? await this.store.getLatestBranchEpisode(repoId, branch)
      : null;
    const promotedAlgorithms = await this.store.listPromotedAlgorithms(repoId, 4);

    if (format === "json") {
      sendJson(res, 200, {
        repo_id: repoId,
        branch,
        entries,
        latestEpisode,
        promotedAlgorithms,
      });
      return;
    }

    const md = renderL0Markdown({
      entries,
      latestEpisode,
      promotedAlgorithms,
      repoId,
      branch,
    });
    res.writeHead(200, {
      "content-type": "text/markdown; charset=utf-8",
      "content-length": Buffer.byteLength(md),
    });
    res.end(md);
  }

  private async handleIngestPost(
    req: IncomingMessage,
    res: ServerResponse
  ): Promise<void> {
    let body: unknown;
    try {
      body = await readJsonBody(req);
    } catch (err) {
      sendJson(res, 400, {
        error: err instanceof Error ? err.message : "Bad request",
      });
      return;
    }

    const rawList: unknown[] = Array.isArray(body)
      ? body
      : body && typeof body === "object" && Array.isArray((body as { events?: unknown[] }).events)
        ? (body as { events: unknown[] }).events
        : body && typeof body === "object"
          ? [body]
          : [];

    if (rawList.length === 0) {
      sendJson(res, 400, { error: "Expected an event object or { events: [...] }." });
      return;
    }

    const canonical = rawList
      .filter((item): item is Record<string, unknown> => Boolean(item && typeof item === "object"))
      .map(normalizeIncomingEvent);

    const { insertedSeqs } = await this.writeQueue.enqueue(canonical);
    sendJson(res, 200, {
      ok: true,
      received: canonical.length,
      inserted: insertedSeqs.length,
      insertedSeqs,
    });
  }

  private async handleMcpRequest(
    req: IncomingMessage,
    res: ServerResponse
  ): Promise<void> {
    const sessionIdHeader = req.headers["mcp-session-id"];
    const sessionId = Array.isArray(sessionIdHeader)
      ? sessionIdHeader[0]
      : sessionIdHeader;

    if (req.method === "POST") {
      let parsedBody: unknown;
      try {
        parsedBody = await readJsonBody(req);
      } catch (err) {
        sendJson(res, 400, {
          jsonrpc: "2.0",
          error: {
            code: -32700,
            message: err instanceof Error ? err.message : "Parse error",
          },
          id: null,
        });
        return;
      }

      if (sessionId && this.mcpSessions.has(sessionId)) {
        const entry = this.mcpSessions.get(sessionId)!;
        await entry.transport.handleRequest(req, res, parsedBody);
        return;
      }

      if (!sessionId && isInitializeRequest(parsedBody)) {
        const server = createMemoryMcpServer({
          store: this.store,
          writeQueue: this.writeQueue,
          indexer: this.indexer,
          providerManager: this.providerManager,
          rlmExecutor: this.rlmExecutor,
          algorithmManager: this.algorithmManager,
          defaultCwd: this.defaultCwd,
        });

        const transport = new StreamableHTTPServerTransport({
          sessionIdGenerator: () => randomUUID(),
          onsessioninitialized: (sid) => {
            this.mcpSessions.set(sid, { server, transport });
          },
        });

        transport.onclose = () => {
          if (transport.sessionId) {
            this.mcpSessions.delete(transport.sessionId);
          }
          void server.close();
        };

        await server.connect(transport);
        await transport.handleRequest(req, res, parsedBody);
        return;
      }

      // Stateless fallback for single-shot JSON-RPC calls without prior session
      if (!sessionId) {
        const server = createMemoryMcpServer({
          store: this.store,
          writeQueue: this.writeQueue,
          indexer: this.indexer,
          providerManager: this.providerManager,
          rlmExecutor: this.rlmExecutor,
          algorithmManager: this.algorithmManager,
          defaultCwd: this.defaultCwd,
        });
        const transport = new StreamableHTTPServerTransport({
          sessionIdGenerator: undefined,
        });
        await server.connect(transport);
        await transport.handleRequest(req, res, parsedBody);
        res.on("close", () => {
          void transport.close();
          void server.close();
        });
        return;
      }

      sendJson(res, 404, {
        jsonrpc: "2.0",
        error: { code: -32001, message: "Unknown MCP session ID." },
        id: null,
      });
      return;
    }

    if (req.method === "GET" || req.method === "DELETE") {
      if (!sessionId || !this.mcpSessions.has(sessionId)) {
        sendJson(res, 400, {
          jsonrpc: "2.0",
          error: { code: -32000, message: "Invalid or missing mcp-session-id header." },
          id: null,
        });
        return;
      }
      const entry = this.mcpSessions.get(sessionId)!;
      await entry.transport.handleRequest(req, res);
      if (req.method === "DELETE") {
        this.mcpSessions.delete(sessionId);
      }
      return;
    }

    sendJson(res, 405, { error: "Method not allowed on /mcp." });
  }
}
