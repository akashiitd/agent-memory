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
import { BackgroundIndexer, renderL0Markdown } from "./indexer.js";
import { createMemoryMcpServer } from "./mcp.js";
import { WriteQueue } from "./write-queue.js";

export interface MemoryDaemonOptions {
  store: MemoryStore;
  host?: string;
  port?: number;
  bearerToken?: string | null;
  tokenFilePath?: string;
  defaultCwd?: string;
  idleMs?: number;
  batchThreshold?: number;
  allowNonLocalhost?: boolean;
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

    this.indexer = new BackgroundIndexer({
      store: this.store,
      idleMs: options.idleMs,
      batchThreshold: options.batchThreshold,
    });

    this.writeQueue = new WriteQueue({
      store: this.store,
      onCommitted: (events) => this.indexer.onEventsCommitted(events),
    });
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

    sendJson(res, 404, { error: `Not found: ${req.method} ${pathname}` });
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

    if (format === "json") {
      sendJson(res, 200, { repo_id: repoId, branch, entries, latestEpisode });
      return;
    }

    const md = renderL0Markdown({ entries, latestEpisode, repoId, branch });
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
