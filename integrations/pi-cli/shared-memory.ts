// @ts-nocheck
/**
 * Pi Coding Agent CLI Extension — Shared Cross-Agent Memory
 * Installed at: ~/.pi/agent/extensions/shared-memory.ts
 *
 * - `before_agent_start`: fetches GET http://127.0.0.1:4789/l0?cwd=... and appends
 *   the compact L0 Hot Cache to the turn's system prompt (0-hop cross-agent recall).
 * - `turn_end` & `tool_result`: non-blocking fire-and-forget POST /ingest with agent_id="pi-cli".
 * - Completely silent & non-blocking if memoryd is stopped.
 */

const DAEMON_URL = process.env.AGENT_MEMORY_URL ?? "http://127.0.0.1:4789";
const BEARER_TOKEN = process.env.AGENT_MEMORY_TOKEN ?? "";

function authHeaders(): Record<string, string> {
  const headers: Record<string, string> = { "content-type": "application/json" };
  if (BEARER_TOKEN) headers.authorization = `Bearer ${BEARER_TOKEN}`;
  return headers;
}

function extractText(content: unknown): string {
  if (typeof content === "string") return content.trim();
  if (!Array.isArray(content)) return "";
  return content
    .map((part) =>
      part && typeof part === "object" && part.type === "text" && typeof part.text === "string"
        ? part.text
        : ""
    )
    .filter(Boolean)
    .join("\n")
    .trim();
}

function fireAndForgetIngest(payload: Record<string, unknown>): void {
  void fetch(`${DAEMON_URL}/ingest`, {
    method: "POST",
    headers: authHeaders(),
    body: JSON.stringify(payload),
    signal: AbortSignal.timeout(1500),
  }).catch(() => {
    // Never block or disrupt Pi CLI if memoryd is stopped
  });
}

function getSessionId(ctx: Record<string, unknown>): string {
  const sm = ctx?.sessionManager as { getSessionId?: () => string } | undefined;
  const fromManager = typeof sm?.getSessionId === "function" ? sm.getSessionId() : null;
  if (fromManager) return fromManager;
  if (typeof ctx?.sessionId === "string" && ctx.sessionId) return ctx.sessionId;
  return `pi-cli:${new Date().toISOString().slice(0, 10)}`;
}

export default function sharedMemoryExtension(pi: {
  on: (event: string, handler: (...args: unknown[]) => unknown) => unknown;
}): void {
  pi.on("before_agent_start", async (event: Record<string, unknown>, ctx: Record<string, unknown>) => {
    const cwd = typeof ctx?.cwd === "string" && ctx.cwd ? ctx.cwd : process.cwd();
    const basePrompt = typeof event?.systemPrompt === "string" ? event.systemPrompt : "";
    if (!basePrompt) return undefined;

    try {
      const url = new URL("/l0", DAEMON_URL);
      url.searchParams.set("cwd", cwd);
      const resp = await fetch(url, {
        headers: authHeaders(),
        signal: AbortSignal.timeout(700),
      });
      if (!resp.ok) return undefined;
      const l0Markdown = (await resp.text()).trim();
      if (!l0Markdown || l0Markdown.includes("_No active L0 entries yet.")) return undefined;
      return {
        systemPrompt: `${basePrompt}\n\n${l0Markdown}\n`,
      };
    } catch {
      return undefined;
    }
  });

  pi.on("turn_end", (event: Record<string, unknown>, ctx: Record<string, unknown>) => {
    const msg = event?.message as Record<string, unknown> | undefined;
    const text = extractText(msg?.content);
    if (!text) return;
    const cwd = typeof ctx?.cwd === "string" && ctx.cwd ? ctx.cwd : process.cwd();
    const sessionId = getSessionId(ctx);
    const entryId = typeof event?.messageEntryId === "string" ? event.messageEntryId : `${event?.turnIndex ?? Date.now()}`;

    fireAndForgetIngest({
      external_event_id: `pi-cli:${sessionId}:${entryId}:assistant`,
      agent_id: "pi-cli",
      session_id: sessionId,
      cwd,
      event_type: "agent_msg",
      trust_level: "agent",
      searchable_text: text.slice(0, 8000),
      raw_payload: { turnIndex: event?.turnIndex, messageEntryId: entryId },
    });
  });

  pi.on("tool_result", (event: Record<string, unknown>, ctx: Record<string, unknown>) => {
    const toolName = typeof event?.toolName === "string" ? event.toolName : "tool";
    if (toolName.startsWith("mcp__shared_memory__")) return; // avoid self-echo loops
    const text = extractText(event?.content);
    if (!text) return;
    const cwd = typeof ctx?.cwd === "string" && ctx.cwd ? ctx.cwd : process.cwd();
    const sessionId = getSessionId(ctx);
    const toolCallId = typeof event?.toolCallId === "string" ? event.toolCallId : String(Date.now());
    const input = event?.input as Record<string, unknown> | undefined;
    const touched: string[] = [];
    if (typeof input?.path === "string") touched.push(input.path);
    if (typeof input?.file_path === "string") touched.push(input.file_path);

    fireAndForgetIngest({
      external_event_id: `pi-cli:${sessionId}:tr:${toolCallId}`,
      agent_id: "pi-cli",
      session_id: sessionId,
      cwd,
      event_type: /edit|write/i.test(toolName) && touched.length ? "file_diff" : "tool_result",
      trust_level: "verified_tool",
      files_touched: touched,
      searchable_text: `${toolName}: ${text.slice(0, 6000)}`,
      raw_payload: { toolName, isError: Boolean(event?.isError), input: input ?? {} },
    });
  });
}
