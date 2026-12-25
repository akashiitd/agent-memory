import { execFile } from "node:child_process";
import { existsSync, mkdtempSync, rmSync } from "node:fs";
import http from "node:http";
import type { AddressInfo } from "node:net";
import os from "node:os";
import path from "node:path";
import { promisify } from "node:util";
import { afterEach, describe, expect, it } from "vitest";

const execFileAsync = promisify(execFile);
import { SqliteMemoryStore } from "../packages/core/index.js";
import { MemoryDaemon } from "../packages/daemon/index.js";
import {
  ALL_PROVIDER_IDS,
  PROVIDER_CATALOG,
  ProviderManager,
  buildEmbeddingProvider,
  buildSubModelProvider,
  extractJsonValue,
  loadProviderConfigFile,
  normalizeProviderId,
} from "../packages/rlm/index.js";

const CLI_BIN = path.resolve("dist/packages/cli/index.js");

describe("Multi-Provider Registry (Local LM Studio/Ollama + Closed-Source OpenAI/Gemini/Anthropic/etc.) & Live Hot-Swapping", () => {
  const tmpDirs: string[] = [];
  const servers: http.Server[] = [];
  const daemons: MemoryDaemon[] = [];
  const stores: SqliteMemoryStore[] = [];

  async function startMockServer(
    handler: (
      req: http.IncomingMessage,
      body: Record<string, unknown>,
      res: http.ServerResponse
    ) => void
  ): Promise<string> {
    const srv = http.createServer((req, res) => {
      const chunks: Buffer[] = [];
      req.on("data", (c: Buffer) => chunks.push(c));
      req.on("end", () => {
        const raw = Buffer.concat(chunks).toString("utf8");
        const parsed = raw ? (JSON.parse(raw) as Record<string, unknown>) : {};
        handler(req, parsed, res);
      });
    });
    servers.push(srv);
    await new Promise<void>((resolve) => srv.listen(0, "127.0.0.1", () => resolve()));
    const addr = srv.address() as AddressInfo;
    return `http://127.0.0.1:${addr.port}`;
  }

  afterEach(async () => {
    for (const d of daemons.splice(0)) await d.stop();
    for (const s of stores.splice(0)) s.close();
    for (const srv of servers.splice(0)) {
      await new Promise<void>((resolve) => srv.close(() => resolve()));
    }
    for (const dir of tmpDirs.splice(0)) rmSync(dir, { recursive: true, force: true });
  });

  it("includes presets for all local & closed-source providers and normalizes aliases cleanly", () => {
    const expected = [
      "lmstudio",
      "ollama",
      "openai",
      "gemini",
      "anthropic",
      "openrouter",
      "groq",
      "mistral",
      "deepseek",
      "xai",
      "voyage",
      "litellm",
      "openai-compatible",
      "none",
    ];
    for (const id of expected) {
      expect(ALL_PROVIDER_IDS).toContain(id);
      expect(PROVIDER_CATALOG[id as keyof typeof PROVIDER_CATALOG]).toBeDefined();
    }

    expect(normalizeProviderId("lm-studio")).toBe("lmstudio");
    expect(normalizeProviderId("Google")).toBe("gemini");
    expect(normalizeProviderId("claude")).toBe("anthropic");
    expect(normalizeProviderId("grok")).toBe("xai");
    expect(normalizeProviderId("offline")).toBe("none");
    expect(() => normalizeProviderId("nonexistent")).toThrow(/Unknown provider/i);
  });

  it("strips <think>...</think> reasoning blocks (Qwen3 / DeepSeek-R1 in LM Studio) when extracting structured JSON", () => {
    const raw = `<think>Let me analyze the log rows carefully... found 1 rule.</think>
\`\`\`json
{"rules": ["Always run pytest"]}
\`\`\``;
    const parsed = extractJsonValue(raw);
    expect(parsed).toEqual({ rules: ["Always run pytest"] });
  });

  it("calls native Anthropic Messages API with x-api-key + anthropic-version headers and supports automatic JSON repair retry", async () => {
    let calls = 0;
    let seenApiKey: string | undefined;
    let seenVersion: string | undefined;

    const baseUrl = await startMockServer((req, body, res) => {
      calls += 1;
      seenApiKey = String(req.headers["x-api-key"] ?? "");
      seenVersion = String(req.headers["anthropic-version"] ?? "");
      expect(req.url).toBe("/v1/messages");
      expect(body.model).toBe("claude-haiku-4-5");

      // First call returns invalid JSON to verify automatic 1-shot repair retry
      const text =
        calls === 1
          ? "Sorry, here is the result without JSON"
          : '{"rules":["Use strict TypeScript"]}';

      res.writeHead(200, { "content-type": "application/json" });
      res.end(
        JSON.stringify({
          content: [{ type: "text", text }],
          usage: { input_tokens: 100, output_tokens: 25 },
        })
      );
    });

    const provider = buildSubModelProvider({
      provider: "anthropic",
      model: "claude-haiku-4-5",
      baseUrl,
      apiKey: "test-anthropic-key",
    });
    expect(provider).not.toBeNull();

    const out = await provider!.run<{ rules: string[] }>("Extract rules", {
      schema: {
        type: "object",
        properties: { rules: { type: "array" } },
        required: ["rules"],
      },
    });
    expect(calls).toBe(2);
    expect(seenApiKey).toBe("test-anthropic-key");
    expect(seenVersion).toBe("2023-06-01");
    expect(out.output).toEqual({ rules: ["Use strict TypeScript"] });
    expect(out.inputTokens).toBe(200);
    expect(out.outputTokens).toBe(50);
    expect(out.estimatedCostUsd).toBeGreaterThan(0);
  });

  it("supports OpenAI-compatible LM Studio / OpenAI / Gemini chat & embeddings and rejects unsupported roles cleanly", async () => {
    const baseUrl = await startMockServer((req, body, res) => {
      if (req.url === "/v1/chat/completions") {
        res.writeHead(200, { "content-type": "application/json" });
        res.end(
          JSON.stringify({
            choices: [
              {
                message: {
                  content: `<think>fast check</think>{"ok": true, "model": "${String(body.model)}"}`,
                },
              },
            ],
            usage: { prompt_tokens: 40, completion_tokens: 15 },
          })
        );
        return;
      }
      if (req.url === "/v1/embeddings") {
        const inputs = body.input as string[];
        res.writeHead(200, { "content-type": "application/json" });
        res.end(
          JSON.stringify({
            data: inputs.map((_t, index) => ({ index, embedding: [0.5, 0.5, 0.5, 0.5] })),
          })
        );
        return;
      }
      res.writeHead(404);
      res.end();
    });

    const lmSub = buildSubModelProvider({
      provider: "lmstudio",
      model: "qwen3-30b-a3b",
      baseUrl: `${baseUrl}/v1`,
    });
    const chatRes = await lmSub!.run<{ ok: boolean; model: string }>("ping", {
      schema: { type: "object", properties: { ok: { type: "boolean" } }, required: ["ok"] },
    });
    expect(chatRes.output).toEqual({ ok: true, model: "qwen3-30b-a3b" });
    expect(chatRes.estimatedCostUsd).toBe(0);

    const lmEmbed = buildEmbeddingProvider({
      provider: "lmstudio",
      model: "text-embedding-qwen3-embedding-0.6b",
      baseUrl: `${baseUrl}/v1`,
    });
    const vecs = await lmEmbed!.embed(["hello world"]);
    expect(vecs).toHaveLength(1);
    expect(vecs[0]!.length).toBe(4);

    // Anthropic has no embeddings; Voyage has no chat completions
    expect(() => buildEmbeddingProvider({ provider: "anthropic" })).toThrow(
      /does not provide an embeddings API/i
    );
    expect(() => buildSubModelProvider({ provider: "voyage", apiKey: "k" })).toThrow(
      /does not support RLM sub-model/i
    );
  });

  it("hot-swaps between LM Studio, Gemini, OpenAI, and Anthropic live on MemoryDaemon + saves/applies profiles + works via CLI", async () => {
    const dir = mkdtempSync(path.join(os.tmpdir(), "agent-mem-prov-"));
    tmpDirs.push(dir);
    const configPath = path.join(dir, "config.json");
    const dbPath = path.join(dir, "memory.db");

    const mockUrl = await startMockServer((req, body, res) => {
      if (req.url === "/v1/messages") {
        res.writeHead(200, { "content-type": "application/json" });
        res.end(
          JSON.stringify({
            content: [{ type: "text", text: JSON.stringify({ provider: "anthropic", ok: true, ping: "pong" }) }],
            usage: { input_tokens: 10, output_tokens: 10 },
          })
        );
        return;
      }
      if (req.url?.endsWith("/chat/completions")) {
        res.writeHead(200, { "content-type": "application/json" });
        res.end(
          JSON.stringify({
            choices: [
              {
                message: {
                  content: JSON.stringify({
                    provider: String(body.model),
                    ok: true,
                    ping: "pong",
                  }),
                },
              },
            ],
          })
        );
        return;
      }
      if (req.url?.endsWith("/embeddings")) {
        res.writeHead(200, { "content-type": "application/json" });
        res.end(JSON.stringify({ data: [{ index: 0, embedding: [1, 0, 0, 0] }] }));
        return;
      }
      res.writeHead(404);
      res.end();
    });

    const store = new SqliteMemoryStore(dbPath);
    stores.push(store);
    const pm = new ProviderManager({ configPath, persistChanges: true });
    const daemon = new MemoryDaemon({
      store,
      host: "127.0.0.1",
      port: 0,
      bearerToken: null,
      providerManager: pm,
    });
    daemons.push(daemon);
    const info = await daemon.start();

    // 1. Starts offline
    const st0 = (await (await fetch(`${info.url}/providers`)).json()) as {
      rlm: { active: boolean };
      embed: { active: boolean };
    };
    expect(st0.rlm.active).toBe(false);
    expect(st0.embed.active).toBe(false);

    // 2. Live switch to LM Studio (local) and save profile "local"
    const swLm = await fetch(`${info.url}/providers/switch`, {
      method: "POST",
      headers: { "content-type": "application/json" },
      body: JSON.stringify({
        rlm: { provider: "lmstudio", model: "qwen3-30b-a3b", baseUrl: `${mockUrl}/v1` },
        embed: {
          provider: "lmstudio",
          model: "text-embedding-qwen3-embedding-0.6b",
          baseUrl: `${mockUrl}/v1`,
        },
        save_profile: "local",
      }),
    });
    expect(swLm.status).toBe(200);
    expect(daemon.rlmExecutor.hasSubModelProvider).toBe(true);
    expect(daemon.rlmExecutor.hasEmbeddingProvider).toBe(true);

    // Run infer.run inside RLM REPL -> hits LM Studio model!
    const rlm1 = (await (
      await fetch(`${info.url}/rlm/execute`, {
        method: "POST",
        headers: { "content-type": "application/json" },
        body: JSON.stringify({
          code: `return await infer.run("test", { schema: { type: "object", properties: { provider: { type: "string" } }, required: ["provider"] } });`,
        }),
      })
    ).json()) as { ok: boolean; result: { provider: string } };
    expect(rlm1.ok).toBe(true);
    expect(rlm1.result.provider).toBe("qwen3-30b-a3b");

    // 3. Hot-swap live to Anthropic Claude (closed-source) WITHOUT restarting memoryd!
    const swClaude = await fetch(`${info.url}/providers/switch`, {
      method: "POST",
      headers: { "content-type": "application/json" },
      body: JSON.stringify({
        rlm: {
          provider: "anthropic",
          model: "claude-haiku-4-5",
          baseUrl: mockUrl,
          apiKey: "sk-ant-test",
        },
        save_profile: "claude",
      }),
    });
    expect(swClaude.status).toBe(200);

    const rlm2 = (await (
      await fetch(`${info.url}/rlm/execute`, {
        method: "POST",
        headers: { "content-type": "application/json" },
        body: JSON.stringify({
          code: `return await infer.run("test", { schema: { type: "object", properties: { provider: { type: "string" } }, required: ["provider"] } });`,
        }),
      })
    ).json()) as { ok: boolean; result: { provider: string } };
    expect(rlm2.ok).toBe(true);
    expect(rlm2.result.provider).toBe("anthropic");

    // 4. Test endpoint works
    const ping = (await (
      await fetch(`${info.url}/providers/test`, {
        method: "POST",
        headers: { "content-type": "application/json" },
        body: JSON.stringify({ role: "both" }),
      })
    ).json()) as { ok: boolean; results: { rlm: { ok: boolean }; embed: { ok: boolean } } };
    expect(ping.ok).toBe(true);
    expect(ping.results.rlm.ok).toBe(true);
    expect(ping.results.embed.ok).toBe(true);

    // 5. Switch back to saved "local" profile in 1 call!
    const swBack = await fetch(`${info.url}/providers/switch`, {
      method: "POST",
      headers: { "content-type": "application/json" },
      body: JSON.stringify({ profile: "local" }),
    });
    expect(swBack.status).toBe(200);
    expect(daemon.subModelProvider?.model).toBe("qwen3-30b-a3b");

    // Verify persisted config.json on disk
    const persisted = loadProviderConfigFile(configPath);
    expect(persisted.rlm?.provider).toBe("lmstudio");
    expect(Object.keys(persisted.profiles ?? {}).sort()).toEqual(["claude", "local"]);

    // 6. Verify CLI `agent-mem provider use` hot-swaps running daemon live
    if (existsSync(CLI_BIN)) {
      const { stdout: cliUse } = await execFileAsync(
        process.execPath,
        [
          CLI_BIN,
          "provider",
          "use",
          "gemini",
          "--role",
          "rlm",
          "--model",
          "gemini-2.5-flash",
          "--url",
          `${mockUrl}/v1`,
          "--api-key",
          "test-gem-key",
          "--config",
          configPath,
          "--daemon-url",
          info.url,
        ],
        { encoding: "utf8" }
      );
      const parsed = JSON.parse(cliUse) as {
        ok: boolean;
        hot_swapped_daemon: boolean;
        rlm: { provider: string; model: string };
      };
      expect(parsed.ok).toBe(true);
      expect(parsed.hot_swapped_daemon).toBe(true);
      expect(parsed.rlm.provider).toBe("gemini");
      expect(daemon.subModelProvider?.model).toBe("gemini-2.5-flash");
    }
  });
});
