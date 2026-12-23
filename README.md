# Shared Cross-Agent Memory (`memoryd` + `agent-mem`)

Bitter-Lesson-friendly **L0 / L1 / L2** shared memory system across **Pi (Pi Roam & Pi CLI), GitHub Copilot, Claude Code, OpenAI Codex, and Antigravity**.

See `shared-agent-memory-architecture.md` for the full architectural specification.

## Quickstart

```bash
npm install
npm run build
npm test

# Start the local memoryd daemon (127.0.0.1:4789) with passive harvesters enabled:
node dist/packages/cli/index.js start
```

### Endpoints
- **Streamable HTTP MCP:** `http://127.0.0.1:4789/mcp`
- **Passive Event Ingest:** `POST http://127.0.0.1:4789/ingest`
- **0-Hop L0 Hot Cache:** `GET http://127.0.0.1:4789/l0?cwd=/path/to/repo`
- **Health & Stats:** `GET http://127.0.0.1:4789/health`
- **Stdio MCP Bridge:** `node dist/packages/cli/index.js mcp-stdio`

## MCP Tools (6 Tools + L0 Resources)
1. `memory_context` (**L0**) — Active global/repo rules + latest cross-agent branch handoff (`[seq #]` citations).
2. `memory_index` (**L1**) — High-scent episode summaries, cross-agent file history, and error resolutions.
3. `memory_search` (**L1/L2**) — BM25 full-text search across all agents (scoped to current repo + global by default).
4. `memory_read` (**L2**) — Verbatim chronological L2 range reader (capped to 50 rows / 32 KB).
5. `memory_sql` (**L2**) — Read-only sandboxed `SELECT`/`WITH` SQL over `events`, `sessions`, `episode_summaries`, `file_history_index`, `error_resolutions`, and `hot_cache`.
6. `memory_log` (**L2/L0**) — Explicit decision/note logger with optional L0 pin & `watched_files` auto-invalidation.
7. Resources: `memory://l0/current` and `memory://l0/{repo_id}/{branch}`.

## CLI Commands
```bash
agent-mem start [--port 4789] [--db ~/.agent-memory/memory.db] [--postgres <url>] [--sync-dir <dir>]
agent-mem stop
agent-mem status
agent-mem mcp-stdio
agent-mem l0 [--cwd <dir>] [--write-file]
agent-mem search "<query>" [--cwd <dir>] [--all-repos]
agent-mem index [--cwd <dir>] [--file src/auth/token.ts]
agent-mem harvest
agent-mem rebuild-index
agent-mem install-git-hook [--cwd <dir>]
agent-mem export --out backup.jsonl
agent-mem import backup.jsonl --postgres postgres://user:pass@host/agent_memory --rebuild-index
agent-mem init-token
```

## Agent Integrations
Ready-to-use configs live in:
- `.vscode/mcp.json` & `.github/copilot-instructions.md` (GitHub Copilot)
- `AGENTS.md` (shared workflow instructions)
- `integrations/pi-roam/mcp.json` (Pi Roam)
- `integrations/pi-cli/shared-memory.ts` (Pi Coding Agent CLI extension)
- `integrations/claude-code/settings-hooks.json` (Claude Code)
- `integrations/codex/mcp.toml` (OpenAI Codex)
