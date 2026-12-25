# Shared Cross-Agent Memory (`memoryd` + `agent-mem`)

Bitter-Lesson-friendly **L0 / L1 / L2** shared memory system across **Pi (Pi Roam & Pi CLI), GitHub Copilot, Claude Code, OpenAI Codex, and Antigravity**.

See `shared-agent-memory-architecture.md` (Part 1) and `shared-agent-memory-part2-rlm-architecture.md` (Part 2 — RLM + Strange Loop) for the full architectural specifications.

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
- **Off-Context RLM REPL:** `POST http://127.0.0.1:4789/rlm/execute`
- **Saved Retrieval Algorithms:** `GET http://127.0.0.1:4789/algos`, `POST http://127.0.0.1:4789/algos/:slug/run`
- **Multi-Provider Hot-Swap:** `GET http://127.0.0.1:4789/providers`, `POST http://127.0.0.1:4789/providers/switch`, `POST http://127.0.0.1:4789/providers/test`
- **Health & Stats:** `GET http://127.0.0.1:4789/health`
- **Stdio MCP Bridge:** `node dist/packages/cli/index.js mcp-stdio`

## MCP Tools (12 Tools + L0 Resources)
### Part 1 — Direct L0 / L1 / L2 Access
1. `memory_context` (**L0**) — Active global/repo rules, promoted algorithm hints, and latest cross-agent branch handoff (`[seq #]` citations).
2. `memory_index` (**L1**) — High-scent episode summaries, cross-agent file history, and error resolutions.
3. `memory_search` (**L1/L2**) — BM25 full-text search across all agents (scoped to current repo + global by default).
4. `memory_read` (**L2**) — Verbatim chronological L2 range reader (capped to 50 rows / 32 KB).
5. `memory_sql` (**L2**) — Read-only sandboxed `SELECT`/`WITH` SQL over `events`, `sessions`, `episode_summaries`, `file_history_index`, `error_resolutions`, and `hot_cache`.
6. `memory_log` (**L2/L0**) — Explicit decision/note logger with optional L0 pin & `watched_files` auto-invalidation.

### Part 2 — Hybrid Vectors, Off-Context RLM REPL & Strange-Loop Algorithm Memory
7. `memory_vec_search` (**L1/L2**) — Direct semantic cosine search over `events_vec` and `episodes_vec` with optional recency weighting.
8. `memory_rlm_execute` (**RLM**) — Isolated `worker_threads` + `node:vm` stateful JS REPL with persistent `state`, `threads.*`, parallel `infer.run()`, `algos.*`, and `utils.*` (<=8 KB distilled return).
9. `memory_algo_search` (**L1.5**) — Discover saved parameterized retrieval algorithms by task intent, ranked by relevance + win rate + cost.
10. `memory_algo_run` (**L1.5**) — Execute a saved retrieval algorithm in 1 call with telemetry & leak-free `watermark_seq` recording.
11. `memory_algo_save` (**L1.5**) — Validate & save or evolve (`v1 → v2`) a reusable retrieval algorithm with L2 provenance logging.
12. `memory_algo_feedback` (**L1.5**) — Record `helped` / `missed` / `noisy` outcomes to drive auto-promotion/demotion and replay eval checkpoints.
13. Resources: `memory://l0/current` and `memory://l0/{repo_id}/{branch}`.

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
agent-mem rlm --code "const r = await threads.query('SELECT COUNT(*) AS n FROM events'); return r.rows[0];"
agent-mem embed-backfill [--batch-size 32]
agent-mem algo list [--query "conventions"]
agent-mem algo run find-standing-user-conventions --params '{"taskHint":"open a PR"}'
agent-mem algo eval find-standing-user-conventions --compare v1,v2 --promote
agent-mem provider list
agent-mem provider use lmstudio --model qwen3-30b-a3b --embed-model text-embedding-qwen3-embedding-0.6b --save-profile local
agent-mem provider use gemini --model gemini-2.5-flash --save-profile gemini
agent-mem provider use openai --model gpt-4.1-mini --save-profile openai
agent-mem provider use anthropic --role rlm --model claude-haiku-4-5 --save-profile claude
agent-mem provider profile use local
agent-mem provider test
```

## Agent Integrations
Ready-to-use configs live in:
- `.vscode/mcp.json` & `.github/copilot-instructions.md` (GitHub Copilot)
- `AGENTS.md` (shared workflow instructions)
- `integrations/pi-roam/mcp.json` (Pi Roam)
- `integrations/pi-cli/shared-memory.ts` (Pi Coding Agent CLI extension)
- `integrations/claude-code/settings-hooks.json` (Claude Code)
- `integrations/codex/mcp.toml` (OpenAI Codex)
