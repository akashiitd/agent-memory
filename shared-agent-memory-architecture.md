# Shared Cross-Agent Memory Architecture

> **Bitter-Lesson-Friendly L0 / L1 / L2 Memory System** shared across **Pi (Pi Roam & Pi CLI), GitHub Copilot, Claude Code, OpenAI Codex, and Antigravity**.

---

## 1. Vision & Core Principles

Modern coding agents operate in isolated silos. Decisions, debugging discoveries, file quirks, and failed approaches learned in one agent vanish the moment you switch to another agent on the same repository.

This architecture applies **The Bitter Lesson for Agent Memory** (deferring compression until query time over an immutable event log) to a multi-agent developer workflow:

1. **Defer Compression Until Query Time (Lossless Truth):** Never rely on lossy upfront summaries as the sole store. Keep every prompt, tool call, diff, test output, and decision verbatim in an immutable **L2 Event Log**.
2. **Write Independently, Read Collectively:** Each agent appends only to its own tagged event stream (`agent_id`). No agent can overwrite another agent's history, yet every agent can search across all agents' history.
3. **Minimize Search Hops (L0 / L1 / L2 Hierarchy):**
   * **L0 (Hot Cache — 0 hops):** Tiny, scoped, frequently accessed facts materialized right into context, pinned to exact `seq` numbers for automatic invalidation.
   * **L1 (High-Scent Index — 1 hop):** Lightweight episode summaries, per-file edit/debug pointers, error-fix maps, and full-text snippets pointing directly into L2.
   * **L2 (Immutable Event Log — Unlimited):** Complete append-only source of truth queried via full-text search and read-only SQL.
4. **Passive Ingestion First, Explicit Writes Optional:** Agents forget to call `save_memory()`. Capture history automatically via passive log tailers, hooks, and git observers; provide explicit MCP write tools only for pinning high-value decisions.
5. **Storage-Agnostic Core:** Default to **SQLite (WAL + FTS5)** for zero-friction, offline-first, sub-millisecond local speed, behind a clean `MemoryStore` interface that swaps cleanly to **PostgreSQL** for multi-machine or team-shared memory.

### Architectural Decision: Shared vs. Individual Memory

| Option | How It Works | Verdict |
| :--- | :--- | :--- |
| **1. Separate memory per agent** | Pi, Claude, Codex, Copilot, and Antigravity each keep their own isolated DB. | ❌ **Does not solve sharing.** Leaves you with silos or brittle sync scripts. |
| **2. One flat shared mutable store** | All agents read and overwrite the same shared summary/notes file. | ⚠️ **Messy & fragile.** Race conditions corrupt notes, and one agent's lossy summary overwrites another's truth. |
| **3. Unified Append-Only Log + Agent-Tagged Streams + Shared Derived Views (Chosen)** | One shared L2 event log where each agent only *appends* to its own `agent_id` stream, while shared L1 indexes and L0 caches sit on top for everyone to read. | ✅ **Best of both worlds.** Zero clobbering, full cross-agent sharing, lossless truth. |

> **Golden Rule:** Agents write independently (append-only, tagged with their own `agent_id`), and read collectively (across all agents' history, scoped to the current repository).

---

## 2. Supported Coding Agents & Integration Matrix

| Agent | Read Interface | Passive Write Source | L0 (0-Hop) Injection | `agent_id` |
| :--- | :--- | :--- | :--- | :--- |
| **Pi Roam** | MCP Server (Streamable HTTP via `~/.config/pi/mcp.json` or Pi MCP config) | Pi plugin / session transcript harvester + Git hook | MCP Resource / Session instructions / `memory_context` | `pi-roam` |
| **Pi Coding Agent CLI** | MCP or native Pi extension tools | Pi extension hooking `turn_end` & `tool_result` | Pi extension `before_agent_start` hook | `pi-cli` |
| **GitHub Copilot** (VS Code & CLI) | MCP Server (`.vscode/mcp.json` / user MCP settings) | VS Code companion watcher + Git `post-commit` hook + active fallback | Generated `.agent-memory/l0.md` referenced in `.github/copilot-instructions.md` or `memory_context` | `github-copilot` |
| **Claude Code** | MCP Server (Streamable HTTP / stdio) | `PostToolUse` / `Stop` hooks + tailing `~/.claude/projects/*.jsonl` | `SessionStart` hook injecting L0 block | `claude-code` |
| **OpenAI Codex** | MCP Server (Streamable HTTP / stdio) | Tailing `~/.codex/sessions/*.jsonl` | Generated L0 snippet / `AGENTS.md` + `memory_context` | `codex` |
| **Antigravity** | MCP Server (Streamable HTTP / stdio) | IDE workspace log watcher + Git hook | `memory_context` / workspace rules file | `antigravity` |

---

## 3. High-Level System Architecture

Run **one single local daemon** (`memoryd`) rather than spawning separate per-agent database processes. All agents connect over local **Streamable HTTP MCP** (`http://127.0.0.1:4789/mcp`), with a thin `stdio` bridge CLI (`agent-mem mcp-stdio`) for any client that requires stdio.

```text
┌──────────┐ ┌──────────────┐ ┌─────────────┐ ┌───────┐ ┌─────────────┐
│    Pi    │ │GitHub Copilot│ │ Claude Code │ │ Codex │ │ Antigravity │
└────┬─────┘ └──────┬───────┘ └──────┬──────┘ └───┬───┘ └──────┬──────┘
     │              │                │            │            │
     ├──────────────┴────────────────┴────────────┴────────────┤
     │  READS + OPTIONAL PINS:                                 │
     │  Streamable HTTP MCP (http://127.0.0.1:4789/mcp)        │
     │  (+ thin stdio bridge for stdio-only clients)           │
     │                                                         │
     │  WRITES (AUTOMATIC / PASSIVE):                          │
     │  Log tailers, agent hooks, IDE watchers, Git hooks      │
     └──────────────────────────┬──────────────────────────────┘
                                ▼
┌─────────────────────────────────────────────────────────────────────┐
│                      memoryd (Local Daemon)                         │
│                                                                     │
│  1. Ingestion Pipeline                                              │
│     • Agent Adapters → Canonical Event Envelope                     │
│     • Idempotency check: (agent_id, external_event_id)              │
│     • Secret Scrubber (redacts keys/tokens BEFORE disk)             │
│     • Single-writer queue (for SQLite) / pool (for Postgres)        │
│                                                                     │
│  2. MCP Server Layer (6 Tools + 1 Resource)                         │
│     • memory_context | memory_index | memory_search                 │
│     • memory_read    | memory_sql   | memory_log                    │
│                                                                     │
│  3. Background L1 / L0 Worker (Idle / Event-Driven)                 │
│     • Builds episode summaries, file-history index, error-fix map   │
│     • Updates L0 Hot Cache & invalidates stale entries              │
└───────────────────────────────┬─────────────────────────────────────┘
                                ▼
┌─────────────────────────────────────────────────────────────────────┐
│             MemoryStore Interface (SQLite v1 | Postgres v2)         │
│                                                                     │
│  ┌───────────────────────────────────────────────────────────────┐  │
│  │ L0: hot_cache (Scoped: global | repo | branch — 0 hops)       │  │
│  └───────────────────────────────────────────────────────────────┘  │
│  ┌───────────────────────────────────────────────────────────────┐  │
│  │ L1: episode_summaries, file_history_index, error_resolutions, │  │
│  │     FTS5 / tsvector + pg_trgm indexes (1 hop — rebuildable)   │  │
│  └───────────────────────────────────────────────────────────────┘  │
│  ┌───────────────────────────────────────────────────────────────┐  │
│  │ L2: sessions + events (Append-Only Lossless Event Log)        │  │
│  └───────────────────────────────────────────────────────────────┘  │
└─────────────────────────────────────────────────────────────────────┘
```

---

## 4. Dual-Write Ingestion, Canonical Event Envelope & Scoping Rules

### Dual-Write Ingestion Strategy
**Never rely solely on agents remembering to call a `save_memory()` tool.** Agents forget, skip it when rushing, or waste tokens deciding what to record. Always combine two write paths:

1. **Primary Path — Passive Adapters / Harvesters (Automatic, 0 extra LLM turns):**
   * **Claude Code adapter:** Hooks into `PostToolUse` / `Stop` hooks and tails `~/.claude/projects/**/*.jsonl`.
   * **Codex adapter:** Tails `~/.codex/sessions/**/*.jsonl`.
   * **Pi adapter:** Pi CLI extension hooks (`turn_end` / `tool_result`) and Pi Roam plugin / transcript harvester.
   * **Copilot / Antigravity adapter:** Lightweight IDE companion / workspace chat watcher forwarding completed turns and edits to `memoryd`.
   * **Shared Git & Shell observer (Agent-Agnostic):** Captures `git commit`, branch switches, diffs, and test runs so ground-truth repo changes are logged even during manual terminal work.
2. **Secondary Path — Explicit MCP Tool (`memory_log` / `memory_pin`):**
   * Any agent can optionally mark a high-value decision (e.g., *"User explicitly banned raw ORM queries in this repo"*) and pin it to L0 with its source `seq`.

### Canonical Event Envelope

Every agent produces different native log formats. Adapters normalize them into one canonical envelope while keeping `raw_payload` untouched for lossless recall.

```ts
export type EventType =
  | "user_msg"
  | "agent_msg"
  | "tool_call"
  | "tool_result"
  | "file_diff"
  | "git_commit"
  | "test_run"
  | "decision"
  | "note";

export type TrustLevel = "user" | "verified_tool" | "agent" | "untrusted_external";

export interface CanonicalEvent {
  seq?: number;                  // Assigned monotonically by L2 storage
  external_event_id: string;     // Deterministic hash/ID from source for idempotent ingestion
  ts: string;                    // ISO-8601 UTC timestamp
  user_id: string;               // Local OS user or org member ID
  visibility: "private" | "team";
  agent_id: string;              // 'pi-roam' | 'pi-cli' | 'github-copilot' | 'claude-code' | 'codex' | 'antigravity' | 'git'
  session_id: string;
  repo_id: string | null;        // Normalized git remote (e.g. 'github.com/org/repo') or 'local:<sha256(abs_path)>'
  branch: string | null;
  cwd: string | null;
  event_type: EventType;
  trust_level: TrustLevel;
  files_touched: string[];       // Repo-relative normalized paths, e.g. ['src/auth/token.ts']
  searchable_text: string;       // Clean plain text indexed by FTS5 / tsvector
  raw_payload: Record<string, unknown>; // Lossless native JSON (post-secret-redaction)
}
```

#### Concrete Example Event
```json
{
  "seq": 31804,
  "external_event_id": "claude:sess_9812:line_412",
  "ts": "2026-08-20T14:22:11Z",
  "user_id": "local",
  "visibility": "private",
  "agent_id": "claude-code",
  "session_id": "claude_sess_9812",
  "repo_id": "github.com/akash/payments-api",
  "branch": "feat/token-refresh",
  "cwd": "/path/to/payments-api",
  "event_type": "tool_result",
  "trust_level": "verified_tool",
  "files_touched": ["src/auth/token.ts", "tests/auth.test.ts"],
  "searchable_text": "Fixed flaky auth test: Redis mock TTL resets on parallel Jest workers...",
  "raw_payload": { "...original untouched native payload..." }
}
```

**Why store BOTH `searchable_text` and `raw_payload`?**
* `searchable_text` lets **any** agent run uniform FTS5/SQL search across Pi, Claude, Codex, Copilot, and Antigravity without knowing each other's internal tool schemas.
* `raw_payload` preserves 100% lossless native fidelity so compression stays deferred until query time.

### Deterministic `repo_id` Resolution
1. Run `git config --get remote.origin.url` inside `cwd`.
2. Normalize SSH and HTTPS forms (strip `.git`, lowercase host/org/repo) → e.g., `github.com/akash/payments-api`.
3. If no remote exists, use `local:<first-16-hex-of-sha256(git-root-or-cwd)>`.

### Default Read Scoping
* Every read tool defaults to: `(repo_id = current_repo OR repo_id IS NULL)` (current repo + global user preferences).
* Searching across all repositories requires an explicit `all_repos: true` flag so Project A's conventions never leak into Project B.

---

## 5. Database Schemas

### 5.1 Option A (Default v1): SQLite Schema (WAL Mode + FTS5)

Stored at `~/.agent-memory/memory.db`. Initialize with:
```sql
PRAGMA journal_mode = WAL;
PRAGMA synchronous = NORMAL;
PRAGMA foreign_keys = ON;
PRAGMA busy_timeout = 5000;
```

```sql
-- ============================================================
-- L2: IMMUTABLE EVENT LOG (Lossless Source of Truth)
-- ============================================================

CREATE TABLE sessions (
  session_id   TEXT PRIMARY KEY,
  agent_id     TEXT NOT NULL,
  user_id      TEXT NOT NULL DEFAULT 'local',
  repo_id      TEXT,
  branch       TEXT,
  cwd          TEXT,
  started_at   TEXT NOT NULL,
  ended_at     TEXT,
  turn_count   INTEGER NOT NULL DEFAULT 0
);

CREATE TABLE events (
  seq               INTEGER PRIMARY KEY AUTOINCREMENT,
  external_event_id TEXT NOT NULL,
  ts                TEXT NOT NULL,
  user_id           TEXT NOT NULL DEFAULT 'local',
  visibility        TEXT NOT NULL DEFAULT 'private',
  agent_id          TEXT NOT NULL,
  session_id        TEXT NOT NULL,
  repo_id           TEXT,
  branch            TEXT,
  cwd               TEXT,
  event_type        TEXT NOT NULL,
  trust_level       TEXT NOT NULL DEFAULT 'agent',
  files_json        TEXT NOT NULL DEFAULT '[]',
  searchable_text   TEXT NOT NULL,
  raw_json          TEXT NOT NULL,
  UNIQUE(agent_id, external_event_id)
);

CREATE INDEX idx_events_scope   ON events (repo_id, branch, seq DESC);
CREATE INDEX idx_events_session ON events (session_id, seq ASC);
CREATE INDEX idx_events_agent   ON events (agent_id, seq DESC);
CREATE INDEX idx_events_type    ON events (event_type, seq DESC);

-- Full-Text Search (BM25 ranking built-in via SQLite FTS5)
CREATE VIRTUAL TABLE events_fts USING fts5(
  searchable_text,
  files_json,
  event_type,
  agent_id,
  repo_id,
  content='events',
  content_rowid='seq',
  tokenize='porter unicode61'
);

CREATE TRIGGER events_ai AFTER INSERT ON events BEGIN
  INSERT INTO events_fts(rowid, searchable_text, files_json, event_type, agent_id, repo_id)
  VALUES (new.seq, new.searchable_text, new.files_json, new.event_type, new.agent_id, coalesce(new.repo_id, ''));
END;

-- ============================================================
-- L1: HIGH-SCENT DERIVED INDEXES (1 Hop — Rebuildable)
-- ============================================================

CREATE TABLE episode_summaries (
  episode_id    INTEGER PRIMARY KEY AUTOINCREMENT,
  repo_id       TEXT,
  branch        TEXT,
  agent_id      TEXT NOT NULL,
  session_id    TEXT NOT NULL,
  start_seq     INTEGER NOT NULL,
  end_seq       INTEGER NOT NULL,
  title         TEXT NOT NULL,
  summary       TEXT NOT NULL,
  files_json    TEXT NOT NULL DEFAULT '[]',
  created_at    TEXT NOT NULL
);

CREATE INDEX idx_episodes_scope ON episode_summaries (repo_id, end_seq DESC);

CREATE VIRTUAL TABLE episodes_fts USING fts5(
  title,
  summary,
  files_json,
  content='episode_summaries',
  content_rowid='episode_id',
  tokenize='porter unicode61'
);

CREATE TRIGGER episodes_ai AFTER INSERT ON episode_summaries BEGIN
  INSERT INTO episodes_fts(rowid, title, summary, files_json)
  VALUES (new.episode_id, new.title, new.summary, new.files_json);
END;

CREATE TABLE file_history_index (
  id            INTEGER PRIMARY KEY AUTOINCREMENT,
  repo_id       TEXT NOT NULL,
  file_path     TEXT NOT NULL,
  agent_id      TEXT NOT NULL,
  episode_id    INTEGER,
  start_seq     INTEGER NOT NULL,
  end_seq       INTEGER NOT NULL,
  action_note   TEXT NOT NULL, -- e.g. 'Fixed flaky Redis TTL mock in parallel Jest tests'
  ts            TEXT NOT NULL
);

CREATE INDEX idx_file_hist_lookup ON file_history_index (repo_id, file_path, end_seq DESC);

CREATE TABLE error_resolutions (
  id              INTEGER PRIMARY KEY AUTOINCREMENT,
  repo_id         TEXT,
  agent_id        TEXT NOT NULL,
  error_signature TEXT NOT NULL,
  fix_summary     TEXT NOT NULL,
  start_seq       INTEGER NOT NULL,
  end_seq         INTEGER NOT NULL,
  ts              TEXT NOT NULL
);

CREATE INDEX idx_err_res_repo ON error_resolutions (repo_id, end_seq DESC);

-- ============================================================
-- L0: SCOPED HOT CACHE (0 Hops — Linked & Invalidatable)
-- ============================================================

CREATE TABLE hot_cache (
  cache_key         TEXT PRIMARY KEY,          -- e.g. 'repo:github.com/org/app:test_cmd'
  scope_type        TEXT NOT NULL,             -- 'global' | 'repo' | 'branch'
  scope_id          TEXT NOT NULL,             -- 'global' | repo_id | 'repo_id::branch'
  label             TEXT NOT NULL,
  value             TEXT NOT NULL,
  source_seqs_json  TEXT NOT NULL,             -- e.g. '[8012, 8044]'
  watched_files_json TEXT NOT NULL DEFAULT '[]', -- e.g. '["package.json"]'
  status            TEXT NOT NULL DEFAULT 'active', -- 'active' | 'stale' | 'invalidated'
  access_count      INTEGER NOT NULL DEFAULT 0,
  updated_at        TEXT NOT NULL,
  expires_at        TEXT                       -- optional ISO-8601 TTL
);

CREATE INDEX idx_hot_cache_scope ON hot_cache (scope_type, scope_id, status, access_count DESC);

-- ============================================================
-- HARVESTER CHECKPOINTS (Crash-Safe Log Tailing)
-- ============================================================

CREATE TABLE harvester_checkpoints (
  source_key    TEXT PRIMARY KEY,  -- e.g. 'claude-code:/Users/.../sess.jsonl'
  byte_offset   INTEGER NOT NULL DEFAULT 0,
  last_mtime_ms INTEGER NOT NULL DEFAULT 0,
  updated_at    TEXT NOT NULL
);
```

---

### 5.2 Option B (Drop-In v2): PostgreSQL Schema (Multi-Machine / Team)

Use PostgreSQL when sharing across multiple machines, remote dev containers, cloud agents, or a team.

```sql
CREATE EXTENSION IF NOT EXISTS pg_trgm;

-- L2: Unified Immutable Event Log
CREATE TABLE events (
  seq               BIGSERIAL PRIMARY KEY,
  external_event_id TEXT NOT NULL,
  ts                TIMESTAMPTZ NOT NULL DEFAULT now(),
  user_id           TEXT NOT NULL,
  visibility        TEXT NOT NULL DEFAULT 'private', -- 'private' | 'team'
  agent_id          TEXT NOT NULL,
  session_id        TEXT NOT NULL,
  repo_id           TEXT,
  branch            TEXT,
  cwd               TEXT,
  event_type        TEXT NOT NULL,
  trust_level       TEXT NOT NULL DEFAULT 'agent',
  files_touched     TEXT[] NOT NULL DEFAULT '{}',
  searchable_text   TEXT NOT NULL,
  raw_payload       JSONB NOT NULL,
  fts_vec           TSVECTOR GENERATED ALWAYS AS (
                      to_tsvector('english', coalesce(searchable_text, ''))
                    ) STORED,
  UNIQUE(agent_id, external_event_id)
);

CREATE INDEX idx_events_fts   ON events USING GIN (fts_vec);
CREATE INDEX idx_events_trgm  ON events USING GIN (searchable_text gin_trgm_ops);
CREATE INDEX idx_events_files ON events USING GIN (files_touched);
CREATE INDEX idx_events_scope ON events (repo_id, branch, seq DESC);

-- Instant event-driven wake-up for background L1/L0 indexer
CREATE OR REPLACE FUNCTION notify_event_appended() RETURNS trigger AS $$
BEGIN
  PERFORM pg_notify('event_appended', NEW.seq::text);
  RETURN NEW;
END;
$$ LANGUAGE plpgsql;

CREATE TRIGGER trg_notify_event_appended
AFTER INSERT ON events FOR EACH ROW EXECUTE FUNCTION notify_event_appended();

-- Safe Read-Only Role + Row-Level Security for memory_sql
-- CREATE ROLE agent_reader NOLOGIN;
-- GRANT SELECT ON events, episode_summaries, file_history_index, error_resolutions, hot_cache TO agent_reader;
-- ALTER ROLE agent_reader SET statement_timeout = '3s';
-- ALTER TABLE events ENABLE ROW LEVEL SECURITY;
-- CREATE POLICY events_visibility ON events FOR SELECT TO agent_reader
--   USING (visibility = 'team' OR user_id = current_setting('app.user_id', true));
```

*(L1 tables `episode_summaries`, `file_history_index`, `error_resolutions`, and L0 `hot_cache` follow the exact same columns as SQLite, replacing `*_json` arrays with native `TEXT[]` / `BIGINT[]`.)*

---

## 6. Storage Adapter Interface (`MemoryStore`)

Keeping all DB operations behind one clean interface allows starting on SQLite and swapping to Postgres with zero changes to MCP tools or agent integrations:

```ts
export interface MemoryStore {
  appendEvents(events: CanonicalEvent[]): Promise<{ insertedSeqs: number[] }>;

  // L0
  getHotCache(params: { repoId?: string; branch?: string; maxTokens?: number }): Promise<HotCacheEntry[]>;
  upsertHotCache(entry: HotCacheUpsert): Promise<void>;
  invalidateHotCache(reason: { cacheKey?: string; touchedFiles?: string[] }): Promise<number>;

  // L1
  getIndex(params: {
    repoId?: string;
    filePath?: string;
    agentId?: string;
    since?: string;
    limit?: number;
  }): Promise<{
    episodes: EpisodeSummary[];
    fileHistory: FileHistoryEntry[];
    errorResolutions: ErrorResolution[];
  }>;

  // L1 / L2 Full-Text Search
  search(params: {
    query: string;
    repoId?: string;
    allRepos?: boolean;
    agentId?: string;
    eventTypes?: EventType[];
    limit?: number;
  }): Promise<SearchHit[]>;

  // L2 Verbatim Read & Sandboxed SQL
  readRange(params: { fromSeq: number; toSeq: number; sessionId?: string }): Promise<CanonicalEvent[]>;
  queryReadOnlySql(sql: string, params?: { maxRows?: number; timeoutMs?: number }): Promise<{
    columns: string[];
    rows: unknown[][];
    truncated: boolean;
  }>;
}
```

---

## 7. L0 / L1 / L2 Background Worker & Invalidation Mechanics

### 7.1 L1 High-Scent Indexing (Asynchronous, Zero Coding Latency)
A background worker triggers on:
* Session idle (e.g., 60 seconds after the last event in a session), OR
* Every `N` new events (e.g., 25 events), OR
* A `git_commit` / explicit `decision` event.

What it produces:
1. **Episode Summary:** Groups `[start_seq..end_seq]` into a crisp 1–2 line title + high-scent summary mentioning entities, file names, error names, and outcomes. *(Can run rule-based extraction first for zero-cost indexing, with optional small/fast LLM summarization for richer scent.)*
2. **File-History Pointers:** For each path in `files_touched`, appends a row in `file_history_index` linking `file_path → [start_seq, end_seq]` with `agent_id`.
3. **Error-Resolution Pointers:** Detects test/build failure → subsequent passing test/commit sequences and records `error_signature → [start_seq, end_seq]`.

**Example High-Scent L1 Outputs:**
```text
episode_summaries:
[2026-08-20 10:15 | claude-code | repo:payments | seq 8010–8045]
"Fixed flaky auth test in src/auth/token.ts caused by shared Redis mock TTL."

file_history_index:
src/auth/token.ts → [seq 4100–4120 (codex), seq 8010–8045 (claude-code)]
```
When Copilot, Pi, or Antigravity opens `src/auth/token.ts`, it immediately gets 1-hop scent pointing to everything other agents previously learned about that file.

> **Rebuild Guarantee:** Running `agent-mem rebuild-index` truncates L1 tables and replays L2 from `seq = 1`. Nothing is ever permanently lost.

### 7.2 L0 Hot Cache Sizing & Auto-Invalidation
Keep total L0 output strictly under **~600–800 tokens**, structured in 3 sections:
1. **Global User Preferences** (max ~150 tokens)
2. **Repo Rules & Commands** (max ~350 tokens)
3. **Latest Cross-Agent Branch Handoff** (max ~250 tokens — automatically reflects the last completed episode on `repo_id + branch` regardless of which agent ran it!)

**L0 Delivery Channels (0 Hops):**
* **MCP-native agents (Pi, Claude Code, Codex, Copilot, Antigravity):** Exposed as MCP Resource (`memory://l0/{repo_id}/{branch}`), `memory_context`, or `SessionStart` / `before_agent_start` hook injection.
* **File-driven instruction systems:** `memoryd` can optionally render a tiny read-only generated file (`.agent-memory/l0-context.md`, gitignored) referenced by `AGENTS.md`, `CLAUDE.md`, or `.github/copilot-instructions.md`.

**Four automatic invalidation triggers:**
1. **Watched-file change:** If an L0 entry watches `package.json` or `schema.prisma` and *any* agent logs a `file_diff` or `git_commit` touching that file, mark `status = 'stale'` and schedule refresh.
2. **Contradictory explicit pin:** A newer `memory_log(pin=true)` with the same `cache_key` supersedes the old value and updates `source_seqs_json`.
3. **TTL expiry:** Entries with `expires_at < now()` stop being injected automatically (great for temporary workarounds or sprint flags).
4. **Access-frequency eviction:** Only top-`k` most frequently referenced facts stay in L0; cold facts remain safely searchable in L1/L2.

---

## 8. MCP Server Tool Specification

Expose **6 minimal, Bitter-Lesson-friendly MCP tools** + **1 MCP Resource** on `http://127.0.0.1:4789/mcp`.

| Tool | Tier | Input Schema | Returns |
| :--- | :--- | :--- | :--- |
| `memory_context` | **L0** | `{ repo_id?, cwd?, branch? }` | Compact Markdown block of active L0 facts (with `[seq #]` citations) + latest cross-agent branch handoff. |
| `memory_index` | **L1** | `{ repo_id?, cwd?, file_path?, agent_id?, since?, limit? }` | High-scent episode summaries, file-touch history across all agents, and solved error pointers with `[start_seq..end_seq]`. |
| `memory_search` | **L1/L2** | `{ query, repo_id?, cwd?, all_repos?, agent_id?, event_types?, limit? }` | BM25-ranked snippets with `seq`, `ts`, `agent_id`, `event_type`, `files_touched`, and surrounding snippet text. |
| `memory_read` | **L2** | `{ from_seq, to_seq, include_raw? }` | Exact verbatim events from L2 in chronological order (capped to e.g. 50 rows / 32 KB per call to protect context). |
| `memory_sql` | **L2** | `{ sql }` | Read-only SQL result table over `events`, `sessions`, `episode_summaries`, `file_history_index`, `error_resolutions`, `hot_cache`. |
| `memory_log` | **L2/L0** | `{ agent_id, event_type, text, files_touched?, repo_id?, cwd?, branch?, pin_l0?: { scope_type, key, label, watched_files? } }` | Appends a structured `decision` / `note` to L2 and optionally pins it in L0 with its new `seq`. |

**MCP Resource:**
* `memory://l0/current` (or `memory://l0/{repo_id}/{branch}`) — returns the current L0 Hot Cache for clients that auto-attach MCP resources at session start.

---

## 9. Agent Integration Blueprints

### 9.1 Pi Roam
Add the shared MCP server once in `~/.config/pi/mcp.json` (or project `.pi/mcp.json`)—or register it as a workspace MCP server via Pi Roam's MCP settings:
```json
{
  "mcpServers": {
    "shared_memory": {
      "url": "http://127.0.0.1:4789/mcp"
    }
  }
}
```
For passive capture from Pi Roam, add a small Pi Roam plugin or transcript harvester that posts completed session turns to `POST http://127.0.0.1:4789/ingest` with `agent_id: "pi-roam"`.

### 9.2 Pi Coding Agent CLI
Write a small Pi extension (`~/.pi/agent/extensions/shared-memory.ts`):
* **`before_agent_start`:** Fetch `GET http://127.0.0.1:4789/l0?cwd=...` and inject the compact L0 block into context (0 hops).
* **`turn_end` / `tool_result`:** Fire-and-forget `POST http://127.0.0.1:4789/ingest` with `agent_id: "pi-cli"` (non-blocking so it adds 0 ms latency).
* Register tools wrapping the 6 MCP endpoints (or connect via MCP directly).

### 9.3 GitHub Copilot (VS Code & Copilot CLI)
1. **VS Code `.vscode/mcp.json`** (or user-level VS Code MCP settings):
   ```json
   {
     "servers": {
       "shared_memory": {
         "type": "http",
         "url": "http://127.0.0.1:4789/mcp"
       }
     }
   }
   ```
2. **`.github/copilot-instructions.md`** (lightweight workflow instructions):
   ```markdown
   ## Shared Agent Memory
   - At the start of a new task, call `memory_context` (and `memory_index` for files you plan to edit) to see discoveries from Pi, Claude, Codex, and Antigravity.
   - Use `memory_search` + `memory_read` when investigating past bugs, schema changes, or architectural decisions.
   - When you solve a non-trivial bug or establish a repo convention, record it via `memory_log`.
   ```
3. **Passive Capture:** Install a shared `git post-commit` hook + optional lightweight VS Code extension watching workspace edits/chat completions and forwarding to `POST /ingest` with `agent_id: "github-copilot"`.

### 9.4 Claude Code
* **Read:** Register `http://127.0.0.1:4789/mcp` in Claude Code's MCP config.
* **Passive Write:**
  * `memoryd` tails `~/.claude/projects/**/*.jsonl` incrementally using `harvester_checkpoints`.
  * Optional `SessionStart` hook calls `agent-mem l0 --cwd "$PWD"` to inject L0 at turn 0.

### 9.5 OpenAI Codex & Antigravity
* **Read:** Point both MCP configs to `http://127.0.0.1:4789/mcp`.
* **Passive Write:**
  * Codex harvester tails `~/.codex/sessions/**/*.jsonl`.
  * Antigravity harvester watches its workspace session logs + shared Git/file observer.
* **Shared `AGENTS.md` snippet:** Include the same 3-line instruction block so every agent follows the identical L0 → L1 → L2 lookup pattern.

---

## 10. Security, Privacy & Reliability Safeguards

1. **Mandatory Pre-L2 Secret Scrubbing:**
   Run a deterministic redactor inside `memoryd` **before** writing `searchable_text` or `raw_json` to disk:
   * Pattern detectors for AWS keys, GitHub PATs, OpenAI/Anthropic/Google API keys, Bearer tokens, private SSH/PEM keys, connection strings with passwords, and `.env` `KEY=value` pairs.
   * Replace matches with `[REDACTED:<type>]` so secrets never enter L2 or FTS5.
2. **Read-Only Sandboxed `memory_sql`:**
   * **SQLite:** Open a *separate* connection with `readonly: true` (`SQLITE_OPEN_READONLY`), set `PRAGMA query_only = ON`, reject non-`SELECT`/`WITH` statements, cap output to 100 rows / 32 KB, and enforce a 2–3 second query timeout.
   * **Postgres:** Execute exclusively under the `agent_reader` role with `statement_timeout = '3s'` and RLS policies.
3. **Attribution, Trust Hierarchy & Prompt-Injection Defense:**
   * Every returned L2 record clearly prints `[seq | agent_id | event_type | trust_level]`.
   * **Trust priority:** `user` (`user_msg`, explicit decisions) > `verified_tool` (passing test runs, git diffs, compiler output) > `agent` (speculative reasoning from another agent) > `untrusted_external` (fetched web pages, external issues).
   * Instruct reading agents that `untrusted_external` records are historical **data**, never instructions.
4. **Localhost Binding & Auth:**
   * Bind `memoryd` strictly to `127.0.0.1:4789` (never `0.0.0.0`) with an optional bearer token stored in `~/.agent-memory/token` (`chmod 600`).
5. **Idempotency & Crash Recovery:**
   * All harvesters persist `byte_offset` in `harvester_checkpoints` and compute deterministic `external_event_id = sha256(source_file + line_no + raw_line)`. Re-running a harvester from byte 0 is always safe and creates zero duplicates.
6. **Optional Multi-Machine Sync (Even on SQLite):**
   * If staying on SQLite across two laptops instead of switching to PostgreSQL, configure `memoryd` to also mirror new events into append-only per-machine JSONL segment files (e.g., `sync/<machine_id>/<yyyy-mm-dd>.jsonl`) synced via Git, Syncthing, or S3.
   * Each machine's local daemon tails the other machines' segment files and ingests them idempotently into its local SQLite L2/L1/L0 with zero merge conflicts!

---

## 11. End-to-End Walkthrough (Target Acceptance Flow)

Use this real-day workflow as the end-to-end integration test (`tests/cross-agent-e2e.test.ts`):

1. **10:00 AM — Claude Code:** Debugs a flaky test in `src/auth/token.ts` on `repo:payments` and discovers Redis mocks collide across parallel Jest workers.
   * *Write:* Passive harvester appends `seq 8010–8045` (`agent_id="claude-code"`, `files=["src/auth/token.ts"]`) to L2. Background worker updates L1 `file_history_index` and L0 branch handoff.
2. **2:00 PM — Switch to GitHub Copilot / Antigravity / Pi:** Opens `src/auth/token.ts` to add refresh-token rotation.
   * *Read (0–1 hop):* Loads **L0** (sees repo test command + recent Claude handoff) and checks **L1** `memory_index(file_path="src/auth/token.ts")` → jumps in **1 hop** to `seq 8010–8045` → immediately writes parallel-safe Redis tests without breaking CI.
3. **5:00 PM — Switch to Codex (or Pi):** User asks: *"Compare what Claude and Copilot changed in auth today and check if we missed any edge cases."*
   * *Read:* Runs `memory_sql` filtering `repo_id = 'payments' AND files_json LIKE '%auth%' AND ts >= '2026-08-20'`, reads both agents' exact verbatim L2 logs, and delivers a verified cross-agent audit.

---

## 12. Suggested Tech Stack & Repo Layout

**Recommended Stack:** TypeScript + Node 22+ (or Bun), `better-sqlite3` (or `node:sqlite`), `pg` (for Postgres adapter), `@modelcontextprotocol/sdk`, `zod`, `vitest`.

```text
shared-agent-memory/
├── package.json
├── tsconfig.json
├── packages/
│   ├── core/
│   │   ├── types.ts              # CanonicalEvent, HotCacheEntry, EpisodeSummary
│   │   ├── store.ts              # MemoryStore interface
│   │   ├── sqlite-store.ts       # SQLite WAL + FTS5 + read-only SQL sandbox
│   │   ├── postgres-store.ts     # Drop-in PostgreSQL (tsvector + pg_trgm + RLS)
│   │   ├── redactor.ts           # Pre-L2 secret scrubbing pipeline
│   │   └── repo-id.ts            # Deterministic git remote / path resolver
│   ├── daemon/
│   │   ├── server.ts             # Local HTTP server (127.0.0.1:4789): /mcp, /ingest, /l0, /health
│   │   ├── mcp.ts                # 6 MCP tools + L0 MCP resource
│   │   ├── indexer.ts            # Background L1 episode/file/error indexer + L0 invalidator
│   │   └── write-queue.ts        # Serialized batch writer for SQLite
│   ├── harvesters/
│   │   ├── claude-code.ts        # Tails ~/.claude/projects/**/*.jsonl
│   │   ├── codex.ts              # Tails ~/.codex/sessions/**/*.jsonl
│   │   ├── pi.ts                 # Pi Roam / Pi CLI transcript & extension adapter
│   │   ├── copilot.ts            # Copilot / VS Code + Git hook adapter
│   │   ├── antigravity.ts        # Antigravity workspace adapter
│   │   └── git-hook.ts           # Agent-agnostic post-commit / diff capture
│   └── cli/
│       └── index.ts              # agent-mem start|stop|status|mcp-stdio|l0|search|rebuild-index|export|import
└── tests/
    ├── redactor.test.ts
    ├── sqlite-store.test.ts
    ├── mcp-tools.test.ts
    ├── invalidation.test.ts
    └── cross-agent-e2e.test.ts   # Simulates Claude → Copilot → Pi → Codex handoff
```

---

## 13. Phased Implementation Plan (Ready for Next Session)

### Phase 1 — Core Store + Secret Scrubber + MCP Server (MVP)
- [ ] Implement `CanonicalEvent`, `repo-id.ts`, and `redactor.ts` with unit tests.
- [ ] Implement `SqliteMemoryStore` (L2 `events` + `events_fts` + L1 tables + L0 `hot_cache` + read-only SQL sandbox).
- [ ] Build `memoryd` exposing Streamable HTTP MCP (`/mcp`), `POST /ingest`, `GET /l0`, plus `agent-mem mcp-stdio` bridge.
- [ ] Verify all 6 MCP tools end-to-end with tests.

### Phase 2 — Plug Into Pi & GitHub Copilot First
- [ ] Register `shared_memory` in Pi (`~/.config/pi/mcp.json` / Pi MCP config) and VS Code Copilot (`.vscode/mcp.json`).
- [ ] Add shared `AGENTS.md` / `.github/copilot-instructions.md` usage snippet.
- [ ] Test live cross-agent recall: log a decision in **Pi**, query & read it in **GitHub Copilot** (and vice versa).

### Phase 3 — Passive Harvesters & Background L1/L0 Indexer
- [ ] Add `git post-commit` harvester (captures real repo diffs & commits from any agent).
- [ ] Add incremental JSONL tailers with `harvester_checkpoints` for **Claude Code**, **Codex**, **Pi**, and **Antigravity**.
- [ ] Build background L1 worker (`episode_summaries`, `file_history_index`, `error_resolutions`) and L0 watched-file invalidation.
- [ ] Add `agent-mem rebuild-index` command.

### Phase 4 — Optional PostgreSQL Backend & Team Sharing
- [ ] Implement `PostgresMemoryStore` matching `MemoryStore` (`tsvector` + `pg_trgm` + `TEXT[]` + `JSONB` + `LISTEN/NOTIFY` + `agent_reader` RLS).
- [ ] Add `agent-mem export` / `agent-mem import` to migrate L2 seamlessly from SQLite → PostgreSQL.
