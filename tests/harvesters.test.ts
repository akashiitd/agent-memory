import { execFileSync } from "node:child_process";
import {
  appendFileSync,
  existsSync,
  mkdirSync,
  mkdtempSync,
  readFileSync,
  rmSync,
  writeFileSync,
} from "node:fs";
import os from "node:os";
import path from "node:path";
import { DatabaseSync } from "node:sqlite";
import { afterEach, describe, expect, it } from "vitest";
import { SqliteMemoryStore } from "../packages/core/index.js";
import {
  captureGitCommitEvent,
  harvestAntigravity,
  harvestClaudeCode,
  harvestCodex,
  harvestCopilotSessions,
  harvestPiRoam,
  harvestPiSessions,
  installGitPostCommitHook,
} from "../packages/harvesters/index.js";

describe("Passive Agent Harvesters + Checkpoints + Idempotency", () => {
  const tmpDirs: string[] = [];
  const stores: SqliteMemoryStore[] = [];

  function makeEnv() {
    const dir = mkdtempSync(path.join(os.tmpdir(), "agent-mem-harv-"));
    tmpDirs.push(dir);
    const store = new SqliteMemoryStore(path.join(dir, "memory.db"));
    stores.push(store);
    return { dir, store };
  }

  afterEach(() => {
    for (const s of stores.splice(0)) s.close();
    for (const d of tmpDirs.splice(0)) rmSync(d, { recursive: true, force: true });
  });

  it("Claude Code harvester tails JSONL incrementally and is idempotent from byte 0", async () => {
    const { dir, store } = makeEnv();
    const claudeDir = path.join(dir, "claude-projects", "-tmp-repo");
    mkdirSync(claudeDir, { recursive: true });
    const sessionFile = path.join(claudeDir, "sess-1.jsonl");

    const line1 = JSON.stringify({
      type: "user",
      uuid: "u-1",
      sessionId: "claude-s1",
      timestamp: "2026-08-20T10:00:00Z",
      cwd: dir,
      gitBranch: "main",
      message: { role: "user", content: [{ type: "text", text: "Fix token refresh race" }] },
    });
    const line2 = JSON.stringify({
      type: "assistant",
      uuid: "a-1",
      sessionId: "claude-s1",
      timestamp: "2026-08-20T10:01:00Z",
      cwd: dir,
      gitBranch: "main",
      message: {
        role: "assistant",
        content: [
          { type: "text", text: "Updating token.ts now" },
          { type: "tool_use", name: "Edit", input: { file_path: path.join(dir, "src/auth/token.ts") } },
        ],
      },
    });
    writeFileSync(sessionFile, `${line1}\n${line2}\n`, "utf8");

    const pass1 = await harvestClaudeCode({ projectsDir: path.join(dir, "claude-projects"), store });
    expect(pass1.eventsInserted).toBe(3); // user_msg + agent_msg + file_diff

    // Re-run with no new bytes -> 0 scanned
    const pass2 = await harvestClaudeCode({ projectsDir: path.join(dir, "claude-projects"), store });
    expect(pass2.filesScanned).toBe(0);
    expect(pass2.eventsInserted).toBe(0);

    // Append new line -> tails only incremental bytes
    const line3 = JSON.stringify({
      type: "user",
      uuid: "u-2",
      sessionId: "claude-s1",
      timestamp: "2026-08-20T10:02:00Z",
      cwd: dir,
      message: {
        role: "user",
        content: [{ type: "tool_result", content: "PASS tests/auth.test.ts", is_error: false }],
      },
    });
    appendFileSync(sessionFile, `${line3}\n`, "utf8");

    const pass3 = await harvestClaudeCode({ projectsDir: path.join(dir, "claude-projects"), store });
    expect(pass3.eventsInserted).toBe(1);

    // Reset checkpoint to 0 and replay -> strictly 0 duplicates!
    await store.upsertCheckpoint({
      source_key: `claude-code:${sessionFile}`,
      byte_offset: 0,
      last_mtime_ms: 0,
    });
    const replay = await harvestClaudeCode({ projectsDir: path.join(dir, "claude-projects"), store });
    expect(replay.eventsInserted).toBe(0);
  });

  it("Codex harvester parses session_meta, messages, patch_apply_end, and tool calls", async () => {
    const { dir, store } = makeEnv();
    const codexDir = path.join(dir, "codex", "2026", "08", "20");
    mkdirSync(codexDir, { recursive: true });
    const file = path.join(codexDir, "rollout-1.jsonl");

    const lines = [
      JSON.stringify({
        type: "session_meta",
        timestamp: "2026-08-20T17:00:00Z",
        payload: {
          session_id: "codex-s1",
          cwd: dir,
          git: { branch: "feat/audit", repository_url: "git@github.com:akash/payments-api.git" },
        },
      }),
      JSON.stringify({
        type: "event_msg",
        timestamp: "2026-08-20T17:00:05Z",
        payload: { type: "user_message", message: "Audit auth changes today" },
      }),
      JSON.stringify({
        type: "event_msg",
        timestamp: "2026-08-20T17:01:00Z",
        payload: {
          type: "patch_apply_end",
          success: true,
          stdout: "Patched cleanly",
          changes: { [path.join(dir, "src/auth/refresh.ts")]: {} },
        },
      }),
    ];
    writeFileSync(file, `${lines.join("\n")}\n`, "utf8");

    const res = await harvestCodex({ sessionsDir: path.join(dir, "codex"), store });
    expect(res.eventsInserted).toBe(2);

    const events = await store.readRange({ fromSeq: 1, toSeq: 10 });
    expect(events[0]!.repo_id).toBe("github.com/akash/payments-api");
    expect(events[0]!.branch).toBe("feat/audit");
    expect(events[1]!.event_type).toBe("file_diff");
    expect(events[1]!.files_touched).toEqual(["src/auth/refresh.ts"]);
  });

  it("Pi CLI harvester parses session header, user, assistant toolCall, and toolResult", async () => {
    const { dir, store } = makeEnv();
    const piDir = path.join(dir, "pi-sessions");
    mkdirSync(piDir, { recursive: true });
    const file = path.join(piDir, "session-1.jsonl");

    const lines = [
      JSON.stringify({ type: "session", version: 3, id: "pi-s1", timestamp: "2026-08-20T14:00:00Z", cwd: dir }),
      JSON.stringify({
        type: "message",
        id: "m1",
        timestamp: "2026-08-20T14:00:01Z",
        message: { role: "user", content: [{ type: "text", text: "Add refresh token rotation" }] },
      }),
      JSON.stringify({
        type: "message",
        id: "m2",
        timestamp: "2026-08-20T14:00:05Z",
        message: {
          role: "assistant",
          content: [
            { type: "text", text: "Editing token.ts" },
            { type: "toolCall", name: "edit", arguments: { path: path.join(dir, "src/auth/token.ts") } },
          ],
        },
      }),
      JSON.stringify({
        type: "message",
        id: "m3",
        timestamp: "2026-08-20T14:00:10Z",
        message: {
          role: "toolResult",
          toolName: "bash",
          isError: false,
          content: [{ type: "text", text: "PASS tests/auth.test.ts (5 tests passed)" }],
        },
      }),
    ];
    writeFileSync(file, `${lines.join("\n")}\n`, "utf8");

    const res = await harvestPiSessions({ sessionsDir: piDir, store, agentId: "pi-cli" });
    expect(res.eventsInserted).toBe(4);
    const events = await store.readRange({ fromSeq: 1, toSeq: 10 });
    expect(events.map((e) => e.event_type)).toEqual(["user_msg", "agent_msg", "file_diff", "test_run"]);
  });

  it("Copilot and Antigravity harvesters extract workspace sessions safely", async () => {
    const { dir, store } = makeEnv();

    // Copilot workspaceStorage fixture
    const wsHash = path.join(dir, "workspaceStorage", "abc123");
    const chatDir = path.join(wsHash, "chatSessions");
    mkdirSync(chatDir, { recursive: true });
    writeFileSync(path.join(wsHash, "workspace.json"), JSON.stringify({ folder: `file://${dir}` }));
    writeFileSync(
      path.join(chatDir, "chat1.json"),
      JSON.stringify({
        sessionId: "cop-1",
        requests: [
          {
            requestId: "r1",
            timestamp: Date.parse("2026-08-20T14:30:00Z"),
            message: { text: "Rotate refresh tokens safely" },
            response: [
              { value: "Updated token rotation logic." },
              { uri: { fsPath: path.join(dir, "src/auth/token.ts") } },
            ],
          },
        ],
      })
    );

    const copRes = await harvestCopilotSessions({
      workspaceStorageDir: path.join(dir, "workspaceStorage"),
      store,
    });
    expect(copRes.eventsInserted).toBe(2);

    // Antigravity SQLite fixture
    const agPath = path.join(dir, "conversation_summaries.db");
    const agDb = new DatabaseSync(agPath);
    agDb.exec(`
      CREATE TABLE conversations_fts (
        conversation_id TEXT,
        chunk_index INTEGER,
        last_modified_time INTEGER,
        title TEXT,
        workspace TEXT,
        user_body TEXT,
        agent_body TEXT
      );
      INSERT INTO conversations_fts VALUES (
        'ag-conv-1', 0, 1772255693561584000, 'Auth refactor',
        'file://${dir}', 'Check JWT expiry handling', 'Verified leeway window is 30s.'
      );
    `);
    agDb.close();

    const agRes = await harvestAntigravity({ dbPath: agPath, store });
    expect(agRes.eventsInserted).toBe(2);
    const agHits = await store.search({ query: "leeway", allRepos: true });
    expect(agHits).toHaveLength(1);
    expect(agHits[0]!.agent_id).toBe("antigravity");
  });

  it("Git observer captures real commits and installs idempotent post-commit hook", () => {
    const { dir } = makeEnv();
    const repoDir = path.join(dir, "git-repo");
    mkdirSync(repoDir, { recursive: true });
    execFileSync("git", ["init", "-b", "main"], { cwd: repoDir });
    execFileSync("git", ["config", "user.email", "dev@example.com"], { cwd: repoDir });
    execFileSync("git", ["config", "user.name", "Dev"], { cwd: repoDir });
    execFileSync("git", ["remote", "add", "origin", "https://github.com/akash/demo.git"], {
      cwd: repoDir,
    });

    mkdirSync(path.join(repoDir, "src"), { recursive: true });
    writeFileSync(path.join(repoDir, "src/index.ts"), "export const ok = true;\n");
    execFileSync("git", ["add", "."], { cwd: repoDir });
    execFileSync("git", ["commit", "-m", "feat: add initial module"], { cwd: repoDir });

    const ev = captureGitCommitEvent(repoDir);
    expect(ev.agent_id).toBe("git");
    expect(ev.event_type).toBe("git_commit");
    expect(ev.repo_id).toBe("github.com/akash/demo");
    expect(ev.branch).toBe("main");
    expect(ev.files_touched).toEqual(["src/index.ts"]);
    expect(ev.searchable_text).toContain("feat: add initial module");

    const h1 = installGitPostCommitHook(repoDir);
    expect(h1.alreadyInstalled).toBe(false);
    expect(existsSync(h1.hookPath)).toBe(true);
    expect(readFileSync(h1.hookPath, "utf8")).toContain("agent-mem git-commit");

    const h2 = installGitPostCommitHook(repoDir);
    expect(h2.alreadyInstalled).toBe(true);
  });

  it("Pi Roam harvester reads search.sqlite incrementally via rowid checkpoint and skips deleted sessions", async () => {
    const { dir, store } = makeEnv();
    const searchDbPath = path.join(dir, "search.sqlite");
    const roamDb = new DatabaseSync(searchDbPath);
    roamDb.exec(`
      CREATE TABLE messages (
        rowid INTEGER PRIMARY KEY, session TEXT NOT NULL, conversation TEXT NOT NULL, entry INTEGER NOT NULL,
        role TEXT NOT NULL, messageAt INTEGER NOT NULL, text TEXT NOT NULL,
        UNIQUE (session, entry)
      ) STRICT;
      CREATE TABLE deleted_sessions (session TEXT PRIMARY KEY) STRICT;
      INSERT INTO messages VALUES (1, 'sess-live', 'conv-1', 1, 'user', 1798010000000, 'Design cross-agent memory');
      INSERT INTO messages VALUES (2, 'sess-live', 'conv-1', 2, 'assistant', 1798010005000, 'Use L0/L1/L2 SQLite WAL + FTS5.');
      INSERT INTO messages VALUES (3, 'sess-deleted', 'conv-2', 1, 'user', 1798010009000, 'Should be skipped');
      INSERT INTO deleted_sessions VALUES ('sess-deleted');
    `);
    roamDb.close();

    const pass1 = await harvestPiRoam({ searchDbPath, store });
    expect(pass1.eventsInserted).toBe(2);

    // Second pass with no new rows -> 0 scanned
    const pass2 = await harvestPiRoam({ searchDbPath, store });
    expect(pass2.filesScanned).toBe(0);
    expect(pass2.eventsInserted).toBe(0);

    // Append row 4 -> only new row ingested
    const roamDb2 = new DatabaseSync(searchDbPath);
    roamDb2.exec(
      "INSERT INTO messages VALUES (4, 'sess-live', 'conv-1', 3, 'user', 1798010015000, 'Now start implementing');"
    );
    roamDb2.close();

    const pass3 = await harvestPiRoam({ searchDbPath, store });
    expect(pass3.eventsInserted).toBe(1);
    const hits = await store.search({ query: "implementing", allRepos: true });
    expect(hits).toHaveLength(1);
    expect(hits[0]!.agent_id).toBe("pi-roam");
  });
});
