import { execFileSync } from "node:child_process";
import { chmodSync, existsSync, mkdirSync, readFileSync, writeFileSync } from "node:fs";
import path from "node:path";
import {
  normalizeTouchedFiles,
  resolveRepoContext,
  type CanonicalEvent,
  type MemoryStore,
} from "../core/index.js";

function git(cwd: string, args: string[]): string {
  return execFileSync("git", args, {
    cwd,
    encoding: "utf8",
    stdio: ["ignore", "pipe", "ignore"],
    timeout: 4000,
  }).trim();
}

/**
 * Captures the latest git commit (or a specific commit ref) as a lossless CanonicalEvent.
 * Agent-agnostic: captures ground-truth repo commits from Pi, Copilot, Claude, Codex,
 * Antigravity, or manual terminal work.
 */
export function captureGitCommitEvent(
  repoDir: string,
  ref = "HEAD"
): CanonicalEvent {
  const absDir = path.resolve(repoDir);
  const ctx = resolveRepoContext(absDir, { bypassCache: true });
  const root = ctx.repoRoot ?? absDir;

  const sha = git(root, ["rev-parse", ref]);
  const authorName = git(root, ["show", "-s", "--format=%an", ref]);
  const authorEmail = git(root, ["show", "-s", "--format=%ae", ref]);
  const commitDate = git(root, ["show", "-s", "--format=%aI", ref]);
  const subject = git(root, ["show", "-s", "--format=%s", ref]);
  const body = git(root, ["show", "-s", "--format=%b", ref]);

  let changedFilesRaw = "";
  try {
    changedFilesRaw = git(root, [
      "diff-tree",
      "--no-commit-id",
      "--name-only",
      "-r",
      "--root",
      ref,
    ]);
  } catch {
    changedFilesRaw = "";
  }

  let diffStat = "";
  try {
    diffStat = git(root, ["show", "--stat", "--format=", ref]);
  } catch {
    diffStat = "";
  }

  const files = normalizeTouchedFiles(
    changedFilesRaw.split("\n").filter(Boolean),
    root,
    root
  );

  const searchable = [
    `git commit ${sha.slice(0, 8)}: ${subject}`,
    body ? body : "",
    files.length ? `Files: ${files.join(", ")}` : "",
    diffStat ? `Stat:\n${diffStat.slice(0, 2000)}` : "",
  ]
    .filter(Boolean)
    .join("\n");

  return {
    external_event_id: `git:commit:${sha}`,
    ts: commitDate ? new Date(commitDate).toISOString() : new Date().toISOString(),
    user_id: "local",
    visibility: "private",
    agent_id: "git",
    session_id: `git:${ctx.repoId ?? "local"}:${ctx.branch ?? "default"}`,
    repo_id: ctx.repoId,
    branch: ctx.branch,
    cwd: root,
    event_type: "git_commit",
    trust_level: "verified_tool",
    files_touched: files,
    searchable_text: searchable,
    raw_payload: {
      sha,
      authorName,
      authorEmail,
      subject,
      body,
      files,
      diffStat: diffStat.slice(0, 4000),
    },
  };
}

export async function harvestGitCommit(
  repoDir: string,
  store: MemoryStore,
  ref = "HEAD"
): Promise<{ event: CanonicalEvent; insertedSeqs: number[] }> {
  const event = captureGitCommitEvent(repoDir, ref);
  const { insertedSeqs } = await store.appendEvents([event]);
  return { event, insertedSeqs };
}

const HOOK_MARKER = "# >>> shared-agent-memory post-commit hook >>>";
const HOOK_END = "# <<< shared-agent-memory post-commit hook <<<";

/**
 * Safely installs a non-blocking git post-commit hook in `<repo>/.git/hooks/post-commit`.
 * Preserves any existing post-commit script and is idempotent if re-run.
 */
export function installGitPostCommitHook(
  repoDir: string,
  options?: { daemonUrl?: string; cliBin?: string }
): { hookPath: string; alreadyInstalled: boolean } {
  const absDir = path.resolve(repoDir);
  const gitDir = git(absDir, ["rev-parse", "--git-dir"]);
  const resolvedGitDir = path.isAbsolute(gitDir) ? gitDir : path.join(absDir, gitDir);
  const hooksDir = path.join(resolvedGitDir, "hooks");
  mkdirSync(hooksDir, { recursive: true });

  const hookPath = path.join(hooksDir, "post-commit");
  const existing = existsSync(hookPath) ? readFileSync(hookPath, "utf8") : "";
  if (existing.includes(HOOK_MARKER)) {
    return { hookPath, alreadyInstalled: true };
  }

  const cliBin = options?.cliBin ?? "agent-mem";
  const daemonUrl = options?.daemonUrl ?? "http://127.0.0.1:4789";

  const snippet = [
    HOOK_MARKER,
    `if command -v ${cliBin} >/dev/null 2>&1; then`,
    `  (${cliBin} git-commit --cwd "$(git rev-parse --show-toplevel)" --daemon-url "${daemonUrl}" >/dev/null 2>&1 &) || true`,
    "fi",
    HOOK_END,
  ].join("\n");

  const nextContent = existing.trim()
    ? `${existing.trimEnd()}\n\n${snippet}\n`
    : `#!/bin/sh\n${snippet}\n`;

  writeFileSync(hookPath, nextContent, "utf8");
  chmodSync(hookPath, 0o755);
  return { hookPath, alreadyInstalled: false };
}
