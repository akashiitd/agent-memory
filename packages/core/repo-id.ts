import { createHash } from "node:crypto";
import { execFileSync } from "node:child_process";
import { existsSync } from "node:fs";
import path from "node:path";
import type { RepoContext } from "./types.js";

/**
 * Normalizes a git remote URL (SSH, HTTPS, git://) into a deterministic repo_id.
 * Examples:
 *   git@github.com:Akash/Payments-API.git       -> github.com/akash/payments-api
 *   https://github.com/Akash/Payments-API.git   -> github.com/akash/payments-api
 *   ssh://git@gitlab.com:2222/Org/Sub/Repo.git  -> gitlab.com/org/sub/repo
 *   https://user:token@github.com/Org/Repo      -> github.com/org/repo
 */
export function normalizeGitRemoteUrl(rawUrl: string): string {
  const trimmed = rawUrl.trim();
  if (!trimmed) return "";

  // SCP-like SSH syntax: [user@]host:org/repo(.git)
  const scpMatch = /^(?:[^@/\s]+@)?([A-Za-z0-9._-]+):([^/\s].*)$/.exec(trimmed);
  if (scpMatch && !trimmed.includes("://")) {
    const host = (scpMatch[1] ?? "").toLowerCase();
    const repoPath = stripGitSuffix(scpMatch[2] ?? "").replace(/^\/+|\/+$/g, "");
    return `${host}/${repoPath}`.toLowerCase();
  }

  // Standard URL: https://, http://, ssh://, git://
  try {
    const parsed = new URL(trimmed);
    const host = parsed.hostname.toLowerCase();
    const repoPath = stripGitSuffix(parsed.pathname).replace(/^\/+|\/+$/g, "");
    if (host && repoPath) {
      return `${host}/${repoPath}`.toLowerCase();
    }
  } catch {
    // Fall through to local path handling
  }

  // Local path remote
  const cleaned = stripGitSuffix(trimmed).replace(/\\/g, "/");
  return `local:${sha256Short(path.resolve(cleaned))}`;
}

function stripGitSuffix(p: string): string {
  return p.replace(/\.git\/?$/i, "").replace(/\/+$/, "");
}

export function sha256Short(input: string, hexLength = 16): string {
  return createHash("sha256").update(input).digest("hex").slice(0, hexLength);
}

export function makeLocalRepoId(absPath: string): string {
  return `local:${sha256Short(path.resolve(absPath))}`;
}

interface CacheEntry {
  ctx: RepoContext;
  expiresAt: number;
}

const repoCache = new Map<string, CacheEntry>();
const CACHE_TTL_MS = 10_000;

function runGit(cwd: string, args: string[]): string | null {
  try {
    const out = execFileSync("git", args, {
      cwd,
      encoding: "utf8",
      stdio: ["ignore", "pipe", "ignore"],
      timeout: 1500,
    }).trim();
    return out || null;
  } catch {
    return null;
  }
}

/**
 * Resolves deterministic repo_id, branch, and git root for a directory.
 * 1. `git config --get remote.origin.url` -> normalized host/org/repo
 * 2. Fallback: `local:<sha256(git-root-or-cwd)[:16]>`
 */
export function resolveRepoContext(
  cwd?: string | null,
  options?: { bypassCache?: boolean }
): RepoContext {
  if (!cwd) {
    return { repoId: null, branch: null, repoRoot: null };
  }

  const resolvedCwd = path.resolve(cwd);
  const now = Date.now();
  if (!options?.bypassCache) {
    const cached = repoCache.get(resolvedCwd);
    if (cached && cached.expiresAt > now) {
      return cached.ctx;
    }
  }

  if (!existsSync(resolvedCwd)) {
    const fallback: RepoContext = {
      repoId: makeLocalRepoId(resolvedCwd),
      branch: null,
      repoRoot: null,
    };
    return fallback;
  }

  const repoRoot = runGit(resolvedCwd, ["rev-parse", "--show-toplevel"]);
  let repoId: string;
  let branch: string | null = null;

  if (repoRoot) {
    const remoteUrl = runGit(repoRoot, ["config", "--get", "remote.origin.url"]);
    repoId = remoteUrl ? normalizeGitRemoteUrl(remoteUrl) : makeLocalRepoId(repoRoot);
    branch =
      runGit(repoRoot, ["rev-parse", "--abbrev-ref", "HEAD"]) ??
      runGit(repoRoot, ["symbolic-ref", "--short", "HEAD"]);
    if (branch === "HEAD") {
      // Detached HEAD — use short SHA
      const sha = runGit(repoRoot, ["rev-parse", "--short", "HEAD"]);
      branch = sha ? `detached:${sha}` : null;
    }
  } else {
    repoId = makeLocalRepoId(resolvedCwd);
  }

  const ctx: RepoContext = { repoId, branch, repoRoot };
  repoCache.set(resolvedCwd, { ctx, expiresAt: now + CACHE_TTL_MS });
  return ctx;
}

export function clearRepoContextCache(): void {
  repoCache.clear();
}

/**
 * Normalizes a file path to a clean repo-relative POSIX path when inside repoRoot/cwd.
 */
export function normalizeTouchedFile(
  filePath: string,
  repoRoot?: string | null,
  cwd?: string | null
): string {
  const trimmed = filePath.trim();
  if (!trimmed) return "";

  const base = repoRoot ?? cwd ?? null;
  if (base && path.isAbsolute(trimmed)) {
    const rel = path.relative(path.resolve(base), path.resolve(trimmed));
    if (rel && !rel.startsWith("..") && !path.isAbsolute(rel)) {
      return rel.split(path.sep).join("/");
    }
  }

  return trimmed.replace(/\\/g, "/").replace(/^\.\//, "");
}

export function normalizeTouchedFiles(
  files: string[],
  repoRoot?: string | null,
  cwd?: string | null
): string[] {
  const set = new Set<string>();
  for (const f of files) {
    const normalized = normalizeTouchedFile(f, repoRoot, cwd);
    if (normalized) set.add(normalized);
  }
  return Array.from(set);
}
