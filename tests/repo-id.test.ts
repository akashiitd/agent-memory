import { execFileSync } from "node:child_process";
import { mkdtempSync, rmSync } from "node:fs";
import os from "node:os";
import path from "node:path";
import { afterEach, describe, expect, it } from "vitest";
import {
  clearRepoContextCache,
  makeLocalRepoId,
  normalizeGitRemoteUrl,
  normalizeTouchedFiles,
  resolveRepoContext,
} from "../packages/core/index.js";

describe("Deterministic repo_id & path resolution", () => {
  const tmpDirs: string[] = [];

  afterEach(() => {
    clearRepoContextCache();
    for (const d of tmpDirs.splice(0)) {
      rmSync(d, { recursive: true, force: true });
    }
  });

  it("normalizes SSH, HTTPS, port, and credentialed git remote URLs identically", () => {
    expect(normalizeGitRemoteUrl("git@github.com:Akash/Payments-API.git")).toBe(
      "github.com/akash/payments-api"
    );
    expect(normalizeGitRemoteUrl("https://github.com/Akash/Payments-API.git")).toBe(
      "github.com/akash/payments-api"
    );
    expect(normalizeGitRemoteUrl("https://user:token123@github.com/Akash/Payments-API")).toBe(
      "github.com/akash/payments-api"
    );
    expect(normalizeGitRemoteUrl("ssh://git@gitlab.com:2222/Org/Sub/Repo.git")).toBe(
      "gitlab.com/org/sub/repo"
    );
  });

  it("resolves git remote origin and branch from a real git repository", () => {
    const dir = mkdtempSync(path.join(os.tmpdir(), "agent-mem-repo-"));
    tmpDirs.push(dir);
    execFileSync("git", ["init", "-b", "feat/token-refresh"], { cwd: dir });
    execFileSync(
      "git",
      ["remote", "add", "origin", "git@github.com:Akash/Payments-API.git"],
      { cwd: dir }
    );

    const ctx = resolveRepoContext(dir, { bypassCache: true });
    expect(ctx.repoId).toBe("github.com/akash/payments-api");
    expect(ctx.branch).toBe("feat/token-refresh");
    expect(ctx.repoRoot).toBeTruthy();
  });

  it("falls back to local:<sha256[:16]> when no git remote exists", () => {
    const dir = mkdtempSync(path.join(os.tmpdir(), "agent-mem-local-"));
    tmpDirs.push(dir);

    const ctx = resolveRepoContext(dir, { bypassCache: true });
    expect(ctx.repoId).toMatch(/^local:[0-9a-f]{16}$/);
    expect(ctx.repoId).toBe(makeLocalRepoId(dir));
    expect(ctx.branch).toBeNull();
  });

  it("normalizes touched file paths relative to repo root", () => {
    const files = normalizeTouchedFiles(
      [
        "/repo/src/auth/token.ts",
        "./tests/auth.test.ts",
        "/repo/src/auth/token.ts",
        "src\\utils\\hash.ts",
      ],
      "/repo"
    );
    expect(files).toEqual([
      "src/auth/token.ts",
      "tests/auth.test.ts",
      "src/utils/hash.ts",
    ]);
  });
});
