import { describe, expect, it } from "vitest";
import { redactEvent, redactText, redactValue, type CanonicalEvent } from "../packages/core/index.js";

describe("Pre-L2 Secret Redactor", () => {
  it("redacts AWS keys, GitHub PATs, OpenAI/Anthropic/Google keys, and Bearer tokens", () => {
    const sample = [
      "aws=AKIAIOSFODNN7EXAMPLE",
      "gh=ghp_abcdefghijklmnopqrstuvwxyz1234567890",
      "gh_fg=github_pat_11ABCDEFG0123456789_abcdefghijklmnop",
      "anthropic=sk-ant-api03-abcdefghijklmnopqrstuvwxyz123456",
      "openai=sk-proj-abcdefghijklmnopqrstuvwxyz1234567890",
      "google=AIzaSyDaGmWKa4JsXZ-HjGw7ISLn_3namBGewQe",
      "auth=Authorization: Bearer eyJhbGciOiJIUzI1NiIsInR5cCI6IkpXVCJ9.eyJzdWIiOiIxMjM0NTY3ODkwIn0.abc123def456ghi789",
    ].join("\n");

    const redacted = redactText(sample);
    expect(redacted).not.toContain("AKIAIOSFODNN7EXAMPLE");
    expect(redacted).not.toContain("ghp_abcdef");
    expect(redacted).not.toContain("github_pat_");
    expect(redacted).not.toContain("sk-ant-api03");
    expect(redacted).not.toContain("sk-proj-abcdef");
    expect(redacted).not.toContain("AIzaSyDa");
    expect(redacted).not.toContain("eyJhbGci");

    expect(redacted).toContain("[REDACTED:aws_access_key]");
    expect(redacted).toContain("[REDACTED:github_token]");
    expect(redacted).toContain("[REDACTED:anthropic_key]");
    expect(redacted).toContain("[REDACTED:openai_key]");
    expect(redacted).toContain("[REDACTED:google_api_key]");
    expect(redacted).toContain("[REDACTED:jwt]");
  });

  it("redacts PEM private key blocks, database URLs with passwords, and .env secrets", () => {
    const sample = `
-----BEGIN RSA PRIVATE KEY-----
MIIEowIBAAKCAQEAn9FAKEKEYDATA1234567890
-----END RSA PRIVATE KEY-----
DATABASE_URL=postgres://admin:superSecretPass99@db.internal:5432/payments
REDIS_URL=redis://default:r3d1sPass@cache.local:6379
STRIPE_API_KEY=live_secret_value_99887766
NODE_ENV=production
PORT=4789
`;

    const redacted = redactText(sample);
    expect(redacted).toContain("[REDACTED:private_key]");
    expect(redacted).not.toContain("MIIEowIBAAK");
    expect(redacted).toContain("postgres://admin:[REDACTED:connection_secret]@db.internal:5432/payments");
    expect(redacted).not.toContain("superSecretPass99");
    expect(redacted).toContain("redis://default:[REDACTED:connection_secret]@cache.local:6379");
    expect(redacted).not.toContain("r3d1sPass");
    expect(redacted).not.toContain("live_secret_value_99887766");
    // Benign env vars remain intact
    expect(redacted).toContain("NODE_ENV=production");
    expect(redacted).toContain("PORT=4789");
  });

  it("recursively scrubs raw_payload and sensitive object keys in CanonicalEvent", () => {
    const event: CanonicalEvent = {
      external_event_id: "test:1",
      ts: "2026-08-20T10:00:00Z",
      user_id: "local",
      visibility: "private",
      agent_id: "claude-code",
      session_id: "sess_1",
      repo_id: "github.com/akash/payments",
      branch: "main",
      cwd: "/tmp/payments",
      event_type: "tool_result",
      trust_level: "verified_tool",
      files_touched: ["src/auth/token.ts"],
      searchable_text: "Token leaked: Bearer super_secret_bearer_token_12345",
      raw_payload: {
        nested: {
          api_key: "plain-secret-value-xyz",
          headers: { Authorization: "Bearer another_secret_token_99999" },
          safeField: "src/auth/token.ts",
        },
      },
    };

    const scrubbed = redactEvent(event);
    expect(scrubbed.searchable_text).toContain("[REDACTED:bearer_token]");
    expect(scrubbed.searchable_text).not.toContain("super_secret_bearer_token_12345");

    const nested = scrubbed.raw_payload.nested as Record<string, unknown>;
    expect(nested.api_key).toBe("[REDACTED:secret_field]");
    expect((nested.headers as Record<string, string>).Authorization).toContain(
      "[REDACTED:bearer_token]"
    );
    expect(nested.safeField).toBe("src/auth/token.ts");
  });

  it("handles deep nesting without throwing", () => {
    const val = redactValue({ a: [{ b: "clean text" }] });
    expect(val).toEqual({ a: [{ b: "clean text" }] });
  });
});
