import type { CanonicalEvent } from "./types.js";

export interface RedactionRule {
  name: string;
  pattern: RegExp;
  replace: (match: string, ...groups: string[]) => string;
}

/**
 * Deterministic pre-L2 secret scrubbing rules.
 * Runs BEFORE anything is written to L2 or FTS5 so secrets never hit disk.
 */
export const SECRET_RULES: RedactionRule[] = [
  // PEM / SSH Private Key blocks (multiline)
  {
    name: "private_key",
    pattern:
      /-----BEGIN [A-Z0-9 ]*PRIVATE KEY-----[\s\S]*?-----END [A-Z0-9 ]*PRIVATE KEY-----/g,
    replace: () => "[REDACTED:private_key]",
  },
  // Connection strings with embedded password: scheme://user:password@host
  {
    name: "connection_secret",
    pattern:
      /\b((?:postgres(?:ql)?|mysql|mariadb|mongodb(?:\+srv)?|redis|rediss|amqp|amqps|mssql|sqlserver):\/\/[^/\s:@]+:)([^@\s/]+)(@[^\s"'`]+)/gi,
    replace: (_m, prefix: string, _secret: string, suffix: string) =>
      `${prefix}[REDACTED:connection_secret]${suffix}`,
  },
  // AWS Access Key IDs
  {
    name: "aws_access_key",
    pattern: /\b((?:AKIA|ASIA|ABIA|ACCA)[0-9A-Z]{16})\b/g,
    replace: () => "[REDACTED:aws_access_key]",
  },
  // AWS Secret Access Key assignments
  {
    name: "aws_secret_key",
    pattern:
      /\b(aws_secret_access_key\s*[:=]\s*["']?)([A-Za-z0-9/+=]{32,})(["']?)/gi,
    replace: (_m, prefix: string, _secret: string, suffix: string) =>
      `${prefix}[REDACTED:aws_secret_key]${suffix}`,
  },
  // GitHub PATs & fine-grained tokens
  {
    name: "github_token",
    pattern: /\b(?:github_pat_[A-Za-z0-9_]{20,}|gh[pousr]_[A-Za-z0-9]{20,})\b/g,
    replace: () => "[REDACTED:github_token]",
  },
  // Anthropic API keys
  {
    name: "anthropic_key",
    pattern: /\bsk-ant-[A-Za-z0-9_-]{20,}\b/g,
    replace: () => "[REDACTED:anthropic_key]",
  },
  // OpenAI API keys (project/service/legacy)
  {
    name: "openai_key",
    pattern: /\bsk-(?:proj-|svcacct-)?[A-Za-z0-9_-]{20,}\b/g,
    replace: () => "[REDACTED:openai_key]",
  },
  // Google API keys
  {
    name: "google_api_key",
    pattern: /\bAIza[0-9A-Za-z_-]{35}\b/g,
    replace: () => "[REDACTED:google_api_key]",
  },
  // Slack tokens
  {
    name: "slack_token",
    pattern: /\bxox[baprs]-[0-9A-Za-z-]{10,}\b/g,
    replace: () => "[REDACTED:slack_token]",
  },
  // Stripe live/test secret keys
  {
    name: "stripe_key",
    pattern: /\b[sr]k_(?:live|test)_[0-9A-Za-z]{16,}\b/g,
    replace: () => "[REDACTED:stripe_key]",
  },
  // npm tokens
  {
    name: "npm_token",
    pattern: /\bnpm_[A-Za-z0-9]{20,}\b/g,
    replace: () => "[REDACTED:npm_token]",
  },
  // JWTs (header.payload.signature starting with eyJ)
  {
    name: "jwt",
    pattern: /\beyJ[A-Za-z0-9_-]{10,}\.eyJ[A-Za-z0-9_-]{10,}\.[A-Za-z0-9_-]{10,}\b/g,
    replace: () => "[REDACTED:jwt]",
  },
  // HTTP Bearer / Basic Authorization headers
  {
    name: "bearer_token",
    pattern: /\b(Bearer\s+)([A-Za-z0-9._~+/=-]{16,})/gi,
    replace: (_m, prefix: string) => `${prefix}[REDACTED:bearer_token]`,
  },
  {
    name: "basic_auth",
    pattern: /\b(Basic\s+)([A-Za-z0-9+/=]{12,})/g,
    replace: (_m, prefix: string) => `${prefix}[REDACTED:basic_auth]`,
  },
  // .env style sensitive KEY=value assignments (only sensitive key names so benign configs survive)
  {
    name: "env_secret",
    pattern:
      /(^|[\s;])([A-Z][A-Z0-9_]*(?:SECRET|TOKEN|API_KEY|APIKEY|PASSWORD|PASSWD|PRIVATE_KEY|ACCESS_KEY|AUTH_KEY|CLIENT_SECRET|SIGNING_KEY)[A-Z0-9_]*\s*=\s*["']?)([^\s"'`\n#]{6,})(["']?)/gm,
    replace: (_m, lead: string, prefix: string, val: string, suffix: string) => {
      // Avoid double-redacting values that already became [REDACTED:...]
      if (val.startsWith("[REDACTED:")) return `${lead}${prefix}${val}${suffix}`;
      return `${lead}${prefix}[REDACTED:env_secret]${suffix}`;
    },
  },
];

export function redactText(input: string): string {
  if (!input) return input;
  let result = input;
  for (const rule of SECRET_RULES) {
    rule.pattern.lastIndex = 0;
    result = result.replace(rule.pattern, rule.replace as (...args: string[]) => string);
  }
  return result;
}

const SENSITIVE_OBJECT_KEY =
  /(?:^|_|-)(?:password|passwd|secret|token|api[_-]?key|private[_-]?key|access[_-]?key|authorization|cookie|credential)$/i;

export function redactValue(value: unknown, keyHint?: string, depth = 0): unknown {
  if (depth > 32) return "[REDACTED:max_depth]";

  if (typeof value === "string") {
    if (
      keyHint &&
      SENSITIVE_OBJECT_KEY.test(keyHint) &&
      value.length >= 6 &&
      !value.startsWith("[REDACTED:")
    ) {
      // Check if specific detector applies first; otherwise mark generic secret
      const specific = redactText(value);
      return specific !== value ? specific : "[REDACTED:secret_field]";
    }
    return redactText(value);
  }

  if (Array.isArray(value)) {
    return value.map((item) => redactValue(item, undefined, depth + 1));
  }

  if (value !== null && typeof value === "object") {
    const out: Record<string, unknown> = {};
    for (const [k, v] of Object.entries(value as Record<string, unknown>)) {
      out[k] = redactValue(v, k, depth + 1);
    }
    return out;
  }

  return value;
}

export function redactEvent(event: CanonicalEvent): CanonicalEvent {
  return {
    ...event,
    searchable_text: redactText(event.searchable_text),
    raw_payload: redactValue(event.raw_payload) as Record<string, unknown>,
  };
}
