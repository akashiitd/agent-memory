/**
 * Strict read-only SQL validator for `memory_sql`.
 * Defense-in-depth alongside SQLite `readOnly: true` + `PRAGMA query_only = ON`
 * and PostgreSQL `agent_reader` role + `READ ONLY` transaction.
 */

const FORBIDDEN_KEYWORDS = new Set([
  "INSERT",
  "UPDATE",
  "DELETE",
  "DROP",
  "ALTER",
  "CREATE",
  "REPLACE",
  "ATTACH",
  "DETACH",
  "PRAGMA",
  "VACUUM",
  "REINDEX",
  "LOAD_EXTENSION",
  "GRANT",
  "REVOKE",
  "TRUNCATE",
  "COPY",
  "CALL",
  "DO",
  "SET",
  "BEGIN",
  "COMMIT",
  "ROLLBACK",
  "SAVEPOINT",
  "RELEASE",
  "ANALYZE",
  "LOCK",
  "EXPLAIN",
  "EXECUTE",
  "PREPARE",
  "DEALLOCATE",
]);

/**
 * Strips SQL comments and string/quoted-identifier literals, returning
 * structural tokens for validation while preserving the original query for execution.
 */
function stripLiteralsAndComments(sql: string): string {
  let out = "";
  let i = 0;
  const n = sql.length;

  while (i < n) {
    const ch = sql[i]!;
    const next = sql[i + 1];

    // Line comment --
    if (ch === "-" && next === "-") {
      i += 2;
      while (i < n && sql[i] !== "\n") i++;
      out += " ";
      continue;
    }

    // Block comment /* ... */
    if (ch === "/" && next === "*") {
      i += 2;
      while (i < n && !(sql[i] === "*" && sql[i + 1] === "/")) i++;
      i += 2;
      out += " ";
      continue;
    }

    // Single-quoted string literal
    if (ch === "'") {
      i++;
      while (i < n) {
        if (sql[i] === "'" && sql[i + 1] === "'") {
          i += 2;
        } else if (sql[i] === "'") {
          i++;
          break;
        } else {
          i++;
        }
      }
      out += " '' ";
      continue;
    }

    // Double-quoted identifier
    if (ch === '"') {
      i++;
      while (i < n) {
        if (sql[i] === '"' && sql[i + 1] === '"') {
          i += 2;
        } else if (sql[i] === '"') {
          i++;
          break;
        } else {
          i++;
        }
      }
      out += ' "" ';
      continue;
    }

    out += ch;
    i++;
  }

  return out;
}

export function validateReadOnlySql(rawSql: string): string {
  const trimmed = rawSql.trim();
  if (!trimmed) {
    throw new Error("SQL query must not be empty.");
  }

  const stripped = stripLiteralsAndComments(trimmed).trim();
  if (!stripped) {
    throw new Error("SQL query contains no executable statement.");
  }

  // Strip a single optional trailing semicolon, then forbid any remaining semicolons
  const withoutTrailingSemi = stripped.replace(/;\s*$/, "");
  if (withoutTrailingSemi.includes(";")) {
    throw new Error("Multi-statement SQL queries are forbidden in memory_sql.");
  }

  const tokens = withoutTrailingSemi
    .toUpperCase()
    .split(/[^A-Z0-9_]+/)
    .filter(Boolean);

  const first = tokens[0];
  if (first !== "SELECT" && first !== "WITH") {
    throw new Error(
      `Only read-only SELECT / WITH queries are permitted (got '${first ?? "empty"}').`
    );
  }

  for (const token of tokens) {
    if (FORBIDDEN_KEYWORDS.has(token)) {
      throw new Error(`Forbidden SQL keyword in read-only query: ${token}`);
    }
  }

  // Also reject SQLite dangerous functions like load_extension(...)
  if (/\bLOAD_EXTENSION\s*\(/i.test(withoutTrailingSemi)) {
    throw new Error("LOAD_EXTENSION is forbidden in memory_sql.");
  }

  // Return clean single statement without trailing semicolon
  return trimmed.replace(/;\s*$/, "");
}

/**
 * Truncates rows to maxRows and maxBytes (serialized JSON estimate) so
 * memory_sql never blows up an agent's context window.
 */
export function enforceSqlResultBudget(
  columns: string[],
  allRows: unknown[][],
  maxRows = 100,
  maxBytes = 32 * 1024
): { columns: string[]; rows: unknown[][]; truncated: boolean } {
  const rows: unknown[][] = [];
  let bytes = JSON.stringify(columns).length;
  let truncated = false;

  for (let i = 0; i < allRows.length; i++) {
    if (rows.length >= maxRows) {
      truncated = true;
      break;
    }
    const row = allRows[i]!;
    const rowSize = JSON.stringify(row).length;
    if (rows.length > 0 && bytes + rowSize > maxBytes) {
      truncated = true;
      break;
    }
    rows.push(row);
    bytes += rowSize;
  }

  return { columns, rows, truncated };
}

/**
 * Wraps a validated read-only SELECT/WITH SQL statement with table-shadowing CTEs
 * so all reads over L2/L1 tables are strictly clamped to `seq <= maxSeq`
 * (zero future leakage during closed-loop replay evaluation).
 */
export function applyWatermarkClamping(
  validatedSql: string,
  maxSeq: number,
  schemaPrefix: "main" | "public" = "main"
): string {
  const safeSeq = Math.max(0, Math.floor(maxSeq));
  const prefix = schemaPrefix;
  const clampCtes = [
    `events AS (SELECT * FROM ${prefix}.events WHERE seq <= ${safeSeq})`,
    `episode_summaries AS (SELECT * FROM ${prefix}.episode_summaries WHERE end_seq <= ${safeSeq})`,
    `file_history_index AS (SELECT * FROM ${prefix}.file_history_index WHERE end_seq <= ${safeSeq})`,
    `error_resolutions AS (SELECT * FROM ${prefix}.error_resolutions WHERE end_seq <= ${safeSeq})`,
    `events_vec AS (SELECT * FROM ${prefix}.events_vec WHERE seq <= ${safeSeq})`,
    `episodes_vec AS (SELECT * FROM ${prefix}.episodes_vec WHERE episode_id IN (SELECT episode_id FROM ${prefix}.episode_summaries WHERE end_seq <= ${safeSeq}))`,
  ].join(", ");

  // Handle leading comments + WITH [RECURSIVE]
  const withRecursiveMatch = /^(\s*(?:--[^\n]*\n|\/\*[\s\S]*?\*\/\s*)*)WITH\s+RECURSIVE\s+/i.exec(
    validatedSql
  );
  if (withRecursiveMatch) {
    const rest = validatedSql.slice(withRecursiveMatch[0].length);
    return `WITH RECURSIVE ${clampCtes}, ${rest}`;
  }

  const withMatch = /^(\s*(?:--[^\n]*\n|\/\*[\s\S]*?\*\/\s*)*)WITH\s+/i.exec(validatedSql);
  if (withMatch) {
    const rest = validatedSql.slice(withMatch[0].length);
    return `WITH ${clampCtes}, ${rest}`;
  }

  return `WITH ${clampCtes} ${validatedSql}`;
}
