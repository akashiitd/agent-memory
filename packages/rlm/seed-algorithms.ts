import type { SaveAlgorithmInput } from "../core/index.js";

/**
 * 4 built-in starter retrieval algorithms (Part 2 Section 5.5) idempotently seeded on startup.
 * Each recipe uses semantic vector search + parallel `infer.run()` map-reduce when configured,
 * and gracefully falls back to deterministic extraction when running 100% offline.
 */
export const SEED_RETRIEVAL_ALGORITHMS: Array<Omit<SaveAlgorithmInput, "author_agent_id" | "status">> = [
  {
    slug: "find-standing-user-conventions",
    title: "Find Standing User Conventions (Style-Based Transfer)",
    intent_description:
      "Discover unstated cross-repo user preferences, PR/coding conventions, and standing rules dropped in past wrap-up or feedback messages across all repositories.",
    trigger_tags: ["conventions", "preferences", "style", "pr", "transfer", "rules", "wrap-up"],
    scope_type: "global",
    scope_id: "global",
    params_schema: {
      type: "object",
      properties: {
        taskHint: {
          type: "string",
          description: "Optional description of the current task (e.g. 'open a PR', 'write tests')",
        },
        limit: {
          type: "number",
          description: "Max candidate messages to scan off-context (default 80)",
        },
      },
    },
    code: `
const limit = Math.max(10, Math.min(Number(params.limit || 80), 400));
const taskHint = String(params.taskHint || "standing user conventions and future task preferences");

// 1. Style-based semantic recall (finds wrap-up rules phrased with totally different topic words)
const styleCue = "Looks good ship it. Also for future tasks remember my standing convention and rule for " + taskHint;
const vecRes = await threads.vecSearch(styleCue, {
  target: "events",
  allRepos: true,
  eventTypes: ["user_msg", "decision"],
  recencyWeight: 0.15,
  limit: Math.min(limit, 40),
});

// 2. Broad deterministic SQL scan over user messages & explicit decisions across all repos
const sqlRes = await threads.query(
  "SELECT seq, ts, repo_id, agent_id, session_id, event_type, trust_level, searchable_text " +
  "FROM events WHERE event_type IN ('user_msg', 'decision') " +
  "ORDER BY seq DESC LIMIT " + limit
);

// 3. Merge & dedupe off-context in state
const cueRegex = /\\b(always|never|for future|convention|standing rule|remember to|going forward|from now on|make sure|prefer|must include|every pr|every commit)\\b/i;
const combined = utils.dedupe(
  [...(vecRes.hits || []), ...sqlRes.rows],
  (r) => String(r.seq)
);
const candidates = combined.filter(
  (r) => cueRegex.test(String(r.searchable_text || "")) || (typeof r.cosine_score === "number" && r.cosine_score >= 0.45)
);
state.conventionCandidates = candidates;

if (candidates.length === 0) {
  return { rules: [], scanned: combined.length, mode: vecRes.available ? "hybrid" : "deterministic" };
}

// 4. Parallel map-reduce distillation via infer.run() when sub-model is available
const batches = utils.chunk(candidates, 12);
try {
  const extracted = await Promise.all(
    batches.map((batch) => {
      const text = batch
        .map((r) => "[seq " + r.seq + " | repo:" + (r.repo_id || "global") + " | " + r.trust_level + "] " + utils.truncate(r.searchable_text, 600))
        .join("\\n");
      return infer.run(
        "Extract durable standing user rules or conventions relevant to: " + taskHint + "\\n\\nMessages:\\n" + text,
        {
          schema: {
            type: "object",
            properties: {
              rules: {
                type: "array",
                items: {
                  type: "object",
                  properties: {
                    rule: { type: "string" },
                    seq: { type: "number" },
                    repo_id: { type: "string" },
                  },
                },
              },
            },
            required: ["rules"],
          },
        }
      );
    })
  );
  const rules = utils.dedupe(
    extracted.flatMap((e) => (Array.isArray(e.rules) ? e.rules : [])),
    (r) => String(r.rule || "").toLowerCase().trim()
  );
  return {
    rules: rules.slice(0, 20),
    scanned: combined.length,
    candidates: candidates.length,
    mode: vecRes.available ? "hybrid-rlm" : "sql-rlm",
  };
} catch {
  // Offline deterministic fallback
  return {
    rules: candidates.slice(0, 15).map((r) => ({
      rule: utils.truncate(String(r.searchable_text || "").trim(), 240),
      seq: r.seq,
      repo_id: r.repo_id || "global",
    })),
    scanned: combined.length,
    candidates: candidates.length,
    mode: "deterministic-fallback",
  };
}
`.trim(),
  },
  {
    slug: "contrast-accepted-vs-rejected-runs",
    title: "Contrast Accepted vs. Rejected Sessions (Pos/Neg Transfer)",
    intent_description:
      "Partition past sessions touching a topic or file into accepted (passing tests/commits/approvals) vs rejected (failures/corrections) and extract exact failure-avoidance rules.",
    trigger_tags: ["contrast", "failures", "tests", "accepted", "rejected", "debugging", "rules"],
    scope_type: "global",
    scope_id: "global",
    params_schema: {
      type: "object",
      properties: {
        topic: { type: "string", description: "Topic keyword or symbol to filter sessions" },
        filePath: { type: "string", description: "Optional repo-relative file path" },
        repoId: { type: "string", description: "Optional repo_id scope" },
      },
    },
    code: `
const topic = String(params.topic || params.filePath || "").trim();
const repoId = params.repoId ? String(params.repoId) : null;

// 1. Gather candidate events touching topic/file
let seedHits = [];
if (topic) {
  seedHits = await threads.search(topic, { repoId, allRepos: !repoId, limit: 80 });
}
const sessionIds = utils.dedupe(seedHits.map((h) => h.session_id).filter(Boolean)).slice(0, 24);

let allRows = [];
if (sessionIds.length > 0) {
  const inClause = sessionIds.map((id) => "'" + String(id).replace(/'/g, "''") + "'").join(", ");
  const q = await threads.query(
    "SELECT seq, session_id, agent_id, repo_id, event_type, trust_level, searchable_text " +
    "FROM events WHERE session_id IN (" + inClause + ") ORDER BY seq ASC"
  );
  allRows = q.rows;
} else {
  const q = await threads.query(
    "SELECT seq, session_id, agent_id, repo_id, event_type, trust_level, searchable_text " +
    "FROM events ORDER BY seq DESC LIMIT 200"
  );
  allRows = q.rows.reverse();
}

// 2. Partition sessions into accepted (pos) vs rejected/failed (neg) off-context
const bySession = new Map();
for (const row of allRows) {
  const sid = String(row.session_id);
  if (!bySession.has(sid)) bySession.set(sid, []);
  bySession.get(sid).push(row);
}

const posRegex = /\\b(pass(?:ed)?|all tests passed|approved|lgtm|looks good|merged|fixed|resolved|0 failed)\\b/i;
const negRegex = /\\b(fail(?:ed)?|rejected|error|exception|wrong|revert|broken|do not|don't|missing)\\b/i;

const pos = [];
const neg = [];
for (const [sid, evs] of bySession.entries()) {
  const tail = evs.slice(-4);
  const tailText = tail.map((e) => String(e.searchable_text || "")).join(" ");
  const summary = {
    session_id: sid,
    agent_id: evs[0] ? evs[0].agent_id : "unknown",
    start_seq: evs[0] ? evs[0].seq : 0,
    end_seq: evs[evs.length - 1] ? evs[evs.length - 1].seq : 0,
    tail: tail.map((e) => "[" + e.event_type + " seq " + e.seq + "] " + utils.truncate(e.searchable_text, 280)).join(" | "),
  };
  if (posRegex.test(tailText) && !negRegex.test(String(tail[tail.length - 1]?.searchable_text || ""))) {
    pos.push(summary);
  } else if (negRegex.test(tailText)) {
    neg.push(summary);
  }
}

state.contrastPartitions = { pos, neg };

try {
  const prompt =
    "Compare ACCEPTED vs REJECTED past runs for '" + (topic || "recent tasks") + "' and extract concrete rules to succeed and avoid past failures.\\n\\n" +
    "ACCEPTED (" + pos.length + "):\\n" + pos.slice(0, 10).map((p) => "- " + p.tail).join("\\n") + "\\n\\n" +
    "REJECTED (" + neg.length + "):\\n" + neg.slice(0, 10).map((n) => "- " + n.tail).join("\\n");
  const distilled = await infer.run(prompt, {
    schema: {
      type: "object",
      properties: {
        do_rules: { type: "array", items: { type: "string" } },
        avoid_rules: { type: "array", items: { type: "string" } },
        evidence_seqs: { type: "array", items: { type: "number" } },
      },
      required: ["do_rules", "avoid_rules"],
    },
  });
  return {
    topic,
    accepted_sessions: pos.length,
    rejected_sessions: neg.length,
    ...distilled,
    mode: "rlm-contrast",
  };
} catch {
  return {
    topic,
    accepted_sessions: pos.length,
    rejected_sessions: neg.length,
    accepted_examples: pos.slice(0, 5),
    rejected_examples: neg.slice(0, 5),
    mode: "deterministic-fallback",
  };
}
`.trim(),
  },
  {
    slug: "trace-file-evolution-and-gotchas",
    title: "Trace Cross-Agent File Evolution & Gotchas",
    intent_description:
      "Inspect file_history_index and raw L2 events touching a specific file across all agents to summarize why tricky code exists, past bugs fixed, and invariants to preserve.",
    trigger_tags: ["file", "history", "evolution", "gotchas", "invariants", "bugs", "cross-agent"],
    scope_type: "global",
    scope_id: "global",
    params_schema: {
      type: "object",
      properties: {
        filePath: { type: "string", description: "Repo-relative file path (e.g. src/auth/token.ts)" },
        repoId: { type: "string", description: "Optional normalized repo_id" },
      },
      required: ["filePath"],
    },
    code: `
const filePath = String(params.filePath || "").replace(/\\\\/g, "/").replace(/^\\.\\//, "").trim();
if (!filePath) throw new Error("params.filePath is required.");
const escaped = filePath.replace(/'/g, "''");

const fh = await threads.query(
  "SELECT id, repo_id, file_path, agent_id, start_seq, end_seq, action_note, ts " +
  "FROM file_history_index WHERE file_path = '" + escaped + "' OR file_path LIKE '%" + escaped + "' " +
  "ORDER BY end_seq ASC LIMIT 200"
);

const ev = await threads.query(
  "SELECT seq, ts, agent_id, session_id, event_type, trust_level, searchable_text " +
  "FROM events WHERE files_json LIKE '%" + escaped + "%' ORDER BY seq ASC LIMIT 300"
);

state.fileEvolution = { filePath, historyCount: fh.rows.length, eventCount: ev.rows.length, events: ev.rows };

if (ev.rows.length === 0 && fh.rows.length === 0) {
  return { filePath, summary: "No recorded history found for this file.", events_found: 0 };
}

const agents = utils.dedupe(ev.rows.map((r) => r.agent_id).concat(fh.rows.map((r) => r.agent_id)));
const batches = utils.chunk(ev.rows, 15);

try {
  const summaries = await Promise.all(
    batches.map((batch) =>
      infer.run(
        "Summarize key changes, bug fixes, and invariants for file '" + filePath + "':\\n" +
        batch.map((r) => "[seq " + r.seq + " | " + r.agent_id + " | " + r.event_type + "] " + utils.truncate(r.searchable_text, 400)).join("\\n"),
        {
          schema: {
            type: "object",
            properties: {
              milestones: { type: "array", items: { type: "string" } },
              gotchas: { type: "array", items: { type: "string" } },
            },
            required: ["milestones", "gotchas"],
          },
        }
      )
    )
  );
  return {
    filePath,
    agents,
    events_found: ev.rows.length,
    milestones: utils.dedupe(summaries.flatMap((s) => s.milestones || [])).slice(0, 15),
    gotchas: utils.dedupe(summaries.flatMap((s) => s.gotchas || [])).slice(0, 15),
    mode: "rlm-map-reduce",
  };
} catch {
  return {
    filePath,
    agents,
    events_found: ev.rows.length,
    timeline: ev.rows.slice(-15).map((r) => ({
      seq: r.seq,
      ts: r.ts,
      agent_id: r.agent_id,
      event_type: r.event_type,
      note: utils.truncate(r.searchable_text, 200),
    })),
    mode: "deterministic-fallback",
  };
}
`.trim(),
  },
  {
    slug: "trace-post-migration-schema-tail",
    title: "Trace Post-Migration Schema & API Tail",
    intent_description:
      "Locate the latest schema/config migration event (SQL migrations, prisma, drizzle, package.json) and slice all events strictly after that seq to return current ground-truth column and API names.",
    trigger_tags: ["schema", "migration", "sql", "prisma", "drizzle", "temporal", "tail", "breaking-change"],
    scope_type: "global",
    scope_id: "global",
    params_schema: {
      type: "object",
      properties: {
        repoId: { type: "string", description: "Optional repo_id scope" },
        keyword: { type: "string", description: "Optional schema/API keyword (default 'migration')" },
      },
    },
    code: `
const repoId = params.repoId ? String(params.repoId) : null;
const keyword = String(params.keyword || "migration").trim();
const repoFilter = repoId ? " AND repo_id = '" + repoId.replace(/'/g, "''") + "'" : "";

// 1. Find latest migration/schema change event
const migRes = await threads.query(
  "SELECT seq, ts, agent_id, event_type, files_json, searchable_text FROM events " +
  "WHERE (files_json LIKE '%migration%' OR files_json LIKE '%schema%' OR files_json LIKE '%prisma%' OR files_json LIKE '%drizzle%' OR lower(searchable_text) LIKE '%alter table%' OR lower(searchable_text) LIKE '%renamed column%' OR lower(searchable_text) LIKE '%create table%')" +
  repoFilter +
  " ORDER BY seq DESC LIMIT 20"
);

const latestMigration = migRes.rows[0] || null;
const pivotSeq = latestMigration ? Number(latestMigration.seq) : 0;

// 2. Slice all events strictly at/after the migration pivot seq
const tailRes = await threads.query(
  "SELECT seq, ts, agent_id, event_type, files_json, searchable_text FROM events " +
  "WHERE seq >= " + pivotSeq + repoFilter + " ORDER BY seq ASC LIMIT 200"
);

state.schemaTail = { pivotSeq, latestMigration, tailCount: tailRes.rows.length };

if (!latestMigration) {
  return { pivot_seq: 0, note: "No migration events detected.", recent_events: tailRes.rows.slice(-10) };
}

try {
  const distilled = await infer.run(
    "Identify the CURRENT post-migration schema, column names, and API contracts strictly from events at/after seq " + pivotSeq + " (focus: " + keyword + "). Ignore superseded pre-migration names.\\n\\n" +
    tailRes.rows.slice(0, 40).map((r) => "[seq " + r.seq + " | " + r.event_type + "] " + utils.truncate(r.searchable_text, 350)).join("\\n"),
    {
      schema: {
        type: "object",
        properties: {
          current_schema_facts: { type: "array", items: { type: "string" } },
          deprecated_names: { type: "array", items: { type: "string" } },
        },
        required: ["current_schema_facts"],
      },
    }
  );
  return {
    pivot_seq: pivotSeq,
    migration_ts: latestMigration.ts,
    tail_events_scanned: tailRes.rows.length,
    ...distilled,
    mode: "rlm-schema-tail",
  };
} catch {
  return {
    pivot_seq: pivotSeq,
    migration_ts: latestMigration.ts,
    migration_event: utils.truncate(latestMigration.searchable_text, 280),
    tail_events_scanned: tailRes.rows.length,
    post_migration_events: tailRes.rows.slice(0, 15).map((r) => ({
      seq: r.seq,
      event_type: r.event_type,
      text: utils.truncate(r.searchable_text, 220),
    })),
    mode: "deterministic-fallback",
  };
}
`.trim(),
  },
];
