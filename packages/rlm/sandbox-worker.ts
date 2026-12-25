import vm from "node:vm";

const FORBIDDEN_CODE_PATTERNS: Array<{ pattern: RegExp; reason: string }> = [
  { pattern: /\brequire\s*\(/, reason: "require() is forbidden in sandboxed RLM scripts." },
  { pattern: /\bprocess\s*\./, reason: "process access is forbidden in sandboxed RLM scripts." },
  { pattern: /\bchild_process\b/, reason: "child_process is forbidden in sandboxed RLM scripts." },
  { pattern: /\bimport\s*\(/, reason: "Dynamic import() is forbidden in sandboxed RLM scripts." },
  { pattern: /\bworker_threads\b/, reason: "worker_threads is forbidden in sandboxed RLM scripts." },
  { pattern: /\bnode:[a-z_]+\b/, reason: "Node built-in module specifiers are forbidden." },
  {
    pattern: /\b(?:globalThis|global)\s*\[\s*['"]process['"]\s*\]/,
    reason: "Indirect process access is forbidden.",
  },
];

export interface CodeValidationResult {
  valid: boolean;
  error?: string;
}

/**
 * Static safety & syntax pre-check used by `memory_algo_save` (and optional pre-flight).
 * Defense-in-depth alongside worker_threads + node:vm runtime isolation.
 */
export function validateSandboxCode(code: string): CodeValidationResult {
  if (typeof code !== "string" || !code.trim()) {
    return { valid: false, error: "Code must be a non-empty JavaScript string." };
  }
  if (code.length > 64 * 1024) {
    return { valid: false, error: "Code exceeds 64 KB maximum size." };
  }

  for (const rule of FORBIDDEN_CODE_PATTERNS) {
    if (rule.pattern.test(code)) {
      return { valid: false, error: rule.reason };
    }
  }

  // Parse-only syntax check inside an async function wrapper (never executes)
  try {
    new vm.Script(
      `(async function(state, params, threads, infer, algos, utils, console) {\n"use strict";\n${code}\n})`,
      { filename: "algo-validation.js" }
    );
  } catch (err) {
    return {
      valid: false,
      error: `JavaScript syntax error: ${err instanceof Error ? err.message : String(err)}`,
    };
  }

  return { valid: true };
}

/**
 * Self-contained worker_threads bootstrap source executed via `new Worker(SANDBOX_WORKER_SOURCE, { eval: true })`.
 * Runs user code inside an isolated `node:vm` context with:
 *   - `codeGeneration: { strings: false, wasm: false }` (blocks eval / Function constructor escapes)
 *   - `importModuleDynamically` rejecting all dynamic imports
 *   - All bridge functions, Promises, Errors, and JSON objects created strictly inside the VM realm
 *     so zero host-realm constructors can ever leak into user code.
 */
export const SANDBOX_WORKER_SOURCE = `
"use strict";
const { parentPort, workerData } = require("node:worker_threads");
const vm = require("node:vm");

const pendingRpc = new Map();
let nextRpcId = 1;

parentPort.on("message", (msg) => {
  if (!msg || typeof msg !== "object" || msg.type !== "rpc_res") return;
  const entry = pendingRpc.get(msg.id);
  if (!entry) return;
  pendingRpc.delete(msg.id);
  if (msg.ok) {
    entry.onResolve(String(msg.dataJson ?? "null"));
  } else {
    entry.onReject(String(msg.error ?? "RPC call failed"));
  }
});

function outerRpcInvoke(method, argsJson, onResolve, onReject) {
  const id = nextRpcId++;
  pendingRpc.set(id, { onResolve, onReject });
  parentPort.postMessage({
    type: "rpc_req",
    id,
    method: String(method),
    argsJson: String(argsJson),
  });
}

const VM_BOOTSTRAP_CODE = \`
(function bootstrap(rpcInvoke, initialStateJson, paramsJson) {
  "use strict";

  function sanitizeForJson(value, ancestors) {
    if (typeof value === "bigint") return Number(value);
    if (typeof value === "function" || typeof value === "symbol") return undefined;
    if (value === null || typeof value !== "object") return value;
    if (ancestors.has(value)) return "[Circular]";
    ancestors.add(value);
    try {
      if (Array.isArray(value)) {
        const arr = new Array(value.length);
        for (let i = 0; i < value.length; i++) {
          const item = sanitizeForJson(value[i], ancestors);
          arr[i] = item === undefined ? null : item;
        }
        return arr;
      }
      const out = {};
      const keys = Object.keys(value);
      for (let i = 0; i < keys.length; i++) {
        const k = keys[i];
        const v = sanitizeForJson(value[k], ancestors);
        if (v !== undefined) out[k] = v;
      }
      return out;
    } finally {
      ancestors.delete(value);
    }
  }

  function safeStringify(value) {
    return JSON.stringify(sanitizeForJson(value, new Set()));
  }

  function callRpc(method, args) {
    return new Promise(function (resolve, reject) {
      let argsJson;
      try {
        argsJson = safeStringify(args);
      } catch (e) {
        reject(new Error("Failed to serialize arguments for " + method + ": " + String(e)));
        return;
      }
      rpcInvoke(
        method,
        argsJson,
        function (okJson) {
          try {
            resolve(JSON.parse(okJson));
          } catch (e) {
            reject(new Error("Failed to parse RPC result: " + String(e)));
          }
        },
        function (errMsg) {
          reject(new Error(String(errMsg)));
        }
      );
    });
  }

  const state = JSON.parse(initialStateJson || "{}");
  const params = Object.freeze(JSON.parse(paramsJson || "{}"));
  const logs = [];

  function pushLog(level, args) {
    if (logs.length >= 200) return;
    const text = args
      .map(function (a) {
        if (typeof a === "string") return a;
        try { return safeStringify(a); } catch { return String(a); }
      })
      .join(" ")
      .slice(0, 1000);
    logs.push(level === "log" ? text : "[" + level + "] " + text);
  }

  const sandboxConsole = Object.freeze({
    log: function (...args) { pushLog("log", args); },
    info: function (...args) { pushLog("info", args); },
    warn: function (...args) { pushLog("warn", args); },
    error: function (...args) { pushLog("error", args); },
  });

  const threads = Object.freeze({
    query: function (sql, opts) {
      return callRpc("threads.query", { sql: String(sql || ""), opts: opts || {} });
    },
    search: function (query, opts) {
      return callRpc("threads.search", { query: String(query || ""), opts: opts || {} });
    },
    vecSearch: function (query, opts) {
      return callRpc("threads.vecSearch", { query: String(query || ""), opts: opts || {} });
    },
    readRange: function (fromSeq, toSeq, opts) {
      return callRpc("threads.readRange", {
        fromSeq: Number(fromSeq),
        toSeq: Number(toSeq),
        opts: opts || {},
      });
    },
    describe: function () {
      return callRpc("threads.describe", {});
    },
  });

  const infer = Object.freeze({
    run: function (prompt, opts) {
      return callRpc("infer.run", { prompt: String(prompt || ""), opts: opts || {} });
    },
  });

  const algos = Object.freeze({
    search: function (query, opts) {
      return callRpc("algos.search", { query: String(query || ""), opts: opts || {} });
    },
    run: function (slug, algoParams) {
      return callRpc("algos.run", { slug: String(slug || ""), params: algoParams || {} });
    },
  });

  const utils = Object.freeze({
    chunk: function (items, size) {
      if (!Array.isArray(items)) return [];
      const n = Math.max(1, Math.floor(Number(size) || 1));
      const out = [];
      for (let i = 0; i < items.length; i += n) {
        out.push(items.slice(i, i + n));
      }
      return out;
    },
    dedupe: function (items, keyFn) {
      if (!Array.isArray(items)) return [];
      const seen = new Set();
      const out = [];
      for (const item of items) {
        const key = typeof keyFn === "function"
          ? String(keyFn(item))
          : (typeof item === "string" ? item : safeStringify(item));
        if (!seen.has(key)) {
          seen.add(key);
          out.push(item);
        }
      }
      return out;
    },
    estimateTokens: function (value) {
      if (value === undefined || value === null) return 0;
      const str = typeof value === "string" ? value : (safeStringify(value) || "");
      return Math.ceil(str.length / 4);
    },
    truncate: function (text, maxChars) {
      const s = String(text ?? "");
      const limit = Math.max(1, Math.floor(Number(maxChars) || 100));
      return s.length > limit ? s.slice(0, limit) : s;
    },
  });

  // Expose standard globals on VM globalThis as well as function parameters
  globalThis.state = state;
  globalThis.params = params;
  globalThis.threads = threads;
  globalThis.infer = infer;
  globalThis.algos = algos;
  globalThis.utils = utils;
  globalThis.console = sandboxConsole;

  return async function executeUserFn(userFn) {
    try {
      const val = await userFn(state, params, threads, infer, algos, utils, sandboxConsole);
      const resultJson = val === undefined ? "null" : (safeStringify(val) ?? "null");
      const stateJson = safeStringify(state) ?? "{}";
      return safeStringify({
        ok: true,
        resultJson,
        stateJson,
        logs,
      });
    } catch (err) {
      const msg = err && typeof err === "object" && "message" in err
        ? String(err.message)
        : String(err);
      return safeStringify({
        ok: false,
        error: msg,
        logs,
      });
    }
  };
})
\`;

(async function main() {
  try {
    const ctx = vm.createContext(Object.create(null), {
      name: "rlm-sandbox",
      codeGeneration: { strings: false, wasm: false },
    });

    const denyImport = () => {
      throw new Error("Dynamic import() is forbidden in the RLM sandbox.");
    };

    const bootstrapFn = new vm.Script(VM_BOOTSTRAP_CODE, {
      filename: "rlm-bootstrap.js",
      importModuleDynamically: denyImport,
    }).runInContext(ctx);

    const executeUserFn = bootstrapFn(
      outerRpcInvoke,
      String(workerData.initialStateJson || "{}"),
      String(workerData.paramsJson || "{}")
    );

    const userCode = String(workerData.code || "");
    const userFn = new vm.Script(
      "(async function(state, params, threads, infer, algos, utils, console) {\\n\\"use strict\\";\\n" +
        userCode +
        "\\n})",
      {
        filename: "rlm-user-code.js",
        importModuleDynamically: denyImport,
      }
    ).runInContext(ctx);

    const outcomeJson = await executeUserFn(userFn);
    parentPort.postMessage({ type: "done", outcomeJson: String(outcomeJson) });
  } catch (err) {
    parentPort.postMessage({
      type: "done",
      outcomeJson: JSON.stringify({
        ok: false,
        error: err && err.message ? String(err.message) : String(err),
        logs: [],
      }),
    });
  }
})();
`;
