/**
 * Shared Float32 vector math & binary BLOB codecs for Part 2 hybrid search.
 * Zero native dependencies — works identically across SQLite BLOBs and Postgres BYTEA/pgvector.
 */

export function normalizeVector(vec: Float32Array | number[]): Float32Array {
  const out = vec instanceof Float32Array ? new Float32Array(vec.length) : Float32Array.from(vec);
  let sumSq = 0;
  for (let i = 0; i < vec.length; i++) {
    const v = vec[i]!;
    out[i] = v;
    sumSq += v * v;
  }
  const norm = Math.sqrt(sumSq);
  if (norm > 0 && Number.isFinite(norm)) {
    for (let i = 0; i < out.length; i++) {
      out[i] = out[i]! / norm;
    }
  }
  return out;
}

export function float32ToBuffer(vec: Float32Array): Uint8Array {
  return new Uint8Array(vec.buffer, vec.byteOffset, vec.byteLength).slice();
}

export function bufferToFloat32(buf: Uint8Array | ArrayBufferLike): Float32Array {
  if (buf instanceof Uint8Array) {
    // Copy into an aligned ArrayBuffer so Float32Array view never fails on unaligned byteOffset
    const copy = new Uint8Array(buf.byteLength);
    copy.set(buf);
    return new Float32Array(copy.buffer);
  }
  return new Float32Array(buf);
}

/**
 * Computes cosine similarity between two Float32Arrays.
 * If both vectors are already L2-normalized, dot product equals cosine similarity.
 * Handles unnormalized inputs safely as well.
 */
export function cosineSimilarity(a: Float32Array, b: Float32Array): number {
  const len = Math.min(a.length, b.length);
  if (len === 0) return 0;
  let dot = 0;
  let normA = 0;
  let normB = 0;
  for (let i = 0; i < len; i++) {
    const va = a[i]!;
    const vb = b[i]!;
    dot += va * vb;
    normA += va * va;
    normB += vb * vb;
  }
  const denom = Math.sqrt(normA * normB);
  if (denom === 0 || !Number.isFinite(denom)) return 0;
  return dot / denom;
}

/**
 * Recency-weighted cosine scoring (Part 2 Section 3):
 *   combinedScore = (1 - w) * cosineSim + w * exp(-ageDays / halfLifeDays)
 */
export function recencyWeightedScore(params: {
  cosineSim: number;
  tsIso: string;
  recencyWeight?: number;
  halfLifeDays?: number;
  nowMs?: number;
}): number {
  const w = Math.max(0, Math.min(1, params.recencyWeight ?? 0));
  if (w === 0) return params.cosineSim;
  const halfLife = Math.max(0.1, params.halfLifeDays ?? 30);
  const nowMs = params.nowMs ?? Date.now();
  const tsMs = Date.parse(params.tsIso);
  const ageDays = Number.isFinite(tsMs) ? Math.max(0, (nowMs - tsMs) / 86_400_000) : 0;
  const recency = Math.exp(-ageDays / halfLife);
  return (1 - w) * params.cosineSim + w * recency;
}

/**
 * Formats a Float32Array as a pgvector text literal `[0.1,0.2,...]`.
 */
export function float32ToPgVectorLiteral(vec: Float32Array): string {
  const parts: string[] = new Array(vec.length);
  for (let i = 0; i < vec.length; i++) {
    parts[i] = String(vec[i]!);
  }
  return `[${parts.join(",")}]`;
}
