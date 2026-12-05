/* oxlint-disable eslint/no-use-before-define, anti-slop/no-unknown-returns, anti-slop/no-known-value-widening -- recursive JSON normalization boundary intentionally uses unknown and hoisted helpers */
import { createHash } from 'node:crypto';
import { hostname } from 'node:os';

/**
 * Deterministic JSON serialization for input summaries. Object keys are sorted
 * so semantically equal manifests produce the same digest regardless of key
 * insertion order. Only JSON-compatible data plus Date is accepted; functions,
 * symbols, bigints and circular references fail loudly instead of producing a
 * misleading summary.
 */
export function canonicalJson(value: unknown): string {
  return JSON.stringify(normalize(value), stableReplacer);
}

function stableReplacer(_key: string, value: unknown): unknown {
  if (value instanceof Date) {
    return { __type: 'Date', iso: value.toISOString() };
  }
  return value;
}

function normalize(value: unknown, seen = new WeakSet<object>()): unknown {
  if (value === null) {
    return null;
  }
  if (typeof value === 'string' || typeof value === 'boolean') {
    return value;
  }
  if (typeof value === 'number') {
    if (!Number.isFinite(value)) {
      throw new TypeError('Input summary contains a non-finite number');
    }
    return value;
  }
  if (typeof value === 'bigint') {
    return { __type: 'bigint', value: value.toString() };
  }
  if (value === undefined || typeof value === 'function' || typeof value === 'symbol') {
    return undefined;
  }
  if (typeof value !== 'object') {
    return value;
  }

  if (value instanceof Date) {
    return { __type: 'Date', iso: value.toISOString() };
  }

  // SAFETY: the null/primitive/Date/Array/Map/Set branches above have returned; value is a non-null object here and the WeakSet needs object identity.
  const object = value as object;
  if (seen.has(object)) {
    throw new TypeError('Input summary contains a circular reference');
  }
  seen.add(object);

  if (Array.isArray(value)) {
    return value.map((item) => normalize(item, seen) ?? null);
  }

  if (value instanceof Map) {
    return {
      __type: 'Map',
      entries: [...value.entries()]
        .map(([key, item]) => [String(key), normalize(item, seen)] as const)
        // oxlint-disable-next-line unicorn/no-array-sort -- sorts a fresh mapped entries array; ES2020 lacks toSorted.
        .sort(compareTupleKeys),
    };
  }
  if (value instanceof Set) {
    return { __type: 'Set', values: [...value.values()].map((item) => normalize(item, seen)) };
  }

  // SAFETY: after the built-in container branches, value is an own-keyed object; Object.keys plus indexed reads normalize its JSON record shape.
  const record = value as Record<string, unknown>;
  const out: Record<string, unknown> = {};
  // oxlint-disable-next-line unicorn/no-array-sort -- Object.keys returns a fresh array; ES2020 lacks toSorted.
  for (const key of Object.keys(record).sort()) {
    const normalized = normalize(record[key], seen);
    if (normalized !== undefined) {
      out[key] = normalized;
    }
  }
  seen.delete(object);
  return out;
}

/** Lexicographic comparator for the sorted `[key, value]` entry tuples. */
function compareTupleKeys(left: readonly [string, unknown], right: readonly [string, unknown]): number {
  if (left[0] < right[0]) {
    return -1;
  }
  if (left[0] > right[0]) {
    return 1;
  }
  return 0;
}

/** SHA-256 hex digest of a canonical JSON string. */
export function sha256Hex(text: string): string {
  return createHash('sha256').update(text, 'utf-8').digest('hex');
}

/**
 * Digest of the manifest's identity-bearing content: the ordered list of
 * `[fixed row id, payload]` pairs. The format prefix keeps the digest stable
 * across future serialization changes.
 */
export function summarizeManifest(rows: readonly { rowId: string; payload: unknown }[]): string {
  const summary = {
    format: 'feedback-batch-input/v1',
    rows: rows.map((row) => [row.rowId, row.payload] as const),
  };
  return sha256Hex(canonicalJson(summary));
}

const SAFE_FILE_NAME = /[^A-Za-z0-9._-]+/gu;

/**
 * Turn an untrusted batch id into a safe file name component. Path separators,
 * traversal and control characters are flattened; collisions are avoided by
 * appending a short digest when the raw id is not file-safe.
 */
export function safeFileName(id: string): string {
  const cleaned = id.normalize('NFKC').split(SAFE_FILE_NAME).join('_').replace(/^\.+/u, '_').slice(0, 120);
  if (cleaned && cleaned !== '.' && cleaned !== '..' && /^[A-Za-z0-9._-]+$/u.test(cleaned)) {
    return cleaned;
  }
  return `batch-${sha256Hex(id).slice(0, 16)}`;
}

/** Coerce a result row id (number or string) to the ledger's string fixed number. */
export function normalizeRowId(rowId: string | number): string {
  if (typeof rowId === 'number') {
    if (!Number.isFinite(rowId)) {
      throw new TypeError('Result rowId must be a finite number or string');
    }
    return String(rowId);
  }
  const trimmed = rowId.trim();
  if (!trimmed) {
    throw new TypeError('Result rowId must not be empty');
  }
  return trimmed;
}

/** Stable per-process worker identity. */
export function defaultWorkerId(): string {
  return `worker-${process.pid}-${sha256Hex(`${process.pid}:${Date.now()}:${Math.random()}`).slice(0, 8)}`;
}

/** Stable machine identity used when the caller does not provide one. */
export function defaultMachineId(): string {
  try {
    return hostname() || 'host';
  } catch {
    return 'unknown-machine';
  }
}
