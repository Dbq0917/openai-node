/* oxlint-disable eslint/no-use-before-define, eslint/require-await -- prepare is an async boundary so manifest validation throws become rejected promises; class methods call co-located hoisted helpers below */
import {
  BatchDigestMismatchError,
  BatchNotFoundError,
  BatchVoidedError,
  DuplicateInputRowError,
  LedgerCapacityError,
} from './errors';
import type {
  BatchCounts,
  BatchManifest,
  BatchRecord,
  BatchSummary,
  ClaimedRow,
  DuplicateAuditEntry,
  IngestReport,
  LedgerFile,
  ReconciliationDocument,
  RowError,
  ScoringResult,
} from './types';
import {
  defaultMachineId,
  defaultWorkerId,
  normalizeRowId,
  safeFileName,
  summarizeManifest,
} from './canonical';
import { LedgerStore } from './store';

export const DEFAULT_MAX_LEDGER_ENTRIES = 1_000_000;
export const DEFAULT_AUDIT_LIMIT = 2000;
export const DEFAULT_CLAIM_LEASE_MS = 30_000;
export const DEFAULT_CLAIM_LIMIT = 64;

export interface PrepareResult<T = unknown> {
  record: BatchRecord<T>;
  /** False when the same input summary already had a ledger batch (restart/resume). */
  resumed: boolean;
}

export interface ClaimOptions {
  workerId?: string;
  /** Maximum rows claimed in this call. Defaults to all due rows. */
  limit?: number;
  /** Claim lease duration for this claim; expired claims from dead workers are reclaimable. */
  leaseMs?: number;
}

export interface RetryFailedOptions {
  workerId?: string;
}

/**
 * The batch ledger. One instance per process; all operations are durable and
 * safe to call from multiple processes/machines sharing the same `dir`.
 */
export class BatchLedger {
  private readonly store: LedgerStore;
  private readonly maxEntries: number;
  private readonly auditLimit: number;
  private readonly machineId: string;
  private readonly workerId: string;
  private readonly now: () => number;

  constructor(options: {
    dir: string;
    maxEntries?: number;
    auditLimit?: number;
    lockWaitMs?: number;
    lockRetryMs?: number;
    lockTtlMs?: number;
    machineId?: string;
    workerId?: string;
    now?: () => number;
  }) {
    this.maxEntries = options.maxEntries ?? DEFAULT_MAX_LEDGER_ENTRIES;
    this.auditLimit = options.auditLimit ?? DEFAULT_AUDIT_LIMIT;
    if (!Number.isInteger(this.maxEntries) || this.maxEntries <= 0) {
      throw new RangeError('maxEntries must be a positive integer');
    }
    if (!Number.isInteger(this.auditLimit) || this.auditLimit <= 0) {
      throw new RangeError('auditLimit must be a positive integer');
    }
    this.now = options.now ?? Date.now;
    this.machineId = options.machineId ?? defaultMachineId();
    this.workerId = options.workerId ?? defaultWorkerId();
    this.store = new LedgerStore({
      dir: options.dir,
      lockWaitMs: options.lockWaitMs,
      lockRetryMs: options.lockRetryMs,
      lockTtlMs: options.lockTtlMs,
      machineId: this.machineId,
      workerId: this.workerId,
      now: this.now,
    });
  }

  static async open(options: ConstructorParameters<typeof BatchLedger>[0]): Promise<BatchLedger> {
    const ledger = new BatchLedger(options);
    await ledger.store.ensureDirectories();
    return ledger;
  }

  get machine() {
    return { machineId: this.machineId, workerId: this.workerId, dir: this.store.dir };
  }

  /**
   * Record the input summary (输入摘要) with a batch number BEFORE any row is
   * submitted. Re-opening the same manifest returns the existing batch so a
   * restart continues from the 底账 instead of re-sending the whole list.
   */
  async prepare<T>(input: BatchManifest<T>): Promise<PrepareResult<T>> {
    if (!Array.isArray(input.rows)) {
      throw new TypeError('manifest.rows must be an array');
    }

    const rowIds = input.rows.map((row) => normalizeRowId(row.rowId));
    const seen = new Set<string>();
    const duplicates: string[] = [];
    for (const rowId of rowIds) {
      if (seen.has(rowId)) {
        duplicates.push(rowId);
      }
      seen.add(rowId);
    }
    if (duplicates.length > 0) {
      throw new DuplicateInputRowError([...new Set(duplicates)]);
    }
    const inputDigest = summarizeManifest(
      input.rows.map((row, index) => ({ rowId: requireIndex(rowIds, index), payload: row.payload })),
    );
    const batchId = input.batchId?.trim() || `batch-${inputDigest.slice(0, 16)}`;
    rejectDangerousKeys(batchId, rowIds);

    return this.store.withTransaction<PrepareResult<T>>((file) => {
      // SAFETY: the ledger file is typed as BatchRecord<unknown>; this transaction only ever reads the batch created from the same generic manifest T.
      const existing = file.batches[batchId] as BatchRecord<T> | undefined;
      if (existing) {
        if (existing.inputDigest !== inputDigest) {
          throw new BatchDigestMismatchError(batchId, existing.inputDigest, inputDigest);
        }
        return { file, result: { record: existing, resumed: true } };
      }

      enforceCapacity(file, this.maxEntries, input.rows.length, batchId);

      const iso = this.iso();
      // SAFETY: a null-prototype map keeps reserved caller-supplied keys as own data; each assigned value is the typed RowEntry<T> shape.
      const rows = Object.create(null) as BatchRecord<T>['rows'];
      for (let index = 0; index < input.rows.length; index += 1) {
        const row = requireIndex(input.rows, index);
        const rowId = requireIndex(rowIds, index);
        rows[rowId] = {
          rowId,
          payload: row.payload,
          state: 'pending',
          attempts: 0,
          createdAt: iso,
          updatedAt: iso,
          duplicateCount: 0,
        };
      }

      const record: BatchRecord<T> = {
        batchId,
        inputDigest,
        status: 'open',
        createdAt: iso,
        updatedAt: iso,
        createdBy: this.machineId,
        rowOrder: rowIds,
        rows,
        counts: emptyCounts(rowIds.length),
        duplicateAudit: [],
        unmatched: [],
        unmatchedDropped: 0,
        duplicateAuditDropped: 0,
      };
      recomputeCounts(record);
      file.batches[batchId] = record;
      file.meta.createdBatches += 1;
      return { file, result: { record, resumed: false } };
    });
  }

  /** Return a persisted batch snapshot. */
  async getBatch(batchId: string): Promise<BatchRecord> {
    const file = await this.store.readLedger();
    return requireBatch(file, batchId);
  }

  /** List all batches with reconciliation summaries. */
  async listBatches(): Promise<BatchSummary[]> {
    const file = await this.store.readLedger();
    return (
      Object.values(file.batches)
        .map((batch) => summarize(batch))
        // oxlint-disable-next-line unicorn/no-array-sort -- sorts a freshly mapped summary array; ES2020 lacks toSorted.
        .sort((a, b) => compareIso(a.createdAt, b.createdAt))
    );
  }

  /**
   * Claim only rows that have never been delivered (pending) plus rows whose
   * claim lease expired because the previous worker died. Rows already
   * submitted/succeeded/failed are never claimed again. The claim is persisted
   * before the caller performs the network submission.
   */
  claim(batchId: string, options: ClaimOptions = {}): Promise<ClaimedRow[]> {
    const limit = options.limit ?? Number.MAX_SAFE_INTEGER;
    const leaseMs = options.leaseMs ?? DEFAULT_CLAIM_LEASE_MS;
    const workerId = options.workerId ?? this.workerId;

    return this.store.withTransaction((file) => {
      const batch = requireBatch(file, batchId);
      if (batch.status === 'voided') {
        throw new BatchVoidedError(batchId, batch.voidReason);
      }

      const nowMs = this.now();
      const iso = new Date(nowMs).toISOString();
      const claimed: ClaimedRow[] = [];

      for (const rowId of batch.rowOrder) {
        if (claimed.length >= limit) {
          break;
        }
        const row = batch.rows[rowId];
        if (!row) {
          continue;
        }
        const staleClaim =
          row.state === 'claiming' && Boolean(row.claim) && (row.claim?.expiresAt ?? 0) <= nowMs;
        if (row.state !== 'pending' && !staleClaim) {
          continue;
        }

        const attempt = row.attempts + 1;
        row.state = 'claiming';
        row.attempts = attempt;
        row.claim = {
          workerId,
          machineId: this.machineId,
          claimedAt: iso,
          expiresAt: nowMs + leaseMs,
          attempt,
        };
        row.updatedAt = iso;
        claimed.push({ rowId, payload: row.payload, attempt });
      }

      if (claimed.length > 0) {
        batch.lastWriter = { workerId, machineId: this.machineId, at: iso };
        batch.updatedAt = iso;
        recomputeCounts(batch);
      }
      return { file, result: claimed };
    });
  }

  /** Record that claimed rows were handed to the model submission boundary. */
  markSubmitted(
    batchId: string,
    rowIds: readonly string[],
    workerId?: string,
  ): Promise<{ marked: number; skipped: number }> {
    return this.store.withTransaction((file) => {
      const batch = requireBatch(file, batchId);
      const iso = this.iso();
      let marked = 0;
      let skipped = 0;
      for (const rowId of rowIds) {
        const row = batch.rows[rowId];
        if (!row) {
          skipped += 1;
          continue;
        }
        if (row.state === 'claiming') {
          row.state = 'submitted';
          row.submittedAt = iso;
          row.updatedAt = iso;
          marked += 1;
        } else {
          skipped += 1;
        }
      }
      if (marked > 0) {
        batch.lastWriter = { workerId: workerId ?? this.workerId, machineId: this.machineId, at: iso };
        batch.updatedAt = iso;
        recomputeCounts(batch);
      }
      return { file, result: { marked, skipped } };
    });
  }

  /**
   * File returned results back by fixed row number. Merge rules:
   * - unknown row ids are quarantined (never mixed into the manifest);
   * - a fixed row already accepted as succeeded counts once; later occurrences
   *   are duplicate audit entries and never create a second billing line;
   * - error results move the row to the segregated `failed` state;
   * - everything is persisted in one atomic transaction per call.
   */
  ingest(batchId: string, results: readonly ScoringResult[]): Promise<IngestReport> {
    return this.store.withTransaction((file) => {
      const batch = requireBatch(file, batchId);
      if (batch.status === 'voided') {
        throw new BatchVoidedError(batchId, batch.voidReason);
      }

      const nowMs = this.now();
      const iso = new Date(nowMs).toISOString();
      const report: IngestReport = {
        received: results.length,
        filed: 0,
        succeeded: 0,
        failed: 0,
        duplicates: 0,
        unmatched: 0,
        counts: batch.counts,
      };
      const seenInCall = new Set<string>();

      for (const result of results) {
        let rowId: string;
        try {
          rowId = normalizeRowId(result.rowId);
        } catch {
          addUnmatched(batch, String(result.rowId), iso, result, this.auditLimit);
          report.unmatched += 1;
          continue;
        }

        const row = batch.rows[rowId];
        // oxlint-disable-next-line unicorn/prefer-object-has-own -- Object.hasOwn is ES2022; the repo type library targets ES2020.
        if (!row || !Object.prototype.hasOwnProperty.call(batch.rows, rowId)) {
          addUnmatched(batch, rowId, iso, result, this.auditLimit);
          report.unmatched += 1;
          continue;
        }

        const extraOccurrence = row.state === 'succeeded' || seenInCall.has(rowId);
        seenInCall.add(rowId);

        if (extraOccurrence) {
          row.duplicateCount += 1;
          report.duplicates += 1;
          addDuplicateAudit(
            batch,
            rowId,
            iso,
            row.duplicateCount,
            row.state === 'succeeded' ? 'repeat-result' : 'duplicate-in-batch',
            describeResult(result),
            this.auditLimit,
          );
          continue;
        }

        report.filed += 1;
        row.updatedAt = iso;
        const isError = result.ok === false || (result.error !== undefined && result.error !== null);
        if (isError) {
          row.state = 'failed';
          row.failedAt = iso;
          row.lastError = normalizeError(result.error, result.ok === false, iso);
          report.failed += 1;
        } else {
          row.state = 'succeeded';
          row.succeededAt = iso;
          const value = pickSuccessValue(result);
          if (value !== undefined) {
            row.result = value;
          }
          delete row.lastError;
          report.succeeded += 1;
        }
      }

      batch.lastWriter = { workerId: this.workerId, machineId: this.machineId, at: iso };
      batch.updatedAt = iso;
      recomputeCounts(batch);
      report.counts = { ...batch.counts };
      return { file, result: report };
    });
  }

  /** Reset segregated failed rows back to pending so the next run retries only them. */
  retryFailed(batchId: string, options: RetryFailedOptions = {}): Promise<{ reset: number }> {
    return this.store.withTransaction((file) => {
      const batch = requireBatch(file, batchId);
      if (batch.status === 'voided') {
        throw new BatchVoidedError(batchId, batch.voidReason);
      }
      const iso = this.iso();
      let reset = 0;
      for (const rowId of batch.rowOrder) {
        const row = batch.rows[rowId];
        if (!row || row.state !== 'failed') {
          continue;
        }
        row.state = 'pending';
        row.updatedAt = iso;
        delete row.claim;
        delete row.lastError;
        reset += 1;
      }
      if (reset > 0) {
        batch.lastWriter = {
          workerId: options.workerId ?? this.workerId,
          machineId: this.machineId,
          at: iso,
        };
        batch.updatedAt = iso;
        recomputeCounts(batch);
      }
      return { file, result: { reset } };
    });
  }

  /** Mark a batch voided (作废). A voided batch never counts as fully delivered. */
  voidBatch(
    batchId: string,
    reason?: string,
    options: RetryFailedOptions = {},
  ): Promise<ReconciliationDocument> {
    return this.store.withTransaction(async (file) => {
      const batch = requireBatch(file, batchId);
      const iso = this.iso();
      batch.status = 'voided';
      batch.voidedAt ??= iso;
      if (reason !== undefined) {
        batch.voidReason = reason;
      }
      batch.voidedBy = options.workerId ?? this.workerId;
      batch.lastWriter = { workerId: options.workerId ?? this.workerId, machineId: this.machineId, at: iso };
      batch.updatedAt = iso;
      recomputeCounts(batch);
      const document = buildDocument(batch, this.machineId, iso);
      const targetPath = await publishDocumentFileAsync(this.store, batch, document);
      batch.documentPath = targetPath;
      return { file, result: document };
    });
  }

  /** Build the current reconciliation 文书 without persisting it. */
  async reconcile(batchId: string): Promise<ReconciliationDocument> {
    const file = await this.store.readLedger();
    const batch = requireBatch(file, batchId);
    return buildDocument(batch, this.machineId, this.iso());
  }

  /** Write the reconciliation document to `documents/<batch>.json` and record its path. */
  publishDocument(batchId: string): Promise<ReconciliationDocument> {
    return this.store.withTransaction(async (file) => {
      const batch = requireBatch(file, batchId);
      const iso = this.iso();
      const document = buildDocument(batch, this.machineId, iso);
      const targetPath = await publishDocumentFileAsync(this.store, batch, document);
      batch.documentPath = targetPath;
      batch.updatedAt = iso;
      return { file, result: document };
    });
  }

  /**
   * The delivery gate (交齐): persists `complete` only when every fixed input row
   * has a successful result and the batch is not voided, then publishes the
   * document. Otherwise the document honestly reports missing/error rows.
   */
  finalize(batchId: string): Promise<ReconciliationDocument> {
    return this.store.withTransaction(async (file) => {
      const batch = requireBatch(file, batchId);
      const iso = this.iso();
      const allSucceeded = batch.rowOrder.every((rowId) => batch.rows[rowId]?.state === 'succeeded');
      if (batch.status !== 'voided' && allSucceeded) {
        batch.status = 'complete';
        batch.completedAt ??= iso;
      }
      batch.updatedAt = iso;
      recomputeCounts(batch);
      const document = buildDocument(batch, this.machineId, iso);
      const targetPath = await publishDocumentFileAsync(this.store, batch, document);
      batch.documentPath = targetPath;
      return { file, result: document };
    });
  }

  /** Row ids still awaiting a result (claiming or submitted). */
  async awaitingResultIds(batchId: string): Promise<string[]> {
    const file = await this.store.readLedger();
    const batch = requireBatch(file, batchId);
    return batch.rowOrder.filter((rowId) => {
      const state = batch.rows[rowId]?.state;
      return state === 'submitted' || state === 'claiming';
    });
  }

  private iso(): string {
    return new Date(this.now()).toISOString();
  }
}
function requireBatch(file: LedgerFile, batchId: string): BatchRecord {
  const batch = file.batches[batchId];
  if (!batch) {
    throw new BatchNotFoundError(batchId);
  }
  return batch;
}

/** Indexed access with an explicit invariant: callers index parallel arrays built together. */
function requireIndex<T>(items: readonly T[], index: number): T {
  const value = items[index];
  if (value === undefined) {
    throw new Error(`Internal invariant violation: missing entry at index ${index}`);
  }
  return value;
}

const DANGEROUS_PROTOTYPE_KEYS = new Set(['__proto__', 'constructor', 'prototype']);

/** Reject prototype-pollution keys at the manifest boundary before any map is keyed by them. */
function rejectDangerousKeys(batchId: string, rowIds: readonly string[]): void {
  if (DANGEROUS_PROTOTYPE_KEYS.has(batchId) || rowIds.some((rowId) => DANGEROUS_PROTOTYPE_KEYS.has(rowId))) {
    throw new TypeError(
      'Batch id and fixed row numbers must not use reserved prototype keys: __proto__, constructor, prototype',
    );
  }
}

/** Chronological comparator for ISO timestamps used when evicting oldest terminal batches. */
function compareIso(left: string, right: string): number {
  const leftTime = Date.parse(left);
  const rightTime = Date.parse(right);
  if (leftTime < rightTime) {
    return -1;
  }
  if (leftTime > rightTime) {
    return 1;
  }
  return 0;
}

function emptyCounts(total: number): BatchCounts {
  return { total, pending: total, claiming: 0, submitted: 0, succeeded: 0, failed: 0 };
}

export function recomputeCounts(batch: BatchRecord): void {
  const counts: BatchCounts = {
    total: batch.rowOrder.length,
    pending: 0,
    claiming: 0,
    submitted: 0,
    succeeded: 0,
    failed: 0,
  };
  for (const rowId of batch.rowOrder) {
    const state = batch.rows[rowId]?.state;
    if (
      state === 'pending' ||
      state === 'claiming' ||
      state === 'submitted' ||
      state === 'succeeded' ||
      state === 'failed'
    ) {
      counts[state] += 1;
    }
  }
  batch.counts = counts;
}

/**
 * Enforce the bounded ledger entry cap. Terminal batches are evicted oldest
 * first; active batches are protected. Throws if the requested batch cannot fit.
 */
function enforceCapacity(
  file: LedgerFile,
  maxEntries: number,
  requestedRows: number,
  incomingBatchId: string,
): void {
  const currentEntries = countRowEntries(file);
  let total = currentEntries + requestedRows;
  if (total <= maxEntries) {
    return;
  }

  const terminal = Object.values(file.batches)
    .filter(
      (batch) =>
        batch.batchId !== incomingBatchId && (batch.status === 'complete' || batch.status === 'voided'),
    )
    // oxlint-disable-next-line unicorn/no-array-sort -- sorts a fresh filtered array; ES2020 lacks toSorted.
    .sort((a, b) => Date.parse(a.updatedAt) - Date.parse(b.updatedAt));

  let evictedEntries = 0;
  let evictedBatches = 0;
  for (const candidate of terminal) {
    if (total <= maxEntries) {
      break;
    }
    const size = candidate.rowOrder.length;
    // oxlint-disable-next-line typescript/no-dynamic-delete -- the ledger record is a string-keyed JSON map and eviction removes a runtime-selected batch.
    delete file.batches[candidate.batchId];
    total -= size;
    evictedEntries += size;
    evictedBatches += 1;
  }

  file.meta.evictedBatches += evictedBatches;
  file.meta.evictedEntries += evictedEntries;

  if (total > maxEntries) {
    throw new LedgerCapacityError(maxEntries, currentEntries, requestedRows, evictedEntries);
  }
}

export function countRowEntries(file: LedgerFile): number {
  let total = 0;
  for (const batch of Object.values(file.batches)) {
    total += batch.rowOrder.length;
  }
  return total;
}

function addDuplicateAudit(
  batch: BatchRecord,
  rowId: string,
  at: string,
  occurrences: number,
  reason: 'duplicate-in-batch' | 'repeat-result' | 'conflicting-result',
  detail: string | undefined,
  auditLimit: number,
): void {
  if (batch.duplicateAudit.length < auditLimit) {
    const entry: DuplicateAuditEntry = {
      rowId,
      at,
      reason,
      occurrences,
      ...(detail === undefined ? {} : { detail }),
    };
    batch.duplicateAudit.push(entry);
  } else {
    batch.duplicateAuditDropped += 1;
  }
}

function addUnmatched(
  batch: BatchRecord,
  rowId: string,
  at: string,
  value: unknown,
  auditLimit: number,
): void {
  if (batch.unmatched.length < auditLimit) {
    batch.unmatched.push({ rowId, at, reason: 'unknown-row', value });
  } else {
    batch.unmatchedDropped += 1;
  }
}

function normalizeError(error: ScoringResult['error'], okFalse: boolean, at: string): RowError {
  if (typeof error === 'string') {
    return { message: error, at };
  }
  if (error && typeof error === 'object') {
    const code = typeof error.code === 'string' ? error.code : undefined;
    const message =
      typeof error.message === 'string' && error.message ? error.message : 'model result reported an error';
    return code ? { code, message, at } : { message, at };
  }
  return {
    message: okFalse ? 'model returned ok:false without an error detail' : 'model result reported an error',
    at,
  };
}

// oxlint-disable-next-line anti-slop/no-unknown-returns -- extracts an opaque model scoring value whose contract is owned by the caller's payload type.
function pickSuccessValue(result: ScoringResult): unknown {
  if (result.result !== undefined) {
    return result.result;
  }
  if (result.output !== undefined) {
    return result.output;
  }
  if (result.score !== undefined) {
    return result.score;
  }
  if (result.raw !== undefined) {
    return result.raw;
  }
  return undefined;
}

function describeResult(result: ScoringResult): string | undefined {
  const value = pickSuccessValue(result);
  if (value === undefined) {
    return undefined;
  }
  try {
    const text = JSON.stringify(value);
    return text.length > 200 ? `${text.slice(0, 200)}…` : text;
  } catch {
    return undefined;
  }
}

function publishDocumentFileAsync(
  store: LedgerStore,
  batch: BatchRecord,
  document: ReconciliationDocument,
): Promise<string> {
  const fileName = `${safeFileName(batch.batchId)}.json`;
  return store.writeDocument(fileName, document);
}

function buildDocument(batch: BatchRecord, machineId: string, generatedAt: string): ReconciliationDocument {
  const accepted: ReconciliationDocument['accepted'] = [];
  const errors: ReconciliationDocument['errors'] = [];
  const missing: string[] = [];
  const duplicates: ReconciliationDocument['duplicates'] = [];
  let duplicateOccurrences = 0;

  for (const rowId of batch.rowOrder) {
    const row = batch.rows[rowId];
    if (!row) {
      missing.push(rowId);
      continue;
    }
    if (row.state === 'succeeded') {
      accepted.push({ rowId, value: row.result, attempts: row.attempts });
    } else if (row.state === 'failed') {
      errors.push({
        rowId,
        message: row.lastError?.message ?? 'failed without error detail',
        attempts: row.attempts,
        ...(row.lastError?.code === undefined ? {} : { code: row.lastError.code }),
      });
    } else {
      missing.push(rowId);
    }
    if (row.duplicateCount > 0) {
      duplicates.push({ rowId, occurrences: row.duplicateCount });
      duplicateOccurrences += row.duplicateCount;
    }
  }

  const allSucceeded = batch.rowOrder.every((rowId) => batch.rows[rowId]?.state === 'succeeded');
  const voided = batch.status === 'voided';

  return {
    schema: 'feedback-batch-document/v1',
    batchId: batch.batchId,
    inputDigest: batch.inputDigest,
    status: batch.status,
    voided,
    ...(batch.voidReason === undefined ? {} : { voidReason: batch.voidReason }),
    generatedAt,
    machineId,
    totalRows: batch.rowOrder.length,
    acceptedCount: accepted.length,
    errorCount: errors.length,
    missingCount: missing.length,
    duplicateOccurrences,
    unmatchedCount: batch.unmatched.length + batch.unmatchedDropped,
    complete: !voided && allSucceeded,
    accepted,
    errors,
    missing,
    duplicates,
    unmatched: batch.unmatched.map((entry) => ({ rowId: entry.rowId, at: entry.at })),
  };
}

function summarize(batch: BatchRecord): BatchSummary {
  return {
    batchId: batch.batchId,
    inputDigest: batch.inputDigest,
    status: batch.status,
    totalRows: batch.rowOrder.length,
    succeeded: batch.counts.succeeded,
    failed: batch.counts.failed,
    missing: batch.counts.pending + batch.counts.claiming + batch.counts.submitted,
    createdAt: batch.createdAt,
    updatedAt: batch.updatedAt,
    voided: batch.status === 'voided',
  };
}
