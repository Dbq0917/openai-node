/**
 * Durable batch ledger (底账) and result reconciliation (对账文书) primitives.
 *
 * The module solves the offline-scoring batch billing incidents described by the
 * task: a manifest of hundreds of thousands of fixed-numbered rows is handed to
 * a model, services restart or run concurrently, results arrive partially and
 * contain duplicates/errors/voided batches. The ledger is the single source of
 * truth: every submission is recorded before it leaves the process, every
 * result is filed back by its fixed row number, and completion is computed from
 * per-row state instead of the size of one response.
 */

/** A row in the original scoring manifest. `rowId` is the fixed number that ties results back to the input. */
export interface LedgerInputRow<T = unknown> {
  /** Caller-assigned stable fixed number (固定号). Must be unique within one manifest. */
  rowId: string;
  /** Opaque scoring payload handed to the model. Must be JSON-serializable. */
  payload: T;
}

/** The input summary (清单) that defines a batch. */
export interface BatchManifest<T = unknown> {
  /**
   * Optional caller batch number (批号). When omitted it is derived from the
   * SHA-256 digest of the input summary. A batch id is always paired with its
   * input digest: reusing an id for different input is rejected.
   */
  batchId?: string;
  /** Manifest rows in order. Row ids must be unique. */
  rows: LedgerInputRow<T>[];
  /** Optional free-form metadata. Not part of the input digest. */
  meta?: Record<string, unknown>;
}

/** Per-row lifecycle state in the ledger. */
export type RowState = 'pending' | 'claiming' | 'submitted' | 'succeeded' | 'failed';

/** Batch-level state. A voided batch is terminal and can never count as delivered. */
export type BatchStatus = 'open' | 'complete' | 'voided';

/** Who claimed a row and how long the claim stays valid after a worker dies. */
export interface ClaimRef {
  workerId: string;
  machineId: string;
  claimedAt: string;
  /** Epoch milliseconds after which the claim is considered stale and reclaimable. */
  expiresAt: number;
  /** 1-based delivery attempt for this row. */
  attempt: number;
}

/** A segregated row error (报错那行单独搁). */
export interface RowError {
  code?: string;
  message: string;
  at: string;
}

/** One ledger entry per fixed input row. */
export interface RowEntry<T = unknown> {
  rowId: string;
  payload: T;
  state: RowState;
  /** Number of times the row has been claimed for delivery. */
  attempts: number;
  createdAt: string;
  updatedAt: string;
  claim?: ClaimRef;
  submittedAt?: string;
  succeededAt?: string;
  failedAt?: string;
  /** Accepted scoring value; a fixed row is billed at most once. */
  result?: unknown;
  lastError?: RowError;
  /** Extra result occurrences observed for this row (redelivery / duplicate number). */
  duplicateCount: number;
}

/** Bounded audit trail entry for a repeated fixed number. */
export interface DuplicateAuditEntry {
  rowId: string;
  at: string;
  reason: 'duplicate-in-batch' | 'repeat-result' | 'conflicting-result';
  occurrences: number;
  detail?: string;
}

/** A result that cannot be matched to any input fixed number and is quarantined. */
export interface UnmatchedResult {
  rowId: string;
  at: string;
  reason: 'unknown-row';
  value?: unknown;
}

export interface BatchCounts {
  total: number;
  pending: number;
  claiming: number;
  submitted: number;
  succeeded: number;
  failed: number;
}

/** The durable record for one batch: the 带批号的底账 and the 按号归的文书 state. */
export interface BatchRecord<T = unknown> {
  batchId: string;
  inputDigest: string;
  status: BatchStatus;
  createdAt: string;
  updatedAt: string;
  /** Machine id that created the batch. */
  createdBy: string;
  /** Last process/machine that mutated the record. */
  lastWriter?: WriterRef;
  /** Fixed row ids in original manifest order. */
  rowOrder: string[];
  rows: Record<string, RowEntry<T>>;
  counts: BatchCounts;
  completedAt?: string;
  voidedAt?: string;
  voidReason?: string;
  voidedBy?: string;
  /** Absolute path (inside the ledger dir) of the last published reconciliation document. */
  documentPath?: string;
  duplicateAudit: DuplicateAuditEntry[];
  unmatched: UnmatchedResult[];
  /** Number of quarantine details dropped after the bounded audit limit. */
  unmatchedDropped: number;
  duplicateAuditDropped: number;
}

export interface WriterRef {
  workerId: string;
  machineId: string;
  at: string;
}

/** Root ledger document persisted atomically as `ledger.json`. */
export interface LedgerFile {
  format: 'feedback-batch-ledger';
  version: 1;
  createdAt: string;
  updatedAt: string;
  machineId: string;
  meta: {
    createdBatches: number;
    evictedBatches: number;
    evictedEntries: number;
  };
  batches: Record<string, BatchRecord>;
}

/** A claimed row returned to the caller for the actual model submission. */
export interface ClaimedRow<T = unknown> {
  rowId: string;
  payload: T;
  attempt: number;
}

/** A single model result, keyed by the caller's fixed row number. */
export interface ScoringResult {
  rowId: string | number;
  /** Explicit success flag; defaults to success when no error is present. */
  ok?: boolean;
  /** Common success value slots; the first defined one is filed as the row result. */
  result?: unknown;
  output?: unknown;
  score?: unknown;
  raw?: unknown;
  /** Error marker for a failed row. */
  error?: { code?: string; message?: string } | string | null;
}

export interface IngestReport {
  /** Result occurrences handed to `ingest`. */
  received: number;
  /** Occurrences that drove a row into succeeded/failed state. */
  filed: number;
  /** Rows that ended in `succeeded` after this ingest call. */
  succeeded: number;
  /** Rows that ended in `failed` after this ingest call. */
  failed: number;
  /** Duplicate occurrences ignored for accounting. */
  duplicates: number;
  /** Results whose row id is absent from the input manifest. */
  unmatched: number;
  /** Row counts after the merge. */
  counts: BatchCounts;
}

/** The reconciled 文书 published for finance/reconciliation. */
export interface ReconciliationDocument {
  schema: 'feedback-batch-document/v1';
  batchId: string;
  inputDigest: string;
  status: BatchStatus;
  voided: boolean;
  voidReason?: string;
  generatedAt: string;
  machineId: string;
  totalRows: number;
  /** Unique fixed rows accepted with a successful result (billed once). */
  acceptedCount: number;
  errorCount: number;
  missingCount: number;
  /** Extra duplicate occurrences observed. */
  duplicateOccurrences: number;
  unmatchedCount: number;
  complete: boolean;
  accepted: { rowId: string; value: unknown; attempts: number }[];
  errors: { rowId: string; code?: string; message: string; attempts: number }[];
  missing: string[];
  duplicates: { rowId: string; occurrences: number }[];
  unmatched: { rowId: string; at: string }[];
}

export interface BatchSummary {
  batchId: string;
  inputDigest: string;
  status: BatchStatus;
  totalRows: number;
  succeeded: number;
  failed: number;
  missing: number;
  createdAt: string;
  updatedAt: string;
  voided: boolean;
}

export interface BatchLedgerOptions {
  /** Directory holding `ledger.json`, the lock file and `documents/`. Created if missing. */
  dir: string;
  /**
   * Upper bound on retained ledger row entries across all batches. Terminal
   * (complete/voided) batches are evicted oldest-first to stay under the bound;
   * active batches are never dropped. Defaults to 1,000,000 entries.
   */
  maxEntries?: number;
  /** Per-batch audit tail bound for duplicate/unmatched details. Defaults to 2,000. */
  auditLimit?: number;
  /** How long to wait for the cross-process lock before failing. Defaults to 10s. */
  lockWaitMs?: number;
  lockRetryMs?: number;
  /** Stale lock TTL for crashed lock holders. Defaults to 30s. */
  lockTtlMs?: number;
  /** Machine identity used in records and documents. Defaults to the host name. */
  machineId?: string;
  /** Worker identity used in claims/writer refs. Defaults to a per-process id. */
  workerId?: string;
  /** Clock injection for deterministic tests. */
  now?: () => number;
}
