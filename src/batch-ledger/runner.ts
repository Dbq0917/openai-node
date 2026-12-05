/* oxlint-disable eslint/no-await-in-loop, eslint/complexity -- the recoverable loop is a sequential state machine (claim, submit, collect, reconcile) with linear phase branches */
import { DEFAULT_CLAIM_LEASE_MS, DEFAULT_CLAIM_LIMIT } from './ledger';
import type { BatchLedger } from './ledger';
import { normalizeRowId } from './canonical';
import type { BatchManifest, IngestReport, ReconciliationDocument, ScoringResult } from './types';

/** The model-facing boundary: the caller owns the actual network call. */
export interface BatchTransport<T = unknown> {
  /** Deliver exactly the claimed rows (never the whole manifest). */
  submit: (submission: BatchSubmission<T>, signal?: AbortSignal) => Promise<void>;
  /**
   * Optional result collection. Called after submission with the row ids still
   * awaiting results; returned results are merged through the ledger's
   * fixed-number dedup/quarantine rules.
   */
  collect?: (context: CollectContext, signal?: AbortSignal) => Promise<ScoringResult[]> | ScoringResult[];
}

export interface BatchSubmission<T = unknown> {
  batchId: string;
  inputDigest: string;
  rows: { rowId: string; payload: T; attempt: number }[];
}

export interface CollectContext {
  batchId: string;
  /** Row ids currently in claiming/submitted state. */
  rowIds: string[];
}

export type RunnerEvent =
  | { type: 'prepared'; batchId: string; resumed: boolean; totalRows: number }
  | { type: 'claimed'; round: number; rowIds: string[]; attempt: number }
  | { type: 'submitted'; round: number; rowIds: string[] }
  | { type: 'ingested'; round: number; report: IngestReport }
  | { type: 'reconciled'; round: number; document: ReconciliationDocument };

export interface RunScoringBatchOptions<T = unknown> {
  ledger: BatchLedger;
  input: BatchManifest<T>;
  transport: BatchTransport<T>;
  workerId?: string;
  /** Max rows claimed per round. Defaults to 64. */
  limit?: number;
  /** Claim lease for rows claimed by this runner. Defaults to 30s. */
  leaseMs?: number;
  /** Safety cap on loop rounds. Defaults to 1000. */
  maxRounds?: number;
  signal?: AbortSignal;
  onEvent?: (event: RunnerEvent) => void;
}

export interface BatchRunResult {
  batchId: string;
  document: ReconciliationDocument;
  rounds: number;
  /** Number of row deliveries attempted (claim rounds × rows). */
  deliveredRows: number;
  /** True when the batch is fully accepted (not voided, every row succeeded). */
  complete: boolean;
}

/**
 * Drive the ledger through the standard recoverable loop:
 * prepare (idempotent) → claim only due rows → submit → mark → collect/ingest
 * → reconcile → repeat until complete or no progress. Every state transition is
 * durable, so a killed process simply calls this again with the same ledger dir
 * and fills only the rows still missing.
 */
export async function runScoringBatch<T>(options: RunScoringBatchOptions<T>): Promise<BatchRunResult> {
  const { ledger, input, transport } = options;
  const limit = options.limit ?? DEFAULT_CLAIM_LIMIT;
  const leaseMs = options.leaseMs ?? DEFAULT_CLAIM_LEASE_MS;
  const maxRounds = options.maxRounds ?? 1000;
  const emit = options.onEvent;

  const prepared = await ledger.prepare(input);
  const { batchId } = prepared.record;
  emit?.({
    type: 'prepared',
    batchId,
    resumed: prepared.resumed,
    totalRows: prepared.record.rowOrder.length,
  });

  if (prepared.record.status === 'voided') {
    const document = await ledger.publishDocument(batchId);
    return { batchId, document, rounds: 0, deliveredRows: 0, complete: false };
  }

  const payloadById = new Map(input.rows.map((row) => [normalizeRowId(row.rowId), row.payload]));
  let rounds = 0;
  let deliveredRows = 0;
  let lastProgressKey = '';

  while (rounds < maxRounds) {
    options.signal?.throwIfAborted();
    rounds += 1;

    const claimed = await ledger.claim(batchId, {
      limit,
      leaseMs,
      ...(options.workerId === undefined ? {} : { workerId: options.workerId }),
    });
    if (claimed.length > 0) {
      const submissionRows = claimed.map((item) => {
        const payload = payloadById.get(item.rowId);
        if (payload === undefined) {
          throw new Error(`Ledger claimed row ${item.rowId} is missing from the input manifest`);
        }
        return { rowId: item.rowId, attempt: item.attempt, payload };
      });
      await transport.submit(
        { batchId, inputDigest: prepared.record.inputDigest, rows: submissionRows },
        options.signal,
      );
      await ledger.markSubmitted(
        batchId,
        claimed.map((item) => item.rowId),
        options.workerId,
      );
      deliveredRows += claimed.length;
      emit?.({
        type: 'claimed',
        round: rounds,
        rowIds: claimed.map((item) => item.rowId),
        attempt: claimed[0]?.attempt ?? 1,
      });
      emit?.({ type: 'submitted', round: rounds, rowIds: claimed.map((item) => item.rowId) });
    }

    if (transport.collect) {
      const awaiting = await ledger.awaitingResultIds(batchId);
      if (awaiting.length > 0) {
        const results = await transport.collect({ batchId, rowIds: awaiting }, options.signal);
        const report = await ledger.ingest(batchId, results);
        emit?.({ type: 'ingested', round: rounds, report });
      }
    }

    const document = await ledger.reconcile(batchId);
    emit?.({ type: 'reconciled', round: rounds, document });
    if (document.complete) {
      const finalized = await ledger.finalize(batchId);
      return { batchId, document: finalized, rounds, deliveredRows, complete: true };
    }

    const progressKey = `${document.acceptedCount}:${document.errorCount}:${document.missingCount}`;
    if (claimed.length === 0 && progressKey === lastProgressKey) {
      break;
    }
    lastProgressKey = progressKey;
  }

  const document = await ledger.finalize(batchId);
  return { batchId, document, rounds, deliveredRows, complete: document.complete };
}
