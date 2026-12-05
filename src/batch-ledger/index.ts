/**
 * Feedback batch ledger (底账) and reconciliation (对账文书) toolkit.
 *
 * Public entry points for the offline scoring batch remediation:
 * - {@link BatchLedger} durable ledger: prepare with input digest, claim only
 *   undelivered rows, ingest results by fixed row id, reconcile, finalize,
 *   void and retry errors, with a bounded entry cap.
 * - {@link runScoringBatch} recoverable submit/collect loop.
 * - {@link runLedgerDemo} deterministic end-to-end self-check and CLI demo.
 */

export {
  BatchLedger,
  DEFAULT_MAX_LEDGER_ENTRIES,
  DEFAULT_AUDIT_LIMIT,
  DEFAULT_CLAIM_LEASE_MS,
  DEFAULT_CLAIM_LIMIT,
  recomputeCounts,
  countRowEntries,
} from './ledger';
export type { PrepareResult, ClaimOptions, RetryFailedOptions } from './ledger';
export {
  LedgerStore,
  createEmptyLedger,
  removeLedgerArtifacts,
  LEDGER_FILE_NAME,
  LOCK_FILE_NAME,
  DOCUMENTS_DIR_NAME,
} from './store';
export {
  canonicalJson,
  sha256Hex,
  summarizeManifest,
  safeFileName,
  normalizeRowId,
  defaultWorkerId,
  defaultMachineId,
} from './canonical';
export { runScoringBatch } from './runner';
export type {
  BatchTransport,
  BatchSubmission,
  CollectContext,
  RunnerEvent,
  RunScoringBatchOptions,
  BatchRunResult,
} from './runner';
export { runLedgerDemo, formatDemoReport, DemoVerificationError } from './demo';
export type { RunDemoOptions, DemoReport, DemoCheck } from './demo';
export { main as runBatchLedgerCli, parseCliArgs } from './cli';

export * from './types';
export * from './errors';
