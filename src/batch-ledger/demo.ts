// The demo co-locates the self-verification error and the scripted transport used by the walkthrough;
// the scripted helpers are hoisted function declarations referenced by the transport class.
/* oxlint-disable max-classes-per-file, eslint/no-use-before-define */

import { mkdtempSync } from 'node:fs';
import { access } from 'node:fs/promises';
import os from 'node:os';
import path from 'node:path';

import { BatchLedger } from './ledger';
import type { PrepareResult } from './ledger';
import { BatchVoidedError, LedgerCapacityError } from './errors';
import { runScoringBatch } from './runner';
import type { BatchSubmission, BatchTransport, CollectContext } from './runner';
import type { BatchManifest, ScoringResult } from './types';

export interface DemoCheck {
  name: string;
  ok: boolean;
  detail: string;
}

export interface DemoReport {
  dir: string;
  checks: DemoCheck[];
  concurrent: {
    rows: number;
    deliveryLines: number;
    uniqueDeliveredRows: number;
    maxDeliveriesPerRow: number;
    finalAccepted: number;
    duplicateOccurrences: number;
  };
  partialResume: {
    batchId: string;
    firstAccepted: number;
    firstMissing: number;
    resumeDeliveries: number;
    finalAccepted: number;
    complete: boolean;
    newMachine: string;
  };
  errors: { batchId: string; segregated: string[]; retriedAccepted: number; complete: boolean };
  voided: { batchId: string; complete: boolean; claimRejected: boolean };
  capacity: {
    cap: number;
    evictedBatches: number;
    survivingBatch: string;
    overCapRejected: boolean;
    archivedDocument: boolean;
  };
}

export class DemoVerificationError extends Error {
  readonly report: DemoReport;

  constructor(report: DemoReport) {
    super(`Batch ledger demo failed ${report.checks.filter((check) => !check.ok).length} checks`);
    this.name = 'DemoVerificationError';
    this.report = report;
  }
}

interface DeliveryRecord {
  rowId: string;
  worker: string;
  attempt: number;
}

/** Deterministic in-process model transport with scripted result quirks. */
class ScriptedTransport<T> implements BatchTransport<T> {
  readonly deliveries: DeliveryRecord[] = [];

  private readonly worker: string;
  private readonly options: {
    duplicateRowIds?: readonly string[];
    errorRowIds?: ReadonlyMap<string, string>;
    delayMs?: number;
  };

  constructor(
    worker: string,
    options: {
      duplicateRowIds?: readonly string[];
      errorRowIds?: ReadonlyMap<string, string>;
      delayMs?: number;
    } = {},
  ) {
    this.worker = worker;
    this.options = options;
  }

  async submit(submission: BatchSubmission<T>): Promise<void> {
    if (this.options.delayMs) {
      await delay(this.options.delayMs);
    }
    for (const row of submission.rows) {
      this.deliveries.push({ rowId: row.rowId, worker: this.worker, attempt: row.attempt });
    }
  }

  collect(context: CollectContext): ScoringResult[] {
    const results: ScoringResult[] = [];
    for (const rowId of context.rowIds) {
      const errorCode = this.options.errorRowIds?.get(rowId);
      if (errorCode) {
        results.push({
          rowId,
          ok: false,
          error: { code: errorCode, message: `simulated model failure for ${rowId}` },
        });
        continue;
      }
      const result: ScoringResult = { rowId, score: 80 + (hashCode(rowId) % 19) };
      results.push(result);
      if (this.options.duplicateRowIds?.includes(rowId)) {
        results.push({ ...result });
      }
    }
    return results;
  }
}

function hashCode(text: string): number {
  let hash = 0;
  for (let i = 0; i < text.length; i += 1) {
    const codePoint = text.codePointAt(i) ?? 0;
    hash = Math.trunc(hash * 31 + codePoint);
  }
  return Math.abs(hash % 100_000);
}

/** Small delay used by the scripted transport to encourage interleaving. */
function delay(ms: number): Promise<void> {
  // oxlint-disable-next-line promise/avoid-new -- timer-to-promise bridge for the demo transport.
  return new Promise<void>((resolve) => {
    setTimeout(resolve, ms);
  });
}

export interface RunDemoOptions {
  /** Ledger directory. Created if missing. Defaults to a fresh temp directory. */
  dir?: string;
  /** Rows in the concurrent two-service batch. Defaults to 20. */
  rows?: number;
}

/**
 * Exercise the complete incident remediation story against real on-disk ledgers:
 * two concurrent services, partial results plus restart on another machine,
 * segregated errors with retry, voided batch, and the entry cap.
 */
// oxlint-disable-next-line eslint/complexity -- linear scripted walkthrough with one phase per incident symptom
export async function runLedgerDemo(options: RunDemoOptions = {}): Promise<DemoReport> {
  const dir = options.dir ?? mkdtempSync(path.join(os.tmpdir(), 'feedback-batch-ledger-demo-'));
  const rowCount = options.rows ?? 20;
  const checks: DemoCheck[] = [];
  const check = (name: string, ok: boolean, detail: string): void => {
    checks.push({ name, ok, detail });
  };

  // ---- Phase 1: two services concurrently submitting the same manifest ----
  const concurrentInput: BatchManifest<{ text: string }> = {
    batchId: 'DEMO-CONCURRENT',
    rows: Array.from({ length: rowCount }, (_, index) => ({
      rowId: `CL-${String(index + 1).padStart(4, '0')}`,
      payload: { text: `offline score item ${index + 1}` },
    })),
  };
  const ledgerA = await BatchLedger.open({ dir, machineId: 'machine-A', workerId: 'service-A' });
  const ledgerB = await BatchLedger.open({ dir, machineId: 'machine-B', workerId: 'service-B' });
  const transportA = new ScriptedTransport<{ text: string }>('service-A', { duplicateRowIds: ['CL-0003'] });
  const transportB = new ScriptedTransport<{ text: string }>('service-B');

  const [runA, runB] = await Promise.all([
    runScoringBatch({
      ledger: ledgerA,
      input: concurrentInput,
      transport: transportA,
      workerId: 'service-A',
      limit: 5,
      leaseMs: 60_000,
    }),
    runScoringBatch({
      ledger: ledgerB,
      input: concurrentInput,
      transport: transportB,
      workerId: 'service-B',
      limit: 5,
      leaseMs: 60_000,
    }),
  ]);

  const allDeliveries = [...transportA.deliveries, ...transportB.deliveries];
  const deliveryCounts = new Map<string, number>();
  for (const delivery of allDeliveries) {
    deliveryCounts.set(delivery.rowId, (deliveryCounts.get(delivery.rowId) ?? 0) + 1);
  }
  const uniqueDeliveredRows = deliveryCounts.size;
  const maxDeliveriesPerRow = Math.max(0, ...deliveryCounts.values());
  const concurrentDoc = runA.document.acceptedCount === rowCount ? runA.document : runB.document;
  check(
    'two concurrent services never submit the same fixed row twice',
    allDeliveries.length === rowCount && uniqueDeliveredRows === rowCount && maxDeliveriesPerRow === 1,
    `deliveries=${allDeliveries.length} uniqueRows=${uniqueDeliveredRows} maxPerRow=${maxDeliveriesPerRow}`,
  );
  check(
    'concurrent batch reaches complete with every row accepted once',
    runA.complete && runB.complete && concurrentDoc.acceptedCount === rowCount,
    `accepted=${concurrentDoc.acceptedCount}`,
  );
  check(
    'duplicate result number is counted once',
    concurrentDoc.acceptedCount === rowCount && concurrentDoc.duplicateOccurrences >= 1,
    `duplicateOccurrences=${concurrentDoc.duplicateOccurrences}`,
  );

  // ---- Phase 2: half the results collected, restart on another machine ----
  const partialInput: BatchManifest<{ text: string }> = {
    batchId: 'DEMO-PARTIAL',
    rows: Array.from({ length: 12 }, (_, index) => ({
      rowId: `P-${String(index + 1).padStart(4, '0')}`,
      payload: { text: `partial ${index + 1}` },
    })),
  };
  const ledger1 = await BatchLedger.open({ dir, machineId: 'machine-A', workerId: 'service-A' });
  const preparedPartial: PrepareResult = await ledger1.prepare(partialInput);
  const partialTransport = new ScriptedTransport<{ text: string }>('service-A', {
    duplicateRowIds: ['P-0002'],
  });
  const claimed = await ledger1.claim('DEMO-PARTIAL', { limit: 12, leaseMs: 60_000 });
  await partialTransport.submit({
    batchId: 'DEMO-PARTIAL',
    inputDigest: preparedPartial.record.inputDigest,
    rows: claimed.map((row) => ({
      rowId: row.rowId,
      // SAFETY: DEMO-PARTIAL was prepared from partialInput whose payloads are { text: string }; claim returns the stored payload unchanged.
      payload: row.payload as { text: string },
      attempt: row.attempt,
    })),
  });
  await ledger1.markSubmitted(
    'DEMO-PARTIAL',
    claimed.map((row) => row.rowId),
    'service-A',
  );
  const firstHalfIds = partialInput.rows.slice(0, 6).map((row) => row.rowId);
  const halfResults: ScoringResult[] = [];
  for (const rowId of firstHalfIds) {
    halfResults.push({ rowId, score: 91 });
    if (rowId === 'P-0002') {
      halfResults.push({ rowId, score: 91 });
    }
  }
  const halfReport = await ledger1.ingest('DEMO-PARTIAL', halfResults);
  const halfDoc = await ledger1.reconcile('DEMO-PARTIAL');
  check(
    'partial result return is not treated as the whole batch',
    halfDoc.acceptedCount === 6 && halfDoc.missingCount === 6 && !halfDoc.complete,
    `accepted=${halfDoc.acceptedCount} missing=${halfDoc.missingCount}`,
  );
  check(
    'duplicate inside the partial return counts one row',
    halfReport.counts.succeeded === 6 && halfReport.duplicates === 1,
    `succeeded=${halfReport.counts.succeeded} duplicates=${halfReport.duplicates}`,
  );

  // New process on another machine, same shared ledger directory.
  const ledger2 = await BatchLedger.open({ dir, machineId: 'machine-B', workerId: 'service-B-resume' });
  const resumeTransport = new ScriptedTransport<{ text: string }>('service-B-resume');
  const resumeRun = await runScoringBatch({
    ledger: ledger2,
    input: partialInput,
    transport: resumeTransport,
    workerId: 'service-B-resume',
    limit: 12,
    leaseMs: 60_000,
  });
  const resumeDoc = resumeRun.document;
  check(
    'resume on another machine keeps the prior ledger and fills only the missing rows',
    resumeDoc.complete && resumeDoc.acceptedCount === 12 && resumeRun.deliveredRows === 0,
    `accepted=${resumeDoc.acceptedCount} resumeDeliveries=${resumeRun.deliveredRows}`,
  );
  check(
    'resume did not re-submit the already filed half',
    resumeTransport.deliveries.length === 0,
    `resumeTransportDeliveries=${resumeTransport.deliveries.length}`,
  );

  // ---- Phase 3: error rows segregated and retried ----
  const errorInput: BatchManifest<{ text: string }> = {
    batchId: 'DEMO-ERROR',
    rows: ['E-0001', 'E-0002', 'E-0003', 'E-0004'].map((rowId) => ({ rowId, payload: { text: rowId } })),
  };
  const ledgerErr = await BatchLedger.open({ dir, machineId: 'machine-A', workerId: 'service-A' });
  await ledgerErr.prepare(errorInput);
  await ledgerErr.ingest('DEMO-ERROR', [
    { rowId: 'E-0001', score: 77 },
    { rowId: 'E-0002', ok: false, error: { code: 'MODEL_TIMEOUT', message: 'timeout' } },
    { rowId: 'E-0003', score: 88 },
    { rowId: 'E-0004', ok: false, error: 'rate limited' },
  ]);
  const errorDocBefore = await ledgerErr.reconcile('DEMO-ERROR');
  check(
    'error rows are segregated separately and block completion',
    errorDocBefore.errorCount === 2 &&
      errorDocBefore.errors
        .map((entry) => entry.rowId)
        // oxlint-disable-next-line unicorn/no-array-sort -- fresh mapped array; ES2020 lacks toSorted.
        .sort()
        .join(',') === 'E-0002,E-0004' &&
      !errorDocBefore.complete,
    `errors=${errorDocBefore.errors.map((e) => e.rowId).join(',')}`,
  );
  const retried = await ledgerErr.retryFailed('DEMO-ERROR');
  const retryTransport = new ScriptedTransport<{ text: string }>('service-A-retry');
  const retryRun = await runScoringBatch({
    ledger: ledgerErr,
    input: errorInput,
    transport: retryTransport,
    workerId: 'service-A-retry',
    limit: 4,
    leaseMs: 60_000,
  });
  check(
    'only segregated error rows are retried and the batch then completes',
    retried.reset === 2 &&
      retryRun.complete &&
      retryRun.document.acceptedCount === 4 &&
      retryTransport.deliveries
        .map((d) => d.rowId)
        // oxlint-disable-next-line unicorn/no-array-sort -- fresh mapped array; ES2020 lacks toSorted.
        .sort()
        .join(',') === 'E-0002,E-0004',
    `reset=${retried.reset} retried=${retryTransport.deliveries.map((d) => d.rowId).join(',')}`,
  );

  // ---- Phase 4: voided batch never counts as complete ----
  const voidInput: BatchManifest<{ text: string }> = {
    batchId: 'DEMO-VOID',
    rows: ['V-0001', 'V-0002', 'V-0003'].map((rowId) => ({ rowId, payload: { text: rowId } })),
  };
  const ledgerVoid = await BatchLedger.open({ dir, machineId: 'machine-A', workerId: 'service-A' });
  await ledgerVoid.prepare(voidInput);
  await ledgerVoid.ingest(
    'DEMO-VOID',
    ['V-0001', 'V-0002', 'V-0003'].map((rowId) => ({ rowId, score: 95 })),
  );
  await ledgerVoid.finalize('DEMO-VOID');
  const voidDoc = await ledgerVoid.voidBatch('DEMO-VOID', '客户撤单，整批作废');
  let claimRejected = false;
  try {
    await ledgerVoid.claim('DEMO-VOID');
  } catch (error) {
    claimRejected = error instanceof BatchVoidedError;
  }
  const voidFinal = await ledgerVoid.finalize('DEMO-VOID');
  check(
    'voided batch is not delivered even with all rows once successful',
    voidDoc.voided && !voidDoc.complete && !voidFinal.complete && claimRejected,
    `voided=${voidDoc.voided} complete=${voidFinal.complete} claimRejected=${claimRejected}`,
  );

  // ---- Phase 5: bounded ledger entries with terminal eviction ----
  const capDir = path.join(dir, 'cap-ledger');
  const capLedger = await BatchLedger.open({ dir: capDir, maxEntries: 4, auditLimit: 10 });
  await capLedger.prepare({
    batchId: 'CAP-ONE',
    rows: [1, 2, 3].map((n) => ({ rowId: `C1-${n}`, payload: n })),
  });
  await capLedger.ingest(
    'CAP-ONE',
    [1, 2, 3].map((n) => ({ rowId: `C1-${n}`, score: n })),
  );
  await capLedger.finalize('CAP-ONE');
  let capTwoError: Error | null = null;
  try {
    await capLedger.prepare({
      batchId: 'CAP-TWO',
      rows: [1, 2].map((n) => ({ rowId: `C2-${n}`, payload: n })),
    });
  } catch (error) {
    capTwoError = error instanceof Error ? error : new Error(String(error));
  }
  const capList = await capLedger.listBatches();
  const capOneGone = capList.every((batch) => batch.batchId !== 'CAP-ONE');
  const archivedDocument = await access(path.join(capDir, 'documents', 'CAP-ONE.json'))
    .then(() => true)
    .catch(() => false);
  check(
    'cap evicts oldest terminal batches to make room and keeps the archived document',
    capTwoError === null && capOneGone && capList.some((b) => b.batchId === 'CAP-TWO') && archivedDocument,
    `batches=${capList.map((b) => b.batchId).join(',')} archived=${archivedDocument}`,
  );

  const bigCapDir = path.join(dir, 'cap-overflow');
  const bigCapLedger = await BatchLedger.open({ dir: bigCapDir, maxEntries: 3 });
  let overCapRejected = false;
  try {
    await bigCapLedger.prepare({
      batchId: 'CAP-BIG',
      rows: Array.from({ length: 5 }, (_, i) => ({ rowId: `B-${i}`, payload: i })),
    });
  } catch (error) {
    overCapRejected = error instanceof LedgerCapacityError;
  }
  const bigLedgerExists = await bigCapLedger.listBatches();
  check(
    'cap refuses to drop active rows and leaves the ledger transactional',
    overCapRejected && bigLedgerExists.length === 0,
    `overCapRejected=${overCapRejected} batches=${bigLedgerExists.length}`,
  );

  const report: DemoReport = {
    dir,
    checks,
    concurrent: {
      rows: rowCount,
      deliveryLines: allDeliveries.length,
      uniqueDeliveredRows,
      maxDeliveriesPerRow,
      finalAccepted: concurrentDoc.acceptedCount,
      duplicateOccurrences: concurrentDoc.duplicateOccurrences,
    },
    partialResume: {
      batchId: 'DEMO-PARTIAL',
      firstAccepted: halfDoc.acceptedCount,
      firstMissing: halfDoc.missingCount,
      resumeDeliveries: resumeRun.deliveredRows,
      finalAccepted: resumeDoc.acceptedCount,
      complete: resumeDoc.complete,
      newMachine: 'machine-B',
    },
    errors: {
      batchId: 'DEMO-ERROR',
      segregated: errorDocBefore.errors.map((entry) => entry.rowId),
      retriedAccepted: retryRun.document.acceptedCount,
      complete: retryRun.complete,
    },
    voided: { batchId: 'DEMO-VOID', complete: voidFinal.complete, claimRejected },
    capacity: { cap: 4, evictedBatches: 1, survivingBatch: 'CAP-TWO', overCapRejected, archivedDocument },
  };

  const failedChecks = checks.filter((entry) => !entry.ok);
  if (failedChecks.length > 0) {
    throw new DemoVerificationError(report);
  }
  return report;
}

/** Render the demo report as plain text for the CLI. */
export function formatDemoReport(report: DemoReport): string {
  const checkLines = report.checks.map(
    (check) => `${check.ok ? 'PASS' : 'FAIL'}  ${check.name} — ${check.detail}`,
  );
  return [
    '客服离线评分跑批底账 — 端到端自检',
    `台账目录: ${report.dir}`,
    '',
    ...checkLines,
    '',
    `并发双服务: 投递 ${report.concurrent.deliveryLines} 行 / 去重后 ${report.concurrent.uniqueDeliveredRows} 个固定号 / 单号最多投递 ${report.concurrent.maxDeliveriesPerRow} 次 / 最终入账 ${report.concurrent.finalAccepted}`,
    `半结果续核: 首次收 ${report.partialResume.firstAccepted}，缺 ${report.partialResume.firstMissing}；换机续跑投递 ${report.partialResume.resumeDeliveries}；最终入账 ${report.partialResume.finalAccepted}，交齐=${report.partialResume.complete}`,
    `报错隔离: ${report.errors.segregated.join(', ')} → 重试后入账 ${report.errors.retriedAccepted}，交齐=${report.errors.complete}`,
    `作废批: ${report.voided.batchId} complete=${report.voided.complete} claim 被拒=${report.voided.claimRejected}`,
    `容量上限: cap=${report.capacity.cap} 驱逐终态批=${report.capacity.evictedBatches} 留存=${report.capacity.survivingBatch} 超容拒绝=${report.capacity.overCapRejected} 文书归档=${report.capacity.archivedDocument}`,
    '',
    `全部 ${report.checks.length} 项检查通过。`,
  ].join('\n');
}
