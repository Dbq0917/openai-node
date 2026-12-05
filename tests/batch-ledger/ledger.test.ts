import { mkdtemp, rm, readFile, access, writeFile } from 'node:fs/promises';
import { existsSync } from 'node:fs';
import { tmpdir } from 'node:os';
import path from 'node:path';

import { afterEach, beforeEach, describe, expect, it } from 'vitest';

import {
  BatchDigestMismatchError,
  BatchLedger,
  BatchVoidedError,
  DuplicateInputRowError,
  LedgerCapacityError,
  LedgerLockError,
  runScoringBatch,
} from '../../src/batch-ledger/index';
import type { BatchManifest, BatchTransport, ScoringResult } from '../../src/batch-ledger/index';

const delay = (ms: number): Promise<void> =>
  // oxlint-disable-next-line promise/avoid-new -- timer-to-promise bridge for deterministic lease waits
  new Promise<void>((resolve) => {
    setTimeout(resolve, ms);
  });

function manifest(rows: number, prefix = 'R', batchId?: string): BatchManifest<{ text: string }> {
  return {
    ...(batchId === undefined ? {} : { batchId }),
    rows: Array.from({ length: rows }, (_, index) => ({
      rowId: `${prefix}-${String(index + 1).padStart(4, '0')}`,
      payload: { text: `item ${index + 1}` },
    })),
  };
}

describe('batch ledger 底账与归号', () => {
  let dir: string;

  beforeEach(async () => {
    dir = await mkdtemp(path.join(tmpdir(), 'feedback-batch-ledger-test-'));
  });

  afterEach(async () => {
    await rm(dir, { recursive: true, force: true });
  });

  it('persists a batch id and input digest before any submission and resumes from the ledger', async () => {
    const ledger = await BatchLedger.open({ dir, machineId: 'machine-A' });
    const input = manifest(5);
    const first = await ledger.prepare(input);

    expect(first.resumed).toBe(false);
    expect(first.record.batchId).toMatch(/^batch-[0-9a-f]{16}$/u);
    expect(first.record.inputDigest).toHaveLength(64);
    expect(first.record.rowOrder).toHaveLength(5);

    const ledgerFile = JSON.parse(await readFile(path.join(dir, 'ledger.json'), 'utf-8'));
    expect(ledgerFile.format).toBe('feedback-batch-ledger');
    expect(ledgerFile.batches[first.record.batchId].inputDigest).toBe(first.record.inputDigest);

    // A fresh process/machine opening the same directory finds the same batch.
    const restarted = await BatchLedger.open({ dir, machineId: 'machine-B', workerId: 'worker-b' });
    const second = await restarted.prepare(input);
    expect(second.resumed).toBe(true);
    expect(second.record.batchId).toBe(first.record.batchId);
    expect(second.record.inputDigest).toBe(first.record.inputDigest);
    expect(second.record.status).toBe('open');
  });

  it('derives different batch numbers for different input summaries and rejects id reuse with a different digest', async () => {
    const ledger = await BatchLedger.open({ dir });
    const a = await ledger.prepare(manifest(3, 'A'));
    const b = await ledger.prepare(manifest(3, 'B'));
    expect(a.record.batchId).not.toBe(b.record.batchId);

    await ledger.prepare({ batchId: 'FIXED-BATCH', rows: [{ rowId: 'X-1', payload: 'one' }] });
    await expect(
      ledger.prepare({ batchId: 'FIXED-BATCH', rows: [{ rowId: 'X-1', payload: 'different' }] }),
    ).rejects.toBeInstanceOf(BatchDigestMismatchError);

    const same = await ledger.prepare({ batchId: 'FIXED-BATCH', rows: [{ rowId: 'X-1', payload: 'one' }] });
    expect(same.resumed).toBe(true);
  });

  it('rejects duplicate fixed row numbers inside the input manifest and writes nothing', async () => {
    const ledger = await BatchLedger.open({ dir });
    await expect(
      ledger.prepare({
        rows: [
          { rowId: 'DUP-1', payload: 1 },
          { rowId: 'DUP-1', payload: 2 },
        ],
      }),
    ).rejects.toBeInstanceOf(DuplicateInputRowError);
    expect(existsSync(path.join(dir, 'ledger.json'))).toBe(false);
  });

  it('claims only never-delivered rows and respects the claim lease', async () => {
    const ledger = await BatchLedger.open({ dir });
    const { record } = await ledger.prepare(manifest(6));
    const { batchId } = record;

    const firstClaim = await ledger.claim(batchId, { limit: 2, leaseMs: 60_000 });
    expect(firstClaim.map((row) => row.rowId)).toEqual(['R-0001', 'R-0002']);
    expect(firstClaim[0]?.attempt).toBe(1);

    // Another worker claims the remaining pending rows; the two in-flight rows
    // with unexpired claims are not handed out again.
    const secondClaim = await ledger.claim(batchId, { limit: 6, leaseMs: 60_000 });
    expect(secondClaim.map((row) => row.rowId)).toEqual(['R-0003', 'R-0004', 'R-0005', 'R-0006']);

    const allIds = ['R-0001', 'R-0002', 'R-0003', 'R-0004', 'R-0005', 'R-0006'];
    const marked = await ledger.markSubmitted(batchId, allIds, 'worker-a');
    expect(marked).toEqual({ marked: 6, skipped: 0 });

    // Rows already at the submission boundary are never claimed again.
    const afterSubmit = await ledger.claim(batchId, { limit: 6 });
    expect(afterSubmit).toEqual([]);

    // markSubmitted is idempotent for already-transitioned rows.
    const markAgain = await ledger.markSubmitted(batchId, ['R-0001', 'R-0002']);
    expect(markAgain).toEqual({ marked: 0, skipped: 2 });
  });

  it('reclaims expired claims from a dead worker with an incremented attempt', async () => {
    const ledger = await BatchLedger.open({ dir });
    const { record } = await ledger.prepare(manifest(3));
    const claimed = await ledger.claim(record.batchId, { limit: 3, leaseMs: 30 });
    expect(claimed).toHaveLength(3);
    await delay(70);

    const reclaimed = await ledger.claim(record.batchId, { workerId: 'recovery-worker', leaseMs: 60_000 });
    expect(reclaimed).toHaveLength(3);
    expect(reclaimed.map((row) => row.attempt)).toEqual([2, 2, 2]);
    const batch = await ledger.getBatch(record.batchId);
    expect(batch.rows['R-0001']?.claim?.workerId).toBe('recovery-worker');
  });

  it('files results by fixed number, counts duplicates once and quarantines unknown rows', async () => {
    const ledger = await BatchLedger.open({ dir });
    const { record } = await ledger.prepare(manifest(4));
    const { batchId } = record;

    const report = await ledger.ingest(batchId, [
      { rowId: 'R-0001', score: 90 },
      { rowId: 'R-0002', output: { label: 'good' } },
      { rowId: 'R-0002', output: { label: 'good' } },
      { rowId: 'R-0003', result: 7 },
      { rowId: 'GHOST-9', score: 1 },
    ]);

    expect(report.counts.succeeded).toBe(3);
    expect(report.duplicates).toBe(1);
    expect(report.unmatched).toBe(1);

    const doc = await ledger.reconcile(batchId);
    expect(doc.acceptedCount).toBe(3);
    // oxlint-disable-next-line unicorn/no-array-sort -- assertion on a fresh mapped array; ES2020 lacks toSorted.
    expect(doc.accepted.map((entry) => entry.rowId).sort()).toEqual(['R-0001', 'R-0002', 'R-0003']);
    expect(doc.duplicates).toEqual([{ rowId: 'R-0002', occurrences: 1 }]);
    expect(doc.unmatched).toEqual([{ rowId: 'GHOST-9', at: expect.any(String) }]);
    expect(doc.unmatchedCount).toBe(1);
    expect(doc.missing).toEqual(['R-0004']);
    expect(doc.complete).toBe(false);

    // Redelivering the same accepted results later still bills each fixed row once.
    const redeliver = await ledger.ingest(batchId, [
      { rowId: 'R-0001', score: 90 },
      { rowId: 'R-0002', score: 91 },
    ]);
    expect(redeliver.duplicates).toBe(2);
    const docAfterRedelivery = await ledger.reconcile(batchId);
    expect(docAfterRedelivery.acceptedCount).toBe(3);
    expect(docAfterRedelivery.duplicateOccurrences).toBe(3);

    const finalized = await ledger.finalize(batchId);
    expect(finalized.complete).toBe(false);
    expect(finalized.missing).toEqual(['R-0004']);
  });

  it('segregates error rows, keeps the batch incomplete, and retries only those rows', async () => {
    const ledger = await BatchLedger.open({ dir });
    const { record } = await ledger.prepare(manifest(4));
    const { batchId } = record;

    await ledger.ingest(batchId, [
      { rowId: 'R-0001', score: 80 },
      { rowId: 'R-0002', ok: false, error: { code: 'MODEL_TIMEOUT', message: 'timeout' } },
      { rowId: 'R-0003', score: 88 },
      { rowId: 'R-0004', error: 'rate limited' },
    ]);

    let doc = await ledger.reconcile(batchId);
    expect(doc.errorCount).toBe(2);
    // oxlint-disable-next-line unicorn/no-array-sort -- assertion on a fresh mapped array; ES2020 lacks toSorted.
    expect(doc.errors.map((entry) => entry.rowId).sort()).toEqual(['R-0002', 'R-0004']);
    expect(doc.errors.find((entry) => entry.rowId === 'R-0002')?.code).toBe('MODEL_TIMEOUT');
    expect(doc.complete).toBe(false);

    const batchBeforeRetry = await ledger.getBatch(batchId);
    expect(batchBeforeRetry.status).toBe('open');

    const { reset } = await ledger.retryFailed(batchId);
    expect(reset).toBe(2);
    const retriedClaim = await ledger.claim(batchId, { limit: 4 });
    // oxlint-disable-next-line unicorn/no-array-sort -- assertion on a fresh mapped array; ES2020 lacks toSorted.
    expect(retriedClaim.map((row) => row.rowId).sort()).toEqual(['R-0002', 'R-0004']);

    await ledger.markSubmitted(batchId, ['R-0002', 'R-0004']);
    await ledger.ingest(batchId, [
      { rowId: 'R-0002', score: 95 },
      { rowId: 'R-0004', score: 96 },
    ]);

    doc = await ledger.finalize(batchId);
    expect(doc.complete).toBe(true);
    expect(doc.acceptedCount).toBe(4);
    expect(doc.errors).toEqual([]);
    expect(doc.missing).toEqual([]);
    const persisted = await ledger.getBatch(batchId);
    expect(persisted.status).toBe('complete');
    expect(await access(path.join(dir, 'documents', `${batchId}.json`))).toBeUndefined();
  });

  it('never downgrades an accepted row when a late error/duplicate arrives', async () => {
    const ledger = await BatchLedger.open({ dir });
    const { record } = await ledger.prepare(manifest(1));
    await ledger.ingest(record.batchId, [{ rowId: 'R-0001', score: 100 }]);
    await ledger.finalize(record.batchId);

    await ledger.ingest(record.batchId, [{ rowId: 'R-0001', ok: false, error: 'late failure' }]);
    const batch = await ledger.getBatch(record.batchId);
    expect(batch.rows['R-0001']?.state).toBe('succeeded');
    expect(batch.rows['R-0001']?.result).toEqual(100);
    expect(batch.rows['R-0001']?.duplicateCount).toBe(1);
  });

  it('treats a voided batch as terminal and never complete or claimable', async () => {
    const ledger = await BatchLedger.open({ dir });
    const { record } = await ledger.prepare(manifest(3));
    await ledger.ingest(
      record.batchId,
      manifest(3).rows.map((row) => ({ rowId: row.rowId, score: 1 })),
    );
    await ledger.finalize(record.batchId);

    const doc = await ledger.voidBatch(record.batchId, '客户撤单');
    expect(doc.voided).toBe(true);
    expect(doc.complete).toBe(false);
    expect(doc.voidReason).toBe('客户撤单');

    await expect(ledger.claim(record.batchId)).rejects.toBeInstanceOf(BatchVoidedError);
    await expect(ledger.retryFailed(record.batchId)).rejects.toBeInstanceOf(BatchVoidedError);

    const afterFinalize = await ledger.finalize(record.batchId);
    expect(afterFinalize.complete).toBe(false);
    const persisted = await ledger.getBatch(record.batchId);
    expect(persisted.status).toBe('voided');
  });

  it('resumes after a partial result set by filling only the missing rows in a new process', async () => {
    const input = manifest(8, 'P');
    const first = await BatchLedger.open({ dir, machineId: 'machine-A', workerId: 'w1' });
    const prepared = await first.prepare(input);
    await first.ingest(
      prepared.record.batchId,
      input.rows.slice(0, 3).map((row) => ({ rowId: row.rowId, score: 1 })),
    );
    const partial = await first.reconcile(prepared.record.batchId);
    expect(partial.missing).toEqual(['P-0004', 'P-0005', 'P-0006', 'P-0007', 'P-0008']);

    // Simulate a different machine/process taking over the same ledger directory.
    const second = await BatchLedger.open({ dir, machineId: 'machine-B', workerId: 'w2' });
    const resumed = await second.prepare(input);
    expect(resumed.resumed).toBe(true);
    await second.ingest(
      resumed.record.batchId,
      input.rows.slice(3).map((row) => ({ rowId: row.rowId, score: 2 })),
    );
    const doc = await second.finalize(resumed.record.batchId);
    expect(doc.complete).toBe(true);
    expect(doc.acceptedCount).toBe(8);
    const batch = await second.getBatch(resumed.record.batchId);
    expect(batch.createdBy).toBe('machine-A');
    expect(batch.lastWriter?.machineId).toBe('machine-B');
  });

  it('runs the recoverable runner and aborts cleanly after persisting the ledger', async () => {
    const ledger = await BatchLedger.open({ dir });
    const input = manifest(4, 'A');
    const transport: BatchTransport<{ text: string }> = {
      async submit() {
        await Promise.resolve();
      },
      collect(context) {
        return context.rowIds.map((rowId) => ({ rowId, score: 1 }));
      },
    };
    const controller = new AbortController();
    controller.abort();
    await expect(runScoringBatch({ ledger, input, transport, signal: controller.signal })).rejects.toThrow(
      /aborted/iu,
    );

    const batches = await ledger.listBatches();
    expect(batches).toHaveLength(1);
    expect(batches[0]?.totalRows).toBe(4);
  });

  it('enforces the entry cap by evicting oldest terminal batches and protecting active ones', async () => {
    const capped = await BatchLedger.open({ dir, maxEntries: 4, auditLimit: 10 });
    await capped.prepare({
      batchId: 'OLD-DONE',
      rows: [1, 2, 3].map((n) => ({ rowId: `O-${n}`, payload: n })),
    });
    await capped.ingest(
      'OLD-DONE',
      [1, 2, 3].map((n) => ({ rowId: `O-${n}`, score: n })),
    );
    await capped.finalize('OLD-DONE');

    await capped.prepare({
      batchId: 'NEW-ACTIVE',
      rows: [1, 2].map((n) => ({ rowId: `N-${n}`, payload: n })),
    });
    const listAfterEviction = await capped.listBatches();
    expect(listAfterEviction.map((batch) => batch.batchId)).toEqual(['NEW-ACTIVE']);

    const ledgerFile = JSON.parse(await readFile(path.join(dir, 'ledger.json'), 'utf-8'));
    expect(ledgerFile.meta.evictedBatches).toBe(1);
    expect(ledgerFile.meta.evictedEntries).toBe(3);
    // The published 文书 for the evicted terminal batch remains as the financial record.
    await access(path.join(dir, 'documents', 'OLD-DONE.json'));

    const overflowDir = await mkdtemp(path.join(tmpdir(), 'bl-cap-over-'));
    try {
      const overflow = await BatchLedger.open({ dir: overflowDir, maxEntries: 3 });
      await expect(
        overflow.prepare({
          batchId: 'TOO-BIG',
          rows: Array.from({ length: 5 }, (_, i) => ({ rowId: `B-${i}`, payload: i })),
        }),
      ).rejects.toBeInstanceOf(LedgerCapacityError);
      expect(await overflow.listBatches()).toEqual([]);
    } finally {
      await rm(overflowDir, { recursive: true, force: true });
    }
  });

  it('recovers a stale cross-process lock but rejects a fresh held lock', async () => {
    const lockPath = path.join(dir, 'ledger.lock');
    const staleLedger = await BatchLedger.open({ dir, lockWaitMs: 200, lockRetryMs: 20, lockTtlMs: 5000 });
    await writeFile(lockPath, JSON.stringify({ pid: 999_999, machineId: 'dead', expiresAt: 1 }));
    const batch = await staleLedger.prepare(manifest(1, 'L'));
    expect(batch.record.batchId).toBeTruthy();
    expect(existsSync(lockPath)).toBe(false);

    await writeFile(
      lockPath,
      JSON.stringify({ pid: process.pid, machineId: 'live', expiresAt: Date.now() + 60_000 }),
    );
    const lockedLedger = await BatchLedger.open({ dir, lockWaitMs: 120, lockRetryMs: 20, lockTtlMs: 60_000 });
    await expect(lockedLedger.prepare(manifest(1, 'M'))).rejects.toBeInstanceOf(LedgerLockError);
  });

  it('handles a large manifest and bulk result ingest in linear time', async () => {
    const ledger = await BatchLedger.open({ dir });
    const size = 10_000;
    const input = manifest(size, 'BIG');
    const started = Date.now();
    const prepared = await ledger.prepare(input);
    const claimed = await ledger.claim(prepared.record.batchId, { limit: size, leaseMs: 60_000 });
    expect(claimed).toHaveLength(size);
    await ledger.markSubmitted(
      prepared.record.batchId,
      claimed.map((row) => row.rowId),
    );
    const results: ScoringResult[] = input.rows.map((row) => ({ rowId: row.rowId, score: 42 }));
    const report = await ledger.ingest(prepared.record.batchId, results);
    const doc = await ledger.finalize(prepared.record.batchId);
    const elapsed = Date.now() - started;
    expect(report.counts.succeeded).toBe(size);
    expect(doc.complete).toBe(true);
    expect(doc.acceptedCount).toBe(size);
    expect(elapsed).toBeLessThan(20_000);
  }, 60_000);
});
