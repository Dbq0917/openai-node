import { mkdtemp, rm } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import path from 'node:path';

import { afterEach, beforeEach, describe, expect, it } from 'vitest';

import { formatDemoReport, runLedgerDemo } from '../../src/batch-ledger/index';

describe('batch ledger 端到端演示场景', () => {
  let dir: string;

  beforeEach(async () => {
    dir = await mkdtemp(path.join(tmpdir(), 'feedback-batch-ledger-demo-test-'));
  });

  afterEach(async () => {
    await rm(dir, { recursive: true, force: true });
  });

  it('runs the full incident-remediation narrative with every invariant checked', async () => {
    const report = await runLedgerDemo({ dir, rows: 16 });

    expect(report.checks.length).toBeGreaterThanOrEqual(12);
    for (const check of report.checks) {
      expect(check.ok, `${check.name}: ${check.detail}`).toBe(true);
    }

    expect(report.concurrent).toMatchObject({
      rows: 16,
      deliveryLines: 16,
      uniqueDeliveredRows: 16,
      maxDeliveriesPerRow: 1,
      finalAccepted: 16,
    });
    expect(report.partialResume).toMatchObject({
      firstAccepted: 6,
      firstMissing: 6,
      resumeDeliveries: 0,
      finalAccepted: 12,
      complete: true,
      newMachine: 'machine-B',
    });
    // oxlint-disable-next-line unicorn/no-array-sort -- assertion sorts the report's own fresh array; ES2020 lacks toSorted.
    expect(report.errors.segregated.sort()).toEqual(['E-0002', 'E-0004']);
    expect(report.errors.retriedAccepted).toBe(4);
    expect(report.errors.complete).toBe(true);
    expect(report.voided).toMatchObject({ batchId: 'DEMO-VOID', complete: false, claimRejected: true });
    expect(report.capacity).toMatchObject({
      cap: 4,
      evictedBatches: 1,
      survivingBatch: 'CAP-TWO',
      overCapRejected: true,
      archivedDocument: true,
    });

    const text = formatDemoReport(report);
    expect(text).toContain('全部');
    expect(text).toContain('PASS');
  });
});
