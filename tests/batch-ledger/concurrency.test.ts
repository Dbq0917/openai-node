import { spawn } from 'node:child_process';
import { mkdtemp, rm, readFile } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import path from 'node:path';

import { afterEach, describe, expect, it } from 'vitest';

import { BatchLedger } from '../../src/batch-ledger/index';

const repoRoot = path.join(__dirname, '..', '..');
const tsNodeBin = path.join(repoRoot, 'node_modules', 'ts-node', 'dist', 'bin.js');
const childEntry = path.join(__dirname, 'fixtures', 'child-worker.ts');

interface ChildResult {
  code: number | null;
  stdout: string;
  stderr: string;
}

function runChild(args: string[], timeoutMs = 180_000): Promise<ChildResult> {
  // oxlint-disable-next-line promise/avoid-new -- the child-process lifecycle is event driven; the promise wraps exit/error events.
  return new Promise((resolve, reject) => {
    const child = spawn(process.execPath, [tsNodeBin, '--transpile-only', '--swc', childEntry, ...args], {
      cwd: repoRoot,
      env: process.env,
      stdio: ['ignore', 'pipe', 'pipe'],
    });
    let stdout = '';
    let stderr = '';
    child.stdout.on('data', (chunk: Buffer) => {
      stdout += chunk.toString();
    });
    child.stderr.on('data', (chunk: Buffer) => {
      stderr += chunk.toString();
    });
    const timer = setTimeout(() => {
      child.kill('SIGKILL');
      reject(new Error(`child timed out: ${args.join(' ')}\n${stderr}\n${stdout}`));
    }, timeoutMs);
    child.on('error', (error) => {
      clearTimeout(timer);
      reject(error);
    });
    child.on('exit', (code) => {
      clearTimeout(timer);
      resolve({ code, stdout, stderr });
    });
  });
}

interface DeliveryRecord {
  at: number;
  rowId: string;
  worker: string;
  attempt: number;
}

function parseDeliveryLine(line: string): DeliveryRecord {
  // SAFETY: delivery-log.ndjson is written by the bundled child worker as one DeliveryRecord JSON object per line.
  return JSON.parse(line) as DeliveryRecord;
}

async function readDeliveryLog(dir: string): Promise<DeliveryRecord[]> {
  const raw = await readFile(path.join(dir, 'delivery-log.ndjson'), 'utf-8').catch(() => '');
  return raw
    .split('\n')
    .filter((line) => line.trim().length > 0)
    .map(parseDeliveryLine);
}

function deliveryCounts(records: DeliveryRecord[]): Map<string, number> {
  const counts = new Map<string, number>();
  for (const record of records) {
    counts.set(record.rowId, (counts.get(record.rowId) ?? 0) + 1);
  }
  return counts;
}

const sleep = (ms: number): Promise<void> =>
  // oxlint-disable-next-line promise/avoid-new -- timer-to-promise bridge for the short claim-lease wait.
  new Promise<void>((resolve) => {
    setTimeout(resolve, ms);
  });

describe('batch ledger 跨进程/跨机器边界', () => {
  const dirs: string[] = [];

  afterEach(async () => {
    await Promise.all(dirs.splice(0).map((dir) => rm(dir, { recursive: true, force: true })));
  });

  async function newDir(label: string): Promise<string> {
    const dir = await mkdtemp(path.join(tmpdir(), `feedback-bl-${label}-`));
    dirs.push(dir);
    return dir;
  }

  it('two real processes working the same batch never submit a fixed row twice', async () => {
    const dir = await newDir('concurrent');
    const shared = [
      '--dir',
      dir,
      '--mode',
      'concurrent',
      '--batch',
      'CHILD-CONCURRENT',
      '--prefix',
      'CC',
      '--rows',
      '24',
    ];

    const [workerA, workerB] = await Promise.all([
      runChild([...shared, '--worker', 'svc-A', '--machine', 'machine-A']),
      runChild([...shared, '--worker', 'svc-B', '--machine', 'machine-B']),
    ]);

    expect(workerA.code, workerA.stderr).toBe(0);
    expect(workerB.code, workerB.stderr).toBe(0);

    const records = await readDeliveryLog(dir);
    expect(records).toHaveLength(24);
    const counts = deliveryCounts(records);
    expect(counts.size).toBe(24);
    for (const [rowId, count] of counts) {
      expect(count, `${rowId} delivered ${count} times`).toBe(1);
    }

    const ledger = await BatchLedger.open({ dir });
    const batch = await ledger.getBatch('CHILD-CONCURRENT');
    expect(batch.status).toBe('complete');
    expect(batch.counts.succeeded).toBe(24);
    // The scripted duplicate result (CC-0002 emitted twice) is audited but billed once.
    expect(batch.rows['CC-0002']?.state).toBe('succeeded');
    expect(batch.rows['CC-0002']?.duplicateCount).toBeGreaterThanOrEqual(1);
  }, 240_000);

  it('resumes after a worker dies mid-delivery and re-sends only expired claims, never the whole list', async () => {
    const dir = await newDir('crash');
    const crash = await runChild([
      '--dir',
      dir,
      '--mode',
      'crash-claim',
      '--batch',
      'CHILD-CRASH',
      '--prefix',
      'CR',
      '--rows',
      '9',
      '--lease-ms',
      '600',
      '--worker',
      'crasher',
      '--machine',
      'machine-A',
    ]);
    expect(crash.code).toBe(7);
    expect(crash.stdout).toContain('crash-claim');

    // Wait for the short claim lease to expire.
    await sleep(900);

    const resume = await runChild([
      '--dir',
      dir,
      '--mode',
      'resume',
      '--batch',
      'CHILD-CRASH',
      '--prefix',
      'CR',
      '--rows',
      '9',
      '--lease-ms',
      '30000',
      '--worker',
      'resumer',
      '--machine',
      'machine-B',
    ]);
    expect(resume.code, resume.stderr).toBe(0);

    const records = await readDeliveryLog(dir);
    expect(records).toHaveLength(12);
    const counts = deliveryCounts(records);
    expect(counts.get('CR-0001')).toBe(2);
    expect(counts.get('CR-0002')).toBe(2);
    expect(counts.get('CR-0003')).toBe(2);
    for (let index = 4; index <= 9; index += 1) {
      expect(counts.get(`CR-${String(index).padStart(4, '0')}`)).toBe(1);
    }

    const ledger = await BatchLedger.open({ dir });
    const batch = await ledger.getBatch('CHILD-CRASH');
    expect(batch.status).toBe('complete');
    expect(batch.counts.succeeded).toBe(9);
    // The new machine did not wipe the earlier ledger: creator stays machine-A, last writer is machine-B.
    expect(batch.createdBy).toBe('machine-A');
    expect(batch.lastWriter?.machineId).toBe('machine-B');
  }, 240_000);

  it('completes a half-collected batch from another machine without re-submitting filed rows', async () => {
    const dir = await newDir('half');
    const half = await runChild([
      '--dir',
      dir,
      '--mode',
      'half-exit',
      '--batch',
      'CHILD-HALF',
      '--prefix',
      'HH',
      '--rows',
      '12',
      '--worker',
      'half-worker',
      '--machine',
      'machine-A',
    ]);
    expect(half.code, half.stderr).toBe(0);

    const ledger = await BatchLedger.open({ dir });
    let batch = await ledger.getBatch('CHILD-HALF');
    expect(batch.counts.succeeded).toBe(6);
    expect(batch.counts.submitted).toBe(6);

    const resume = await runChild([
      '--dir',
      dir,
      '--mode',
      'resume',
      '--batch',
      'CHILD-HALF',
      '--prefix',
      'HH',
      '--rows',
      '12',
      '--worker',
      'next-machine',
      '--machine',
      'machine-B',
    ]);
    expect(resume.code, resume.stderr).toBe(0);

    batch = await ledger.getBatch('CHILD-HALF');
    expect(batch.status).toBe('complete');
    expect(batch.counts.succeeded).toBe(12);

    // The half-exit process logged one delivery per row; the resume only collected results.
    const records = await readDeliveryLog(dir);
    expect(records).toHaveLength(12);
    for (const count of deliveryCounts(records).values()) {
      expect(count).toBe(1);
    }
  }, 240_000);
});
