/**
 * Process-boundary worker for the batch-ledger concurrency/recovery regression.
 * It is spawned as a real Node process (via ts-node + SWC) against a temp ledger
 * directory, so file locks, atomic writes and cross-process claims are exercised
 * through the public BatchLedger/runScoringBatch entrypoints.
 *
 * Modes:
 *   concurrent  two workers run the same manifest at once (must not double-submit)
 *   half-exit   submit all rows, file only the first half results, then exit
 *   crash-claim claim+submit the first three rows, then die before marking/filing
 *   resume      run the recoverable loop to completion for the given batch
 */
import { appendFileSync } from 'node:fs';
import path from 'node:path';

import { BatchLedger } from '../../../src/batch-ledger/ledger';
import { runScoringBatch } from '../../../src/batch-ledger/runner';
import type { BatchSubmission, BatchTransport, CollectContext } from '../../../src/batch-ledger/runner';
import type { BatchManifest, ScoringResult } from '../../../src/batch-ledger/types';

interface ChildArgs {
  dir: string;
  worker: string;
  machine: string;
  mode: 'concurrent' | 'half-exit' | 'crash-claim' | 'resume';
  rows: number;
  batchId: string;
  prefix: string;
  leaseMs: number;
}

function parseArgs(argv: readonly string[]): ChildArgs {
  const get = (flag: string, fallback: string): string => {
    const index = argv.indexOf(flag);
    const value = index === -1 ? undefined : argv[index + 1];
    return value === undefined ? fallback : value;
  };
  const modeValue = get('--mode', 'resume');
  const mode: ChildArgs['mode'] =
    modeValue === 'concurrent' ||
    modeValue === 'half-exit' ||
    modeValue === 'crash-claim' ||
    modeValue === 'resume'
      ? modeValue
      : 'resume';
  return {
    dir: get('--dir', process.env['BL_DIR'] ?? '/tmp/bl-child'),
    worker: get('--worker', `worker-${process.pid}`),
    machine: get('--machine', 'machine-child'),
    mode,
    rows: Number(get('--rows', '12')),
    batchId: get('--batch', 'CHILD-BATCH'),
    prefix: get('--prefix', 'R'),
    leaseMs: Number(get('--lease-ms', '30000')),
  };
}

function rowId(prefix: string, index: number): string {
  return `${prefix}-${String(index + 1).padStart(4, '0')}`;
}

function buildInput(args: ChildArgs): BatchManifest<{ text: string }> {
  return {
    batchId: args.batchId,
    rows: Array.from({ length: args.rows }, (_, index) => ({
      rowId: rowId(args.prefix, index),
      payload: { text: `${args.prefix}-item-${index + 1}` },
    })),
  };
}

function appendDeliveryLog(dir: string, rowIdValue: string, worker: string, attempt: number): void {
  const line = `${JSON.stringify({ at: Date.now(), rowId: rowIdValue, worker, attempt })}\n`;
  appendFileSync(path.join(dir, 'delivery-log.ndjson'), line, 'utf-8');
}

class ChildTransport implements BatchTransport<{ text: string }> {
  private readonly args: ChildArgs;
  private readonly emitDuplicate: boolean;

  constructor(args: ChildArgs, emitDuplicate: boolean) {
    this.args = args;
    this.emitDuplicate = emitDuplicate;
  }

  async submit(submission: BatchSubmission<{ text: string }>): Promise<void> {
    for (const row of submission.rows) {
      appendDeliveryLog(this.args.dir, row.rowId, this.args.worker, row.attempt);
    }
  }

  collect(context: CollectContext): ScoringResult[] {
    const results: ScoringResult[] = [];
    for (const rowIdValue of context.rowIds) {
      const result: ScoringResult = { rowId: rowIdValue, score: 100 };
      results.push(result);
      if (this.emitDuplicate && rowIdValue === `${this.args.prefix}-0002`) {
        results.push({ ...result });
      }
    }
    return results;
  }
}

async function main(): Promise<number> {
  const args = parseArgs(process.argv.slice(2));
  const ledger = await BatchLedger.open({
    dir: args.dir,
    machineId: args.machine,
    workerId: args.worker,
    lockWaitMs: 60_000,
  });
  const input = buildInput(args);

  if (args.mode === 'concurrent' || args.mode === 'resume') {
    const run = await runScoringBatch({
      ledger,
      input,
      transport: new ChildTransport(args, args.mode === 'concurrent'),
      workerId: args.worker,
      limit: 4,
      leaseMs: args.leaseMs,
      maxRounds: 200,
    });
    process.stdout.write(
      `child ${args.mode} ${args.worker} complete=${run.complete} accepted=${run.document.acceptedCount} rounds=${run.rounds}\n`,
    );
    return run.complete ? 0 : 3;
  }

  if (args.mode === 'half-exit') {
    await ledger.prepare(input);
    const claimed = await ledger.claim(args.batchId, { limit: args.rows, leaseMs: 60_000 });
    const transport = new ChildTransport(args, false);
    const payloadById = new Map(input.rows.map((row) => [row.rowId, row.payload]));
    await transport.submit({
      batchId: args.batchId,
      inputDigest: '',
      rows: claimed.map((row) => {
        const payload = payloadById.get(row.rowId);
        if (payload === undefined) {
          throw new Error(`claimed row ${row.rowId} is missing from the child input manifest`);
        }
        return { rowId: row.rowId, attempt: row.attempt, payload };
      }),
    });
    await ledger.markSubmitted(
      args.batchId,
      claimed.map((row) => row.rowId),
      args.worker,
    );
    const half = input.rows
      .slice(0, Math.floor(args.rows / 2))
      .map((row) => ({ rowId: row.rowId, score: 77 }) satisfies ScoringResult);
    await ledger.ingest(args.batchId, half);
    process.stdout.write(`half-exit ${args.worker} filed=${half.length}\n`);
    return 0;
  }

  // crash-claim: deliver the first three rows, then die before the ledger marks them.
  await ledger.prepare(input);
  const claimed = await ledger.claim(args.batchId, { limit: 3, leaseMs: args.leaseMs });
  for (const row of claimed) {
    appendDeliveryLog(args.dir, row.rowId, args.worker, row.attempt);
  }
  process.stdout.write(`crash-claim ${args.worker} claimed=${claimed.length} exiting=7\n`);
  return 7;
}

async function bootstrap(): Promise<void> {
  try {
    process.exit(await main());
  } catch (error) {
    const detail = error instanceof Error ? (error.stack ?? error.message) : String(error);
    process.stderr.write(`child-worker failed: ${detail}\n`);
    process.exit(1);
  }
}

void bootstrap();
