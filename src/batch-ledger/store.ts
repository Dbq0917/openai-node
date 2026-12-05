/* oxlint-disable eslint/no-use-before-define, eslint/no-await-in-loop -- the lock poll loop is a sequential retry protocol and helpers are hoisted */
import { randomBytes } from 'node:crypto';
import { mkdir, open, readFile, rename, rm } from 'node:fs/promises';
import path from 'node:path';

import { LedgerLockError } from './errors';
import type { LedgerFile } from './types';

export const LEDGER_FILE_NAME = 'ledger.json';
export const LOCK_FILE_NAME = 'ledger.lock';
export const DOCUMENTS_DIR_NAME = 'documents';

export const DEFAULT_LOCK_WAIT_MS = 10_000;
export const DEFAULT_LOCK_RETRY_MS = 25;
export const DEFAULT_LOCK_TTL_MS = 30_000;

interface LockPayload {
  pid: number;
  machineId: string;
  workerId: string;
  acquiredAt: string;
  expiresAt: number;
}

function sleep(ms: number): Promise<void> {
  // oxlint-disable-next-line promise/avoid-new -- wrapping the timer callback in a promise is the standard delay primitive.
  return new Promise<void>((resolve) => {
    setTimeout(resolve, ms);
  });
}

/**
 * Owns the on-disk ledger directory: atomic JSON persistence and a cross-process
 * exclusive lock. All reads/writes go through `withTransaction` so two services
 * (or two machines sharing the ledger volume) can never read-modify-write at the
 * same time.
 */
export class LedgerStore {
  readonly dir: string;
  readonly ledgerPath: string;
  readonly lockPath: string;
  readonly documentsDir: string;

  private readonly lockWaitMs: number;
  private readonly lockRetryMs: number;
  private readonly lockTtlMs: number;
  private readonly machineId: string;
  private readonly workerId: string;
  private readonly now: () => number;

  /** Serializes transactions of this instance; the file lock serializes processes. */
  private queue: Promise<unknown> = Promise.resolve();
  private writeCounter = 0;

  constructor(options: {
    dir: string;
    lockWaitMs?: number | undefined;
    lockRetryMs?: number | undefined;
    lockTtlMs?: number | undefined;
    machineId: string;
    workerId: string;
    now?: (() => number) | undefined;
  }) {
    this.dir = options.dir;
    this.ledgerPath = path.join(options.dir, LEDGER_FILE_NAME);
    this.lockPath = path.join(options.dir, LOCK_FILE_NAME);
    this.documentsDir = path.join(options.dir, DOCUMENTS_DIR_NAME);
    this.lockWaitMs = options.lockWaitMs ?? DEFAULT_LOCK_WAIT_MS;
    this.lockRetryMs = options.lockRetryMs ?? DEFAULT_LOCK_RETRY_MS;
    this.lockTtlMs = options.lockTtlMs ?? DEFAULT_LOCK_TTL_MS;
    this.machineId = options.machineId;
    this.workerId = options.workerId;
    this.now = options.now ?? Date.now;
  }

  async ensureDirectories(): Promise<void> {
    await mkdir(this.dir, { recursive: true });
    await mkdir(this.documentsDir, { recursive: true });
  }

  /**
   * Run `task` with the in-process queue and the cross-process lock held. The
   * task receives the current ledger file and returns `{ file, result }`; the
   * file is atomically persisted once after the task succeeds.
   */
  withTransaction<T>(
    task: (file: LedgerFile) => Promise<{ file: LedgerFile; result: T }> | { file: LedgerFile; result: T },
  ): Promise<T> {
    const run = this.queue.then(async () => {
      await this.ensureDirectories();
      return this.withFileLock(async () => {
        const file = await this.readLedger();
        const outcome = await task(file);
        await this.writeLedger(outcome.file);
        return outcome.result;
      });
    });
    // Keep the queue alive even if a transaction rejects; the caller sees the error.
    // oxlint-disable-next-line promise/prefer-await-to-callbacks -- queue bookkeeping must attach a rejection handler without awaiting inside the sync chain.
    this.queue = run.catch((error: unknown) => {
      // The rejection is delivered to the caller through `run`; the serial queue must keep accepting later transactions.
      void error;
    });
    return run;
  }

  /** Read the ledger, or return a fresh empty ledger when none exists yet. */
  async readLedger(): Promise<LedgerFile> {
    let raw: string;
    try {
      raw = await readFile(this.ledgerPath, 'utf-8');
    } catch (error) {
      // SAFETY: Node fs errors carry a string `code`; the ENOENT branch is the only case handled here.
      if ((error as NodeJS.ErrnoException).code === 'ENOENT') {
        return createEmptyLedger(this.machineId, this.now());
      }
      throw error;
    }
    // SAFETY: the ledger file is written by this module via atomic JSON; the format/version/batches checks below reject anything unexpected.
    const parsed = JSON.parse(raw) as Partial<LedgerFile>;
    if (parsed.format !== 'feedback-batch-ledger' || parsed.version !== 1 || !parsed.batches) {
      throw new Error(`Ledger file ${this.ledgerPath} is not a recognized feedback batch ledger`);
    }
    return {
      format: 'feedback-batch-ledger',
      version: 1,
      createdAt: parsed.createdAt ?? new Date(this.now()).toISOString(),
      updatedAt: parsed.updatedAt ?? new Date(this.now()).toISOString(),
      machineId: parsed.machineId ?? this.machineId,
      meta: {
        createdBatches: parsed.meta?.createdBatches ?? 0,
        evictedBatches: parsed.meta?.evictedBatches ?? 0,
        evictedEntries: parsed.meta?.evictedEntries ?? 0,
      },
      // SAFETY: `parsed.batches` passed the truthiness check and the document is this ledger's own durable output; row access still handles missing entries.
      batches: parsed.batches as LedgerFile['batches'],
    };
  }

  /** Atomic JSON write via temp file + rename, with a fsync on the temp file. */
  async writeLedger(file: LedgerFile): Promise<void> {
    file.updatedAt = new Date(this.now()).toISOString();
    await this.atomicWriteJson(this.ledgerPath, file);
  }

  async writeDocument(fileName: string, document: unknown): Promise<string> {
    const target = path.join(this.documentsDir, fileName);
    await mkdir(this.documentsDir, { recursive: true });
    await this.atomicWriteJson(target, document);
    return target;
  }

  async atomicWriteJson(targetPath: string, value: unknown): Promise<void> {
    await mkdir(path.dirname(targetPath), { recursive: true });
    this.writeCounter += 1;
    const tempPath = `${targetPath}.tmp-${process.pid}-${this.writeCounter}-${randomBytes(4).toString('hex')}`;
    const handle = await open(tempPath, 'wx');
    try {
      await handle.writeFile(`${JSON.stringify(value, null, 2)}\n`, 'utf-8');
      await handle.sync();
    } finally {
      await handle.close();
    }
    await rename(tempPath, targetPath);
  }

  /**
   * Exclusive-lock acquisition using `open(..., 'wx')`. Stale locks whose TTL
   * expired (holder killed mid-transaction) are removed and retried.
   */
  private async withFileLock<T>(task: () => Promise<T>): Promise<T> {
    const deadline = this.now() + this.lockWaitMs;
    let acquired = false;
    try {
      while (!acquired) {
        try {
          const handle = await open(this.lockPath, 'wx');
          const payload: LockPayload = {
            pid: process.pid,
            machineId: this.machineId,
            workerId: this.workerId,
            acquiredAt: new Date(this.now()).toISOString(),
            expiresAt: this.now() + this.lockTtlMs,
          };
          await handle.writeFile(`${JSON.stringify(payload)}\n`, 'utf-8');
          await handle.close();
          acquired = true;
        } catch (error) {
          // SAFETY: Node fs errors expose the syscall code; only EEXIST means another holder owns the lock.
          if ((error as NodeJS.ErrnoException).code !== 'EEXIST') {
            throw error;
          }
          const stale = await this.isStaleLock();
          if (stale) {
            await rm(this.lockPath, { force: true });
            continue;
          }
          if (this.now() >= deadline) {
            throw new LedgerLockError(this.lockPath);
          }
          await sleep(this.lockRetryMs);
        }
      }
      return await task();
    } finally {
      if (acquired) {
        try {
          await rm(this.lockPath, { force: true });
        } catch {
          // The lock may already have been removed by stale-lock recovery; release is best-effort.
        }
      }
    }
  }

  private async isStaleLock(): Promise<boolean> {
    try {
      const raw = await readFile(this.lockPath, 'utf-8');
      // SAFETY: the lock payload is written by this same protocol; a malformed/partial file falls into the catch and is treated as stale.
      const payload = JSON.parse(raw) as Partial<LockPayload>;
      return typeof payload.expiresAt === 'number' && payload.expiresAt < this.now();
    } catch {
      // Unreadable/partial lock file from a crashed writer is treated as stale.
      return true;
    }
  }
}

export function createEmptyLedger(machineId: string, nowMs: number): LedgerFile {
  const iso = new Date(nowMs).toISOString();
  return {
    format: 'feedback-batch-ledger',
    version: 1,
    createdAt: iso,
    updatedAt: iso,
    machineId,
    meta: { createdBatches: 0, evictedBatches: 0, evictedEntries: 0 },
    batches: {},
  };
}

/** Best-effort removal of a ledger file (used by tests/ops; not part of the flow). */
export async function removeLedgerArtifacts(dir: string): Promise<void> {
  await rm(path.join(dir, LEDGER_FILE_NAME), { force: true });
  await rm(path.join(dir, LOCK_FILE_NAME), { force: true });
  await rm(path.join(dir, DOCUMENTS_DIR_NAME), { recursive: true, force: true });
}
