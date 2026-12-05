// The batch-ledger error hierarchy is co-located with its domain; the file
// intentionally groups the small set of boundary errors.
/* oxlint-disable max-classes-per-file */

/** Thrown when a batch id is reused with a different input digest. */
export class BatchDigestMismatchError extends Error {
  readonly batchId: string;
  readonly expectedDigest: string;
  readonly actualDigest: string;

  constructor(batchId: string, expectedDigest: string, actualDigest: string) {
    super(
      `Batch ${batchId} already exists with input digest ${expectedDigest.slice(0, 12)} but the new summary is ${actualDigest.slice(0, 12)}; a batch number cannot be reused for a different manifest`,
    );
    this.name = 'BatchDigestMismatchError';
    this.batchId = batchId;
    this.expectedDigest = expectedDigest;
    this.actualDigest = actualDigest;
  }
}

/** Thrown when a batch id does not exist in the ledger. */
export class BatchNotFoundError extends Error {
  readonly batchId: string;

  constructor(batchId: string) {
    super(`Batch ${batchId} is not present in the ledger`);
    this.name = 'BatchNotFoundError';
    this.batchId = batchId;
  }
}

/** Thrown when an operation targets a voided batch. */
export class BatchVoidedError extends Error {
  readonly batchId: string;
  readonly reason?: string;

  constructor(batchId: string, reason?: string) {
    super(
      `Batch ${batchId} is voided${reason ? `: ${reason}` : ''}; a voided batch cannot be submitted or counted as complete`,
    );
    this.name = 'BatchVoidedError';
    this.batchId = batchId;
    if (reason !== undefined) {
      this.reason = reason;
    }
  }
}

/** Thrown when the ledger entry cap cannot be satisfied without dropping active rows. */
export class LedgerCapacityError extends Error {
  readonly maxEntries: number;
  readonly currentEntries: number;
  readonly requestedEntries: number;
  readonly evictedEntries: number;

  constructor(maxEntries: number, currentEntries: number, requestedEntries: number, evictedEntries: number) {
    super(
      `Ledger entry cap ${maxEntries} exceeded: ${currentEntries} entries retained plus ${requestedEntries} requested; evicted ${evictedEntries} terminal entries but active rows cannot be dropped`,
    );
    this.name = 'LedgerCapacityError';
    this.maxEntries = maxEntries;
    this.currentEntries = currentEntries;
    this.requestedEntries = requestedEntries;
    this.evictedEntries = evictedEntries;
  }
}

/** Thrown when the cross-process ledger lock cannot be acquired in time. */
export class LedgerLockError extends Error {
  readonly lockPath: string;

  constructor(lockPath: string) {
    super(
      `Timed out waiting for ledger lock ${lockPath}; another process holds it or a stale lock needs TTL recovery`,
    );
    this.name = 'LedgerLockError';
    this.lockPath = lockPath;
  }
}

/** Thrown when the input manifest itself contains duplicate fixed row numbers. */
export class DuplicateInputRowError extends Error {
  readonly duplicateRowIds: string[];

  constructor(duplicateRowIds: string[]) {
    super(`Input manifest contains duplicate fixed row numbers: ${duplicateRowIds.join(', ')}`);
    this.name = 'DuplicateInputRowError';
    this.duplicateRowIds = duplicateRowIds;
  }
}
