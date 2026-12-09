/**
 * Wire contract of `runs.waitForTerminalStatus`: a bounded long-poll read of
 * a run's entity that the run cell answers once the run is terminal, or with
 * its latest snapshot when the wait runs out (`WorkflowRunDO.waitForTerminalRun`).
 * Shared by the worker router and the client.
 */
import { isNonNegativeSafeInteger, isRecord } from './validation.js';

/**
 * Longest one wait holds the run cell (and its HTTP request) open. A caller's
 * longer budget is served by consecutive waits.
 */
export const MAX_RUN_STATUS_WAIT_MS = 20_000;
/**
 * Most waits one run cell holds open at once. Past it a wait answers with the
 * current snapshot at once, which the contract allows: the caller paces its
 * own retries.
 */
export const MAX_RUN_STATUS_WAITERS_PER_RUN = 32;

export interface RunStatusWaitRequest {
  /**
   * While the run is not terminal, wait up to this long for a commit that
   * ends it, `0` to {@link MAX_RUN_STATUS_WAIT_MS}.
   */
  waitMs: number;
}

export function validateRunStatusWaitRequest(value: unknown): RunStatusWaitRequest {
  if (!isRecord(value)) throw new TypeError('run status wait request must be an object');
  const { waitMs } = value;
  if (!isNonNegativeSafeInteger(waitMs) || waitMs > MAX_RUN_STATUS_WAIT_MS) {
    throw new TypeError(`run status wait waitMs must be between 0 and ${MAX_RUN_STATUS_WAIT_MS}`);
  }
  return { waitMs };
}
