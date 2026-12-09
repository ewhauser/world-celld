/**
 * Wire contract of a run's live event feed: a bounded long-poll read of the
 * run cell's log after a slot (`WorkflowRunDO.waitForEvents`), shared by the
 * worker router and the client that serves `events.subscribe`.
 */
import { isNonNegativeSafeInteger, isRecord } from './validation.js';

/** Longest one feed read waits on the run cell for a new event. */
export const MAX_EVENT_FEED_WAIT_MS = 20_000;
/** Most events one feed read returns. */
export const MAX_EVENT_FEED_PAGE = 200;
/**
 * Most feed reads one run cell holds open at once. A spec 9 run has one
 * orchestrator delivery at a time, each with one feed, so a healthy run holds
 * one or two (a delivery and the one overlapping it after a lost lease).
 */
export const MAX_EVENT_FEED_WAITERS_PER_RUN = 8;

export interface EventFeedRequest {
  /** Read the events whose slot is above this one. `0` reads from the start. */
  afterSlot: number;
  /** At most this many events, `1` to {@link MAX_EVENT_FEED_PAGE}. */
  limit: number;
  /**
   * When nothing is above `afterSlot`, wait up to this long for a commit,
   * `0` to {@link MAX_EVENT_FEED_WAIT_MS}. An empty page means the wait ran
   * out, not that the run ended.
   */
  waitMs: number;
}

export interface EventFeedPage<E> {
  /** The events above `afterSlot`, in slot order. */
  data: E[];
  /** More events are committed past the last one returned. */
  hasMore: boolean;
}

/** Raised by a run cell that already holds its quota of feed reads. */
export class EventFeedLimitError extends Error {
  override readonly name = 'EventFeedLimitError';
  readonly status = 429;
}

export function validateEventFeedRequest(value: unknown): EventFeedRequest {
  if (!isRecord(value)) throw new TypeError('event feed request must be an object');
  const { afterSlot, limit, waitMs } = value;
  if (!isNonNegativeSafeInteger(afterSlot)) {
    throw new TypeError('event feed afterSlot must be a non-negative safe integer');
  }
  if (
    !Number.isSafeInteger(limit) ||
    (limit as number) < 1 ||
    (limit as number) > MAX_EVENT_FEED_PAGE
  ) {
    throw new TypeError(`event feed limit must be between 1 and ${MAX_EVENT_FEED_PAGE}`);
  }
  if (!isNonNegativeSafeInteger(waitMs) || waitMs > MAX_EVENT_FEED_WAIT_MS) {
    throw new TypeError(`event feed waitMs must be between 0 and ${MAX_EVENT_FEED_WAIT_MS}`);
  }
  return { afterSlot, limit: limit as number, waitMs };
}
