/**
 * `events.createBatch` inside a run cell: an ordered list of step and wait
 * events applied in ONE run-cell transaction, behind ONE in-band fence check.
 *
 * Shared by the real WorkflowRunDO and the in-memory test mocks, like
 * {@link applyFencedEvent}, which applies each item.
 *
 * - **Request-level checks.** Only step and wait events may ride a batch, at
 *   most {@link MAX_EVENT_BATCH_EVENTS} of them and
 *   {@link MAX_EVENT_BATCH_BYTES} bytes; anything else rejects the whole
 *   batch before the run cell is touched ({@link parseApplyEventBatchRequest}).
 * - **One fenced allocation.** An in-band batch (`params.inBand`) carries the
 *   orchestrator's `expectedSeqInBand` for the whole block. It is checked once,
 *   before any item: a stale orchestrator gets `IN_BAND_SUPERSEDED` and the
 *   batch writes and allocates nothing. The admitted items then take the
 *   positions right after the run's `seq`, one block, and the in-band count
 *   moves by the block in the same transaction (`allocated`).
 * - **Not atomic.** Each item reports the outcome its own single `create`
 *   would have had. A refused item writes nothing and takes no position, so
 *   the admitted items still form a dense block and no position is sealed.
 * - **Ordered per entity.** Once an item is refused, every later item with
 *   the same `correlationId` is refused too (`BATCH_EARLIER_ITEM_FAILED`,
 *   409), so a step's outcome never commits behind its refused creation.
 * - **No run mutation.** Step and wait events never change the run entity or
 *   release hooks, so a batch owes the derivative indexes nothing.
 * - **Skipped-slot report.** An in-band batch that names `eventCount` gets the
 *   events in positions `eventCount + 1` up to the block's first position.
 */

import type { CreateEventParams, CreateEventRequest, Event, Step, Wait } from '@workflow/world';
import { CreateEventSchema, slotToEventId } from '@workflow/world';
import {
  type ApplyEventErrorCode,
  type ApplyEventFailure,
  applyFencedEvent,
  EVENT_KEY_PREFIX,
  type EventLogCounters,
  type EventStore,
  listByPrefix,
} from './apply-event.js';
import { compact } from './util.js';

/** The event types a batch may carry: a run's step and wait events. */
export const BATCHABLE_EVENT_TYPES: ReadonlySet<string> = new Set([
  'step_created',
  'step_started',
  'step_retrying',
  'step_completed',
  'step_failed',
  'wait_created',
  'wait_completed',
]);

/**
 * Most events per batch. Above the runtime's own ceilings (64 for a spec 9
 * creation batch, 16 for spec 8 fan-out chunks and run-ahead groups), and
 * world-vercel's 100.
 */
export const MAX_EVENT_BATCH_EVENTS = 100;

/**
 * Most bytes per batch, counted as every event's JSON plus its binary payload
 * bytes ({@link eventBatchBytes}). The RPC body carries payloads as base64
 * under a 32 MiB cap, so this keeps a batch well inside one request. The
 * runtime's own spec 9 creation budget is 512 KiB.
 */
export const MAX_EVENT_BATCH_BYTES = 16 * 1024 * 1024;

/** Most events in one batch's skipped-slot report; past it, `hasMore`. */
export const MAX_EVENT_BATCH_REPORT_EVENTS = 1000;

export interface ApplyEventBatchItem {
  data: CreateEventRequest;
  /** Client event time; an in-band item is stored at it. */
  occurredAt?: Date;
  computeInstanceId?: string;
  stepCreatedAt?: number;
}

export interface ApplyEventBatchParams {
  inBand?: boolean;
  expectedSeqInBand?: number;
  eventCount?: number;
  requestId?: string;
}

export interface ApplyEventBatchRequest {
  runId: string;
  items: ApplyEventBatchItem[];
  params?: ApplyEventBatchParams;
}

export type ApplyEventBatchItemErrorCode = ApplyEventErrorCode | 'BATCH_EARLIER_ITEM_FAILED';

export interface ApplyEventBatchItemFailure {
  ok: false;
  code: ApplyEventBatchItemErrorCode;
  message: string;
  retryAfterSeconds?: number;
}

export interface ApplyEventBatchItemSuccess {
  ok: true;
  event: Event;
  step?: Step;
  wait?: Wait;
}

export type ApplyEventBatchItemOutcome = ApplyEventBatchItemSuccess | ApplyEventBatchItemFailure;

export interface ApplyEventBatchSuccess {
  ok: true;
  /** One per item, in request order. */
  results: ApplyEventBatchItemOutcome[];
  /** In-band batches only: the positions the admitted items took. */
  allocated?: number;
  /** In-band batches naming `eventCount` only: the skipped-slot report. */
  events?: Event[];
  hasMore?: boolean;
}

/**
 * A request-level answer: the whole batch was refused (stale fence, missing
 * in-band count, expired run) and nothing was written.
 */
export type ApplyEventBatchOutcome = ApplyEventBatchSuccess | ApplyEventFailure;

function isRecord(value: unknown): value is Record<string, unknown> {
  return value !== null && typeof value === 'object' && !Array.isArray(value);
}

function isNonNegativeSafeInteger(value: unknown): value is number {
  return typeof value === 'number' && Number.isSafeInteger(value) && value >= 0;
}

/**
 * The bytes a batch counts against {@link MAX_EVENT_BATCH_BYTES}: each event's
 * JSON with its binary payloads left out, plus each payload's length.
 */
export function eventBatchBytes(events: readonly CreateEventRequest[]): number {
  let bytes = 0;
  for (const event of events) {
    const json = JSON.stringify(event, (_key, value: unknown) => {
      if (ArrayBuffer.isView(value)) {
        bytes += value.byteLength;
        return undefined;
      }
      return value;
    });
    bytes += json?.length ?? 0;
  }
  return bytes;
}

/**
 * Refuse a batch the World never takes, whole: anything but step and wait
 * events, an empty batch, or one over the size caps. Throws a `TypeError`
 * naming the reason (the router answers it with a 400).
 */
export function assertBatchable(events: readonly CreateEventRequest[]): void {
  if (events.length === 0) throw new TypeError('An event batch must carry at least one event');
  if (events.length > MAX_EVENT_BATCH_EVENTS) {
    throw new TypeError(
      `An event batch may carry at most ${MAX_EVENT_BATCH_EVENTS} events, got ${events.length}`,
    );
  }
  for (const event of events) {
    if (!BATCHABLE_EVENT_TYPES.has(event.eventType)) {
      throw new TypeError(
        `${event.eventType} cannot be written in an event batch; only step and wait events can`,
      );
    }
  }
  const bytes = eventBatchBytes(events);
  if (bytes > MAX_EVENT_BATCH_BYTES) {
    throw new TypeError(
      `An event batch may carry at most ${MAX_EVENT_BATCH_BYTES} bytes, got ${bytes}`,
    );
  }
}

/**
 * Validate and canonicalize the untyped fleet-facing batch envelope before a
 * run-cell transaction starts, so a malformed or unbatchable request touches
 * nothing.
 */
export function parseApplyEventBatchRequest(value: unknown): ApplyEventBatchRequest {
  if (!isRecord(value)) throw new TypeError('applyEventBatch request must be an object');
  if (typeof value.runId !== 'string' || value.runId.length === 0) {
    throw new TypeError('applyEventBatch runId must be a non-empty string');
  }
  if (!Array.isArray(value.items)) throw new TypeError('applyEventBatch items must be an array');
  const items = value.items.map((item, index): ApplyEventBatchItem => {
    if (!isRecord(item)) throw new TypeError(`applyEventBatch items[${index}] must be an object`);
    const data = CreateEventSchema.parse(
      isRecord(item.data) ? compact(item.data) : item.data,
    ) as CreateEventRequest;
    if (
      item.occurredAt !== undefined &&
      (!(item.occurredAt instanceof Date) || Number.isNaN(item.occurredAt.getTime()))
    ) {
      throw new TypeError(`applyEventBatch items[${index}].occurredAt must be a valid Date`);
    }
    if (item.computeInstanceId !== undefined && typeof item.computeInstanceId !== 'string') {
      throw new TypeError(`applyEventBatch items[${index}].computeInstanceId must be a string`);
    }
    if (
      item.stepCreatedAt !== undefined &&
      (typeof item.stepCreatedAt !== 'number' || !Number.isFinite(item.stepCreatedAt))
    ) {
      throw new TypeError(`applyEventBatch items[${index}].stepCreatedAt must be a finite number`);
    }
    return compact({
      data,
      occurredAt: item.occurredAt,
      computeInstanceId: item.computeInstanceId,
      stepCreatedAt: item.stepCreatedAt,
    });
  });
  assertBatchable(items.map((item) => item.data));

  let params: ApplyEventBatchParams | undefined;
  if (value.params !== undefined) {
    if (!isRecord(value.params)) throw new TypeError('applyEventBatch params must be an object');
    const { inBand, expectedSeqInBand, eventCount, requestId } = value.params as Record<
      keyof ApplyEventBatchParams,
      unknown
    >;
    if (inBand !== undefined && typeof inBand !== 'boolean') {
      throw new TypeError('applyEventBatch params.inBand must be a boolean');
    }
    if (expectedSeqInBand !== undefined && !isNonNegativeSafeInteger(expectedSeqInBand)) {
      throw new TypeError(
        'applyEventBatch params.expectedSeqInBand must be a non-negative safe integer',
      );
    }
    if (eventCount !== undefined && !isNonNegativeSafeInteger(eventCount)) {
      throw new TypeError('applyEventBatch params.eventCount must be a non-negative safe integer');
    }
    if (requestId !== undefined && typeof requestId !== 'string') {
      throw new TypeError('applyEventBatch params.requestId must be a string');
    }
    params = compact({ inBand, expectedSeqInBand, eventCount, requestId });
  }
  return { runId: value.runId, items, ...(params === undefined ? {} : { params }) };
}

/**
 * Apply a parsed batch in the caller's single serialized transaction. The
 * caller persists the returned counters when they changed, exactly as for
 * {@link applyFencedEvent}.
 */
export async function applyEventBatch(
  store: EventStore,
  request: ApplyEventBatchRequest,
  now: Date,
  counters: EventLogCounters,
): Promise<{ outcome: ApplyEventBatchOutcome; counters: EventLogCounters }> {
  const params = request.params ?? {};
  const inBand = params.inBand === true;

  // The fence, once for the whole block and before anything is read or
  // written: a stale orchestrator touches no entity and allocates nothing.
  if (inBand) {
    if (params.expectedSeqInBand === undefined) {
      return {
        outcome: {
          ok: false,
          code: 'IN_BAND_COUNT_REQUIRED',
          message: `An in-band batch to run ${request.runId} must carry expectedSeqInBand`,
        },
        counters,
      };
    }
    if (params.expectedSeqInBand !== counters.seqInBand) {
      return {
        outcome: {
          ok: false,
          code: 'IN_BAND_SUPERSEDED',
          message: `In-band batch on run ${request.runId} expected seqInBand ${params.expectedSeqInBand}, but the run is at ${counters.seqInBand}. Another orchestrator wrote in-band events this one has not seen; stop writing and redeliver.`,
          seq: counters.seq,
          seqInBand: counters.seqInBand,
        },
        counters,
      };
    }
  }

  const firstSlot = counters.seq + 1;
  let running = counters;
  const refusedEntities = new Set<string>();
  const results: ApplyEventBatchItemOutcome[] = [];
  for (const item of request.items) {
    const entity = item.data.correlationId;
    if (entity !== undefined && refusedEntities.has(entity)) {
      results.push({
        ok: false,
        code: 'BATCH_EARLIER_ITEM_FAILED',
        message: `An earlier event for "${entity}" in this batch was refused`,
      });
      continue;
    }
    // Each item is its own single create behind the block's fence: the
    // running count it names is always the cell's, so the per-item check
    // passes and only the allocation accounting is reused.
    const itemParams = compact({
      inBand: params.inBand,
      expectedSeqInBand: inBand ? running.seqInBand : undefined,
      occurredAt: item.occurredAt,
      requestId: params.requestId,
      computeInstanceId: item.computeInstanceId,
      stepCreatedAt: item.stepCreatedAt,
    }) as CreateEventParams;
    const applied = await applyFencedEvent(
      store,
      { runId: request.runId, data: item.data, params: itemParams },
      now,
      running,
    );
    const { outcome } = applied;
    if (!outcome.ok) {
      if (entity !== undefined) refusedEntities.add(entity);
      results.push(
        compact({
          ok: false as const,
          code: outcome.code,
          message: outcome.message,
          retryAfterSeconds: outcome.retryAfterSeconds,
        }),
      );
      continue;
    }
    if (!outcome.event) {
      // Step and wait events always append; a replay without one would be a
      // bug in applyEvent, and must not be answered as a commit.
      throw new Error(`world-celld: batched ${item.data.eventType} committed no event`);
    }
    running = applied.counters;
    results.push(
      compact({
        ok: true as const,
        event: outcome.event,
        step: outcome.step,
        wait: outcome.wait,
      }),
    );
  }

  const success: ApplyEventBatchSuccess = { ok: true, results };
  if (inBand) {
    success.allocated = running.seqInBand - counters.seqInBand;
    if (params.eventCount !== undefined) {
      Object.assign(success, await readSkippedSlots(store, params.eventCount, firstSlot));
    }
  }
  return { outcome: success, counters: running };
}

/**
 * The skipped-slot report: the events in positions `eventCount + 1` up to
 * (not including) `firstSlot`. A run cell's log is dense, so every position
 * in that span holds an event.
 */
async function readSkippedSlots(
  store: EventStore,
  eventCount: number,
  firstSlot: number,
): Promise<{ events: Event[]; hasMore: boolean }> {
  const skipped = firstSlot - eventCount - 1;
  if (skipped <= 0) return { events: [], hasMore: false };
  const limit = Math.min(skipped, MAX_EVENT_BATCH_REPORT_EVENTS);
  const page = await listByPrefix<Event>(
    store,
    EVENT_KEY_PREFIX,
    {
      limit,
      cursor: eventCount > 0 ? slotToEventId(eventCount) : undefined,
      sortOrder: 'asc',
    },
    (event) => event.eventId,
  );
  const bound = slotToEventId(firstSlot);
  const events = page.data.filter((event) => event.eventId < bound);
  return { events, hasMore: events.length < skipped };
}
