/**
 * Client half of `events.createBatch`: checks a batch before it leaves the
 * process, and validates the run cell's untrusted answer into the
 * `EventBatchResult` the runtime reads.
 */
import { WorkflowWorldError } from '@workflow/errors';
import type {
  BatchEventItemResult,
  BatchEventRequest,
  CreateEventBatchParams,
  Event,
  EventBatchResult,
} from '@workflow/world';
import { CreateEventSchema, EventSchema, StepSchema, WaitSchema } from '@workflow/world';
import {
  type ApplyEventBatchItem,
  type ApplyEventBatchItemErrorCode,
  type ApplyEventBatchParams,
  type ApplyEventBatchRequest,
  assertBatchable,
} from './apply-event-batch.js';
import { FleetTransportError } from './remote/errors.js';
import { compact } from './util.js';

/**
 * The status each item refusal carries: the one its single `create` would
 * have failed with, so the runtime's per-item conflict handling (409, 425)
 * matches the single path's.
 */
const ITEM_FAILURE_STATUS: Record<ApplyEventBatchItemErrorCode, number> = {
  ENTITY_CONFLICT: 409,
  BATCH_EARLIER_ITEM_FAILED: 409,
  WAIT_COMPLETION_IN_BAND_ONLY: 409,
  TOO_EARLY: 425,
  RUN_EXPIRED: 410,
  RUN_NOT_FOUND: 404,
  STEP_NOT_FOUND: 404,
  WAIT_NOT_FOUND: 404,
  HOOK_NOT_FOUND: 404,
  HOOK_FORCE_CLAIMED: 409,
  START_HOOK_CONFLICT: 409,
  START_HOOK_ADMISSION_REJECTED: 400,
  HOOK_CLAIM_CANCELLED: 503,
  RUN_NOT_SUPPORTED: 400,
  IN_BAND_SUPERSEDED: 412,
  IN_BAND_COUNT_REQUIRED: 400,
};

function malformed(reason: string): never {
  throw new FleetTransportError(`world-celld: malformed applyEventBatch outcome: ${reason}`);
}

function isRecord(value: unknown): value is Record<string, unknown> {
  return value !== null && typeof value === 'object' && !Array.isArray(value);
}

function parseEntity<T>(
  value: unknown,
  key: string,
  schema: { safeParse(value: unknown): { success: true; data: T } | { success: false } },
): T | undefined {
  if (value === undefined) return undefined;
  if (!isRecord(value)) malformed(`${key} is invalid`);
  const entity: Record<string, unknown> = compact(value);
  // A step's error is opaque serialized data; null is a valid thrown value.
  if (key === 'step') entity.error = value.error;
  const result = schema.safeParse(entity);
  if (!result.success) malformed(`${key} is invalid`);
  return result.data;
}

function parseEvent(value: unknown, key: string): Event {
  const event = parseEntity(value, key, EventSchema);
  if (event === undefined) malformed(`${key} is missing`);
  return event;
}

/**
 * The run-cell request for a batch, or a 400 for a batch the World never
 * takes, before any fleet call.
 */
export function batchRequest(
  runId: string,
  events: BatchEventRequest[],
  params: CreateEventBatchParams | undefined,
): ApplyEventBatchRequest {
  if (typeof runId !== 'string' || runId.length === 0) {
    throw new WorkflowWorldError('runId is required for an event batch', { status: 400 });
  }
  if (!Array.isArray(events)) {
    throw new WorkflowWorldError('An event batch must be an array', { status: 400 });
  }
  const items = events.map(
    (item): ApplyEventBatchItem =>
      compact({
        data: CreateEventSchema.parse(compact(item.event)),
        occurredAt: item.occurredAt,
        computeInstanceId: item.computeInstanceId,
        stepCreatedAt: item.stepCreatedAt,
      }) as ApplyEventBatchItem,
  );
  try {
    assertBatchable(items.map((item) => item.data));
  } catch (error) {
    throw new WorkflowWorldError((error as Error).message, { status: 400 });
  }
  if (params?.inBand === true && params.expectedSeqInBand === undefined) {
    throw new WorkflowWorldError(`An in-band batch to run ${runId} must carry expectedSeqInBand`, {
      status: 400,
      code: 'IN_BAND_COUNT_REQUIRED',
    });
  }
  const batchParams = compact({
    inBand: params?.inBand,
    expectedSeqInBand: params?.expectedSeqInBand,
    eventCount: params?.eventCount,
    requestId: params?.requestId,
  }) as ApplyEventBatchParams;
  return {
    runId,
    items,
    ...(Object.keys(batchParams).length > 0 ? { params: batchParams } : {}),
  };
}

function kebab(code: string): string {
  return code.toLowerCase().replaceAll('_', '-');
}

function parseItem(value: unknown, index: number): BatchEventItemResult {
  if (!isRecord(value)) malformed(`results[${index}] must be an object`);
  if (value.ok === true) {
    return compact({
      status: 200 as const,
      event: parseEvent(value.event, `results[${index}].event`),
      step: parseEntity(value.step, 'step', StepSchema),
      wait: parseEntity(value.wait, 'wait', WaitSchema),
    });
  }
  if (value.ok !== false) malformed(`results[${index}].ok must be true or false`);
  if (typeof value.code !== 'string' || value.code.length === 0) {
    malformed(`results[${index}].code must be a non-empty string`);
  }
  if (typeof value.message !== 'string') malformed(`results[${index}].message must be a string`);
  // An item refusal from a newer worker that this client does not know is
  // answered as a server error, which never reads as a definite refusal.
  const status = ITEM_FAILURE_STATUS[value.code as ApplyEventBatchItemErrorCode] ?? 500;
  return { status, error: kebab(value.code), message: value.message };
}

/**
 * Validate a successful (`ok: true`) batch answer into the runtime's
 * `EventBatchResult`. A request-level refusal (`ok: false`) is the single
 * path's failure shape and is handled by the caller.
 */
export function parseEventBatchResult(
  value: Record<string, unknown>,
  size: number,
): EventBatchResult {
  if (!Array.isArray(value.results)) malformed('results must be an array');
  if (value.results.length !== size) {
    malformed(`results has ${value.results.length} entries for ${size} events`);
  }
  const results = value.results.map(parseItem);
  if (
    value.allocated !== undefined &&
    (typeof value.allocated !== 'number' ||
      !Number.isSafeInteger(value.allocated) ||
      value.allocated < 0)
  ) {
    malformed('allocated must be a non-negative safe integer');
  }
  let events: Event[] | undefined;
  if (value.events !== undefined) {
    if (!Array.isArray(value.events)) malformed('events must be an array');
    events = value.events.map((event, index) => parseEvent(event, `events[${index}]`));
    if (typeof value.hasMore !== 'boolean') malformed('hasMore is required with events');
  }
  return {
    results,
    ...(events === undefined ? {} : { events, hasMore: value.hasMore as boolean }),
    ...(value.allocated === undefined ? {} : { allocated: value.allocated }),
  };
}
