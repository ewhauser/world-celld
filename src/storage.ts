import {
  EntityConflictError,
  HookConflictError,
  HookForceClaimedError,
  HookNotFoundError,
  InBandSupersededError,
  RunExpiredError,
  RunNotSupportedError,
  TooEarlyError,
  WorkflowRunNotFoundError,
  WorkflowWorldError,
} from '@workflow/errors';
import type {
  BatchEventRequest,
  CreateEventBatchParams,
  CreateEventParams,
  CreateEventRequest,
  Event,
  EventBatchResult,
  EventListResponse,
  EventResult,
  EventsSubscribeOptions,
  GetEventParams,
  GetHookParams,
  GetStepParams,
  GetWorkflowRunParams,
  Hook,
  HookClaimedFrom,
  ListEventsParams,
  ListHooksParams,
  ListWorkflowRunStepsParams,
  ListWorkflowRunsParams,
  PaginatedResponse,
  ResolveData,
  RunCreatedEventRequest,
  Step,
  StepWithoutData,
  Storage,
  WaitForTerminalRunStatusParams,
  WorkflowRun,
  WorkflowRunWithoutData,
} from '@workflow/world';
import {
  CreateEventSchema,
  EventSchema,
  HookSchema,
  isStartHookId,
  isTerminalWorkflowRunStatus,
  ulidToDate,
  startHookId,
  StepSchema,
  WaitSchema,
  WorkflowRunSchema,
} from '@workflow/world';
import { parse, stringify } from './vendor/shared/index.js';
import { monotonicFactory } from 'ulid';
import { MAX_SUPPORTED_SPEC_VERSION, requestedStartHook } from './apply-event.js';
import type {
  EventListPage,
  ApplyEventErrorCode,
  ApplyEventFailure,
  ApplyEventOutcome,
  ApplyEventRequest,
  ApplyEventSuccess,
} from './apply-event.js';
import type { HookTokenOwner, IndexNamespace } from './config.js';
import { type HookReservation, runIndexMetadata } from './indexes.js';
import { FleetTransportError } from './remote/errors.js';
import { listRunsPage, MAX_RUN_LIST_LIMIT, type RunListRequest } from './run-list.js';
import { compact } from './util.js';
import { createRunEventFeed } from './event-feed.js';
import type { ApplyEventBatchOutcome, ApplyEventBatchRequest } from './apply-event-batch.js';
import { batchRequest, parseEventBatchResult } from './event-batch-client.js';
import {
  type EventFeedPage,
  type EventFeedRequest,
  MAX_EVENT_FEED_WAIT_MS,
} from './event-feed-protocol.js';
import { MAX_RUN_STATUS_WAIT_MS, type RunStatusWaitRequest } from './run-status-wait-protocol.js';
import type { RunReadOutcome } from './retention.js';

/**
 * RPC surface of WorkflowRunDO used by the storage layer. Declared
 * structurally to avoid a circular type reference on the DO class.
 */
export interface WorkflowRunDOStub {
  applyEvent(request: ApplyEventRequest): Promise<ApplyEventOutcome>;
  applyStartHookEvent?(request: ApplyEventRequest): Promise<ApplyEventOutcome>;
  /** `events.createBatch`; workers before it lack the method. */
  applyEventBatch?(request: ApplyEventBatchRequest): Promise<ApplyEventBatchOutcome>;
  resolveHookTokenClaim(request: {
    hookId: string;
    token: string;
    claimId: string;
  }): Promise<{ committed: boolean }>;
  resolveExpiredHookClaim(request: {
    hookId: string;
    claimId: string;
    token?: string;
  }): Promise<Hook | null>;
  getLifecycleStatus(): Promise<import('./retention.js').RunLifecycleStatus>;
  getRun(): Promise<RunReadOutcome<WorkflowRun | null>>;
  getStep(stepId: string): Promise<RunReadOutcome<Step | null>>;
  getEvent(eventId: string): Promise<RunReadOutcome<Event | null>>;
  listEvents(params?: { limit?: number; cursor?: string; sortOrder?: 'asc' | 'desc' }): Promise<
    RunReadOutcome<
      // Workers before spec 9 support list no snapshot.
      Omit<EventListPage, 'snapshot'> & Partial<Pick<EventListPage, 'snapshot'>>
    >
  >;
  /** The live event feed's long-poll read; workers before it lack the method. */
  waitForEvents?(
    request: EventFeedRequest,
    signal?: AbortSignal,
  ): Promise<RunReadOutcome<EventFeedPage<Event>>>;
  /** `runs.waitForTerminalStatus`'s long-poll read; workers before it lack the method. */
  waitForTerminalRun?(
    request: RunStatusWaitRequest,
    signal?: AbortSignal,
  ): Promise<RunReadOutcome<WorkflowRun | null>>;
  listSteps(params?: {
    limit?: number;
    cursor?: string;
    sortOrder?: 'asc' | 'desc';
  }): Promise<RunReadOutcome<{ data: Step[]; cursor: string | null; hasMore: boolean }>>;
  listHooks(params?: {
    limit?: number;
    cursor?: string;
    sortOrder?: 'asc' | 'desc';
  }): Promise<RunReadOutcome<{ data: Hook[]; cursor: string | null; hasMore: boolean }>>;
  getCleanupStatus(): Promise<import('./retention.js').CleanupRecord | null>;
  scheduleCleanup(
    request: import('./retention.js').ScheduleCleanupRequest,
  ): Promise<import('./retention.js').CleanupRecord | null>;
  cleanupNow(
    request: import('./retention.js').ScheduleCleanupRequest,
  ): Promise<import('./retention.js').CleanupRecord | null>;
  rearmCleanup(): Promise<import('./retention.js').CleanupRecord | null>;
}

export interface WorkflowRunDONamespace {
  idFromName(name: string): DurableObjectIdLike;
  get(id: DurableObjectIdLike): WorkflowRunDOStub;
  /**
   * The run cells implement the spec 9 in-band writer fence. Set only when
   * the connected worker said so: the World then creates spec 9 runs, which
   * an older worker refuses.
   */
  readonly inBandFence?: boolean;
  /**
   * The run cells serve `waitForEvents`. Set only when the connected worker
   * said so: the World then offers `events.subscribe`.
   */
  readonly eventFeed?: boolean;
  /**
   * The run cells serve `applyEventBatch`. Set only when the connected
   * worker said so: the World then offers `events.createBatch`.
   */
  readonly eventBatch?: boolean;
  /**
   * The run cells serve `waitForTerminalRun`. Set only when the connected
   * worker said so: the World then offers `runs.waitForTerminalStatus`.
   */
  readonly runStatusWait?: boolean;
}

export interface DurableObjectIdLike {
  toString(): string;
}

export interface CloudflareStorageConfig {
  env: {
    WORKFLOW_DB: WorkflowRunDONamespace;
    WORKFLOW_INDEX: IndexNamespace;
  };
  deploymentId: string;
  runRetentionMs?: number;
  /** Most live event feeds at once; `0` (the default) offers none. */
  maxEventFeeds?: number;
  /** Duration of one idle feed read. Default: {@link MAX_EVENT_FEED_WAIT_MS} */
  eventFeedWaitMs?: number;
  /** Longest one run status wait. Default: {@link MAX_RUN_STATUS_WAIT_MS} */
  runStatusWaitMs?: number;
}

interface HookAdmission {
  owner: HookTokenOwner;
  reservation: HookReservation;
  token: string;
}

/** Forced creations fenced by a concurrent forcer are re-admitted this many times. */
const MAX_FORCED_HOOK_ADMISSIONS = 4;
/**
 * A forced creation waits this many times for another creation of the same
 * token to finish, then fences it. Waiting lets concurrent forcers queue
 * behind each other instead of fencing each other in turn.
 */
const MAX_FORCED_HOOK_WAITS = 6;
const FORCED_HOOK_WAIT_MS = 10;
/**
 * A start waits this long in total for an uncommitted competitor's lease to
 * commit or be fenced before answering a retryable 429. Bounded by time, not
 * attempts, so a slow (cold) winner does not turn every loser into a 429.
 */
const START_HOOK_MAX_WAIT_MS = 5_000;
const START_HOOK_MAX_POLL_MS = 250;

function delay(milliseconds: number): Promise<void> {
  return new Promise((resolve) => setTimeout(resolve, milliseconds));
}

/**
 * A forced creation's RPC failed without saying whether it committed.
 * Settling decides that in the claimer's own cell: a journaled creation is
 * rolled forward, an unjournaled one is fenced and its intent dropped. The
 * hook-ID claim then follows the token: published while the claimer holds
 * it, released otherwise. If settling fails, both claims are left for the
 * shard alarms to resolve.
 */
async function settleAmbiguousTakeover(
  index: IndexNamespace,
  admission: HookAdmission,
): Promise<void> {
  const { token, owner, reservation } = admission;
  const settled = await index.settleHookTakeover!(token, owner);
  if (settled.owner?.runId === owner.runId && settled.owner.hookId === owner.hookId) {
    const serialized = await index.getHookByToken(token);
    if (serialized) {
      await index.completeHookTakeover!(token, owner.hookId, serialized, owner, reservation);
    }
  } else {
    await index.releaseHookReservation(token, owner, reservation);
  }
}

/**
 * The direct run_created and the queued run_started for one candidate reserve
 * as the same owner and so share one claim. One copy finishing without the
 * Hook says nothing about the other, which may be about to commit. Resolve the
 * claim in the run cell first: that transaction either observes the committed
 * Hook (keep the claim for its finalization) or fences this exact claim so the
 * other copy cannot commit after the release. If resolution itself fails, keep
 * the claim; the token shard resolves it the same way once its lease expires.
 */
async function releaseUncommittedStartReservation(
  stub: WorkflowRunDOStub,
  index: IndexNamespace,
  admission: HookAdmission | undefined,
): Promise<void> {
  if (!admission) return;
  const { token, owner, reservation } = admission;
  let resolution: { committed: boolean };
  try {
    resolution = await stub.resolveHookTokenClaim({
      hookId: owner.hookId,
      token,
      claimId: reservation.claimId,
    });
  } catch {
    return;
  }
  if (!resolution.committed) await index.releaseHookReservation(token, owner, reservation);
}

function hookOwner(hook: Pick<Hook, 'runId' | 'hookId'>): HookTokenOwner {
  return { runId: hook.runId, hookId: hook.hookId };
}

const APPLY_EVENT_ERROR_CODES = new Set<string>([
  'RUN_NOT_FOUND',
  'STEP_NOT_FOUND',
  'HOOK_NOT_FOUND',
  'HOOK_FORCE_CLAIMED',
  'START_HOOK_CONFLICT',
  'START_HOOK_ADMISSION_REJECTED',
  'WAIT_NOT_FOUND',
  'ENTITY_CONFLICT',
  'HOOK_CLAIM_CANCELLED',
  'RUN_EXPIRED',
  'TOO_EARLY',
  'RUN_NOT_SUPPORTED',
  'IN_BAND_SUPERSEDED',
  'IN_BAND_COUNT_REQUIRED',
  'WAIT_COMPLETION_IN_BAND_ONLY',
] satisfies ApplyEventErrorCode[]);

interface ApplyEventWireFailure {
  ok: false;
  code: string;
  message: string;
  status?: number;
  retryAfter?: number;
  retryAfterMs?: number;
  retryAfterSeconds?: number;
  runSpecVersion?: number;
  worldSpecVersion?: number;
  details?: unknown;
  token?: string;
  conflictingRunId?: string;
  reason?: string;
  claimedBy?: HookTokenOwner;
  seq?: number;
  seqInBand?: number;
}

type ParsedApplyEventOutcome =
  | { kind: 'success'; outcome: ApplyEventSuccess }
  | { kind: 'known-failure'; outcome: ApplyEventFailure & ApplyEventWireFailure }
  | { kind: 'unknown-failure'; outcome: ApplyEventWireFailure };

function malformedApplyEventOutcome(reason: string): never {
  throw new FleetTransportError(`world-celld: malformed applyEvent outcome: ${reason}`);
}

function isRecord(value: unknown): value is Record<string, unknown> {
  return value !== null && typeof value === 'object' && !Array.isArray(value);
}

function validateOptionalNumber(
  outcome: Record<string, unknown>,
  key:
    | 'status'
    | 'retryAfter'
    | 'retryAfterSeconds'
    | 'runSpecVersion'
    | 'worldSpecVersion'
    | 'seq'
    | 'seqInBand'
    | 'allocated',
  integer: boolean,
): void {
  const value = outcome[key];
  if (
    value !== undefined &&
    (typeof value !== 'number' ||
      !Number.isFinite(value) ||
      (integer && !Number.isSafeInteger(value)))
  ) {
    malformedApplyEventOutcome(`${key} must be ${integer ? 'a safe integer' : 'a finite number'}`);
  }
}

function validateOptionalRetryAfterMs(outcome: Record<string, unknown>): void {
  const value = outcome.retryAfterMs;
  if (
    value !== undefined &&
    (typeof value !== 'number' || !Number.isSafeInteger(value) || value < 0)
  ) {
    malformedApplyEventOutcome('retryAfterMs must be a non-negative safe integer');
  }
}

function parseSuccessEntity<T>(
  outcome: Record<string, unknown>,
  key: 'event' | 'run' | 'replayRun' | 'step' | 'hook' | 'wait' | 'hookToIndex',
  schema: {
    safeParse(value: unknown): { success: true; data: T } | { success: false };
  },
): T | undefined {
  const value = outcome[key];
  if (value === undefined) return undefined;
  if (!isRecord(value)) malformedApplyEventOutcome(`${key} is invalid`);
  const entity: Record<string, unknown> = compact(value);
  // A step's error is opaque serialized data; null is a valid thrown value.
  if (key === 'step') entity.error = value.error;
  const result = schema.safeParse(entity);
  if (!result.success) malformedApplyEventOutcome(`${key} is invalid`);
  return result.data;
}

/**
 * Validate the untrusted value decoded from the remote applyEvent RPC.
 * Unknown failure codes are intentionally valid and classified separately so
 * an older client can reconstruct their wire metadata without treating them
 * as success. All fields consumed by the success path are checked before any
 * derivative index operation can run.
 */
function parseApplyEventOutcome(value: unknown): ParsedApplyEventOutcome {
  if (!isRecord(value)) malformedApplyEventOutcome('response must be an object');

  if (value.ok === false) {
    if (typeof value.code !== 'string' || value.code.length === 0) {
      malformedApplyEventOutcome('failure code must be a non-empty string');
    }
    if (typeof value.message !== 'string') {
      malformedApplyEventOutcome('failure message must be a string');
    }
    validateOptionalNumber(value, 'status', true);
    validateOptionalNumber(value, 'retryAfter', false);
    validateOptionalRetryAfterMs(value);
    validateOptionalNumber(value, 'retryAfterSeconds', false);
    validateOptionalNumber(value, 'runSpecVersion', true);
    validateOptionalNumber(value, 'worldSpecVersion', true);
    validateOptionalNumber(value, 'seq', true);
    validateOptionalNumber(value, 'seqInBand', true);
    if (
      value.code === 'HOOK_FORCE_CLAIMED' &&
      (typeof value.token !== 'string' ||
        value.token.length === 0 ||
        !isRecord(value.claimedBy) ||
        typeof value.claimedBy.runId !== 'string' ||
        value.claimedBy.runId.length === 0 ||
        typeof value.claimedBy.hookId !== 'string' ||
        value.claimedBy.hookId.length === 0)
    ) {
      malformedApplyEventOutcome('HOOK_FORCE_CLAIMED must name the token and its claimer');
    }

    if (
      value.code === 'START_HOOK_CONFLICT' &&
      (typeof value.token !== 'string' ||
        !value.token ||
        typeof value.conflictingRunId !== 'string' ||
        !value.conflictingRunId)
    ) {
      malformedApplyEventOutcome('START_HOOK_CONFLICT must name the token and its owner');
    }
    if (value.code === 'START_HOOK_ADMISSION_REJECTED' && typeof value.reason !== 'string') {
      malformedApplyEventOutcome('START_HOOK_ADMISSION_REJECTED must give the reason');
    }

    const outcome = value as unknown as ApplyEventWireFailure;
    return APPLY_EVENT_ERROR_CODES.has(outcome.code)
      ? {
          kind: 'known-failure',
          outcome: outcome as ApplyEventFailure & ApplyEventWireFailure,
        }
      : { kind: 'unknown-failure', outcome };
  }

  if (value.ok !== true) malformedApplyEventOutcome('ok must be true or false');
  validateOptionalNumber(value, 'allocated', true);
  if (!Array.isArray(value.releasedHooks)) {
    malformedApplyEventOutcome('releasedHooks must be an array');
  }
  for (const releasedHook of value.releasedHooks) {
    if (
      !isRecord(releasedHook) ||
      typeof releasedHook.hookId !== 'string' ||
      releasedHook.hookId.length === 0 ||
      typeof releasedHook.token !== 'string' ||
      releasedHook.token.length === 0
    ) {
      malformedApplyEventOutcome('releasedHooks entries must contain hookId and token strings');
    }
  }

  const event = parseSuccessEntity(value, 'event', EventSchema);
  const run = parseSuccessEntity(value, 'run', WorkflowRunSchema);
  const replayRun = parseSuccessEntity(value, 'replayRun', WorkflowRunSchema);
  const step = parseSuccessEntity(value, 'step', StepSchema);
  const hook = parseSuccessEntity(value, 'hook', HookSchema);
  const wait = parseSuccessEntity(value, 'wait', WaitSchema);
  const hookToIndex = parseSuccessEntity(value, 'hookToIndex', HookSchema);

  if (value.stepCreated !== undefined && value.stepCreated !== true) {
    malformedApplyEventOutcome('stepCreated must be true when present');
  }
  if (value.runCreated !== undefined) {
    if (
      !isRecord(value.runCreated) ||
      typeof value.runCreated.workflowName !== 'string' ||
      !(value.runCreated.createdAt instanceof Date) ||
      Number.isNaN(value.runCreated.createdAt.getTime())
    ) {
      malformedApplyEventOutcome('runCreated is invalid');
    }
  }
  let events: Event[] | undefined;
  if (value.events !== undefined) {
    if (!Array.isArray(value.events)) malformedApplyEventOutcome('events must be an array');
    events = value.events.map((candidate) => {
      if (!isRecord(candidate)) malformedApplyEventOutcome('events contains an invalid event');
      const result = EventSchema.safeParse(compact(candidate));
      if (!result.success) {
        malformedApplyEventOutcome('events contains an invalid event');
      }
      return result.data;
    });
    if (value.cursor !== null && typeof value.cursor !== 'string') {
      malformedApplyEventOutcome('cursor is required when events are present');
    }
    if (typeof value.hasMore !== 'boolean') {
      malformedApplyEventOutcome('hasMore is required when events are present');
    }
  }
  if (value.cursor !== undefined && value.cursor !== null && typeof value.cursor !== 'string') {
    malformedApplyEventOutcome('cursor must be a string or null');
  }
  if (value.hasMore !== undefined && typeof value.hasMore !== 'boolean') {
    malformedApplyEventOutcome('hasMore must be a boolean');
  }
  if (
    value.maxEvents !== undefined &&
    (typeof value.maxEvents !== 'number' ||
      !Number.isSafeInteger(value.maxEvents) ||
      value.maxEvents < 0)
  ) {
    malformedApplyEventOutcome('maxEvents must be a non-negative safe integer');
  }
  for (const flag of ['runIndexPublished', 'hookIndexesReleased'] as const) {
    if (value[flag] !== undefined && value[flag] !== true) {
      malformedApplyEventOutcome(`${flag} must be true when present`);
    }
  }
  if (run !== undefined && value.indexPublicationExpiresAt === undefined) {
    malformedApplyEventOutcome('indexPublicationExpiresAt is required when run is present');
  }
  if (
    value.indexPublicationExpiresAt !== undefined &&
    (typeof value.indexPublicationExpiresAt !== 'number' ||
      !Number.isFinite(value.indexPublicationExpiresAt))
  ) {
    malformedApplyEventOutcome('indexPublicationExpiresAt must be a finite number');
  }

  return {
    kind: 'success',
    outcome: {
      ...value,
      event,
      run,
      replayRun,
      step,
      hook,
      wait,
      hookToIndex,
      events,
      releasedHooks: value.releasedHooks.map((releasedHook) => ({
        hookId: (releasedHook as Record<string, unknown>).hookId as string,
        token: (releasedHook as Record<string, unknown>).token as string,
      })),
    } as ApplyEventSuccess,
  };
}

/**
 * Filter data based on ResolveData parameter.
 * When resolveData is 'none', strips specified keys to reduce data transfer.
 */
function filterData<T extends object>(
  data: T,
  resolveData: ResolveData | undefined,
  keysToStrip: (keyof T)[],
): T {
  if (resolveData === 'none') {
    const newData = { ...data };
    for (const key of keysToStrip) {
      if (key in newData) {
        delete newData[key];
      }
    }
    return newData;
  }
  return data;
}

/**
 * Filter hook data based on resolveData parameter
 */
function filterHookData(hook: Hook, resolveData: ResolveData): Hook {
  if (resolveData === 'none' && 'metadata' in hook) {
    const { metadata: _, ...rest } = hook;
    return { metadata: undefined, ...rest };
  }
  return hook;
}

/**
 * Convert a structured applyEvent failure back into the typed error the
 * runtime matches on (via error-name based `.is()` checks). Typed errors
 * cannot cross the DO RPC boundary intact, which is why the DO returns
 * outcome objects instead of throwing.
 */
function throwOutcomeError(
  outcome: ApplyEventWireFailure,
  runId: string,
  data: CreateEventRequest | RunCreatedEventRequest,
): never {
  const withCode = <T extends Error>(error: T): T => {
    Object.assign(error, { code: outcome.code });
    return error;
  };

  switch (outcome.code) {
    case 'RUN_NOT_FOUND':
      throw withCode(new WorkflowRunNotFoundError(runId));
    case 'STEP_NOT_FOUND':
      throw new WorkflowWorldError(outcome.message, { status: 404, code: outcome.code });
    case 'HOOK_NOT_FOUND':
      throw withCode(new HookNotFoundError(data.correlationId ?? runId));
    case 'START_HOOK_CONFLICT':
      throw new HookConflictError(outcome.token!, outcome.conflictingRunId, { kind: 'start' });
    case 'START_HOOK_ADMISSION_REJECTED':
      throw new WorkflowWorldError(outcome.message, {
        status: 400,
        code: outcome.code,
        reason: outcome.reason,
      });
    case 'HOOK_FORCE_CLAIMED':
      throw withCode(
        new HookForceClaimedError(
          outcome.token!,
          outcome.claimedBy!.runId,
          outcome.claimedBy!.hookId,
        ),
      );
    case 'WAIT_NOT_FOUND':
      throw new WorkflowWorldError(outcome.message, { status: 404, code: outcome.code });
    case 'ENTITY_CONFLICT':
      throw withCode(new EntityConflictError(outcome.message));
    case 'HOOK_CLAIM_CANCELLED':
      throw new WorkflowWorldError(outcome.message, { status: 503, code: outcome.code });
    case 'RUN_EXPIRED':
      throw withCode(new RunExpiredError(outcome.message));
    case 'TOO_EARLY':
      throw withCode(new TooEarlyError(outcome.message, { retryAfter: outcome.retryAfterSeconds }));
    case 'RUN_NOT_SUPPORTED':
      throw withCode(
        new RunNotSupportedError(outcome.runSpecVersion ?? 0, MAX_SUPPORTED_SPEC_VERSION),
      );
    case 'IN_BAND_SUPERSEDED':
      throw new InBandSupersededError(outcome.message, {
        seq: outcome.seq,
        seqInBand: outcome.seqInBand,
      });
    case 'IN_BAND_COUNT_REQUIRED':
      throw new WorkflowWorldError(outcome.message, { status: 400, code: outcome.code });
    case 'WAIT_COMPLETION_IN_BAND_ONLY':
      // The same error world-local throws, so core's wake-up path recognizes it.
      throw new WorkflowWorldError(outcome.message, {
        status: 409,
        code: 'wait-completion-in-band-only',
      });
    default: {
      const error = new WorkflowWorldError(outcome.message, {
        status: outcome.status,
        code: outcome.code,
        retryAfter: outcome.retryAfter,
      });
      for (const key of [
        'retryAfterMs',
        'retryAfterSeconds',
        'runSpecVersion',
        'worldSpecVersion',
        'details',
      ] as const) {
        if (Object.hasOwn(outcome, key)) Object.assign(error, { [key]: outcome[key] });
      }
      throw error;
    }
  }
}

const parseRun = (run: WorkflowRun): WorkflowRun => WorkflowRunSchema.parse(compact(run));
const parseStep = (step: Step): Step => StepSchema.parse({ ...compact(step), error: step.error });
const parseHook = (hook: Hook): Hook => HookSchema.parse(compact(hook));
const parseEvent = (event: Event): Event => EventSchema.parse(compact(event));

function parseSnapshot(value: unknown): { seq: number; seqInBand: number } {
  if (
    !isRecord(value) ||
    !Number.isSafeInteger(value.seq) ||
    (value.seq as number) < 0 ||
    !Number.isSafeInteger(value.seqInBand) ||
    (value.seqInBand as number) < 0
  ) {
    throw new FleetTransportError('world-celld: malformed event list snapshot');
  }
  return { seq: value.seq as number, seqInBand: value.seqInBand as number };
}

/**
 * A failed run status wait the World answers with a plain read instead: the
 * fleet was unreachable, overloaded or failed, which a retried `get` may
 * still get through.
 */
function isTransientWaitFailure(error: unknown): boolean {
  if (error instanceof FleetTransportError) return true;
  const status = (error as { status?: unknown } | null)?.status;
  return typeof status === 'number' && (status === 429 || status >= 500);
}

function unwrapRead<T>(outcome: RunReadOutcome<T>): T {
  if (!outcome.ok) {
    throw new RunExpiredError(outcome.message);
  }
  return outcome.value;
}

export function createStorage(config: CloudflareStorageConfig): Storage {
  const { env } = config;
  const cleanup = {
    retentionMs: config.runRetentionMs ?? 0,
  };
  const ulid = monotonicFactory();

  // Helper to get or create a DO for a run
  const getRunDO = (runId: string): WorkflowRunDOStub => {
    const id = env.WORKFLOW_DB.idFromName(runId);
    return env.WORKFLOW_DB.get(id);
  };

  const runsGet = async (
    runId: string,
    params?: GetWorkflowRunParams,
  ): Promise<WorkflowRun | WorkflowRunWithoutData> => {
    const stub = getRunDO(runId);
    const run = unwrapRead(await stub.getRun());

    if (!run) {
      throw new WorkflowRunNotFoundError(runId);
    }

    return filterData(parseRun(run), params?.resolveData, ['input', 'output']);
  };

  const runStatusWaitMs = config.runStatusWaitMs ?? MAX_RUN_STATUS_WAIT_MS;
  /**
   * `runs.waitForTerminalStatus` on the run cell's long poll. The budget is
   * served by consecutive waits of at most `runStatusWaitMs` each, so one
   * HTTP request never outlives the fleet RPC deadline. Every path ends by
   * the budget: a wait that ends early (the cell's cap) or fails in transit
   * answers with a snapshot, which the contract allows; the runtime paces its
   * next call.
   */
  const runsWaitForTerminalStatus = async (
    runId: string,
    params?: WaitForTerminalRunStatusParams,
  ): Promise<WorkflowRun | WorkflowRunWithoutData> => {
    const signal = params?.signal;
    signal?.throwIfAborted();
    const stub = getRunDO(runId);
    if (!stub.waitForTerminalRun) return await runsGet(runId, params);
    const timeoutMs = params?.timeoutMs;
    const budgetMs = typeof timeoutMs === 'number' && timeoutMs >= 0 ? timeoutMs : runStatusWaitMs;
    const deadline = Date.now() + budgetMs;
    for (;;) {
      const waitMs = Math.max(0, Math.min(runStatusWaitMs, Math.ceil(deadline - Date.now())));
      const started = Date.now();
      let outcome: RunReadOutcome<WorkflowRun | null>;
      try {
        outcome = await stub.waitForTerminalRun({ waitMs }, signal);
      } catch (error) {
        if (signal?.aborted) throw signal.reason ?? error;
        if (!isTransientWaitFailure(error)) throw error;
        return await runsGet(runId, params);
      }
      const run = unwrapRead(outcome);
      if (!run) throw new WorkflowRunNotFoundError(runId);
      if (
        isTerminalWorkflowRunStatus(run.status) ||
        waitMs === 0 ||
        Date.now() >= deadline ||
        // Ended before its wait ran out: the cell held its cap of waits.
        Date.now() - started < waitMs
      ) {
        return filterData(parseRun(run), params?.resolveData, ['input', 'output']);
      }
    }
  };

  const maxEventFeeds = config.maxEventFeeds ?? 0;
  const eventFeed =
    env.WORKFLOW_DB.eventFeed === true && maxEventFeeds > 0
      ? createRunEventFeed({
          maxFeeds: maxEventFeeds,
          waitMs: config.eventFeedWaitMs ?? MAX_EVENT_FEED_WAIT_MS,
          async read(runId, request, signal) {
            const stub = getRunDO(runId);
            if (!stub.waitForEvents) {
              throw new WorkflowWorldError('world-celld: run cells serve no live event feed');
            }
            const page = unwrapRead(await stub.waitForEvents(request, signal));
            return { data: page.data.map(parseEvent), hasMore: page.hasMore };
          },
        })
      : undefined;

  /**
   * `events.createBatch`: one run-cell call per batch, applied in one
   * transaction behind one in-band fence check (see apply-event-batch.ts).
   */
  const createBatch = async (
    runId: string,
    events: BatchEventRequest[],
    params?: CreateEventBatchParams,
  ): Promise<EventBatchResult> => {
    const request = batchRequest(runId, events, params);
    const stub = getRunDO(runId);
    if (!stub.applyEventBatch) {
      throw new WorkflowWorldError('world-celld: run cells serve no event batch');
    }
    const wireOutcome: unknown = await stub.applyEventBatch(request);
    if (isRecord(wireOutcome) && wireOutcome.ok === true) {
      return parseEventBatchResult(wireOutcome, request.items.length);
    }
    // A request-level refusal has the single create's failure shape.
    const parsed = parseApplyEventOutcome(wireOutcome);
    if (parsed.kind === 'success') {
      throw new FleetTransportError('world-celld: malformed applyEventBatch outcome');
    }
    return throwOutcomeError(parsed.outcome, runId, request.items[0].data);
  };

  return {
    runs: {
      get: runsGet,
      // Offered only when the worker serves the wait: without it the runtime
      // interval-polls `get`, as it always has.
      ...(env.WORKFLOW_DB.runStatusWait === true
        ? { waitForTerminalStatus: runsWaitForTerminalStatus }
        : {}),

      async list(
        params?: ListWorkflowRunsParams,
      ): Promise<PaginatedResponse<WorkflowRun | WorkflowRunWithoutData>> {
        const request: RunListRequest = {
          workflowName: params?.workflowName,
          statuses:
            params?.status === undefined
              ? undefined
              : Array.isArray(params.status)
                ? params.status
                : [params.status],
          limit: params?.pagination?.limit ?? 20,
          cursor: params?.pagination?.cursor,
          sortOrder: params?.pagination?.sortOrder,
          resolveData: params?.resolveData,
        };

        // One fleet round trip when the worker lists inside the fleet.
        const fleetPage =
          Number.isSafeInteger(request.limit) &&
          request.limit >= 1 &&
          request.limit <= MAX_RUN_LIST_LIMIT
            ? await env.WORKFLOW_INDEX.listResolvedRuns?.(compact(request))
            : undefined;
        if (fleetPage) {
          return {
            data: fleetPage.data.map((run) =>
              filterData(parseRun(run), params?.resolveData, ['input', 'output']),
            ),
            cursor: fleetPage.cursor,
            hasMore: fleetPage.hasMore,
          };
        }

        return await listRunsPage(
          {
            listRuns: (options) => env.WORKFLOW_INDEX.listRuns(options),
            readRun: async (runId) => {
              try {
                return (await runsGet(runId)) as WorkflowRun;
              } catch (error) {
                if (WorkflowRunNotFoundError.is(error) || RunExpiredError.is(error)) return null;
                throw error;
              }
            },
          },
          request,
        );
      },
    } as Storage['runs'],

    events: {
      async create(
        runId: string | null,
        data: RunCreatedEventRequest | CreateEventRequest,
        params?: CreateEventParams,
      ): Promise<EventResult> {
        // Parse the public runtime value before run routing or hook admission.
        // The canonical Workflow schema strips unknown fields and rejects bad
        // discriminants/missing/wrong-typed fields without any external side
        // effects.
        data = CreateEventSchema.parse(compact(data));
        if (runId !== null && typeof runId !== 'string') {
          throw new WorkflowWorldError('runId must be a string or null', { status: 400 });
        }
        // Refused before any hook admission, as the run cell would refuse it.
        if (
          params?.inBand === true &&
          data.eventType !== 'run_created' &&
          params.expectedSeqInBand === undefined
        ) {
          throw new WorkflowWorldError(
            `An in-band write to run ${runId} must carry expectedSeqInBand`,
            { status: 400 },
          );
        }

        // For run_created events, generate a runId server-side if absent.
        let effectiveRunId: string;
        if (data.eventType === 'run_created' && (!runId || runId === '')) {
          effectiveRunId = `wrun_${ulid()}`;
        } else if (!runId) {
          throw new WorkflowWorldError('runId is required for non-run_created events', {
            status: 400,
          });
        } else {
          effectiveRunId = runId;
        }

        const stub = getRunDO(effectiveRunId);
        const startHook = requestedStartHook(data);
        if (
          startHook &&
          (!runId?.startsWith('wrun_') ||
            !ulidToDate(runId.slice(5)) ||
            !startHook.token ||
            (startHook.hookId !== undefined && startHook.hookId !== startHookId(runId)))
        ) {
          throw new WorkflowWorldError('Invalid atomic start Hook or candidate run ID', {
            status: 400,
            code: 'START_HOOK_ADMISSION_REJECTED',
            reason: 'invalid',
          });
        }
        if (startHook && (!env.WORKFLOW_INDEX.reserveStartHook || !stub.applyStartHookEvent)) {
          throw new WorkflowWorldError(
            'The connected world-celld worker does not support atomic start Hooks',
            {
              status: 400,
              code: 'START_HOOK_ADMISSION_DISABLED',
              reason: 'disabled',
            },
          );
        }
        if (
          data.eventType === 'hook_created' &&
          isStartHookId(effectiveRunId, data.correlationId)
        ) {
          throw new WorkflowWorldError('This Hook ID is reserved for atomic start', {
            status: 400,
          });
        }
        const force =
          data.eventType === 'hook_created' &&
          data.eventData.force === true &&
          env.WORKFLOW_INDEX.forceReserveHook !== undefined;

        let hookAdmission: HookAdmission | undefined;
        let parsedOutcome: ParsedApplyEventOutcome;
        let waits = 0;
        let admissions = 0;
        let startWaitedMs = 0;
        for (;;) {
          let tokenHolder: ApplyEventRequest['tokenHolder'];
          let claimedFrom: HookClaimedFrom | undefined;
          let forceRefusedReason: ApplyEventRequest['forceRefusedReason'];
          hookAdmission = undefined;
          if (startHook) {
            const owner = { runId: effectiveRunId, hookId: startHookId(effectiveRunId) };
            const admission = await env.WORKFLOW_INDEX.reserveStartHook!(startHook.token, owner);
            if (!admission.admitted && admission.pending) {
              if (startWaitedMs >= START_HOOK_MAX_WAIT_MS) {
                throw new WorkflowWorldError('Start Hook token admission is still in progress', {
                  status: 429,
                  retryAfter: 1,
                });
              }
              const pause = Math.min(
                FORCED_HOOK_WAIT_MS * 2 ** Math.min(waits++, 5),
                START_HOOK_MAX_POLL_MS,
                START_HOOK_MAX_WAIT_MS - startWaitedMs,
              );
              await delay(pause);
              startWaitedMs += pause;
              continue;
            }
            if (admission.admitted) {
              tokenHolder = null;
              hookAdmission = { owner, reservation: admission.reservation, token: startHook.token };
            } else {
              tokenHolder = admission.holder;
            }
          } else if (data.eventType === 'hook_created') {
            const owner = {
              runId: effectiveRunId,
              hookId: data.correlationId,
            };
            const admission = force
              ? await env.WORKFLOW_INDEX.forceReserveHook!(data.eventData.token, owner, {
                  preempt: waits >= MAX_FORCED_HOOK_WAITS,
                })
              : await env.WORKFLOW_INDEX.reserveHook(data.eventData.token, owner);
            if (!admission.admitted && admission.pending) {
              await delay(FORCED_HOOK_WAIT_MS * 2 ** Math.min(waits++, 4));
              continue;
            }
            if (admission.admitted) {
              tokenHolder = null;
              claimedFrom = admission.claimedFrom;
              hookAdmission = {
                owner,
                reservation: admission.reservation,
                token: data.eventData.token,
              };
            } else {
              tokenHolder = admission.holder;
              forceRefusedReason = admission.forceRefusedReason;
            }
          }

          // Guards, event append, and entity mutation run in ONE DO storage
          // transaction (see apply-event.ts). The event is schema-validated
          // before anything is persisted.
          // A thrown RPC is commit-ambiguous. Resolve it inside the authoritative
          // RunDO: that transaction either observes the committed hook or fences
          // this exact reservation before its token/ID claims are released.
          try {
            const eventRequest: ApplyEventRequest = {
              runId: effectiveRunId,
              data,
              params,
              tokenHolder,
              hookClaimId: hookAdmission?.reservation.claimId,
              ...(claimedFrom ? { claimedFrom } : {}),
              ...(forceRefusedReason ? { forceRefusedReason } : {}),
              cleanup,
            };
            const wireOutcome: unknown = startHook
              ? await stub.applyStartHookEvent!(eventRequest)
              : await stub.applyEvent(eventRequest);
            parsedOutcome = parseApplyEventOutcome(wireOutcome);
          } catch (error) {
            // Both direct and queued start share this reservation. Do not fence
            // the other copy on an ambiguous response: the shard resolves it
            // against the transaction, or expires and fences the abandoned claim.
            if (startHook) throw error;
            if (hookAdmission?.reservation.takeover) {
              await settleAmbiguousTakeover(env.WORKFLOW_INDEX, hookAdmission).catch(
                () => undefined,
              );
            } else if (hookAdmission) {
              let resolution: { committed: boolean };
              try {
                resolution = await stub.resolveHookTokenClaim({
                  hookId: hookAdmission.owner.hookId,
                  token: hookAdmission.token,
                  claimId: hookAdmission.reservation.claimId,
                });
              } catch {
                // Resolution is itself ambiguous, so fail closed and leave both
                // claims for an exact same-reservation retry.
                throw error;
              }
              if (!resolution.committed) {
                await env.WORKFLOW_INDEX.releaseHookReservation(
                  hookAdmission.token,
                  hookAdmission.owner,
                  hookAdmission.reservation,
                );
              }
            }
            throw error;
          }

          if (parsedOutcome.kind === 'success') break;
          if (startHook) {
            await releaseUncommittedStartReservation(stub, env.WORKFLOW_INDEX, hookAdmission);
          } else if (hookAdmission) {
            await env.WORKFLOW_INDEX.releaseHookReservation(
              hookAdmission.token,
              hookAdmission.owner,
              hookAdmission.reservation,
            );
          }
          const failure = parsedOutcome.outcome;
          // Another forced creation fenced this one; admission sees it next time.
          if (
            force &&
            failure.code === 'HOOK_CLAIM_CANCELLED' &&
            ++admissions < MAX_FORCED_HOOK_ADMISSIONS
          ) {
            // Queue behind the forcer that fenced us rather than fencing it
            // back at once; a fresh wait budget keeps forcers from ping-ponging.
            waits = 0;
            continue;
          }
          if (failure.code === 'HOOK_FORCE_CLAIMED') {
            // Finishing the re-pointing is best effort: the shard alarm settles
            // the intent anyway, and the caller must still get
            // HookForceClaimedError so resumeHook() follows the token.
            await env.WORKFLOW_INDEX.settleHookTakeover?.(failure.token!, failure.claimedBy).catch(
              () => undefined,
            );
          }
          throwOutcomeError(failure, effectiveRunId, data);
        }
        const outcome = parsedOutcome.outcome;

        // Derived indexes are deliberately rewritten on idempotent replay so
        // a committed run or hook can repair an interrupted index update.
        // The worker router publishes both inside the fleet when it can and
        // says so; otherwise (older workers, or a failed in-fleet write) the
        // client publishes them here.
        if (outcome.run && !outcome.runIndexPublished) {
          if (outcome.indexPublicationExpiresAt === undefined) {
            throw new Error('world-celld: authoritative run mutation omitted its index lease');
          }
          await env.WORKFLOW_INDEX.commitRun(
            outcome.run,
            runIndexMetadata({ ...outcome.run, runId: effectiveRunId }),
            outcome.indexPublicationExpiresAt,
          );
        }
        if (outcome.hookToIndex && hookAdmission?.reservation.takeover) {
          await env.WORKFLOW_INDEX.completeHookTakeover!(
            outcome.hookToIndex.token,
            outcome.hookToIndex.hookId,
            stringify(outcome.hookToIndex),
            hookOwner(outcome.hookToIndex),
            hookAdmission.reservation,
          );
        } else if (outcome.hookToIndex) {
          const serialized = stringify(outcome.hookToIndex);
          await env.WORKFLOW_INDEX.finalizeHookIndexes(
            outcome.hookToIndex.token,
            outcome.hookToIndex.hookId,
            serialized,
            hookOwner(outcome.hookToIndex),
            hookAdmission?.reservation,
          );
        } else if (startHook) {
          await releaseUncommittedStartReservation(stub, env.WORKFLOW_INDEX, hookAdmission);
        } else if (hookAdmission) {
          await env.WORKFLOW_INDEX.releaseHookReservation(
            hookAdmission.token,
            hookAdmission.owner,
            hookAdmission.reservation,
          );
        }
        if (outcome.releasedHooks.length > 0 && !outcome.hookIndexesReleased) {
          await env.WORKFLOW_INDEX.releaseHookIndexes({
            runId: effectiveRunId,
            hooks: outcome.releasedHooks,
          });
        }

        const eventPage =
          outcome.events === undefined
            ? {}
            : {
                events: outcome.events,
                cursor: outcome.cursor ?? null,
                hasMore: outcome.hasMore ?? false,
              };
        return {
          event: outcome.event,
          // A hook_received replay preload returns the run unchanged, so it
          // is not published to the run catalog above.
          run: outcome.run ?? outcome.replayRun,
          step: outcome.step,
          hook: outcome.hook,
          wait: outcome.wait,
          stepCreated: outcome.stepCreated,
          maxEvents: outcome.maxEvents,
          ...(outcome.allocated === undefined ? {} : { allocated: outcome.allocated }),
          ...eventPage,
        };
      },

      async get(runId: string, eventId: string, _params?: GetEventParams): Promise<Event> {
        const stub = getRunDO(runId);
        const event = unwrapRead(await stub.getEvent(eventId));

        if (!event) {
          throw new WorkflowWorldError(`Event not found: ${eventId}`, {
            status: 404,
          });
        }

        return parseEvent(event);
      },

      async list(params: ListEventsParams): Promise<EventListResponse> {
        const { runId } = params;
        const limit = params?.pagination?.limit ?? 100;

        const stub = getRunDO(runId);
        const result = unwrapRead(
          await stub.listEvents({
            limit,
            cursor: params?.pagination?.cursor || undefined,
            sortOrder: params.pagination?.sortOrder || 'asc',
          }),
        );

        return {
          data: result.data.map(parseEvent),
          cursor: result.cursor,
          hasMore: result.hasMore,
          ...(result.snapshot ? { snapshot: parseSnapshot(result.snapshot) } : {}),
          ...(result.maxEvents === undefined ? {} : { maxEvents: result.maxEvents }),
        };
      },

      async listByCorrelationId(params) {
        const limit = params.pagination?.limit ?? 100;
        const stub = getRunDO(params.runId);
        const matches: Event[] = [];
        let scanCursor = params.pagination?.cursor;
        let exhausted = false;

        // Workflow 5 scopes correlation IDs to a run. Scan that run's dense
        // event log rather than the global derived index so identical step or
        // wait IDs in different runs can never leak into this result.
        while (matches.length <= limit && !exhausted) {
          const page = unwrapRead(
            await stub.listEvents({
              limit: Math.min(1000, Math.max(50, limit + 1)),
              cursor: scanCursor,
              sortOrder: params.pagination?.sortOrder ?? 'asc',
            }),
          );
          for (const event of page.data) {
            if (event.correlationId === params.correlationId) {
              matches.push(event);
              if (matches.length > limit) break;
            }
          }
          exhausted = !page.hasMore;
          scanCursor = page.cursor ?? page.data.at(-1)?.eventId;
          if (page.data.length === 0) exhausted = true;
        }

        const hasMore = matches.length > limit;
        const data = matches.slice(0, limit);
        return {
          data: data.map(parseEvent),
          cursor: hasMore ? (data.at(-1)?.eventId ?? null) : null,
          hasMore,
        };
      },
      // Offered only when the worker serves it: the method's presence is
      // the capability, and the runtime then batches a suspension's writes.
      ...(env.WORKFLOW_DB.eventBatch === true ? { createBatch } : {}),
      // Offered only when the worker serves the feed: the runtime lingers
      // only on a World that has it, and polls one that does not.
      ...(eventFeed
        ? {
            subscribe: (
              runId: string,
              afterSlot: number,
              onEvent: (event: Event) => void,
              options?: EventsSubscribeOptions,
            ) => eventFeed.subscribe(runId, afterSlot, onEvent, options),
          }
        : {}),
    },

    steps: {
      async get(runId: string | undefined, stepId: string, params?: GetStepParams) {
        if (!runId) {
          throw new WorkflowWorldError('runId is required for Cloudflare step lookup', {
            status: 400,
          });
        }
        const stub = getRunDO(runId);
        const step = unwrapRead(await stub.getStep(stepId));

        if (!step) {
          throw new WorkflowWorldError(`Step not found: ${stepId}`, {
            status: 404,
          });
        }

        return filterData(parseStep(step), params?.resolveData, ['input', 'output']);
      },

      async list(
        params: ListWorkflowRunStepsParams,
      ): Promise<PaginatedResponse<Step | StepWithoutData>> {
        const { runId } = params;
        const limit = params?.pagination?.limit ?? 20;

        const stub = getRunDO(runId);
        const result = unwrapRead(
          await stub.listSteps({
            limit,
            cursor: params?.pagination?.cursor || undefined,
            sortOrder: params?.pagination?.sortOrder ?? 'asc',
          }),
        );

        return {
          data: result.data.map((s) =>
            filterData(parseStep(s), params?.resolveData, ['input', 'output']),
          ),
          cursor: result.cursor,
          hasMore: result.hasMore,
        };
      },
    } as Storage['steps'],

    hooks: {
      async get(hookId: string, params?: GetHookParams) {
        const raw = await env.WORKFLOW_INDEX.getHookById(hookId);

        if (!raw) {
          throw new HookNotFoundError(hookId);
        }

        const hook = parseHook(parse<Hook>(raw));
        return filterHookData(hook, params?.resolveData ?? 'all');
      },

      async getByToken(token: string, params?: GetHookParams) {
        const raw = await env.WORKFLOW_INDEX.getHookByToken(token);

        if (!raw) {
          throw new HookNotFoundError(token);
        }

        const hook = parseHook(parse<Hook>(raw));
        return filterHookData(hook, params?.resolveData ?? 'all');
      },

      async list(params: ListHooksParams): Promise<PaginatedResponse<Hook>> {
        if (!params.runId) {
          throw new WorkflowWorldError('runId is required for listing hooks', {
            status: 400,
          });
        }
        const runId = params.runId;
        const limit = params?.pagination?.limit ?? 100;

        const stub = getRunDO(runId);
        const result = unwrapRead(
          await stub.listHooks({
            limit,
            cursor: params?.pagination?.cursor || undefined,
            sortOrder: params?.pagination?.sortOrder ?? 'asc',
          }),
        );

        return {
          data: result.data.map((h) => filterHookData(parseHook(h), params?.resolveData ?? 'all')),
          cursor: result.cursor,
          hasMore: result.hasMore,
        };
      },
    },
  };
}
