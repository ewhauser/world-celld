import { stringify } from '../../vendor/shared/index.js';
import { DurableObject } from '../do-base.js';
import {
  createWorkflowIndex,
  hookIdShardName,
  type HookIdShardStub,
  type HookTokenShardStub,
  hookTokenShardName,
  type RunCatalogShardStub,
  type WorkflowIndex,
} from '../../indexes.js';
import type { Event, Hook, Step, WorkflowRun } from '@workflow/world';
import {
  isStartHookId,
  isTerminalWorkflowRunStatus,
  slotToEventId,
  WorkflowRunSchema,
} from '@workflow/world';
import {
  applyFencedEvent,
  countersFrom,
  EVENT_SEQUENCE_KEY,
  type EventListPage,
  type EventLogCounters,
  IN_BAND_SEQUENCE_KEY,
  withEventLogSnapshot,
  persistEventLogCounters,
  requestedStartHook,
  START_HOOK_REFUSAL_KEY,
  type StartHookRefusal,
  applyForcedHookDisposal,
  finalizeEventPage,
  hookClaimCancellationKey,
  type ApplyEventOutcome,
  type ApplyEventRequest,
  EVENT_KEY_PREFIX,
  type EventStore,
  HOOK_CREATED_KEY_PREFIX,
  HOOK_KEY_PREFIX,
  listByCreationTime,
  listByPrefix,
  parseApplyEventRequest,
  resolveForcedHookClaim,
  STEP_CREATED_KEY_PREFIX,
  STEP_KEY_PREFIX,
  WAIT_KEY_PREFIX,
} from '../../apply-event.js';
import {
  applyEventBatch,
  type ApplyEventBatchOutcome,
  type ApplyEventBatchRequest,
  parseApplyEventBatchRequest,
} from '../../apply-event-batch.js';
import {
  CLEANUP_RECORD_KEY,
  type CleanupRecord,
  cleanupFromTombstone,
  cleanupTombstone,
  type EnforceRetentionRequest,
  type EnforceRetentionResult,
  type ExpireRunStreamsResult,
  type ExpireStreamResult,
  type FinalizeRunStreamsResult,
  expiredRead,
  type ForceClaimVictim,
  HOOK_MARKER_PREFIX,
  type HookIndexReference,
  hookMarkerKey,
  type RunReadOutcome,
  type RunLifecycleStatus,
  type RunTombstone,
  type ScheduleCleanupRequest,
  TERMINAL_CLEANUP_KEY,
  type TerminalCleanupRecord,
  TOMBSTONE_KEY,
} from '../../retention.js';
import { MAX_RUN_INDEX_PUBLICATION_LIFETIME_MS } from '../../lifecycle.js';
import {
  EventFeedLimitError,
  type EventFeedPage,
  type EventFeedRequest,
  MAX_EVENT_FEED_WAITERS_PER_RUN,
  validateEventFeedRequest,
} from '../../event-feed-protocol.js';
import {
  MAX_RUN_STATUS_WAITERS_PER_RUN,
  type RunStatusWaitRequest,
  validateRunStatusWaitRequest,
} from '../../run-status-wait-protocol.js';
import { isNonNegativeSafeInteger, isPositiveSafeInteger, isRecord } from '../../validation.js';
import {
  QUEUE_PAYLOAD_REGISTRY_PREFIX,
  QUEUE_RESERVATION_GRACE_MS,
  queuePayloadRegistryKey,
  type QueuePayloadOrphan,
  type QueuePayloadRegistration,
  type RunQueueReservation,
} from '../../queue-protocol.js';
import {
  deleteQueuePayloadObjects,
  type QueuePayloadObjectStorageBinding,
} from '../queue-payload-store.js';

interface CellId {
  toString(): string;
}

interface CellNamespace<T> {
  idFromName(name: string): CellId;
  get(id: CellId): T;
}

interface StreamCleanupStub {
  expireRegistry(
    runId: string,
    expiredAt: number,
    options?: { limit?: number },
  ): Promise<ExpireRunStreamsResult>;
  finalizeRegistry(runId: string, streams: string[]): Promise<FinalizeRunStreamsResult>;
  expireStream(
    runId: string,
    expiredAt: number,
    options?: { limit?: number; byteLimit?: number },
  ): Promise<ExpireStreamResult>;
}

interface WorkflowRunDOEnv {
  WORKFLOW_DB?: CellNamespace<{ unregisterQueuePayload(messageId: string): Promise<void> }>;
  WORKFLOW_RUN_CATALOG?: CellNamespace<RunCatalogShardStub>;
  WORKFLOW_HOOK_TOKENS?: CellNamespace<HookTokenShardStub>;
  WORKFLOW_HOOK_IDS?: CellNamespace<HookIdShardStub>;
  WORKFLOW_STREAMS?: CellNamespace<StreamCleanupStub>;
  WORKFLOW_QUEUE_PAYLOADS?: Pick<QueuePayloadObjectStorageBinding, 'delete'>;
  /** Test seam; celld deployments use Date.now(). */
  clock?: () => number;
}

const STORAGE_BATCH_SIZE = 128;
const PAYLOAD_DELETE_BATCH = STORAGE_BATCH_SIZE;
const HOOK_MARKER_PAGE_SIZE = 64;
const TERMINAL_HOOK_PAGE_SIZE = 64;
const TERMINAL_WAIT_PAGE_SIZE = STORAGE_BATCH_SIZE;
const STREAMS_PER_CLEANUP_PAGE = 16;
/** StreamDO deletes a page in 128-key calls within one transaction. */
const STREAM_CHUNKS_PER_CLEANUP_PAGE = 256;
const STREAM_BYTES_PER_CLEANUP_PAGE = 16 * 1024 * 1024;
const QUEUE_PAYLOADS_PER_CLEANUP_PAGE = STORAGE_BATCH_SIZE;
const CLEANUP_RETRY_MAX_MS = 60 * 60 * 1000;
const MAX_DATE_MS = 8_640_000_000_000_000;
const QUEUE_ORPHAN_KEY = 'queue-orphan';
/** The spec 9 run's orchestrator delivery in flight, and the wakes coalesced into it. */
const ORCHESTRATOR_GATE_KEY = 'orchestrator-gate';

interface OrchestratorGate {
  messageId: string;
  expiresAt: number;
  /** Orchestrator messages acknowledged while it ran, owed one re-run. */
  coalesced: number;
}
const QUEUE_RESERVATION_KEY = 'queue-reservation';
/** Run-scoped Queue idempotency state, one key per claim name, in the run's own cell. */
const RUN_QUEUE_CLAIM_PREFIX = 'queue-claim:';
/**
 * Present when every idempotency claim of this run lives in the run's own
 * cell. Written only when the run is created, so a run keeps one claim scope
 * for its whole life and claims made before the marker existed stay valid.
 */
export const RUN_QUEUE_CLAIM_SCOPE_KEY = 'queue-claim-scope';
type TerminalRun = Extract<WorkflowRun, { status: 'completed' | 'failed' | 'cancelled' }>;

function isNonEmptyString(value: unknown): value is string {
  return typeof value === 'string' && value.length > 0;
}

function validateCleanupRequest(request: unknown, allowDisabled: boolean): ScheduleCleanupRequest {
  if (!isRecord(request)) {
    throw new Error('world-celld retention request must be an object');
  }
  const validRetention = allowDisabled
    ? isNonNegativeSafeInteger(request.retentionMs)
    : isPositiveSafeInteger(request.retentionMs);
  if (!validRetention) {
    throw new Error(
      `world-celld retentionMs must be a ${allowDisabled ? 'non-negative' : 'positive'} safe integer`,
    );
  }
  return request as unknown as ScheduleCleanupRequest;
}

function retentionDeadline(baseMs: number, retentionMs: number, runId: string): number {
  const dueAtMs = baseMs + retentionMs;
  if (!Number.isSafeInteger(dueAtMs) || dueAtMs > MAX_DATE_MS) {
    throw new Error(`world-celld retention deadline is out of range for ${runId}`);
  }
  return dueAtMs;
}

function cleanupRecord(
  run: WorkflowRun,
  dueAt: Date,
  reason: NonNullable<CleanupRecord['reason']>,
): CleanupRecord {
  const terminal = isTerminalWorkflowRunStatus(run.status) ? (run as TerminalRun) : undefined;
  return {
    version: 1,
    runId: run.runId,
    workflowName: run.workflowName,
    createdAt: run.createdAt,
    status: run.status,
    completedAt: terminal?.completedAt,
    terminalStatus: terminal?.status,
    reason,
    dueAt,
    phase: 'retained',
    generation: 0,
    attempts: 0,
    deletedPayloadKeys: 0,
    deletedStreams: 0,
    deletedQueuePayloads: 0,
  };
}

/**
 * Adapt DO storage (or a transaction) to the {@link EventStore} interface
 * shared with the test mocks. No casts: the methods line up structurally,
 * this just pins the subset we rely on.
 */
function storeFrom(storage: DurableObjectStorage | DurableObjectTransaction): EventStore {
  return {
    get: (key) => storage.get(key),
    getMany: (keys) => storage.get(keys),
    put: (key, value) => storage.put(key, value),
    delete: (key) => storage.delete(key),
    deleteMany: (keys) => storage.delete(keys),
    list: (options) => storage.list(options),
    deferTerminalCleanup: true,
  };
}

function hookCreationIndexKey(hook: Hook): string {
  return `${HOOK_CREATED_KEY_PREFIX}${hook.createdAt.toISOString()}:${hook.hookId}`;
}

async function putStorageEntries(
  storage: DurableObjectTransaction,
  entries: Iterable<readonly [string, unknown]>,
): Promise<void> {
  const all = Array.from(entries);
  for (let offset = 0; offset < all.length; offset += STORAGE_BATCH_SIZE) {
    await storage.put(Object.fromEntries(all.slice(offset, offset + STORAGE_BATCH_SIZE)));
  }
}

interface InflightClaim {
  messageId: string;
  expiresAt: number;
  retryAt?: number;
}

interface QueueMessageReservation extends InflightClaim {
  /** Absent on older records, whose broker publication was implicitly confirmed. */
  publicationPending?: true;
}

/**
 * Run-scoped equivalent of a claim cell's reservation and in-flight claim.
 * Expiry is checked on read, so no alarm is needed; completion deletes the
 * entry and run retention deletes any left behind.
 */
interface RunQueueClaimState {
  reservation?: QueueMessageReservation;
  claim?: InflightClaim;
}

function runQueueClaimKey(claimName: string): string {
  return `${RUN_QUEUE_CLAIM_PREFIX}${claimName}`;
}

function validRunQueueClaimName(claimName: unknown): claimName is string {
  return typeof claimName === 'string' && claimName.startsWith('claim:');
}

interface RunQueueReservationRequest {
  claimName: string;
  messageId: string;
  expiresAt: number;
  publicationPending?: boolean;
}

interface RunQueuePublicationConfirmation {
  claimName: string;
  messageId: string;
  expiresAt: number;
}

function assertRunQueueReservationRequest(params: RunQueueReservationRequest): void {
  if (
    !validRunQueueClaimName(params?.claimName) ||
    typeof params.messageId !== 'string' ||
    params.messageId.length === 0 ||
    !isNonNegativeSafeInteger(params.expiresAt) ||
    (params.publicationPending !== undefined && typeof params.publicationPending !== 'boolean')
  ) {
    throw new TypeError('world-celld run queue reservation is invalid');
  }
}

function assertRunQueuePublicationConfirmation(params: RunQueuePublicationConfirmation): void {
  if (
    !validRunQueueClaimName(params?.claimName) ||
    typeof params.messageId !== 'string' ||
    params.messageId.length === 0 ||
    !isNonNegativeSafeInteger(params.expiresAt)
  ) {
    throw new TypeError('world-celld run queue publication confirmation is invalid');
  }
}

/** Confirms one reservation in `txn`; returns the stored state when it changed. */
async function confirmRunQueuePublicationIn(
  txn: DurableObjectTransaction,
  key: string,
  params: RunQueuePublicationConfirmation,
  state: RunQueueClaimState | undefined,
): Promise<RunQueueClaimState | undefined> {
  if (state?.reservation?.messageId !== params.messageId) return undefined;
  const next: RunQueueClaimState = {
    ...state,
    reservation: {
      messageId: params.messageId,
      expiresAt: Math.max(state.reservation.expiresAt, params.expiresAt),
    },
  };
  await txn.put<RunQueueClaimState>(key, next);
  return next;
}

function assertQueuePayloadRegistration(registration: QueuePayloadRegistration): void {
  if (
    !registration ||
    typeof registration.messageId !== 'string' ||
    registration.messageId.length === 0 ||
    typeof registration.key !== 'string' ||
    registration.key.length === 0 ||
    !isNonNegativeSafeInteger(registration.orphanExpiresAt)
  ) {
    throw new TypeError('world-celld queue payload registration is invalid');
  }
}

function assertQueuePayloadMessageId(messageId: string): void {
  if (typeof messageId !== 'string' || messageId.length === 0) {
    throw new TypeError('world-celld queue payload messageId must be a non-empty string');
  }
}

function queuePayloadExpired(tombstone: RunTombstone): { ok: false; message: string } {
  return {
    ok: false,
    message: `Workflow run "${tombstone.runId}" expired at ${tombstone.expiredAt.toISOString()}`,
  };
}

function queuePayloadFinalization(
  registration: QueuePayloadRegistration | undefined,
): { ok: true } | { ok: false; message: string } {
  return registration
    ? { ok: true }
    : { ok: false, message: 'workflow queue payload registration was removed before publication' };
}

function abortReason(signal: AbortSignal): unknown {
  return signal.reason ?? new DOMException('The operation was aborted', 'AbortError');
}

interface QueuePayloadOrphanState extends QueuePayloadOrphan {
  generation: number;
  deleting: boolean;
}

/**
 * Durable Object for managing a single workflow run's state.
 *
 * All event-sourced writes go through {@link applyEvent} inside a single
 * storage transaction: guard checks, the event append, and the entity
 * mutation are atomic even if the DO is evicted mid-operation.
 *
 * Instances named `claim:<queueName>:<idempotencyKey>` reserve one message ID
 * at publication time and serialize its deliveries until completion.
 */
export class WorkflowRunDO extends DurableObject {
  /** Bumped after every commit that may have appended events or ended the run. */
  private eventVersion = 0;
  /** Live feed reads waiting for the next commit (`waitForEvents`). */
  private readonly eventWaiters = new Set<() => void>();
  /** Reads waiting for the run to end (`waitForTerminalRun`). */
  private readonly runStatusWaiters = new Set<() => void>();

  private now(): number {
    const clock = (this.env as WorkflowRunDOEnv)?.clock;
    return typeof clock === 'function' ? clock() : Date.now();
  }

  private tombstoneFrom(
    values: Map<string, RunTombstone | CleanupRecord>,
    now = this.now(),
  ): RunTombstone | null {
    const tombstone = values.get(TOMBSTONE_KEY) as RunTombstone | undefined;
    if (tombstone) return tombstone;
    const cleanup = values.get(CLEANUP_RECORD_KEY) as CleanupRecord | undefined;
    if (!cleanup || (cleanup.phase === 'retained' && cleanup.dueAt.getTime() > now)) return null;
    return cleanupTombstone(cleanup, cleanup.tombstonedAt ?? cleanup.dueAt);
  }

  private async retentionState(
    storage: DurableObjectStorage | DurableObjectTransaction,
    now = this.now(),
    options?: { withEventSequence?: boolean },
  ): Promise<{
    cleanup?: CleanupRecord;
    tombstone: RunTombstone | null;
    counters: EventLogCounters;
  }> {
    const keys = [TOMBSTONE_KEY, CLEANUP_RECORD_KEY];
    if (options?.withEventSequence) keys.push(EVENT_SEQUENCE_KEY, IN_BAND_SEQUENCE_KEY);
    const values = await storage.get<RunTombstone | CleanupRecord | number>(keys);
    return {
      cleanup: values.get(CLEANUP_RECORD_KEY) as CleanupRecord | undefined,
      tombstone: this.tombstoneFrom(values as Map<string, RunTombstone | CleanupRecord>, now),
      counters: countersFrom(
        values.get(EVENT_SEQUENCE_KEY) as number | undefined,
        values.get(IN_BAND_SEQUENCE_KEY) as number | undefined,
      ),
    };
  }

  private async read<T>(
    reader: (storage: DurableObjectTransaction) => Promise<T>,
  ): Promise<RunReadOutcome<T>> {
    return await this.ctx.storage.transaction(async (txn) => {
      const { tombstone } = await this.retentionState(txn);
      if (tombstone) return expiredRead(tombstone);
      return { ok: true, value: await reader(txn) };
    });
  }

  private async readKey<T>(key: string): Promise<RunReadOutcome<T | null>> {
    return await this.ctx.storage.transaction(async (txn) => {
      const values = await txn.get<RunTombstone | CleanupRecord | T>([
        TOMBSTONE_KEY,
        CLEANUP_RECORD_KEY,
        key,
      ]);
      const tombstone = this.tombstoneFrom(values as Map<string, RunTombstone | CleanupRecord>);
      if (tombstone) return expiredRead<T | null>(tombstone);
      return { ok: true, value: (values.get(key) as T | undefined) ?? null };
    });
  }

  async applyStartHookEvent(request: ApplyEventRequest): Promise<ApplyEventOutcome> {
    if (!requestedStartHook(parseApplyEventRequest(request).data)) {
      throw new TypeError('applyStartHookEvent requires a start Hook');
    }
    return this.applyEvent(request);
  }

  /** Apply an event and capture all retention metadata in the same transaction. */
  async applyEvent(request: ApplyEventRequest): Promise<ApplyEventOutcome> {
    request = parseApplyEventRequest(request);
    if (this.ctx.id.name !== undefined && request.runId !== this.ctx.id.name) {
      throw new TypeError(
        `applyEvent runId "${request.runId}" does not match durable object "${this.ctx.id.name}"`,
      );
    }
    if (request.cleanup !== undefined) validateCleanupRequest(request.cleanup, true);
    const outcome = await this.applyEventTransaction(request);
    // After the commit, never inside it: a woken feed read must see the event.
    if (outcome.ok) this.wakeEventWaiters();
    return outcome;
  }

  private async applyEventTransaction(request: ApplyEventRequest): Promise<ApplyEventOutcome> {
    return await this.ctx.storage.transaction(async (txn) => {
      const now = new Date(this.now());
      const retention = await this.retentionState(txn, now.getTime(), { withEventSequence: true });
      const { tombstone } = retention;
      if (tombstone) {
        return {
          ok: false,
          code: 'RUN_EXPIRED',
          message: `Workflow run "${request.runId}" expired at ${tombstone.expiredAt.toISOString()}`,
        };
      }

      const store = storeFrom(txn);
      const fenced = await applyFencedEvent(store, request, now, retention.counters);
      const { outcome } = fenced;
      if (!outcome.ok) {
        if (outcome.code === 'START_HOOK_CONFLICT') {
          const refused = await txn.get<StartHookRefusal>(START_HOOK_REFUSAL_KEY);
          if (refused) {
            const alarm = await txn.getAlarm();
            if (alarm === null || refused.expiresAt < alarm) await txn.setAlarm(refused.expiresAt);
          }
        }
        return outcome;
      }

      // An idempotent replay appends nothing; leaving the counters untouched
      // keeps its transaction read-only, so it skips the durable commit.
      await persistEventLogCounters(store, retention.counters, fenced.counters);
      // A run created by this version keeps its Queue idempotency claims in
      // its own cell for its whole life.
      if (outcome.runCreated) await txn.put(RUN_QUEUE_CLAIM_SCOPE_KEY, 'run');
      const hookReferences: HookIndexReference[] = outcome.hookToIndex
        ? [
            {
              hookId: outcome.hookToIndex.hookId,
              token: outcome.hookToIndex.token,
            },
            ...outcome.releasedHooks,
          ]
        : outcome.releasedHooks;
      await putStorageEntries(
        txn,
        hookReferences.map((reference) => [hookMarkerKey(reference), reference] as const),
      );

      const retentionMs = request.cleanup?.retentionMs ?? 0;
      if (
        retentionMs > 0 &&
        outcome.run &&
        isTerminalWorkflowRunStatus(outcome.run.status) &&
        !retention.cleanup
      ) {
        const terminalRun = outcome.run as TerminalRun;
        const dueAt = new Date(
          retentionDeadline(terminalRun.completedAt.getTime(), retentionMs, terminalRun.runId),
        );
        const run = WorkflowRunSchema.parse({ ...terminalRun, expiredAt: dueAt }) as TerminalRun;
        const cleanup = cleanupRecord(run, dueAt, 'terminal-retention');
        await txn.put('run', run);
        await txn.put(CLEANUP_RECORD_KEY, cleanup);
        await txn.setAlarm(dueAt);
        outcome.run = run;
      }
      if (outcome.run && isTerminalWorkflowRunStatus(outcome.run.status)) {
        const terminalCleanup = await txn.get<TerminalCleanupRecord>(TERMINAL_CLEANUP_KEY);
        if (!terminalCleanup) {
          await txn.put<TerminalCleanupRecord>(TERMINAL_CLEANUP_KEY, {
            version: 1,
            runId: outcome.run.runId,
            phase: 'hooks',
            generation: 0,
            attempts: 0,
          });
        }
        await txn.setAlarm(this.now() + 1);
      }
      if (outcome.run) {
        outcome.indexPublicationExpiresAt = now.getTime() + MAX_RUN_INDEX_PUBLICATION_LIFETIME_MS;
      }
      return finalizeEventPage(storeFrom(txn), outcome, request.params);
    });
  }

  /**
   * `events.createBatch`: apply an ordered batch of step and wait events in
   * one transaction, behind one in-band fence check for the whole block (see
   * apply-event-batch.ts). Items are not atomic with each other; the
   * transaction is, so a thrown error leaves nothing behind.
   */
  async applyEventBatch(request: ApplyEventBatchRequest): Promise<ApplyEventBatchOutcome> {
    request = parseApplyEventBatchRequest(request);
    if (this.ctx.id.name !== undefined && request.runId !== this.ctx.id.name) {
      throw new TypeError(
        `applyEventBatch runId "${request.runId}" does not match durable object "${this.ctx.id.name}"`,
      );
    }
    const outcome = await this.ctx.storage.transaction(async (txn) => {
      const now = new Date(this.now());
      const retention = await this.retentionState(txn, now.getTime(), { withEventSequence: true });
      if (retention.tombstone) {
        return {
          ok: false as const,
          code: 'RUN_EXPIRED' as const,
          message: `Workflow run "${request.runId}" expired at ${retention.tombstone.expiredAt.toISOString()}`,
        };
      }
      const store = storeFrom(txn);
      const applied = await applyEventBatch(store, request, now, retention.counters);
      // A batch whose every item was refused leaves the counters as they
      // were, and its transaction read-only.
      await persistEventLogCounters(store, retention.counters, applied.counters);
      return applied.outcome;
    });
    // After the commit, never inside it: a woken feed read must see the events.
    if (outcome.ok && outcome.results.some((item) => item.ok)) this.wakeEventWaiters();
    return outcome;
  }

  /**
   * Resolve an ambiguous hook-creation RPC in the same serialization domain as
   * applyEvent. If the hook is absent, the exact reservation is durably fenced
   * before the caller releases its token and hook-ID claims.
   */
  async resolveHookTokenClaim(request: {
    hookId: string;
    token: string;
    claimId: string;
  }): Promise<{ committed: boolean }> {
    return await this.ctx.storage.transaction(async (txn) => {
      const { tombstone } = await this.retentionState(txn);
      // Once the authoritative expiry record exists (including the logical
      // tombstone at dueAt), a lost-response resolver must not recreate
      // unbounded per-claim state next to the tombstone.
      if (tombstone) return { committed: false };
      const hook = await txn.get<Hook>(`${HOOK_KEY_PREFIX}${request.hookId}`);
      if (hook?.token === request.token) return { committed: true };
      await txn.put(hookClaimCancellationKey(request.claimId), {
        hookId: request.hookId,
        token: request.token,
        canceledAt: this.now(),
      });
      return { committed: false };
    });
  }

  async getRun(): Promise<RunReadOutcome<WorkflowRun | null>> {
    return this.readKey<WorkflowRun>('run');
  }

  /** Fence both supported event-claim forms before an expired shard claim is released. */
  async resolveExpiredHookClaim(request: {
    hookId: string;
    claimId: string;
    token?: string;
  }): Promise<Hook | null> {
    if (
      typeof request?.hookId !== 'string' ||
      request.hookId.length === 0 ||
      typeof request.claimId !== 'string' ||
      request.claimId.length === 0 ||
      (request.token !== undefined && typeof request.token !== 'string')
    ) {
      throw new TypeError('world-celld expired hook claim resolution is invalid');
    }
    return await this.ctx.storage.transaction(async (txn) => {
      const { tombstone } = await this.retentionState(txn);
      if (tombstone) return null;
      const run = await txn.get<WorkflowRun>('run');
      const hook = await txn.get<Hook>(`${HOOK_KEY_PREFIX}${request.hookId}`);
      if (run && isTerminalWorkflowRunStatus(run.status)) {
        return hook && request.token === hook.token && this.isRetainedStartHook(hook) ? hook : null;
      }
      if (hook && (request.token === undefined || hook.token === request.token)) return hook;
      const cancellation = { hookId: request.hookId, token: request.token, canceledAt: this.now() };
      await txn.put({
        [hookClaimCancellationKey(`${request.claimId}:${request.claimId}`)]: cancellation,
        [hookClaimCancellationKey(`-:${request.claimId}`)]: cancellation,
      });
      return null;
    });
  }

  /**
   * Read-only twin of resolveExpiredHookClaim for index repair: the committed
   * hook of a live run, or null. It fences nothing, so a shard may ask while
   * the hook's creation is still in flight.
   */
  async getCommittedHook(request: { hookId: string; token?: string }): Promise<Hook | null> {
    if (
      typeof request?.hookId !== 'string' ||
      request.hookId.length === 0 ||
      (request.token !== undefined && typeof request.token !== 'string')
    ) {
      throw new TypeError('world-celld committed hook lookup is invalid');
    }
    return await this.ctx.storage.transaction(async (txn) => {
      const { tombstone } = await this.retentionState(txn);
      if (tombstone) return null;
      const run = await txn.get<WorkflowRun>('run');
      if (!run) return null;
      const hook = await txn.get<Hook>(`${HOOK_KEY_PREFIX}${request.hookId}`);
      if (!hook || (request.token !== undefined && hook.token !== request.token)) return null;
      if (isTerminalWorkflowRunStatus(run.status)) {
        return request.token !== undefined && this.isRetainedStartHook(hook) ? hook : null;
      }
      return hook;
    });
  }

  /** What a forced takeover needs to know about the run that holds the token. */
  async describeForceClaimVictim(): Promise<ForceClaimVictim> {
    return await this.ctx.storage.transaction(async (txn) => {
      const values = await txn.get<RunTombstone | CleanupRecord | WorkflowRun>([
        TOMBSTONE_KEY,
        CLEANUP_RECORD_KEY,
        'run',
      ]);
      if (this.tombstoneFrom(values as Map<string, RunTombstone | CleanupRecord>)) {
        return { lifecycle: 'expired' };
      }
      const run = values.get('run') as WorkflowRun | undefined;
      if (!run) return { lifecycle: 'missing' };
      return {
        lifecycle: isTerminalWorkflowRunStatus(run.status) ? 'terminal' : 'active',
        workflowName: run.workflowName,
        deploymentId: run.deploymentId,
        specVersion: run.specVersion,
      };
    });
  }

  /** Journal another run's takeover of one of this run's hooks; idempotent. */
  async forceDisposeHook(request: {
    hookId: string;
    token: string;
    claimedBy: { runId: string; hookId: string };
  }): Promise<{ journaled: boolean }> {
    if (
      !isRecord(request) ||
      !isNonEmptyString(request.hookId) ||
      !isNonEmptyString(request.token) ||
      !isRecord(request.claimedBy) ||
      !isNonEmptyString(request.claimedBy.runId) ||
      !isNonEmptyString(request.claimedBy.hookId)
    ) {
      throw new TypeError('world-celld forced hook disposal is invalid');
    }
    const runId = this.ctx.id.name ?? this.ctx.id.toString();
    const result = await this.ctx.storage.transaction(async (txn) => {
      const retention = await this.retentionState(txn, this.now(), { withEventSequence: true });
      if (retention.tombstone) return { journaled: false };
      let eventSequence = retention.counters.seq;
      const disposal = await applyForcedHookDisposal(storeFrom(txn), request, {
        runId,
        nextEventId: () => slotToEventId(++eventSequence),
        now: new Date(this.now()),
      });
      if (eventSequence !== retention.counters.seq) {
        await txn.put(EVENT_SEQUENCE_KEY, eventSequence);
      }
      return disposal;
    });
    this.wakeEventWaiters();
    // The hook-ID shard is unrelated to the token, so the takeover does not
    // wait on it. The hook is already disposed, and the retention marker its
    // hook_created wrote makes terminal cleanup release it again if this is
    // lost, as for an ordinary disposal.
    void (async () => {
      const hookIds = this.namespace<HookIdShardStub>('WORKFLOW_HOOK_IDS');
      await hookIds
        .get(hookIds.idFromName(hookIdShardName(request.hookId)))
        .releaseBatch([{ hookId: request.hookId, owner: { runId, hookId: request.hookId } }]);
    })().catch(() => undefined);
    return result;
  }

  /**
   * Decide a pending forced takeover by this run: journaled, or fenced so the
   * exact reservation can never commit.
   */
  async resolveForcedHookClaim(request: {
    hookId: string;
    token: string;
    claimId: string;
    victim: { runId: string; hookId: string };
  }): Promise<{ journaled: boolean; hook: Hook | null }> {
    if (
      !isRecord(request) ||
      !isNonEmptyString(request.hookId) ||
      !isNonEmptyString(request.token) ||
      !isNonEmptyString(request.claimId) ||
      !isRecord(request.victim) ||
      !isNonEmptyString(request.victim.runId) ||
      !isNonEmptyString(request.victim.hookId)
    ) {
      throw new TypeError('world-celld forced hook claim resolution is invalid');
    }
    return await this.ctx.storage.transaction(async (txn) => {
      const { tombstone } = await this.retentionState(txn);
      if (tombstone) return { journaled: false, hook: null };
      return await resolveForcedHookClaim(storeFrom(txn), request, this.now());
    });
  }

  /** Single authoritative lifecycle answer used after derivative compaction. */
  async getLifecycleStatus(): Promise<RunLifecycleStatus> {
    return await this.ctx.storage.transaction(async (txn) => {
      const values = await txn.get<RunTombstone | CleanupRecord | WorkflowRun>([
        TOMBSTONE_KEY,
        CLEANUP_RECORD_KEY,
        'run',
      ]);
      if (this.tombstoneFrom(values as Map<string, RunTombstone | CleanupRecord>)) {
        return 'expired';
      }
      const run = values.get('run') as WorkflowRun | undefined;
      if (!run) return 'missing';
      return isTerminalWorkflowRunStatus(run.status) ? 'terminal' : 'active';
    });
  }

  async getStep(stepId: string): Promise<RunReadOutcome<Step | null>> {
    return this.readKey<Step>(`${STEP_KEY_PREFIX}${stepId}`);
  }

  async listSteps(params?: {
    limit?: number;
    cursor?: string;
    sortOrder?: 'asc' | 'desc';
  }): Promise<RunReadOutcome<{ data: Step[]; cursor: string | null; hasMore: boolean }>> {
    return this.read((txn) =>
      listByCreationTime<Step>(storeFrom(txn), STEP_CREATED_KEY_PREFIX, STEP_KEY_PREFIX, {
        limit: params?.limit ?? 20,
        cursor: params?.cursor,
        sortOrder: params?.sortOrder ?? 'asc',
      }),
    );
  }

  async getEvent(eventId: string): Promise<RunReadOutcome<Event | null>> {
    return this.readKey<Event>(`${EVENT_KEY_PREFIX}${eventId}`);
  }

  async listEvents(params?: {
    limit?: number;
    cursor?: string;
    sortOrder?: 'asc' | 'desc';
  }): Promise<RunReadOutcome<EventListPage>> {
    return await this.ctx.storage.transaction(async (txn) => {
      // The snapshot is read in the listing's own transaction, before the
      // page: a load that follows its cursor to the end covers every position
      // up to the first page's `seq`.
      const { tombstone, counters } = await this.retentionState(txn, this.now(), {
        withEventSequence: true,
      });
      if (tombstone) return expiredRead(tombstone);
      const page = await listByPrefix<Event>(
        storeFrom(txn),
        EVENT_KEY_PREFIX,
        {
          limit: params?.limit ?? 100,
          cursor: params?.cursor,
          sortOrder: params?.sortOrder ?? 'asc',
        },
        (event) => event.eventId,
      );
      return { ok: true, value: withEventLogSnapshot(page, counters) };
    });
  }

  /**
   * The run's live event feed: the events above `afterSlot`, in slot order,
   * or, when there are none yet, the first ones committed within `waitMs`.
   * An empty page means the wait ran out. Bounded per cell, and aborted with
   * the caller's request.
   */
  async waitForEvents(
    request: EventFeedRequest,
    signal?: AbortSignal,
  ): Promise<RunReadOutcome<EventFeedPage<Event>>> {
    request = validateEventFeedRequest(request);
    const deadline = Date.now() + request.waitMs;
    for (;;) {
      // Observed before the read: a commit between the read and the wait
      // below changes the version, so the wait returns at once.
      const observed = this.eventVersion;
      const page = await this.readEventsAfter(request);
      if (!page.ok || page.value.data.length > 0) return page;
      const remainingMs = deadline - Date.now();
      if (remainingMs <= 0) return page;
      if (this.eventVersion === observed) {
        if (this.eventWaiters.size >= MAX_EVENT_FEED_WAITERS_PER_RUN) {
          throw new EventFeedLimitError(
            `Run already holds ${MAX_EVENT_FEED_WAITERS_PER_RUN} live event feed reads`,
          );
        }
        await this.waitForEventCommit(remainingMs, signal);
      }
    }
  }

  private async readEventsAfter(
    request: EventFeedRequest,
  ): Promise<RunReadOutcome<EventFeedPage<Event>>> {
    return this.read(async (txn) => {
      const page = await listByPrefix<Event>(
        storeFrom(txn),
        EVENT_KEY_PREFIX,
        {
          limit: request.limit,
          cursor: request.afterSlot >= 1 ? slotToEventId(request.afterSlot) : undefined,
          sortOrder: 'asc',
        },
        (event) => event.eventId,
      );
      return { data: page.data, hasMore: page.hasMore };
    });
  }

  /**
   * `runs.waitForTerminalStatus`: the run entity once its status is
   * terminal, or its latest snapshot when `waitMs` runs out. The run's status
   * changes only in this cell, so every commit wakes the wait, which re-reads
   * the run; a lost wake costs at most the rest of `waitMs`, never a hang.
   * Past the per-cell cap it answers with the snapshot at once. Aborted with
   * the caller's request.
   */
  async waitForTerminalRun(
    request: RunStatusWaitRequest,
    signal?: AbortSignal,
  ): Promise<RunReadOutcome<WorkflowRun | null>> {
    request = validateRunStatusWaitRequest(request);
    const deadline = Date.now() + request.waitMs;
    for (;;) {
      // Observed before the read, as in waitForEvents.
      const observed = this.eventVersion;
      const run = await this.getRun();
      if (!run.ok || run.value === null || isTerminalWorkflowRunStatus(run.value.status)) {
        return run;
      }
      const remainingMs = deadline - Date.now();
      if (remainingMs <= 0) return run;
      if (this.eventVersion === observed) {
        if (this.runStatusWaiters.size >= MAX_RUN_STATUS_WAITERS_PER_RUN) return run;
        await this.waitForCommit(this.runStatusWaiters, remainingMs, signal);
      }
    }
  }

  /** Wakes every wait on this cell; call after a commit, never inside it. */
  private wakeEventWaiters(): void {
    this.eventVersion += 1;
    for (const wake of Array.from(this.eventWaiters)) wake();
    for (const wake of Array.from(this.runStatusWaiters)) wake();
  }

  private waitForEventCommit(waitMs: number, signal?: AbortSignal): Promise<void> {
    return this.waitForCommit(this.eventWaiters, waitMs, signal);
  }

  /** Resolves on the next commit or after `waitMs`; rejects on abort. */
  private waitForCommit(
    waiters: Set<() => void>,
    waitMs: number,
    signal?: AbortSignal,
  ): Promise<void> {
    if (signal?.aborted) return Promise.reject(abortReason(signal));
    return new Promise<void>((resolve, reject) => {
      const finish = (error?: unknown) => {
        clearTimeout(timer);
        waiters.delete(wake);
        signal?.removeEventListener('abort', onAbort);
        if (error === undefined) resolve();
        else reject(error);
      };
      const wake = () => finish();
      const onAbort = () => finish(abortReason(signal!));
      const timer = setTimeout(wake, waitMs);
      waiters.add(wake);
      signal?.addEventListener('abort', onAbort, { once: true });
    });
  }

  async listHooks(params?: {
    limit?: number;
    cursor?: string;
    sortOrder?: 'asc' | 'desc';
  }): Promise<RunReadOutcome<{ data: Hook[]; cursor: string | null; hasMore: boolean }>> {
    return this.read((txn) =>
      listByCreationTime<Hook>(storeFrom(txn), HOOK_CREATED_KEY_PREFIX, HOOK_KEY_PREFIX, {
        limit: params?.limit ?? 100,
        cursor: params?.cursor,
        sortOrder: params?.sortOrder ?? 'asc',
      }),
    );
  }

  async getCleanupStatus(): Promise<CleanupRecord | null> {
    const values = await this.ctx.storage.get<CleanupRecord | RunTombstone>([
      CLEANUP_RECORD_KEY,
      TOMBSTONE_KEY,
    ]);
    const cleanup = values.get(CLEANUP_RECORD_KEY) as CleanupRecord | undefined;
    if (cleanup) return cleanup;
    const tombstone = values.get(TOMBSTONE_KEY) as RunTombstone | undefined;
    return tombstone ? cleanupFromTombstone(tombstone) : null;
  }

  /** Explicitly schedule an existing terminal run, used for opt-in backfills. */
  async scheduleCleanup(request: ScheduleCleanupRequest): Promise<CleanupRecord | null> {
    request = validateCleanupRequest(request, false);
    return await this.ctx.storage.transaction(async (txn) => {
      const values = await txn.get<
        CleanupRecord | RunTombstone | TerminalCleanupRecord | WorkflowRun
      >([CLEANUP_RECORD_KEY, TOMBSTONE_KEY, TERMINAL_CLEANUP_KEY, 'run']);
      const existing = values.get(CLEANUP_RECORD_KEY) as CleanupRecord | undefined;
      if (existing) return existing;
      if (values.get(TOMBSTONE_KEY)) return null;
      const current = values.get('run') as WorkflowRun | undefined;
      if (!current || !isTerminalWorkflowRunStatus(current.status)) return null;
      const terminalRun = current as TerminalRun;
      const dueAt = new Date(
        retentionDeadline(
          terminalRun.completedAt.getTime(),
          request.retentionMs,
          terminalRun.runId,
        ),
      );
      const run = WorkflowRunSchema.parse({ ...terminalRun, expiredAt: dueAt }) as TerminalRun;
      const cleanup = cleanupRecord(run, dueAt, 'manual');
      await txn.put('run', run);
      await txn.put(CLEANUP_RECORD_KEY, cleanup);
      await txn.setAlarm(
        values.get(TERMINAL_CLEANUP_KEY) || dueAt.getTime() <= this.now() ? this.now() + 1 : dueAt,
      );
      return cleanup;
    });
  }

  /**
   * Apply the fleet-wide maximum-age policy to one authoritative run.
   *
   * The catalog is only a discovery index: eligibility is rechecked from the
   * RunDO's own createdAt. Once eligible, the cleanup deadline immediately
   * becomes an authoritative write/read fence, including for active runs.
   */
  async enforceRetention(request: EnforceRetentionRequest): Promise<EnforceRetentionResult> {
    validateCleanupRequest(request, false);
    if (!Number.isSafeInteger(request.scheduledTime) || request.scheduledTime < 0) {
      throw new Error('world-celld retention scheduledTime must be a non-negative safe integer');
    }

    const result = await this.ctx.storage.transaction(async (txn) => {
      const values = await txn.get<CleanupRecord | RunTombstone | WorkflowRun>([
        CLEANUP_RECORD_KEY,
        TOMBSTONE_KEY,
        'run',
      ]);
      const tombstone = values.get(TOMBSTONE_KEY) as RunTombstone | undefined;
      if (tombstone) {
        return {
          state: 'expired',
          cleanup: cleanupFromTombstone(tombstone),
        } satisfies EnforceRetentionResult;
      }

      const run = values.get('run') as WorkflowRun | undefined;
      if (!run) return { state: 'missing', cleanup: null } satisfies EnforceRetentionResult;
      const dueAtMs = retentionDeadline(run.createdAt.getTime(), request.retentionMs, run.runId);
      if (dueAtMs > request.scheduledTime) {
        return { state: 'not-due', cleanup: null } satisfies EnforceRetentionResult;
      }

      const dueAt = new Date(dueAtMs);
      const existing = values.get(CLEANUP_RECORD_KEY) as CleanupRecord | undefined;
      let cleanup = existing;
      if (!cleanup) {
        cleanup = cleanupRecord(run, dueAt, 'maximum-age');
        await txn.put('run', WorkflowRunSchema.parse({ ...run, expiredAt: dueAt }));
        await txn.put(CLEANUP_RECORD_KEY, cleanup);
      } else if (cleanup.phase === 'retained' && dueAtMs < cleanup.dueAt.getTime()) {
        const terminal = isTerminalWorkflowRunStatus(run.status) ? (run as TerminalRun) : undefined;
        cleanup = {
          ...cleanup,
          status: run.status,
          completedAt: terminal?.completedAt,
          terminalStatus: terminal?.status,
          reason: 'maximum-age',
          dueAt,
          generation: cleanup.generation + 1,
        };
        await txn.put('run', WorkflowRunSchema.parse({ ...run, expiredAt: dueAt }));
        await txn.put(CLEANUP_RECORD_KEY, cleanup);
      }
      await txn.setAlarm(this.now() + 1);
      return {
        state: cleanup.dueAt.getTime() <= this.now() ? 'expired' : 'scheduled',
        cleanup,
      } satisfies EnforceRetentionResult;
    });
    // An expired run ends its waits: their re-read reports the expiry.
    if (result.state === 'expired') this.wakeEventWaiters();

    // Remove the discovery index before returning when possible. The
    // remaining stream/queue/payload pages continue through the run's alarm.
    if (result.state === 'scheduled' || result.state === 'expired') {
      for (let page = 0; page < 2; page++) {
        const cleanup = await this.ctx.storage.get<CleanupRecord>(CLEANUP_RECORD_KEY);
        if (cleanup?.phase !== 'retained' && cleanup?.phase !== 'index') break;
        await this.executeScheduledCleanupPage();
      }
      return {
        ...result,
        cleanup: (await this.getCleanupStatus()) ?? result.cleanup,
      };
    }
    return result;
  }

  async cleanupNow(request: ScheduleCleanupRequest): Promise<CleanupRecord | null> {
    request = validateCleanupRequest(request, false);
    if (!(await this.ctx.storage.get<CleanupRecord>(CLEANUP_RECORD_KEY))) {
      await this.scheduleCleanup(request);
    }
    await this.ctx.storage.transaction(async (txn) => {
      const cleanup = await txn.get<CleanupRecord>(CLEANUP_RECORD_KEY);
      if (!cleanup || cleanup.phase === 'tombstoned') return;
      const dueAt = new Date(this.now());
      const run = await txn.get<WorkflowRun>('run');
      if (run) await txn.put('run', WorkflowRunSchema.parse({ ...run, expiredAt: dueAt }));
      await txn.put(CLEANUP_RECORD_KEY, {
        ...cleanup,
        dueAt,
        generation: cleanup.generation + 1,
      });
      await txn.setAlarm(this.now() + 1);
    });
    this.wakeEventWaiters();
    await this.executeScheduledCleanupPage();
    return this.getCleanupStatus();
  }

  async rearmCleanup(): Promise<CleanupRecord | null> {
    const values = await this.ctx.storage.get<CleanupRecord | TerminalCleanupRecord>([
      CLEANUP_RECORD_KEY,
      TERMINAL_CLEANUP_KEY,
    ]);
    const cleanup = values.get(CLEANUP_RECORD_KEY) as CleanupRecord | undefined;
    const terminalCleanup = values.get(TERMINAL_CLEANUP_KEY) as TerminalCleanupRecord | undefined;
    if (terminalCleanup) {
      await this.ctx.storage.setAlarm(this.now() + 1);
    } else if (!cleanup || cleanup.phase === 'tombstoned') {
      await this.ctx.storage.deleteAlarm();
    } else {
      await this.ctx.storage.setAlarm(Math.max(this.now() + 1, cleanup.dueAt.getTime()));
    }
    return cleanup ?? null;
  }

  async alarm(): Promise<void> {
    const refusal = await this.ctx.storage.get<StartHookRefusal>(START_HOOK_REFUSAL_KEY);
    if (refusal) {
      if (refusal.expiresAt <= this.now()) {
        await this.ctx.storage.delete(START_HOOK_REFUSAL_KEY);
      }
    }
    await this.executeScheduledCleanupPage();
  }

  private namespace<T>(name: keyof WorkflowRunDOEnv): CellNamespace<T> {
    const namespace = (this.env as WorkflowRunDOEnv)?.[name];
    if (!namespace || typeof namespace === 'function') {
      throw new Error(`world-celld retention missing binding ${name}`);
    }
    return namespace as CellNamespace<T>;
  }

  private workflowIndex(): WorkflowIndex {
    return createWorkflowIndex({
      runCatalog: this.namespace<RunCatalogShardStub>('WORKFLOW_RUN_CATALOG'),
      hookTokens: this.namespace<HookTokenShardStub>('WORKFLOW_HOOK_TOKENS'),
      hookIds: this.namespace<HookIdShardStub>('WORKFLOW_HOOK_IDS'),
    });
  }

  private async setCleanupPhase(
    expected: CleanupRecord,
    next: CleanupRecord['phase'],
    updates: Partial<CleanupRecord> = {},
    continueAt?: number,
  ): Promise<void> {
    await this.ctx.storage.transaction(async (txn) => {
      const cleanup = await txn.get<CleanupRecord>(CLEANUP_RECORD_KEY);
      if (
        !cleanup ||
        cleanup.phase !== expected.phase ||
        cleanup.generation !== expected.generation
      ) {
        return;
      }
      await txn.put(CLEANUP_RECORD_KEY, {
        ...cleanup,
        ...updates,
        phase: next,
        generation: cleanup.generation + 1,
        attempts: 0,
        lastError: undefined,
      });
      if (continueAt !== undefined) await txn.setAlarm(continueAt);
    });
  }

  private async executeScheduledCleanupPage(): Promise<void> {
    const values = await this.ctx.storage.get<
      CleanupRecord | TerminalCleanupRecord | InflightClaim | QueuePayloadOrphanState | WorkflowRun
    >([
      CLEANUP_RECORD_KEY,
      TERMINAL_CLEANUP_KEY,
      'claim',
      QUEUE_RESERVATION_KEY,
      QUEUE_ORPHAN_KEY,
      'run',
    ]);
    const cleanup = values.get(CLEANUP_RECORD_KEY) as CleanupRecord | undefined;
    const terminalCleanup = values.get(TERMINAL_CLEANUP_KEY) as TerminalCleanupRecord | undefined;
    const claim = values.get('claim') as InflightClaim | undefined;
    const reservation = values.get(QUEUE_RESERVATION_KEY) as QueueMessageReservation | undefined;
    const queueOrphan = values.get(QUEUE_ORPHAN_KEY) as QueuePayloadOrphanState | undefined;

    if (queueOrphan) {
      const leased = await this.ctx.storage.transaction(async (txn) => {
        const current = await txn.get<QueuePayloadOrphanState>(QUEUE_ORPHAN_KEY);
        if (!current) return null;
        if (current.expiresAt > this.now()) {
          await txn.setAlarm(current.expiresAt);
          return null;
        }
        if (current.deleting) return current;
        const next: QueuePayloadOrphanState = {
          ...current,
          generation: current.generation + 1,
          deleting: true,
        };
        await txn.put(QUEUE_ORPHAN_KEY, next);
        return next;
      });
      if (!leased) return;
      const bucket = (this.env as WorkflowRunDOEnv)?.WORKFLOW_QUEUE_PAYLOADS;
      const runs = (this.env as WorkflowRunDOEnv)?.WORKFLOW_DB;
      if (!bucket || !runs) {
        throw new Error('world-celld queue orphan cleanup is missing required bindings');
      }
      await deleteQueuePayloadObjects(bucket, leased.key);
      const run = runs.get(runs.idFromName(leased.runId));
      await run.unregisterQueuePayload(leased.messageId);
      await this.ctx.storage.transaction(async (txn) => {
        const current = await txn.get<QueuePayloadOrphanState>(QUEUE_ORPHAN_KEY);
        if (
          current?.messageId !== leased.messageId ||
          current.generation !== leased.generation ||
          !current.deleting
        ) {
          return;
        }
        await txn.delete(QUEUE_ORPHAN_KEY);
        await txn.deleteAlarm();
      });
      return;
    }

    if (claim || reservation) {
      await this.ctx.storage.transaction(async (txn) => {
        const current = await txn.get<InflightClaim>(['claim', QUEUE_RESERVATION_KEY]);
        let nextClaim = current.get('claim');
        let nextReservation = current.get(QUEUE_RESERVATION_KEY);
        const now = this.now();
        if (nextClaim && nextClaim.expiresAt <= now) {
          await txn.delete('claim');
          nextClaim = undefined;
        }
        if (nextReservation && nextReservation.expiresAt <= now) {
          await txn.delete(QUEUE_RESERVATION_KEY);
          nextReservation = undefined;
        }
        const nextAlarm = Math.min(
          nextClaim?.expiresAt ?? Number.POSITIVE_INFINITY,
          nextReservation?.expiresAt ?? Number.POSITIVE_INFINITY,
        );
        if (Number.isFinite(nextAlarm)) await txn.setAlarm(nextAlarm);
        else await txn.deleteAlarm();
      });
      return;
    }

    // Once retention is due it is the lifecycle authority. Do not make an
    // expired run wait behind terminal hook/wait disposal; payload cleanup
    // removes that derivative state later in the same bounded state machine.
    if (cleanup && cleanup.phase !== 'tombstoned' && cleanup.dueAt.getTime() <= this.now()) {
      try {
        await this.executeCleanup(cleanup);
      } catch (error) {
        await this.recordCleanupFailure(error, cleanup);
      }
      return;
    }

    if (terminalCleanup) {
      try {
        await this.executeTerminalCleanup(terminalCleanup);
      } catch (error) {
        await this.recordTerminalCleanupFailure(error, terminalCleanup);
      }
      return;
    }

    if (!cleanup || cleanup.phase === 'tombstoned') {
      const refusal = await this.ctx.storage.get<StartHookRefusal>(START_HOOK_REFUSAL_KEY);
      if (refusal) await this.ctx.storage.setAlarm(refusal.expiresAt);
      else await this.ctx.storage.deleteAlarm();
      return;
    }
    try {
      await this.executeCleanup(cleanup);
    } catch (error) {
      await this.recordCleanupFailure(error, cleanup);
    }
  }

  private async executeCleanup(cleanup: CleanupRecord): Promise<void> {
    if (cleanup.phase === 'retained') {
      if (cleanup.dueAt.getTime() > this.now()) {
        await this.ctx.storage.setAlarm(cleanup.dueAt);
        return;
      }
      await this.setCleanupPhase(cleanup, 'index', {}, this.now() + 1);
      return;
    }

    if (cleanup.phase === 'index') {
      await this.deleteIndexPage(cleanup);
      return;
    }

    if (cleanup.phase === 'streams') {
      await this.deleteStreamPage(cleanup);
      return;
    }

    if (cleanup.phase === 'queues') {
      await this.deleteQueuePage(cleanup);
      return;
    }

    if (cleanup.phase === 'payload') {
      await this.deletePayloadBatch();
    }
  }

  private async executeTerminalCleanup(cleanup: TerminalCleanupRecord): Promise<void> {
    if (cleanup.phase === 'hooks' && (await this.completeSmallTerminalCleanup(cleanup))) return;
    if (cleanup.phase === 'hooks') {
      await this.deleteTerminalHookPage(cleanup);
    } else if (cleanup.phase === 'markers') {
      await this.deleteTerminalHookMarkerPage(cleanup);
    } else {
      await this.deleteTerminalWaitPage(cleanup);
    }
  }

  private isRetainedStartHook(hook: Hook): boolean {
    return (
      isStartHookId(hook.runId, hook.hookId) &&
      (hook.tokenRetentionUntil?.getTime() ?? 0) > this.now()
    );
  }

  private async preserveRetainedStartHook(hooks: Hook[]): Promise<void> {
    const hook = hooks.find((candidate) => this.isRetainedStartHook(candidate));
    if (!hook) return;
    const namespace = this.namespace<HookTokenShardStub>('WORKFLOW_HOOK_TOKENS');
    const target = namespace.get(namespace.idFromName(hookTokenShardName(hook.token)));
    await target.preserveRetainedStartHook(
      hook.token,
      { runId: hook.runId, hookId: hook.hookId },
      stringify(hook),
    );
  }

  /**
   * Most runs end with a handful of hooks and waits. When every terminal
   * phase fits in one page, release the hook indexes once and delete hooks,
   * markers, and waits in a single transaction instead of one alarm and one
   * transaction per phase. Returns false, having changed nothing locally, when
   * any phase needs paging; the paged phases then run as before.
   */
  private async completeSmallTerminalCleanup(cleanup: TerminalCleanupRecord): Promise<boolean> {
    const [hookEntries, markerEntries] = await Promise.all([
      this.ctx.storage.list<Hook>({ prefix: HOOK_KEY_PREFIX, limit: TERMINAL_HOOK_PAGE_SIZE + 1 }),
      this.ctx.storage.list<HookIndexReference>({
        prefix: HOOK_MARKER_PREFIX,
        limit: HOOK_MARKER_PAGE_SIZE + 1,
      }),
    ]);
    if (hookEntries.size > TERMINAL_HOOK_PAGE_SIZE || markerEntries.size > HOOK_MARKER_PAGE_SIZE) {
      return false;
    }
    const hooks = Array.from(hookEntries.values());
    await this.preserveRetainedStartHook(hooks);
    const references = new Map<string, HookIndexReference>();
    for (const reference of [
      ...hooks.map((hook) => ({ hookId: hook.hookId, token: hook.token })),
      ...markerEntries.values(),
    ]) {
      references.set(`${reference.hookId}\u0000${reference.token}`, reference);
    }
    if (references.size > 0) {
      await this.workflowIndex().releaseHookIndexes({
        runId: cleanup.runId,
        hooks: Array.from(references.values()),
        runEnded: true,
      });
    }

    return await this.ctx.storage.transaction(async (txn) => {
      const current = await txn.get<TerminalCleanupRecord>(TERMINAL_CLEANUP_KEY);
      if (
        !current ||
        current.phase !== cleanup.phase ||
        current.generation !== cleanup.generation
      ) {
        // Another pass owns the record now; there is nothing left to do here.
        return true;
      }
      const waits = await txn.list({ prefix: WAIT_KEY_PREFIX, limit: TERMINAL_WAIT_PAGE_SIZE + 1 });
      if (waits.size > TERMINAL_WAIT_PAGE_SIZE) return false;
      const keys = [
        ...hooks.flatMap((hook) => [
          `${HOOK_KEY_PREFIX}${hook.hookId}`,
          hookCreationIndexKey(hook),
        ]),
        ...markerEntries.keys(),
        ...waits.keys(),
      ];
      for (let offset = 0; offset < keys.length; offset += STORAGE_BATCH_SIZE) {
        await txn.delete(keys.slice(offset, offset + STORAGE_BATCH_SIZE));
      }
      await txn.delete(TERMINAL_CLEANUP_KEY);
      const retention = await txn.get<CleanupRecord>(CLEANUP_RECORD_KEY);
      if (retention && retention.phase !== 'tombstoned') {
        await txn.setAlarm(Math.max(this.now() + 1, retention.dueAt.getTime()));
      } else {
        await txn.deleteAlarm();
      }
      return true;
    });
  }

  private async deleteTerminalHookPage(cleanup: TerminalCleanupRecord): Promise<void> {
    const entries = await this.ctx.storage.list<Hook>({
      prefix: HOOK_KEY_PREFIX,
      limit: TERMINAL_HOOK_PAGE_SIZE + 1,
    });
    const page = Array.from(entries.values()).slice(0, TERMINAL_HOOK_PAGE_SIZE);
    await this.preserveRetainedStartHook(page);
    await this.workflowIndex().releaseHookIndexes({
      runId: cleanup.runId,
      hooks: page.map((hook) => ({ hookId: hook.hookId, token: hook.token })),
      runEnded: true,
    });

    await this.ctx.storage.transaction(async (txn) => {
      const current = await txn.get<TerminalCleanupRecord>(TERMINAL_CLEANUP_KEY);
      if (
        !current ||
        current.phase !== cleanup.phase ||
        current.generation !== cleanup.generation
      ) {
        return;
      }
      const keys = page.flatMap((hook) => [
        `${HOOK_KEY_PREFIX}${hook.hookId}`,
        hookCreationIndexKey(hook),
      ]);
      if (keys.length > 0) await txn.delete(keys);
      await txn.put<TerminalCleanupRecord>(TERMINAL_CLEANUP_KEY, {
        ...current,
        phase: entries.size <= TERMINAL_HOOK_PAGE_SIZE ? 'markers' : 'hooks',
        generation: current.generation + 1,
        attempts: 0,
        lastError: undefined,
      });
      await txn.setAlarm(this.now() + 1);
    });
  }

  private async deleteTerminalHookMarkerPage(cleanup: TerminalCleanupRecord): Promise<void> {
    const entries = await this.ctx.storage.list<HookIndexReference>({
      prefix: HOOK_MARKER_PREFIX,
      limit: HOOK_MARKER_PAGE_SIZE + 1,
    });
    const page = Array.from(entries).slice(0, HOOK_MARKER_PAGE_SIZE);
    await this.workflowIndex().releaseHookIndexes({
      runId: cleanup.runId,
      hooks: page.map(([, reference]) => reference),
      runEnded: true,
    });

    await this.ctx.storage.transaction(async (txn) => {
      const current = await txn.get<TerminalCleanupRecord>(TERMINAL_CLEANUP_KEY);
      if (
        !current ||
        current.phase !== cleanup.phase ||
        current.generation !== cleanup.generation
      ) {
        return;
      }
      const keys = page.map(([key]) => key);
      if (keys.length > 0) await txn.delete(keys);
      await txn.put<TerminalCleanupRecord>(TERMINAL_CLEANUP_KEY, {
        ...current,
        phase: entries.size <= HOOK_MARKER_PAGE_SIZE ? 'waits' : 'markers',
        generation: current.generation + 1,
        attempts: 0,
        lastError: undefined,
      });
      await txn.setAlarm(this.now() + 1);
    });
  }

  private async deleteTerminalWaitPage(cleanup: TerminalCleanupRecord): Promise<void> {
    await this.ctx.storage.transaction(async (txn) => {
      const current = await txn.get<TerminalCleanupRecord>(TERMINAL_CLEANUP_KEY);
      if (
        !current ||
        current.phase !== cleanup.phase ||
        current.generation !== cleanup.generation
      ) {
        return;
      }
      const entries = await txn.list({
        prefix: WAIT_KEY_PREFIX,
        limit: TERMINAL_WAIT_PAGE_SIZE + 1,
      });
      const keys = Array.from(entries.keys()).slice(0, TERMINAL_WAIT_PAGE_SIZE);
      if (keys.length > 0) await txn.delete(keys);

      if (entries.size > TERMINAL_WAIT_PAGE_SIZE) {
        await txn.put<TerminalCleanupRecord>(TERMINAL_CLEANUP_KEY, {
          ...current,
          generation: current.generation + 1,
          attempts: 0,
          lastError: undefined,
        });
        await txn.setAlarm(this.now() + 1);
        return;
      }

      await txn.delete(TERMINAL_CLEANUP_KEY);
      const retention = await txn.get<CleanupRecord>(CLEANUP_RECORD_KEY);
      if (retention && retention.phase !== 'tombstoned') {
        await txn.setAlarm(Math.max(this.now() + 1, retention.dueAt.getTime()));
      } else {
        await txn.deleteAlarm();
      }
    });
  }

  private async deleteIndexPage(cleanup: CleanupRecord): Promise<void> {
    const hookEntries = await this.ctx.storage.list<HookIndexReference>({
      prefix: HOOK_MARKER_PREFIX,
      limit: HOOK_MARKER_PAGE_SIZE + 1,
    });
    const hookMarkers = Array.from(hookEntries).slice(0, HOOK_MARKER_PAGE_SIZE);
    await this.workflowIndex().expireRun({
      runId: cleanup.runId,
      hooks: hookMarkers.map(([, value]) => value),
      expiredAt: cleanup.dueAt.getTime(),
    });
    const markerKeys = hookMarkers.map(([key]) => key);
    await this.ctx.storage.transaction(async (txn) => {
      const current = await txn.get<CleanupRecord>(CLEANUP_RECORD_KEY);
      if (current?.phase !== 'index' || current.generation !== cleanup.generation) return;
      if (markerKeys.length > 0) await txn.delete(markerKeys);
      if (hookEntries.size <= HOOK_MARKER_PAGE_SIZE) {
        await txn.put(CLEANUP_RECORD_KEY, {
          ...current,
          phase: 'streams',
          generation: current.generation + 1,
          attempts: 0,
          lastError: undefined,
        });
      } else {
        await txn.put(CLEANUP_RECORD_KEY, {
          ...current,
          generation: current.generation + 1,
          attempts: 0,
          lastError: undefined,
        });
      }
      await txn.setAlarm(this.now() + 1);
    });
  }

  private async deleteStreamPage(cleanup: CleanupRecord): Promise<void> {
    const streamsNamespace = this.namespace<StreamCleanupStub>('WORKFLOW_STREAMS');
    const registry = streamsNamespace.get(
      streamsNamespace.idFromName(`run-streams:${cleanup.runId}`),
    );
    const { streams } = await registry.expireRegistry(cleanup.runId, cleanup.dueAt.getTime(), {
      limit: STREAMS_PER_CLEANUP_PAGE,
    });
    const completed: string[] = [];
    let remainingChunks = STREAM_CHUNKS_PER_CLEANUP_PAGE;
    let remainingBytes = STREAM_BYTES_PER_CLEANUP_PAGE;
    for (const name of streams) {
      if (remainingChunks <= 0 || remainingBytes <= 0) break;
      const stream = streamsNamespace.get(streamsNamespace.idFromName(`stream:${name}`));
      const result = await stream.expireStream(cleanup.runId, cleanup.dueAt.getTime(), {
        limit: remainingChunks,
        byteLimit: remainingBytes,
      });
      remainingChunks -= result.chunks;
      remainingBytes -= result.bytes;
      if (result.done) completed.push(name);
    }
    const registryResult = await registry.finalizeRegistry(cleanup.runId, completed);
    await this.ctx.storage.transaction(async (txn) => {
      const current = await txn.get<CleanupRecord>(CLEANUP_RECORD_KEY);
      if (current?.phase !== 'streams' || current.generation !== cleanup.generation) return;
      await txn.put(CLEANUP_RECORD_KEY, {
        ...current,
        deletedStreams: registryResult.deleted,
        phase: registryResult.done ? 'queues' : 'streams',
        generation: current.generation + 1,
        attempts: 0,
        lastError: undefined,
      });
      await txn.setAlarm(this.now() + 1);
    });
  }

  private async deleteQueuePage(cleanup: CleanupRecord): Promise<void> {
    const entries = await this.ctx.storage.list<QueuePayloadRegistration>({
      prefix: QUEUE_PAYLOAD_REGISTRY_PREFIX,
      limit: QUEUE_PAYLOADS_PER_CLEANUP_PAGE + 1,
    });
    const page = Array.from(entries).slice(0, QUEUE_PAYLOADS_PER_CLEANUP_PAGE);
    const bucket = (this.env as WorkflowRunDOEnv)?.WORKFLOW_QUEUE_PAYLOADS;
    if (!bucket) {
      throw new Error('world-celld retention missing binding WORKFLOW_QUEUE_PAYLOADS');
    }
    if (page.length > 0) {
      await deleteQueuePayloadObjects(
        bucket,
        page.map(([, registration]) => registration.key),
      );
    }

    await this.ctx.storage.transaction(async (txn) => {
      const current = await txn.get<CleanupRecord>(CLEANUP_RECORD_KEY);
      if (current?.phase !== 'queues' || current.generation !== cleanup.generation) return;
      if (page.length > 0) await txn.delete(page.map(([key]) => key));
      await txn.put(CLEANUP_RECORD_KEY, {
        ...current,
        deletedQueuePayloads: current.deletedQueuePayloads + page.length,
        phase: entries.size <= QUEUE_PAYLOADS_PER_CLEANUP_PAGE ? 'payload' : 'queues',
        generation: current.generation + 1,
        attempts: 0,
        lastError: undefined,
      });
      await txn.setAlarm(this.now() + 1);
    });
  }

  private async deletePayloadBatch(): Promise<boolean> {
    return await this.ctx.storage.transaction(async (txn) => {
      const cleanup = await txn.get<CleanupRecord>(CLEANUP_RECORD_KEY);
      if (!cleanup || cleanup.phase !== 'payload') return true;
      const entries = await txn.list({ limit: PAYLOAD_DELETE_BATCH + 3, noCache: true });
      const keys = Array.from(entries.keys())
        .filter((key) => key !== CLEANUP_RECORD_KEY && key !== TOMBSTONE_KEY)
        .slice(0, PAYLOAD_DELETE_BATCH);
      const now = new Date(this.now());
      await txn.put(TOMBSTONE_KEY, cleanupTombstone(cleanup, now));
      if (keys.length > 0) await txn.delete(keys);

      if (keys.length > 0) {
        await txn.put(CLEANUP_RECORD_KEY, {
          ...cleanup,
          deletedPayloadKeys: cleanup.deletedPayloadKeys + keys.length,
          generation: cleanup.generation + 1,
          lastError: undefined,
        });
        await txn.setAlarm(this.now() + 1);
        return false;
      }

      const completed: CleanupRecord = {
        ...cleanup,
        phase: 'tombstoned',
        generation: cleanup.generation + 1,
        attempts: 0,
        lastError: undefined,
        tombstonedAt: now,
      };
      await txn.put(TOMBSTONE_KEY, cleanupTombstone(completed, now));
      await txn.delete(CLEANUP_RECORD_KEY);
      await txn.deleteAlarm();
      return true;
    });
  }

  private async recordCleanupFailure(error: unknown, expected: CleanupRecord): Promise<void> {
    await this.ctx.storage.transaction(async (txn) => {
      const cleanup = await txn.get<CleanupRecord>(CLEANUP_RECORD_KEY);
      if (
        !cleanup ||
        cleanup.phase !== expected.phase ||
        cleanup.generation !== expected.generation ||
        cleanup.phase === 'tombstoned'
      ) {
        return;
      }
      const attempts = cleanup.attempts + 1;
      const delay = Math.min(CLEANUP_RETRY_MAX_MS, 1000 * 2 ** Math.min(attempts - 1, 12));
      await txn.put(CLEANUP_RECORD_KEY, {
        ...cleanup,
        generation: cleanup.generation + 1,
        attempts,
        lastError: error instanceof Error ? error.message : String(error),
        lastAttemptAt: new Date(this.now()),
      });
      await txn.setAlarm(this.now() + delay);
    });
  }

  private async recordTerminalCleanupFailure(
    error: unknown,
    expected: TerminalCleanupRecord,
  ): Promise<void> {
    await this.ctx.storage.transaction(async (txn) => {
      const cleanup = await txn.get<TerminalCleanupRecord>(TERMINAL_CLEANUP_KEY);
      if (
        !cleanup ||
        cleanup.phase !== expected.phase ||
        cleanup.generation !== expected.generation
      ) {
        return;
      }
      const attempts = cleanup.attempts + 1;
      const delay = Math.min(CLEANUP_RETRY_MAX_MS, 1000 * 2 ** Math.min(attempts - 1, 12));
      await txn.put<TerminalCleanupRecord>(TERMINAL_CLEANUP_KEY, {
        ...cleanup,
        generation: cleanup.generation + 1,
        attempts,
        lastError: error instanceof Error ? error.message : String(error),
        lastAttemptAt: new Date(this.now()),
      });
      await txn.setAlarm(this.now() + delay);
    });
  }

  /**
   * Admit one orchestrator delivery of this spec 9 run at a time. Another
   * delivery of the holder's own message (a redelivery after its invocation
   * died) or any delivery once the lease lapsed takes the gate. A coalescible
   * message that finds it held is recorded on the holder, which runs its
   * handler again before it acknowledges; any other waits.
   *
   * Frequency only: the in-band fence keeps an overlap that the lease lets
   * through correct.
   */
  async acquireOrchestratorGate(params: {
    messageId: string;
    leaseMs: number;
    coalescible: boolean;
  }): Promise<{ status: 'acquired' | 'coalesced' | 'busy' }> {
    if (
      !isRecord(params) ||
      !isNonEmptyString(params.messageId) ||
      !isPositiveSafeInteger(params.leaseMs) ||
      typeof params.coalescible !== 'boolean'
    ) {
      throw new TypeError('world-celld orchestrator gate request is invalid');
    }
    return await this.ctx.storage.transaction(async (txn) => {
      const now = this.now();
      const gate = await txn.get<OrchestratorGate>(ORCHESTRATOR_GATE_KEY);
      if (!gate || gate.expiresAt <= now || gate.messageId === params.messageId) {
        await txn.put<OrchestratorGate>(ORCHESTRATOR_GATE_KEY, {
          messageId: params.messageId,
          expiresAt: now + params.leaseMs,
          coalesced: 0,
        });
        return { status: 'acquired' as const };
      }
      if (!params.coalescible) return { status: 'busy' as const };
      await txn.put<OrchestratorGate>(ORCHESTRATOR_GATE_KEY, {
        ...gate,
        coalesced: gate.coalesced + 1,
      });
      return { status: 'coalesced' as const };
    });
  }

  /**
   * End the holder's delivery. With `rerun` and wakes coalesced into it, the
   * gate stays held for one more run of the handler under a renewed lease;
   * otherwise it is released and `coalesced` says whether wakes were owed.
   */
  async releaseOrchestratorGate(params: {
    messageId: string;
    rerun: boolean;
    leaseMs?: number;
  }): Promise<{ rerun: boolean; coalesced: boolean }> {
    if (
      !isRecord(params) ||
      !isNonEmptyString(params.messageId) ||
      typeof params.rerun !== 'boolean' ||
      (params.rerun && !isPositiveSafeInteger(params.leaseMs))
    ) {
      throw new TypeError('world-celld orchestrator gate release is invalid');
    }
    return await this.ctx.storage.transaction(async (txn) => {
      const gate = await txn.get<OrchestratorGate>(ORCHESTRATOR_GATE_KEY);
      // Another delivery took the lapsed gate: it is not this one's to end.
      if (!gate || gate.messageId !== params.messageId) return { rerun: false, coalesced: false };
      if (params.rerun && gate.coalesced > 0) {
        await txn.put<OrchestratorGate>(ORCHESTRATOR_GATE_KEY, {
          messageId: params.messageId,
          expiresAt: this.now() + params.leaseMs!,
          coalesced: 0,
        });
        return { rerun: true, coalesced: true };
      }
      await txn.delete(ORCHESTRATOR_GATE_KEY);
      return { rerun: false, coalesced: gate.coalesced > 0 };
    });
  }

  /**
   * Read-only admission for a run-bearing Queue message whose body travels
   * inline in the broker envelope. It answers what payload registration does
   * for offloaded bodies, without writing anything.
   */
  async getQueueAdmission(): Promise<{ ok: true } | { ok: false; message: string }> {
    const { tombstone } = await this.retentionState(this.ctx.storage);
    return tombstone
      ? {
          ok: false,
          message: `Workflow run "${tombstone.runId}" expired at ${tombstone.expiredAt.toISOString()}`,
        }
      : { ok: true };
  }

  /**
   * Enqueue-side admission and idempotency reservation in one transaction,
   * for a run-scoped claim. Replaces a separate claim cell's reservation plus
   * the run expiry check.
   */
  async reserveRunQueueMessage(params: RunQueueReservationRequest): Promise<RunQueueReservation> {
    assertRunQueueReservationRequest(params);
    return (await this.reserveRunQueueMessagesInTransaction([params]))[0];
  }

  /**
   * {@link reserveRunQueueMessage} for several claims of this run in one
   * transaction (a batched Queue send), answered in request order. Each
   * reservation sees the ones before it, exactly as consecutive single calls
   * would.
   */
  async reserveRunQueueMessages(
    requests: RunQueueReservationRequest[],
  ): Promise<RunQueueReservation[]> {
    if (!Array.isArray(requests)) {
      throw new TypeError('world-celld run queue reservations must be an array');
    }
    for (const params of requests) assertRunQueueReservationRequest(params);
    return requests.length === 0 ? [] : await this.reserveRunQueueMessagesInTransaction(requests);
  }

  private async reserveRunQueueMessagesInTransaction(
    requests: RunQueueReservationRequest[],
  ): Promise<RunQueueReservation[]> {
    return await this.ctx.storage.transaction(async (txn) => {
      const keys = requests.map((params) => runQueueClaimKey(params.claimName));
      const values = await txn.get<RunTombstone | CleanupRecord | RunQueueClaimState | string>([
        TOMBSTONE_KEY,
        CLEANUP_RECORD_KEY,
        RUN_QUEUE_CLAIM_SCOPE_KEY,
        ...keys,
      ]);
      const tombstone = this.tombstoneFrom(values as Map<string, RunTombstone | CleanupRecord>);
      if (tombstone) {
        const message = `Workflow run "${tombstone.runId}" expired at ${tombstone.expiredAt.toISOString()}`;
        return requests.map(() => ({ ok: false as const, message }));
      }
      // A run created before run-scoped claims keeps its claims in claim cells.
      if (values.get(RUN_QUEUE_CLAIM_SCOPE_KEY) !== 'run') {
        return requests.map(() => ({ ok: true as const, scope: 'cell' as const }));
      }
      const results: RunQueueReservation[] = [];
      for (const [index, params] of requests.entries()) {
        const key = keys[index];
        const state = (values.get(key) as RunQueueClaimState | undefined) ?? {};
        const existing = state.reservation;
        if (
          existing &&
          existing.expiresAt > this.now() &&
          (existing.messageId !== params.messageId || params.publicationPending)
        ) {
          results.push({
            ok: true,
            scope: 'run',
            admitted: false,
            messageId: existing.messageId,
            ...(existing.publicationPending ? { publicationPending: true as const } : {}),
          });
          continue;
        }
        const next: RunQueueClaimState = {
          ...state,
          reservation: {
            messageId: params.messageId,
            expiresAt: Math.max(existing?.expiresAt ?? 0, params.expiresAt),
            ...(params.publicationPending ? { publicationPending: true as const } : {}),
          },
        };
        await txn.put<RunQueueClaimState>(key, next);
        // A later request for the same claim sees this reservation.
        values.set(key, next);
        results.push({ ok: true, scope: 'run', admitted: true, messageId: params.messageId });
      }
      return results;
    });
  }

  async confirmRunQueueMessagePublication(params: RunQueuePublicationConfirmation): Promise<void> {
    assertRunQueuePublicationConfirmation(params);
    await this.ctx.storage.transaction(async (txn) => {
      const key = runQueueClaimKey(params.claimName);
      await confirmRunQueuePublicationIn(txn, key, params, await txn.get<RunQueueClaimState>(key));
    });
  }

  /** {@link confirmRunQueueMessagePublication} for several claims in one transaction. */
  async confirmRunQueueMessagePublications(
    requests: RunQueuePublicationConfirmation[],
  ): Promise<void> {
    if (!Array.isArray(requests)) {
      throw new TypeError('world-celld run queue publication confirmations must be an array');
    }
    for (const params of requests) assertRunQueuePublicationConfirmation(params);
    if (requests.length === 0) return;
    await this.ctx.storage.transaction(async (txn) => {
      const keys = requests.map((params) => runQueueClaimKey(params.claimName));
      const states = await txn.get<RunQueueClaimState>(keys);
      for (const [index, params] of requests.entries()) {
        const next = await confirmRunQueuePublicationIn(
          txn,
          keys[index],
          params,
          states.get(keys[index]),
        );
        if (next) states.set(keys[index], next);
      }
    });
  }

  /** Delivery-side run expiry check and in-flight claim in one transaction. */
  async claimRunQueueMessage(params: {
    claimName: string;
    messageId: string;
    staleMs: number;
  }): Promise<{ expired: true } | { expired: false; claimed: boolean; retryAt?: number }> {
    if (
      !validRunQueueClaimName(params?.claimName) ||
      typeof params.messageId !== 'string' ||
      params.messageId.length === 0 ||
      !isPositiveSafeInteger(params.staleMs)
    ) {
      throw new TypeError('world-celld run queue claim is invalid');
    }
    return await this.ctx.storage.transaction(async (txn) => {
      const key = runQueueClaimKey(params.claimName);
      const values = await txn.get<RunTombstone | CleanupRecord | RunQueueClaimState>([
        TOMBSTONE_KEY,
        CLEANUP_RECORD_KEY,
        key,
      ]);
      if (this.tombstoneFrom(values as Map<string, RunTombstone | CleanupRecord>)) {
        return { expired: true };
      }
      let state = (values.get(key) as RunQueueClaimState | undefined) ?? {};
      const now = this.now();
      if (
        state.reservation?.publicationPending &&
        state.reservation.messageId === params.messageId
      ) {
        state = {
          ...state,
          reservation: {
            messageId: params.messageId,
            expiresAt: Math.max(state.reservation.expiresAt, now + QUEUE_RESERVATION_GRACE_MS),
          },
        };
        // A delivery from the broker also proves a previously interrupted
        // producer's publication, before any suspension can extend its lease.
        await txn.put<RunQueueClaimState>(key, state);
      }
      const existing = state.claim;
      if (existing && existing.expiresAt > now) {
        if (existing.messageId !== params.messageId) return { expired: false, claimed: false };
        if (existing.retryAt === undefined || existing.retryAt > now) {
          return {
            expired: false,
            claimed: false,
            retryAt: existing.retryAt ?? existing.expiresAt,
          };
        }
      }
      await txn.put<RunQueueClaimState>(key, {
        ...state,
        claim: { messageId: params.messageId, expiresAt: now + params.staleMs },
      });
      return { expired: false, claimed: true };
    });
  }

  async holdRunQueueMessage(params: {
    claimName: string;
    messageId: string;
    retryAt: number;
    expiresAt: number;
    reservationExpiresAt?: number;
  }): Promise<{ held: boolean }> {
    if (
      !validRunQueueClaimName(params?.claimName) ||
      typeof params.messageId !== 'string' ||
      params.messageId.length === 0 ||
      !isNonNegativeSafeInteger(params.retryAt) ||
      !isNonNegativeSafeInteger(params.expiresAt) ||
      (params.reservationExpiresAt !== undefined &&
        !isNonNegativeSafeInteger(params.reservationExpiresAt))
    ) {
      throw new TypeError('world-celld run queue claim hold is invalid');
    }
    return await this.ctx.storage.transaction(async (txn) => {
      const key = runQueueClaimKey(params.claimName);
      const state = (await txn.get<RunQueueClaimState>(key)) ?? {};
      const existing = state.claim;
      if (!existing || existing.messageId !== params.messageId) return { held: false };
      const next: RunQueueClaimState = {
        ...state,
        claim: {
          ...existing,
          retryAt: params.retryAt,
          expiresAt: Math.max(existing.expiresAt, params.expiresAt),
        },
      };
      if (
        state.reservation?.messageId === params.messageId &&
        params.reservationExpiresAt !== undefined &&
        params.reservationExpiresAt > state.reservation.expiresAt
      ) {
        next.reservation = { ...state.reservation, expiresAt: params.reservationExpiresAt };
      }
      await txn.put<RunQueueClaimState>(key, next);
      return { held: true };
    });
  }

  async releaseRunQueueMessage(params: { claimName: string; messageId: string }): Promise<void> {
    if (!validRunQueueClaimName(params?.claimName) || typeof params.messageId !== 'string') {
      throw new TypeError('world-celld run queue claim release is invalid');
    }
    await this.ctx.storage.transaction(async (txn) => {
      const key = runQueueClaimKey(params.claimName);
      const state = await txn.get<RunQueueClaimState>(key);
      if (state?.claim?.messageId !== params.messageId) return;
      const { claim: _released, ...rest } = state;
      if (rest.reservation) await txn.put<RunQueueClaimState>(key, rest);
      else await txn.delete(key);
    });
  }

  async completeRunQueueMessage(params: { claimName: string; messageId: string }): Promise<void> {
    if (!validRunQueueClaimName(params?.claimName) || typeof params.messageId !== 'string') {
      throw new TypeError('world-celld run queue completion is invalid');
    }
    await this.ctx.storage.transaction(async (txn) => {
      const key = runQueueClaimKey(params.claimName);
      const state = await txn.get<RunQueueClaimState>(key);
      if (!state) return;
      const next: RunQueueClaimState = {};
      if (state.reservation && state.reservation.messageId !== params.messageId) {
        next.reservation = state.reservation;
      }
      if (state.claim && state.claim.messageId !== params.messageId) next.claim = state.claim;
      if (next.reservation || next.claim) await txn.put<RunQueueClaimState>(key, next);
      else await txn.delete(key);
    });
  }

  /** Failed enqueue cleanup must preserve delivery already accepted by the broker. */
  async abandonRunQueueMessageReservation(params: {
    claimName: string;
    messageId: string;
  }): Promise<void> {
    if (
      !validRunQueueClaimName(params?.claimName) ||
      typeof params.messageId !== 'string' ||
      params.messageId.length === 0
    ) {
      throw new TypeError('world-celld run queue reservation abandonment is invalid');
    }
    await this.ctx.storage.transaction(async (txn) => {
      const key = runQueueClaimKey(params.claimName);
      const state = await txn.get<RunQueueClaimState>(key);
      if (state?.reservation?.messageId !== params.messageId) return;
      const { reservation: _abandoned, ...rest } = state;
      if (rest.claim) await txn.put<RunQueueClaimState>(key, rest);
      else await txn.delete(key);
    });
  }

  async registerQueuePayload(
    registration: QueuePayloadRegistration,
  ): Promise<{ ok: true } | { ok: false; message: string }> {
    assertQueuePayloadRegistration(registration);
    return (await this.registerQueuePayloadsInTransaction([registration]))[0];
  }

  /**
   * {@link registerQueuePayload} for several messages of this run in one
   * transaction (a batched Queue send), answered in request order.
   */
  async registerQueuePayloads(
    registrations: QueuePayloadRegistration[],
  ): Promise<Array<{ ok: true } | { ok: false; message: string }>> {
    if (!Array.isArray(registrations)) {
      throw new TypeError('world-celld queue payload registrations must be an array');
    }
    for (const registration of registrations) assertQueuePayloadRegistration(registration);
    return registrations.length === 0
      ? []
      : await this.registerQueuePayloadsInTransaction(registrations);
  }

  private async registerQueuePayloadsInTransaction(
    registrations: QueuePayloadRegistration[],
  ): Promise<Array<{ ok: true } | { ok: false; message: string }>> {
    return await this.ctx.storage.transaction(async (txn) => {
      const { tombstone } = await this.retentionState(txn);
      if (tombstone) {
        const message = `Workflow run "${tombstone.runId}" expired at ${tombstone.expiredAt.toISOString()}`;
        return registrations.map(() => ({ ok: false as const, message }));
      }
      for (const registration of registrations) {
        await txn.put(queuePayloadRegistryKey(registration.messageId), registration);
      }
      return registrations.map(() => ({ ok: true as const }));
    });
  }

  async finalizeQueuePayload(
    messageId: string,
  ): Promise<{ ok: true } | { ok: false; message: string }> {
    assertQueuePayloadMessageId(messageId);
    return await this.ctx.storage.transaction(async (txn) => {
      const { tombstone } = await this.retentionState(txn);
      if (tombstone) return queuePayloadExpired(tombstone);
      return queuePayloadFinalization(
        await txn.get<QueuePayloadRegistration>(queuePayloadRegistryKey(messageId)),
      );
    });
  }

  /** {@link finalizeQueuePayload} for several messages in one transaction, in request order. */
  async finalizeQueuePayloads(
    messageIds: string[],
  ): Promise<Array<{ ok: true } | { ok: false; message: string }>> {
    if (!Array.isArray(messageIds)) {
      throw new TypeError('world-celld queue payload messageIds must be an array');
    }
    for (const messageId of messageIds) assertQueuePayloadMessageId(messageId);
    if (messageIds.length === 0) return [];
    return await this.ctx.storage.transaction(async (txn) => {
      const { tombstone } = await this.retentionState(txn);
      if (tombstone) return messageIds.map(() => queuePayloadExpired(tombstone));
      const keys = messageIds.map(queuePayloadRegistryKey);
      const registrations = await txn.get<QueuePayloadRegistration>(keys);
      return keys.map((key) => queuePayloadFinalization(registrations.get(key)));
    });
  }

  async unregisterQueuePayload(messageId: string): Promise<void> {
    if (typeof messageId !== 'string' || messageId.length === 0) {
      throw new TypeError('world-celld queue payload messageId must be a non-empty string');
    }
    await this.ctx.storage.delete(queuePayloadRegistryKey(messageId));
  }

  async scheduleQueuePayloadOrphan(orphan: QueuePayloadOrphan): Promise<void> {
    if (
      !orphan ||
      typeof orphan.messageId !== 'string' ||
      orphan.messageId.length === 0 ||
      typeof orphan.runId !== 'string' ||
      orphan.runId.length === 0 ||
      typeof orphan.key !== 'string' ||
      orphan.key.length === 0 ||
      !isNonNegativeSafeInteger(orphan.expiresAt)
    ) {
      throw new TypeError('world-celld queue payload orphan is invalid');
    }
    await this.ctx.storage.transaction(async (txn) => {
      const existing = await txn.get<QueuePayloadOrphanState>(QUEUE_ORPHAN_KEY);
      if (existing && existing.messageId !== orphan.messageId) {
        throw new Error('world-celld queue payload orphan identity mismatch');
      }
      if (existing?.deleting) {
        throw new Error('world-celld queue payload orphan deletion is in progress');
      }
      const next: QueuePayloadOrphanState = {
        ...orphan,
        expiresAt: Math.max(existing?.expiresAt ?? 0, orphan.expiresAt),
        generation: (existing?.generation ?? 0) + 1,
        deleting: false,
      };
      await txn.put<QueuePayloadOrphanState>(QUEUE_ORPHAN_KEY, next);
      await txn.setAlarm(next.expiresAt);
    });
  }

  async cancelQueuePayloadOrphan(messageId: string): Promise<void> {
    if (typeof messageId !== 'string' || messageId.length === 0) {
      throw new TypeError('world-celld queue payload orphan messageId must be a non-empty string');
    }
    await this.ctx.storage.transaction(async (txn) => {
      const existing = await txn.get<QueuePayloadOrphanState>(QUEUE_ORPHAN_KEY);
      if (!existing || existing.messageId !== messageId) return;
      await txn.delete(QUEUE_ORPHAN_KEY);
      await txn.deleteAlarm();
    });
  }

  async reserveQueueMessage(params: {
    messageId: string;
    expiresAt: number;
    publicationPending?: boolean;
  }): Promise<{ admitted: boolean; messageId: string; publicationPending?: true }> {
    if (
      typeof params?.messageId !== 'string' ||
      params.messageId.length === 0 ||
      !isNonNegativeSafeInteger(params.expiresAt) ||
      (params.publicationPending !== undefined && typeof params.publicationPending !== 'boolean')
    ) {
      throw new TypeError('world-celld queue message reservation is invalid');
    }
    return await this.ctx.storage.transaction(async (txn) => {
      const values = await txn.get<QueueMessageReservation>([QUEUE_RESERVATION_KEY, 'claim']);
      const existing = values.get(QUEUE_RESERVATION_KEY);
      const claim = values.get('claim');
      const now = this.now();
      if (
        existing &&
        existing.expiresAt > now &&
        (existing.messageId !== params.messageId || params.publicationPending)
      ) {
        await txn.setAlarm(Math.min(existing.expiresAt, claim?.expiresAt ?? existing.expiresAt));
        return {
          admitted: false,
          messageId: existing.messageId,
          ...(existing.publicationPending ? { publicationPending: true as const } : {}),
        };
      }
      const reservation: QueueMessageReservation = {
        messageId: params.messageId,
        expiresAt: Math.max(existing?.expiresAt ?? 0, params.expiresAt),
        ...(params.publicationPending ? { publicationPending: true as const } : {}),
      };
      await txn.put(QUEUE_RESERVATION_KEY, reservation);
      await txn.setAlarm(
        Math.min(reservation.expiresAt, claim?.expiresAt ?? reservation.expiresAt),
      );
      return { admitted: true, messageId: params.messageId };
    });
  }

  async confirmQueueMessagePublication(params: {
    messageId: string;
    expiresAt: number;
  }): Promise<void> {
    if (
      typeof params?.messageId !== 'string' ||
      params.messageId.length === 0 ||
      !isNonNegativeSafeInteger(params.expiresAt)
    ) {
      throw new TypeError('world-celld queue publication confirmation is invalid');
    }
    await this.ctx.storage.transaction(async (txn) => {
      const values = await txn.get<QueueMessageReservation>([QUEUE_RESERVATION_KEY, 'claim']);
      const existing = values.get(QUEUE_RESERVATION_KEY);
      if (existing?.messageId !== params.messageId) return;
      const reservation: QueueMessageReservation = {
        messageId: params.messageId,
        expiresAt: Math.max(existing.expiresAt, params.expiresAt),
      };
      await txn.put(QUEUE_RESERVATION_KEY, reservation);
      await txn.setAlarm(
        Math.min(reservation.expiresAt, values.get('claim')?.expiresAt ?? reservation.expiresAt),
      );
    });
  }

  async completeQueueMessage(messageId: string): Promise<void> {
    if (typeof messageId !== 'string' || messageId.length === 0) {
      throw new TypeError('world-celld queue messageId must be a non-empty string');
    }
    await this.ctx.storage.transaction(async (txn) => {
      const values = await txn.get<InflightClaim>([QUEUE_RESERVATION_KEY, 'claim']);
      let reservation = values.get(QUEUE_RESERVATION_KEY);
      let claim = values.get('claim');
      if (reservation?.messageId === messageId) {
        await txn.delete(QUEUE_RESERVATION_KEY);
        reservation = undefined;
      }
      if (claim?.messageId === messageId) {
        await txn.delete('claim');
        claim = undefined;
      }
      const nextAlarm = Math.min(
        reservation?.expiresAt ?? Number.POSITIVE_INFINITY,
        claim?.expiresAt ?? Number.POSITIVE_INFINITY,
      );
      if (Number.isFinite(nextAlarm)) await txn.setAlarm(nextAlarm);
      else await txn.deleteAlarm();
    });
  }

  /** Abandon the enqueue reservation without releasing an active delivery claim. */
  async abandonQueueMessageReservation(messageId: string): Promise<void> {
    if (typeof messageId !== 'string' || messageId.length === 0) {
      throw new TypeError('world-celld queue reservation messageId must be a non-empty string');
    }
    await this.ctx.storage.transaction(async (txn) => {
      const values = await txn.get<InflightClaim>([QUEUE_RESERVATION_KEY, 'claim']);
      const reservation = values.get(QUEUE_RESERVATION_KEY);
      if (reservation?.messageId !== messageId) return;
      await txn.delete(QUEUE_RESERVATION_KEY);
      const claim = values.get('claim');
      if (claim) await txn.setAlarm(claim.expiresAt);
      else await txn.deleteAlarm();
    });
  }

  async claimInflight(params: {
    messageId: string;
    staleMs: number;
  }): Promise<{ claimed: boolean; retryAt?: number }> {
    if (
      typeof params?.messageId !== 'string' ||
      params.messageId.length === 0 ||
      !isPositiveSafeInteger(params.staleMs)
    ) {
      throw new TypeError('world-celld queue claim is invalid');
    }
    return await this.ctx.storage.transaction(async (txn) => {
      const values = await txn.get<QueueMessageReservation>(['claim', QUEUE_RESERVATION_KEY]);
      const existing = values.get('claim');
      let reservation = values.get(QUEUE_RESERVATION_KEY);
      const now = this.now();
      if (reservation?.publicationPending && reservation.messageId === params.messageId) {
        reservation = {
          messageId: params.messageId,
          expiresAt: Math.max(reservation.expiresAt, now + QUEUE_RESERVATION_GRACE_MS),
        };
        await txn.put<QueueMessageReservation>(QUEUE_RESERVATION_KEY, reservation);
      }
      if (existing && existing.expiresAt > now) {
        if (existing.messageId !== params.messageId) return { claimed: false };
        if (existing.retryAt === undefined || existing.retryAt > now) {
          return { claimed: false, retryAt: existing.retryAt ?? existing.expiresAt };
        }
      }
      const expiresAt = now + params.staleMs;
      await txn.put<InflightClaim>('claim', { messageId: params.messageId, expiresAt });
      await txn.setAlarm(Math.min(expiresAt, reservation?.expiresAt ?? expiresAt));
      return { claimed: true };
    });
  }

  async holdInflight(params: {
    messageId: string;
    retryAt: number;
    expiresAt: number;
    reservationExpiresAt?: number;
  }): Promise<{ held: boolean }> {
    if (
      typeof params?.messageId !== 'string' ||
      params.messageId.length === 0 ||
      !isNonNegativeSafeInteger(params.retryAt) ||
      !isNonNegativeSafeInteger(params.expiresAt) ||
      (params.reservationExpiresAt !== undefined &&
        !isNonNegativeSafeInteger(params.reservationExpiresAt))
    ) {
      throw new TypeError('world-celld queue claim hold is invalid');
    }
    return await this.ctx.storage.transaction(async (txn) => {
      const values = await txn.get<InflightClaim>(['claim', QUEUE_RESERVATION_KEY]);
      const existing = values.get('claim');
      let reservation = values.get(QUEUE_RESERVATION_KEY);
      if (!existing || existing.messageId !== params.messageId) return { held: false };
      const expiresAt = Math.max(existing.expiresAt, params.expiresAt);
      await txn.put<InflightClaim>('claim', { ...existing, retryAt: params.retryAt, expiresAt });
      if (
        reservation?.messageId === params.messageId &&
        params.reservationExpiresAt !== undefined &&
        params.reservationExpiresAt > reservation.expiresAt
      ) {
        reservation = { ...reservation, expiresAt: params.reservationExpiresAt };
        await txn.put(QUEUE_RESERVATION_KEY, reservation);
      }
      await txn.setAlarm(Math.min(expiresAt, reservation?.expiresAt ?? expiresAt));
      return { held: true };
    });
  }

  async releaseInflight(messageId?: string): Promise<void> {
    await this.ctx.storage.transaction(async (txn) => {
      const values = await txn.get<InflightClaim>(['claim', QUEUE_RESERVATION_KEY]);
      const existing = values.get('claim');
      const reservation = values.get(QUEUE_RESERVATION_KEY);
      if (!existing || (messageId !== undefined && existing.messageId !== messageId)) return;
      await txn.delete('claim');
      if (reservation) await txn.setAlarm(reservation.expiresAt);
      else await txn.deleteAlarm();
    });
  }
}
