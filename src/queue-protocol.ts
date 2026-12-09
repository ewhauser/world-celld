import { singleOrchestratorRunIdOf } from '@workflow/world';
import { isNonNegativeSafeInteger, isRecord } from './validation.js';
import { MAX_QUEUE_SCHEDULE_TIMESTAMP_MS } from './lifecycle.js';

export { QUEUE_CLAIM_STALE_MS } from './lifecycle.js';

/** celld v0.6.0 follows this native Queue producer-delay ceiling. */
export const NATIVE_QUEUE_MAX_DELAY_SECONDS = 86_400;
export const NATIVE_QUEUE_MAX_MESSAGE_BYTES = 128_000;
export const MAX_QUEUE_SUSPENSIONS = 256;
/**
 * The primary worker's refusal of a Queue consumer's delivery credential.
 * The consumer matches it to fall back to its next credential, so both
 * workers must agree on it.
 */
export const UNAUTHORIZED_QUEUE_DELIVERY = 'Unauthorized Queue delivery';
/**
 * Spec 9 handoffs and holds behind a run's orchestrator per message. Neither
 * is an attempt, so they get their own, much larger budget (world-local's).
 */
export const MAX_QUEUE_HANDOFFS = 10_000;
/** Unconfirmed producer reservations must become recoverable after an interrupted send. */
export const QUEUE_PUBLICATION_LEASE_MS = 5 * 60 * 1000;
export const QUEUE_RESERVATION_GRACE_MS = 5 * 24 * 60 * 60 * 1000;
export const QUEUE_PAYLOAD_REGISTRY_PREFIX = 'queue-payload:';
/** Largest run-bearing body that may travel inline in the broker envelope. */
export const MAX_INLINE_RUN_BODY_BYTES = 8 * 1024;
/**
 * Header the Queue consumer (the worker's `WORKFLOW_CALLBACK_SECRET` var) and
 * the in-process test pump attach to every flow-route delivery, and that the
 * app's queue handler checks when it has a callback secret.
 */
export const CALLBACK_SECRET_HEADER = 'x-workflow-callback-secret';
/** Workflow payload fields that carry user data, which run retention must be able to delete. */
const USER_DATA_FIELDS = ['runInput', 'hookInput', 'stepInput'] as const;

/**
 * A run-bearing body may stay inline when it is small and carries no user
 * data: then it holds only IDs, trace context, and metadata, and nothing in it
 * needs run retention to delete it from object storage.
 */
export function isInlineRunBody(body: string): boolean {
  if (body.length > MAX_INLINE_RUN_BODY_BYTES) return false;
  if (new TextEncoder().encode(body).byteLength > MAX_INLINE_RUN_BODY_BYTES) return false;
  let parsed: unknown;
  try {
    parsed = JSON.parse(body);
  } catch {
    return false;
  }
  return isRecord(parsed) && USER_DATA_FIELDS.every((field) => parsed[field] === undefined);
}

export interface QueuePayloadRegistration {
  messageId: string;
  key: string;
  /** Delete an orphaned resilient-start payload after this deadline. */
  orphanExpiresAt: number;
}

export interface QueuePayloadOrphan {
  messageId: string;
  runId: string;
  key: string;
  expiresAt: number;
}

/**
 * Small broker message carried by celld's native Queue.
 *
 * Run-bearing payload bytes live in object storage so the broker's 128 kB limit does not
 * narrow the Workflow World contract and run retention can delete those bytes
 * without waiting for the Queue's fixed four-day retention window.
 */
export interface NativeQueueEnvelope {
  version: 1;
  messageId: string;
  queueName: string;
  targetBaseUrl: string;
  runId?: string;
  idempotencyKey?: string;
  payloadKey?: string;
  /**
   * Inline body. Health checks always travel inline; a run-bearing body may
   * travel inline when it is small and carries no user data, in which case
   * delivery checks the run's expiry instead of reading a payload object.
   */
  body?: string;
  /** Absolute workflow redelivery deadline; long waits are chained by the consumer. */
  notBefore?: number;
  /**
   * Where the idempotency claim lives. Absent: the claim cell named by queue
   * and key. `run`: an entry in the run's own cell (requires `runId`).
   */
  claimScope?: 'run';
  /**
   * Set by the producer on an orchestrator message of a spec 9 run (it has
   * the payload in hand, so delivery need not parse the body): `coalesce` for
   * a wake its run's running delivery may absorb, `wait` for one that must
   * wait its turn. Requires `runId`.
   */
  orchestratorGate?: OrchestratorGateMode;
  /** Failed deliveries carried across suspension re-publishes. */
  deliveryFailures?: number;
  suspensionCount?: number;
  /** Spec 9 handoffs and holds before delivery, counted apart from suspensions. */
  handoffCount?: number;
  /**
   * Handler deliveries of this message before this broker message: its
   * `meta.deliveryCount` is this plus the broker's attempts. Absent on
   * envelopes from before it, which count `deliveryFailures` plus
   * `suspensionCount` instead.
   */
  deliveryCount?: number;
}

export type OrchestratorGateMode = 'coalesce' | 'wait';

/**
 * Whether an orchestrator message may be coalesced into a running delivery
 * of its run: what it was sent for is already in the run's log, so a re-run
 * that reads the log covers it. A start carries the run's input for a
 * `run_created` that may not have committed, a legacy resume carries its
 * payload, `run.wakeUp()` names waits the log does not hold, a recovery asks
 * for a re-send pass, and an invocation expects its own response: each of
 * those waits for the gate instead.
 */
export function isCoalescibleOrchestratorMessage(payload: unknown): boolean {
  if (payload === null || typeof payload !== 'object') return false;
  const message = payload as Record<string, unknown>;
  return (
    message.runInput === undefined &&
    message.hookInput === undefined &&
    message.completeWaits === undefined &&
    message.recovery !== true &&
    message.invoke !== true
  );
}

/**
 * How delivery gates a message: `undefined` unless it is an orchestrator
 * message of a spec 9 run (`singleOrchestratorRunIdOf`) for `runId`.
 */
export function orchestratorGateMode(
  payload: unknown,
  runId: string | undefined,
): OrchestratorGateMode | undefined {
  if (runId === undefined || singleOrchestratorRunIdOf(payload) !== runId) return undefined;
  return isCoalescibleOrchestratorMessage(payload) ? 'coalesce' : 'wait';
}

/** Deliveries of `envelope` before the broker message carrying it. */
export function priorDeliveries(envelope: NativeQueueEnvelope): number {
  return (
    envelope.deliveryCount ?? (envelope.deliveryFailures ?? 0) + (envelope.suspensionCount ?? 0)
  );
}

/** Every delivery of a message, handoffs and redeliveries included (1 on the first). */
export const DELIVERY_COUNT_HEADER = 'x-vqs-delivery-count';
/** When the invocation running this delivery began (epoch ms), shared by its re-runs. */
export const INVOCATION_STARTED_AT_HEADER = 'x-vqs-invocation-started-at';

/**
 * A handler's `{ timeoutSeconds }` result as the 503 body reports it.
 * `singleOrchestrator` marks a message of a spec 9 run, whose result is
 * read differently (see {@link redeliveredEnvelope}).
 */
export interface QueueSuspension {
  timeoutSeconds: number;
  singleOrchestrator?: true;
}

export function parseQueueSuspension(value: unknown): QueueSuspension | null {
  if (value === null || typeof value !== 'object') return null;
  const { timeoutSeconds, singleOrchestrator } = value as Record<string, unknown>;
  if (typeof timeoutSeconds !== 'number') return null;
  return singleOrchestrator === true ? { timeoutSeconds, singleOrchestrator } : { timeoutSeconds };
}

/**
 * Whether the redelivery a suspension asks for counts toward `attempt`, the
 * runtime's delivery cap. On a spec 9 run `{ timeoutSeconds: 0 }` is a
 * handoff, which never counts, and any other delay does (a fence refusal's
 * redelivery must reach the cap). Earlier runs keep this World's original
 * rule: a suspension is not a failed attempt.
 */
export function suspensionCountsAsAttempt(suspension: QueueSuspension): boolean {
  return suspension.singleOrchestrator === true && suspension.timeoutSeconds > 0;
}

/**
 * Enqueue-side answer from a run cell. `cell`: the run predates run-scoped
 * claims, so its idempotency claims stay in claim cells. `run`: the
 * reservation was made in the run's own cell.
 */
export type RunQueueReservation =
  | { ok: false; message: string }
  | { ok: true; scope: 'cell' }
  | { ok: true; scope: 'run'; admitted: boolean; messageId: string; publicationPending?: true };

/**
 * Most messages one `/v1/queue/send-batch` request carries. Core sends a
 * fan-out's step messages 16 at a time; world-vercel's ceiling is 100.
 */
export const MAX_QUEUE_BATCH_MESSAGES = 100;

/** One message of a `/v1/queue/send-batch` request. */
export interface NativeQueueBatchEntry {
  envelope: NativeQueueEnvelope;
  options?: NativeQueueSendOptions;
}

/**
 * Outcome of one message of a batched send, in request order: what the
 * single `/v1/queue/send` route answers for it, as a value. `status` is the
 * HTTP status the single route would have returned.
 */
export type NativeQueueBatchSendResult =
  | { messageId: string }
  | { error: { status: number; name: string; message: string } };

export interface NativeQueueSendOptions {
  delaySeconds?: number;
}

export interface NativeQueueSendResult {
  messageId: string;
}

export function queuePayloadRegistryKey(messageId: string): string {
  return `${QUEUE_PAYLOAD_REGISTRY_PREFIX}${messageId}`;
}

export function queuePayloadObjectKey(runId: string, messageId: string): string {
  return `workflow-queue/${encodeURIComponent(runId)}/${encodeURIComponent(messageId)}`;
}

export function queueClaimName(queueName: string, idempotencyKey: string): string {
  return `claim:${queueName.length}:${queueName}:${idempotencyKey}`;
}

export function queueOrphanName(messageId: string): string {
  return `queue-orphan:${messageId}`;
}

export function nativeQueueDelaySeconds(notBefore: number | undefined, now: number): number {
  if (notBefore === undefined || notBefore <= now) return 0;
  return Math.min(NATIVE_QUEUE_MAX_DELAY_SECONDS, Math.ceil((notBefore - now) / 1000));
}

export function validateNativeQueueEnvelope(value: unknown): NativeQueueEnvelope {
  if (!isRecord(value)) throw new TypeError('world-celld native queue envelope must be an object');
  if (value.version !== 1)
    throw new TypeError('world-celld native queue envelope version must be 1');
  for (const field of ['messageId', 'queueName', 'targetBaseUrl'] as const) {
    if (typeof value[field] !== 'string' || value[field].length === 0) {
      throw new TypeError(`world-celld native queue envelope ${field} must be a non-empty string`);
    }
  }
  for (const field of ['runId', 'idempotencyKey', 'payloadKey', 'body'] as const) {
    if (value[field] !== undefined && typeof value[field] !== 'string') {
      throw new TypeError(`world-celld native queue envelope ${field} must be a string`);
    }
  }
  if (
    value.orchestratorGate !== undefined &&
    ((value.orchestratorGate !== 'coalesce' && value.orchestratorGate !== 'wait') ||
      value.runId === undefined)
  ) {
    throw new TypeError(
      "world-celld native queue envelope orchestratorGate must be 'coalesce' or 'wait' with a runId",
    );
  }
  if (value.claimScope !== undefined && (value.claimScope !== 'run' || value.runId === undefined)) {
    throw new TypeError("world-celld native queue envelope claimScope must be 'run' with a runId");
  }
  if ((value.payloadKey === undefined) === (value.body === undefined)) {
    throw new TypeError(
      'world-celld native queue envelope must contain exactly one payload source',
    );
  }
  for (const field of [
    'notBefore',
    'deliveryFailures',
    'suspensionCount',
    'handoffCount',
    'deliveryCount',
  ] as const) {
    if (value[field] !== undefined && !isNonNegativeSafeInteger(value[field])) {
      throw new TypeError(
        `world-celld native queue envelope ${field} must be a non-negative safe integer`,
      );
    }
  }
  if (
    value.notBefore !== undefined &&
    (value.notBefore as number) > MAX_QUEUE_SCHEDULE_TIMESTAMP_MS
  ) {
    throw new TypeError(
      `world-celld native queue envelope notBefore must not exceed ${MAX_QUEUE_SCHEDULE_TIMESTAMP_MS}`,
    );
  }
  return value as unknown as NativeQueueEnvelope;
}

export function validateNativeQueueSendOptions(value: unknown): NativeQueueSendOptions {
  if (value === undefined) return {};
  if (!isRecord(value)) throw new TypeError('world-celld native queue options must be an object');
  const delaySeconds = value.delaySeconds;
  if (
    delaySeconds !== undefined &&
    (!Number.isSafeInteger(delaySeconds) ||
      (delaySeconds as number) < 0 ||
      (delaySeconds as number) > NATIVE_QUEUE_MAX_DELAY_SECONDS)
  ) {
    throw new TypeError(
      `world-celld native queue delaySeconds must be an integer between 0 and ${NATIVE_QUEUE_MAX_DELAY_SECONDS}`,
    );
  }
  return delaySeconds === undefined ? {} : { delaySeconds: delaySeconds as number };
}
