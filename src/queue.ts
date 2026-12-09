/**
 * Queue implementation for the celld world.
 *
 * Vendored from vinnymac/worlds packages/world-cloudflare/src/queue.ts
 * (Apache-2.0, see NOTICE), modified for celld:
 *
 * - Production publishes a small pointer through celld v0.6.0 native Queues.
 *   The deployed Queue consumer forwards deliveries to the same HTTP handler
 *   used by the in-process test pump.
 * - Run-bearing message bodies live in the fleet object store. This preserves
 *   the World's larger payload contract and lets run retention delete payload
 *   bytes independently of the broker's fixed retention window.
 * - `createQueueHandler` has ONE dialect — the x-vqs wire format the test
 *   pump has always used — extended so permanent errors surface as their
 *   HTTP statuses. Native Queue deliveries and the in-process test pump hit the
 *   exact same handler path.
 */
import { WorkflowWorldError } from '@workflow/errors';
import {
  isSingleOrchestratorMessage,
  MessageId,
  parseQueueName,
  QueuePayloadSchema,
  type Queue,
  type QueueBatchResult,
  type QueueOptions,
  type QueuePayload,
  type ValidQueueName,
} from '@workflow/world';
import { parse, stringify } from './vendor/shared/index.js';
import { monotonicFactory } from 'ulid';
import { debug } from './util.js';
import { timingSafeEqual } from './timing-safe.js';
import {
  bearerToken,
  type CallbackOidcConfig,
  type CallbackTokenVerifier,
  createCallbackTokenVerifier,
  validateCallbackOidcConfig,
} from './callback-oidc.js';
import {
  CALLBACK_SECRET_HEADER,
  DELIVERY_COUNT_HEADER,
  INVOCATION_STARTED_AT_HEADER,
  nativeQueueDelaySeconds,
  orchestratorGateMode,
  parseQueueSuspension,
  queueClaimName,
  type QueueSuspension,
  suspensionCountsAsAttempt,
  MAX_QUEUE_BATCH_MESSAGES,
  type NativeQueueBatchEntry,
  type NativeQueueBatchSendResult,
  type NativeQueueEnvelope,
  type NativeQueueSendOptions,
  type NativeQueueSendResult,
} from './queue-protocol.js';
import {
  MAX_QUEUE_DELIVERY_TIMEOUT_MS,
  MAX_QUEUE_DERIVED_DEADLINE_HEADROOM_MS,
} from './lifecycle.js';
import {
  boundedIntegerOption,
  checkedQueueTimestampAdd,
  queueDelayDeadline,
  strictIntegerSetting,
} from './validation.js';
import {
  configuredDeploymentUrl,
  type DeploymentUrls,
  validateDeploymentUrls,
} from './deployment-routing.js';

const MAX_TIMER_DELAY_MS = 0x7fffffff;
const MAX_CACHED_RUN_DEPLOYMENTS = 4096;
const MAX_TEST_PUMP_BACKOFF_MS = 60_000;

function delay(milliseconds: number): Promise<void> {
  return new Promise((resolve) => setTimeout(resolve, milliseconds));
}

async function delayFor(milliseconds: number): Promise<void> {
  let remaining = milliseconds;
  while (remaining > MAX_TIMER_DELAY_MS) {
    await delay(MAX_TIMER_DELAY_MS);
    remaining -= MAX_TIMER_DELAY_MS;
  }
  await delay(remaining);
}

/**
 * HTTP status codes that indicate permanent (non-retryable) failures.
 * Deliveries with these statuses are dropped immediately instead of retried.
 *
 * - 404: Resource not found (e.g., run was deleted)
 * - 409: Conflict (e.g., duplicate event that can't be replayed)
 * - 410: Gone (e.g., run was already terminal)
 * - 422: Unprocessable entity (e.g., invalid payload structure)
 */
export const PERMANENT_ERROR_STATUSES = new Set([404, 409, 410, 422]);

function isPermanentError(err: unknown): err is WorkflowWorldError {
  if (err instanceof WorkflowWorldError && err.status !== undefined) {
    return PERMANENT_ERROR_STATUSES.has(err.status);
  }
  return false;
}

/** Caps at 60 seconds. */
export function computeBackoff(attempt: number): number {
  return Math.min(60, 2 ** attempt);
}

function redeliveredEnvelope(envelope: PumpEnvelope, suspension: QueueSuspension): PumpEnvelope {
  return {
    ...envelope,
    attempt: envelope.attempt + (suspensionCountsAsAttempt(suspension) ? 1 : 0),
    deliveryCount: envelope.deliveryCount + 1,
  };
}

type Pathname = 'flow';

const QUEUE_PATHNAME: Pathname = 'flow';

function isTestMode(): boolean {
  // Explicit override: force the production native-Queue path even under a test
  // runner (used by the conformance suite to exercise the live native queue —
  // the world-testing server inherits VITEST from the vitest parent).
  if (process.env.CELLD_QUEUE_MODE === 'native') return false;
  return process.env.VITEST === 'true' || process.env.NODE_ENV === 'test';
}

export interface CelldQueueProducer {
  send(
    envelope: NativeQueueEnvelope,
    options?: NativeQueueSendOptions,
  ): Promise<NativeQueueSendResult>;
  /**
   * Publishes up to `MAX_QUEUE_BATCH_MESSAGES` envelopes in one request and
   * answers one outcome per envelope, in order. Optional: without it,
   * `queueBatch` sends each message on its own.
   */
  sendBatch?(entries: NativeQueueBatchEntry[]): Promise<NativeQueueBatchSendResult[]>;
}

export interface CelldQueueConfig {
  env: {
    WORKFLOW_QUEUE: CelldQueueProducer;
  };
  deploymentId: string;
  /**
   * Base URL the app's workflow endpoints are mounted on. The native Queue
   * consumer delivers to `${baseUrl}/.well-known/workflow/v1/flow`; the test
   * pump uses the same value.
   * Default: process.env.WORKFLOW_BASE_URL || `http://localhost:${process.env.PORT ?? 3000}`
   */
  baseUrl?: string;
  deploymentUrls?: DeploymentUrls;
  /**
   * The deployment a stored run is pinned to, or `undefined` when there is no
   * such run. Routes a run's message that carries no deployment hint (spec 9
   * wakes carry only the run ID) when `deploymentUrls` is set.
   */
  resolveRunDeploymentId?: (runId: string) => Promise<string | undefined>;
  /** Per-job HTTP request timeout (ms) for the test pump. Default/max: 300_000 */
  httpTimeoutMs?: number;
  /** Maximum retry attempts in the test pump before dropping a job. Default: 5 */
  maxAttempts?: number;
  /** Base backoff delay (ms) for test pump retries. Default: 1000; maximum: 60_000 */
  backoffDelayMs?: number;
  /**
   * Shared secret the fleet sends as `x-workflow-callback-secret` (the
   * worker's WORKFLOW_CALLBACK_SECRET var). When set, `createQueueHandler`
   * refuses deliveries that do not carry it with a 401, the test pump sends
   * it, and the queue declares `queueAuthMode: 'skip'` because the handler
   * authenticates deliveries itself. Unset leaves the flow route
   * unauthenticated and `queueAuthMode` undeclared. An empty string is unset.
   */
  callbackSecret?: string;
  /**
   * Workload identity for deliveries: the fleet presents an OIDC token
   * (`Authorization: Bearer`, from the worker's WORKFLOW_CALLBACK_TOKEN_URL)
   * that `createQueueHandler` verifies against this issuer, audience, and
   * subject allow-list. With `callbackSecret` also set, either one is
   * accepted. Either one makes the queue declare `queueAuthMode: 'skip'`.
   */
  callbackOidc?: CallbackOidcConfig;
  /** Overrides the token verifier built from `callbackOidc` (tests). */
  callbackTokenVerifier?: CallbackTokenVerifier;
}

interface PumpEnvelope {
  messageId: string;
  queueName: ValidQueueName;
  /** Deliveries that count toward the runtime's delivery cap. */
  attempt: number;
  /** Every delivery of this message, handoffs included (1 on the first). */
  deliveryCount: number;
  message: QueuePayload;
  idempotencyKey?: string;
  targetBaseUrl: string;
}

function resolveBaseUrl(config: CelldQueueConfig): string {
  if (config.baseUrl) return config.baseUrl;
  if (process.env.WORKFLOW_BASE_URL) return process.env.WORKFLOW_BASE_URL;
  const port = process.env.PORT ?? '3000';
  return `http://localhost:${port}`;
}

/**
 * In-process test pump. Holds an in-memory FIFO and HTTP-dispatches envelopes
 * to the user's server at `${baseUrl}/.well-known/workflow/v1/flow`.
 *
 * Mirrors world-local's idempotency semantics: messages are deduplicated on
 * `idempotencyKey` while a message with the same key is in flight, and the
 * key is released only when the message is fully handled (success or drop).
 *
 * Modified vs upstream: permanent-error statuses (404/409/410/422) from the
 * handler drop the message immediately instead of burning retry budget —
 * matching the native Queue consumer's production semantics.
 */
function createTestPump(config: CelldQueueConfig) {
  const httpTimeoutMs = boundedIntegerOption(
    'world-celld test pump httpTimeoutMs',
    config.httpTimeoutMs,
    300_000,
    1,
    MAX_QUEUE_DELIVERY_TIMEOUT_MS,
  );
  const maxAttempts = boundedIntegerOption(
    'world-celld test pump maxAttempts',
    config.maxAttempts,
    5,
    1,
  );
  const baseBackoffMs = boundedIntegerOption(
    'world-celld test pump backoffDelayMs',
    config.backoffDelayMs,
    1000,
    0,
    MAX_TEST_PUMP_BACKOFF_MS,
  );

  const queues: Record<Pathname, PumpEnvelope[]> = { flow: [] };
  const wakers: Record<Pathname, Array<() => void>> = { flow: [] };
  /** Inflight messageIds by idempotencyKey (world-local queue.js semantics). */
  const inflightMessages = new Map<string, MessageId>();
  let running = false;

  function release(envelope: PumpEnvelope) {
    if (envelope.idempotencyKey) {
      inflightMessages.delete(queueClaimName(envelope.queueName, envelope.idempotencyKey));
    }
  }

  function enqueue(pathname: Pathname, envelope: PumpEnvelope) {
    queues[pathname].push(envelope);
    wakers[pathname].shift()?.();
  }

  async function take(pathname: Pathname): Promise<PumpEnvelope | null> {
    const existing = queues[pathname].shift();
    if (existing) return existing;
    return new Promise((resolve) => {
      wakers[pathname].push(() => resolve(queues[pathname].shift() ?? null));
    });
  }

  function retry(envelope: PumpEnvelope, pathname: Pathname, reason: string): void {
    const mappedRun = config.deploymentUrls !== undefined && 'runId' in envelope.message;
    if (envelope.attempt >= maxAttempts && !mappedRun) {
      release(envelope);
      console.error(
        `[world-celld test pump] dropping ${envelope.messageId} after ${envelope.attempt} attempts: ${reason}`,
      );
      return;
    }
    const next: PumpEnvelope = {
      ...envelope,
      attempt: envelope.attempt + 1,
      deliveryCount: envelope.deliveryCount + 1,
    };
    const backoff = Math.min(
      MAX_TEST_PUMP_BACKOFF_MS,
      baseBackoffMs * 2 ** Math.min(next.attempt - 1, 30),
    );
    if (
      checkedQueueTimestampAdd(Date.now(), backoff, MAX_QUEUE_DERIVED_DEADLINE_HEADROOM_MS) === null
    ) {
      release(envelope);
      console.error(
        `[world-celld test pump] dropping ${envelope.messageId}: retry deadline exceeds the queue timestamp horizon`,
      );
      return;
    }
    void delayFor(backoff).then(() => enqueue(pathname, next));
  }

  async function dispatch(envelope: PumpEnvelope, pathname: Pathname): Promise<void> {
    const url = `${envelope.targetBaseUrl}/.well-known/workflow/v1/${pathname}`;
    const headers: Record<string, string> = {
      'content-type': 'application/json',
      'x-vqs-queue-name': envelope.queueName,
      'x-vqs-message-id': envelope.messageId,
      'x-vqs-message-attempt': String(envelope.attempt),
      [DELIVERY_COUNT_HEADER]: String(envelope.deliveryCount),
    };
    if (config.callbackSecret) {
      headers[CALLBACK_SECRET_HEADER] = config.callbackSecret;
    }
    const response = await fetch(url, {
      method: 'POST',
      headers,
      body: stringify(envelope.message),
      signal: AbortSignal.timeout(httpTimeoutMs),
    });

    if (
      response.ok ||
      (!config.deploymentUrls && PERMANENT_ERROR_STATUSES.has(response.status)) ||
      (!('runId' in envelope.message) && PERMANENT_ERROR_STATUSES.has(response.status))
    ) {
      try {
        await response.body?.cancel();
      } catch {
        // The status already determines the queue outcome. Do not turn an ack
        // into a retry solely because releasing an unused body failed.
      }
      release(envelope);
      if (!response.ok) {
        debug(
          `[world-celld test pump] dropping ${envelope.messageId}: permanent HTTP ${response.status}`,
        );
      }
      return;
    }

    const text = await response.text();

    if (response.status === 503) {
      let parsed: unknown;
      try {
        parsed = JSON.parse(text);
      } catch {
        parsed = null;
      }
      const suspension = parseQueueSuspension(parsed);
      const now = Date.now();
      const redeliveryAt =
        suspension &&
        queueDelayDeadline(
          now,
          suspension.timeoutSeconds,
          0,
          MAX_QUEUE_DERIVED_DEADLINE_HEADROOM_MS,
        );
      if (suspension && redeliveryAt) {
        // Same message re-delivered later: the idempotency key stays claimed.
        const next = redeliveredEnvelope(envelope, suspension);
        void delayFor(redeliveryAt - now).then(() => enqueue(pathname, next));
        return;
      }
    }

    retry(envelope, pathname, `HTTP ${response.status}: ${text}`);
  }

  async function loop(pathname: Pathname) {
    while (true) {
      if (!running) return;
      const envelope = await take(pathname);
      if (!envelope) continue;
      try {
        await dispatch(envelope, pathname);
      } catch (err) {
        retry(envelope, pathname, err instanceof Error ? err.message : String(err));
      }
    }
  }

  return {
    /** Returns the inflight messageId when the key is already claimed. */
    inflight(queueName: string, idempotencyKey: string | undefined): MessageId | undefined {
      return idempotencyKey
        ? inflightMessages.get(queueClaimName(queueName, idempotencyKey))
        : undefined;
    },
    push(pathname: Pathname, envelope: PumpEnvelope, delaySeconds?: number) {
      if (
        queueDelayDeadline(
          Date.now(),
          delaySeconds ?? 0,
          0,
          MAX_QUEUE_DERIVED_DEADLINE_HEADROOM_MS,
        ) === null
      ) {
        throw new Error('world-celld queue delaySeconds lacks required delivery headroom');
      }
      if (envelope.idempotencyKey) {
        inflightMessages.set(
          queueClaimName(envelope.queueName, envelope.idempotencyKey),
          MessageId.parse(envelope.messageId),
        );
      }
      if (delaySeconds && delaySeconds > 0) {
        void delayFor(delaySeconds * 1000).then(() => enqueue(pathname, envelope));
      } else {
        enqueue(pathname, envelope);
      }
    },
    async start() {
      if (running) return;
      running = true;
      void loop('flow');
    },
    stop() {
      running = false;
      for (const list of Object.values(wakers)) for (const w of list) w();
    },
  };
}

interface PreparedMessage {
  message: QueuePayload;
  runId?: string;
  targetBaseUrl: string;
}

/**
 * Statuses the worker's send route answers for a message that republishing
 * cannot help: malformed, too large, or its run expired. 503 (publication
 * pending) and 5xx are worth another try.
 */
const PERMANENT_SEND_STATUSES = new Set([400, 404, 409, 410, 413, 422]);

function hasPermanentStatus(error: unknown): boolean {
  const status = (error as { status?: unknown } | null)?.status;
  return typeof status === 'number' && PERMANENT_SEND_STATUSES.has(status);
}

/** Preparation errors a later attempt may not repeat (a failed run lookup). */
const retryablePreparationErrors = new WeakSet<object>();

function batchFailure(error: unknown, retryable: boolean): QueueBatchResult {
  const err = error as { name?: unknown; message?: unknown } | null;
  const message =
    err && typeof err.message === 'string'
      ? err.message
      : (JSON.stringify(error) ?? 'unknown error');
  const name = err && typeof err.name === 'string' ? err.name : 'Error';
  return { messageId: null, error: `${name}: ${message}`, retryable };
}

export function createQueue(config: CelldQueueConfig): Queue & { start(): Promise<void> } {
  const { env, deploymentId } = config;
  if (config.callbackSecret !== undefined && typeof config.callbackSecret !== 'string') {
    throw new TypeError('world-celld queue callbackSecret must be a string');
  }
  const callbackSecret = config.callbackSecret || undefined;
  const callbackOidc =
    config.callbackOidc === undefined ? undefined : validateCallbackOidcConfig(config.callbackOidc);
  const verifyCallbackToken =
    config.callbackTokenVerifier ??
    (callbackOidc ? createCallbackTokenVerifier(callbackOidc) : undefined);
  // The in-process test pump cannot mint a workload identity token. With
  // OIDC alone it sends a random per-process secret instead, which never
  // leaves this process and which only this queue's handler accepts, and
  // only in test mode: a production flow route accepts nothing but tokens.
  const pumpOnlySecret =
    callbackSecret === undefined && verifyCallbackToken
      ? Array.from(crypto.getRandomValues(new Uint8Array(32)), (byte) =>
          byte.toString(16).padStart(2, '0'),
        ).join('')
      : undefined;
  const pumpSecret = callbackSecret ?? pumpOnlySecret;
  const authenticatesDeliveries = callbackSecret !== undefined || verifyCallbackToken !== undefined;
  async function deliveryAuthorized(req: Request): Promise<boolean> {
    const presentedSecret = req.headers.get(CALLBACK_SECRET_HEADER);
    const acceptedSecret = callbackSecret ?? (isTestMode() ? pumpOnlySecret : undefined);
    if (
      acceptedSecret &&
      presentedSecret &&
      (await timingSafeEqual(presentedSecret, acceptedSecret))
    ) {
      return true;
    }
    if (!verifyCallbackToken) return false;
    const token = bearerToken(req.headers.get('authorization'));
    return token !== undefined && (await verifyCallbackToken(token));
  }
  const deploymentUrls =
    config.deploymentUrls === undefined ? undefined : validateDeploymentUrls(config.deploymentUrls);
  if (!env?.WORKFLOW_QUEUE) {
    throw new Error('world-celld queue missing WORKFLOW_QUEUE binding');
  }
  const generateMessageId = monotonicFactory();
  // A run's deployment never changes, so a lookup is cached for its life.
  const runDeployments = new Map<string, string>();
  // Concurrent lookups of one run (a batch's messages) share one request.
  const runDeploymentLookups = new Map<string, Promise<string | undefined>>();
  async function storedRunDeploymentId(runId: string): Promise<string | undefined> {
    const cached = runDeployments.get(runId);
    if (cached !== undefined) return cached;
    let lookup = runDeploymentLookups.get(runId);
    if (!lookup) {
      lookup = (async () => {
        const resolved = await config.resolveRunDeploymentId?.(runId);
        if (resolved !== undefined) {
          if (runDeployments.size >= MAX_CACHED_RUN_DEPLOYMENTS) {
            runDeployments.delete(runDeployments.keys().next().value!);
          }
          runDeployments.set(runId, resolved);
        }
        return resolved;
      })();
      runDeploymentLookups.set(runId, lookup);
      const settled = lookup;
      void settled.then(
        () => runDeploymentLookups.delete(runId),
        () => runDeploymentLookups.delete(runId),
      );
    }
    return await lookup;
  }
  const testPump = createTestPump({ ...config, callbackSecret: pumpSecret });

  /**
   * Validates a message and resolves the deployment it goes to. Throws what
   * `queue()` throws; a failure to look up a stored run's deployment is
   * recorded as retryable for `queueBatch`.
   */
  async function prepareMessage(
    message: QueuePayload,
    opts: QueueOptions | undefined,
  ): Promise<PreparedMessage> {
    const parsedMessage = QueuePayloadSchema.safeParse(message);
    if (!parsedMessage.success) {
      throw new WorkflowWorldError('world-celld queue payload is invalid', { status: 422 });
    }
    if (
      queueDelayDeadline(
        Date.now(),
        opts?.delaySeconds ?? 0,
        0,
        MAX_QUEUE_DERIVED_DEADLINE_HEADROOM_MS,
      ) === null
    ) {
      throw new Error('world-celld queue delaySeconds lacks required delivery headroom');
    }
    const runId =
      'runId' in parsedMessage.data && typeof parsedMessage.data.runId === 'string'
        ? parsedMessage.data.runId
        : undefined;
    const targetIds = [
      opts?.deploymentId,
      'runInput' in parsedMessage.data ? parsedMessage.data.runInput?.deploymentId : undefined,
      'runContext' in parsedMessage.data ? parsedMessage.data.runContext?.deploymentId : undefined,
      'hookInput' in parsedMessage.data ? parsedMessage.data.hookInput?.deploymentId : undefined,
    ].filter((id): id is string => typeof id === 'string');
    if (targetIds.some((id) => id !== targetIds[0])) {
      throw new Error('world-celld: queue deployment hints disagree');
    }
    // Without a hint, a run's message goes to the deployment the stored run
    // is pinned to (the worker routes it the same way on delivery).
    if (deploymentUrls && runId && targetIds.length === 0) {
      let pinned: string | undefined;
      try {
        pinned = await storedRunDeploymentId(runId);
      } catch (error) {
        if (error !== null && typeof error === 'object') retryablePreparationErrors.add(error);
        throw error;
      }
      if (pinned === undefined) {
        throw new Error('world-celld: queued run has no deployment routing hint');
      }
      targetIds.push(pinned);
    }
    const targetId = targetIds[0] ?? deploymentId;
    if (!deploymentUrls && opts?.deploymentId && targetId !== deploymentId) {
      throw new Error(`world-celld: no callback URL configured for deployment ${targetId}`);
    }
    const targetBaseUrl = deploymentUrls
      ? configuredDeploymentUrl(deploymentUrls, targetId)
      : resolveBaseUrl(config).replace(/\/$/, '');
    return { message: parsedMessage.data, runId, targetBaseUrl };
  }

  function enqueueTestMessage(
    queueName: ValidQueueName,
    prepared: PreparedMessage,
    opts: QueueOptions | undefined,
  ): { messageId: MessageId } {
    // Dedup on idempotencyKey while a message with the same key is in
    // flight — core re-enqueues every still-pending step on every replay
    // with idempotencyKey = stepId and relies on queue-level dedup.
    const existing = testPump.inflight(queueName, opts?.idempotencyKey);
    if (existing) {
      return { messageId: existing };
    }
    const messageId = MessageId.parse(`msg_${generateMessageId()}`);
    testPump.push(
      QUEUE_PATHNAME,
      {
        messageId,
        queueName,
        attempt: 1,
        deliveryCount: 1,
        message: prepared.message,
        idempotencyKey: opts?.idempotencyKey,
        targetBaseUrl: prepared.targetBaseUrl,
      },
      opts?.delaySeconds,
    );
    return { messageId };
  }

  function nativeEnvelope(
    queueName: ValidQueueName,
    { message, runId, targetBaseUrl }: PreparedMessage,
    opts: QueueOptions | undefined,
  ): NativeQueueEnvelope {
    const notBefore =
      opts?.delaySeconds && opts.delaySeconds > 0
        ? (queueDelayDeadline(
            Date.now(),
            opts.delaySeconds,
            0,
            MAX_QUEUE_DERIVED_DEADLINE_HEADROOM_MS,
          ) ?? undefined)
        : undefined;
    return {
      version: 1,
      messageId: MessageId.parse(`msg_${generateMessageId()}`),
      queueName,
      targetBaseUrl,
      runId,
      idempotencyKey: opts?.idempotencyKey,
      body: stringify(message),
      notBefore,
      orchestratorGate: orchestratorGateMode(message, runId),
    };
  }

  return {
    // The runtime's own check ('loopback') needs a key shared through a local
    // data directory, which the fleet's Queue consumer does not have. With a
    // callback secret or OIDC the handler below authenticates every delivery
    // itself, so the runtime is told to skip its check. Without either nothing
    // authenticates the route, so no mode is declared and the runtime keeps
    // warning about it.
    ...(authenticatesDeliveries ? { queueAuthMode: 'skip' as const } : {}),

    async queue(queueName, message, opts) {
      parseQueueName(queueName);
      const prepared = await prepareMessage(message, opts);
      if (isTestMode()) return enqueueTestMessage(queueName, prepared, opts);
      // Production: publish through celld's native Queue. The worker-side send
      // route moves run-bearing payload bytes into object storage before it publishes this
      // envelope, so only a bounded pointer reaches the broker.
      const envelope = nativeEnvelope(queueName, prepared, opts);
      const published = await env.WORKFLOW_QUEUE.send(envelope, {
        delaySeconds: nativeQueueDelaySeconds(envelope.notBefore, Date.now()),
      });
      return { messageId: MessageId.parse(published.messageId) };
    },

    async queueBatch(queueName, messages) {
      parseQueueName(queueName);
      // Holds are never batched: `experimental_hold` is ignored, as `queue()`
      // ignores it. Each message is prepared exactly as `queue()` prepares it.
      const results: Array<QueueBatchResult | undefined> = Array.from(messages, () => undefined);
      const ready: Array<{ index: number; prepared: PreparedMessage; opts?: QueueOptions }> = [];
      await Promise.all(
        messages.map(async ({ message, opts }, index) => {
          try {
            ready.push({ index, prepared: await prepareMessage(message, opts), opts });
          } catch (error) {
            results[index] = batchFailure(error, retryablePreparationErrors.has(error as object));
          }
        }),
      );
      ready.sort((a, b) => a.index - b.index);

      if (isTestMode()) {
        for (const { index, prepared, opts } of ready) {
          try {
            results[index] = enqueueTestMessage(queueName, prepared, opts);
          } catch (error) {
            results[index] = batchFailure(error, false);
          }
        }
        return results as QueueBatchResult[];
      }

      const producer = env.WORKFLOW_QUEUE;
      const entries = ready.map(({ prepared, opts }) => {
        const envelope = nativeEnvelope(queueName, prepared, opts);
        return {
          envelope,
          options: { delaySeconds: nativeQueueDelaySeconds(envelope.notBefore, Date.now()) },
        };
      });
      const sendEach = (chunk: typeof entries, offset: number) =>
        Promise.all(
          chunk.map(async ({ envelope, options }, position) => {
            const { index } = ready[offset + position];
            try {
              const published = await producer.send(envelope, options);
              results[index] = { messageId: MessageId.parse(published.messageId) };
            } catch (error) {
              results[index] = batchFailure(error, !hasPermanentStatus(error));
            }
          }),
        );
      const sendBatch = producer.sendBatch?.bind(producer);
      const chunks: Array<Promise<unknown>> = [];
      for (let offset = 0; offset < entries.length; offset += MAX_QUEUE_BATCH_MESSAGES) {
        const chunk = entries.slice(offset, offset + MAX_QUEUE_BATCH_MESSAGES);
        if (!sendBatch) {
          chunks.push(sendEach(chunk, offset));
          continue;
        }
        chunks.push(
          (async () => {
            let answered: NativeQueueBatchSendResult[];
            try {
              answered = await sendBatch(chunk);
            } catch (error) {
              // A worker that lost the route since it was probed: one by one.
              if ((error as { status?: unknown }).status === 404) {
                await sendEach(chunk, offset);
                return;
              }
              // No outcome is known for any message of this request.
              for (let position = 0; position < chunk.length; position++) {
                results[ready[offset + position].index] = batchFailure(
                  error,
                  !hasPermanentStatus(error),
                );
              }
              return;
            }
            for (let position = 0; position < chunk.length; position++) {
              const outcome = answered[position];
              const { index } = ready[offset + position];
              if (outcome && 'messageId' in outcome) {
                results[index] = { messageId: MessageId.parse(outcome.messageId) };
              } else {
                const error = outcome?.error ?? {
                  status: 502,
                  name: 'QueueBatchError',
                  message: `queue send-batch answered ${answered.length} of ${chunk.length} messages`,
                };
                results[index] = {
                  messageId: null,
                  error: `${error.name}: ${error.message}`,
                  retryable: !PERMANENT_SEND_STATUSES.has(error.status),
                };
              }
            }
          })(),
        );
      }
      await Promise.all(chunks);
      return results as QueueBatchResult[];
    },

    createQueueHandler(queueNamePrefix, handler) {
      // ONE dialect for the pump, native Queue consumer deliveries, and
      // @workflow/world-testing's mounted routes: x-vqs headers + tagged-JSON
      // body. The response taxonomy drives the sender's retry state machine:
      // - 2xx                     -> ack
      // - 503 + {timeoutSeconds}  -> redeliver after N seconds (key stays claimed)
      // - 404/409/410/422         -> permanent, drop without retrying
      // - other non-2xx           -> retry with capped backoff
      return async (req: Request) => {
        // Authenticate before looking at anything else the sender controls:
        // a refused request is never parsed and never reaches the handler.
        // 401 is not a permanent status, so a sender holding a stale secret
        // or an expired token keeps retrying rather than dropping the message.
        if (authenticatesDeliveries && !(await deliveryAuthorized(req))) {
          await req.body?.cancel().catch(() => undefined);
          return Response.json({ error: 'Unauthorized queue delivery' }, { status: 401 });
        }
        if (req.method !== 'POST') {
          return Response.json({ error: 'Expected POST' }, { status: 405 });
        }
        if (
          req.headers.get('content-type')?.split(';', 1)[0].trim().toLowerCase() !==
          'application/json'
        ) {
          return Response.json({ error: 'Expected application/json' }, { status: 415 });
        }
        const reqQueueName = req.headers.get('x-vqs-queue-name');
        const reqMessageId = req.headers.get('x-vqs-message-id') as MessageId | null;
        const attemptStr = req.headers.get('x-vqs-message-attempt');

        if (!reqQueueName || !reqMessageId || !attemptStr || !req.body) {
          return Response.json({ error: 'Missing required headers or body' }, { status: 400 });
        }
        if (!reqQueueName.startsWith(queueNamePrefix)) {
          return Response.json({ error: 'Unhandled queue' }, { status: 400 });
        }
        let attempt: number;
        try {
          attempt = strictIntegerSetting('x-vqs-message-attempt', attemptStr, 1, 1);
        } catch {
          return Response.json({ error: 'Invalid x-vqs-message-attempt header' }, { status: 400 });
        }
        // Optional: a sender that predates them omits both, and the runtime
        // then treats every delivery as a possible redelivery.
        let deliveryCount: number | undefined;
        let invocationStartedAt: number | undefined;
        try {
          const count = req.headers.get(DELIVERY_COUNT_HEADER);
          if (count !== null)
            deliveryCount = strictIntegerSetting(DELIVERY_COUNT_HEADER, count, 1, 1);
          const started = req.headers.get(INVOCATION_STARTED_AT_HEADER);
          if (started !== null) {
            invocationStartedAt = strictIntegerSetting(INVOCATION_STARTED_AT_HEADER, started, 0, 0);
          }
        } catch {
          return Response.json({ error: 'Invalid queue delivery headers' }, { status: 400 });
        }
        try {
          // Tagged-JSON codec: revives Uint8Array payloads (runInput.input).
          let body: unknown;
          try {
            body = parse<unknown>(await req.text());
          } catch {
            return Response.json({ error: 'Malformed tagged JSON body' }, { status: 422 });
          }
          const parsedBody = QueuePayloadSchema.safeParse(body);
          if (!parsedBody.success) {
            return Response.json({ error: 'Invalid queue payload' }, { status: 422 });
          }
          const result = await handler(parsedBody.data, {
            attempt,
            queueName: reqQueueName,
            messageId: reqMessageId,
            ...(deliveryCount === undefined ? {} : { deliveryCount }),
            ...(invocationStartedAt === undefined ? {} : { invocationStartedAt }),
          });
          // A spec 9 run's message reads `{ timeoutSeconds }` differently:
          // `0` is a handoff, and any other delay redelivers the same message.
          const singleOrchestrator = isSingleOrchestratorMessage(parsedBody.data);
          if (
            !('invoke' in parsedBody.data && parsedBody.data.invoke) &&
            result !== null &&
            typeof result === 'object' &&
            'timeoutSeconds' in result &&
            typeof result.timeoutSeconds === 'number'
          ) {
            if (
              // `0`: a spec 9 handoff, or "continue at once" on an earlier run.
              queueDelayDeadline(
                Date.now(),
                result.timeoutSeconds,
                0,
                MAX_QUEUE_DERIVED_DEADLINE_HEADROOM_MS,
              ) === null
            ) {
              throw new Error('Queue handler timeoutSeconds is out of range');
            }
            const suspension: QueueSuspension = singleOrchestrator
              ? { timeoutSeconds: result.timeoutSeconds, singleOrchestrator: true }
              : { timeoutSeconds: result.timeoutSeconds };
            return Response.json(suspension, {
              status: 503,
              headers: { 'Retry-After': String(result.timeoutSeconds) },
            });
          }
          return new Response(null, { status: 204 });
        } catch (error) {
          // Permanent vs transient distinction: permanent errors surface as
          // their own status so the sender drops instead of retrying.
          if (isPermanentError(error)) {
            debug('[world-celld queue handler] permanent error:', {
              status: error.status,
              error: String(error),
            });
            return Response.json(
              { error: String(error), permanent: true },
              { status: error.status },
            );
          }

          const backoffSeconds = computeBackoff(attempt);
          debug('[world-celld queue handler] transient error, will retry:', {
            error: String(error),
            backoffSeconds,
          });
          return Response.json(
            { error: String(error), retryAfter: backoffSeconds },
            { status: 500, headers: { 'Retry-After': String(backoffSeconds) } },
          );
        }
      };
    },

    async getDeploymentId() {
      return deploymentId;
    },

    async start() {
      if (isTestMode()) {
        await testPump.start();
      }
      // Production: celld native Queues are push-based, nothing to start.
    },
  };
}
