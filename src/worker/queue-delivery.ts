/** Internal delivery contract. No Request/Response objects cross the RPC boundary. */
import {
  CALLBACK_SECRET_HEADER,
  DELIVERY_COUNT_HEADER,
  INVOCATION_STARTED_AT_HEADER,
  parseQueueSuspension,
  QUEUE_CLAIM_STALE_MS,
  queueOrphanName,
  UNAUTHORIZED_QUEUE_DELIVERY,
  validateNativeQueueEnvelope,
} from '../queue-protocol.js';
import { queueDelayDeadline } from '../validation.js';
import { timingSafeEqual } from './auth.js';
import { callbackToken, callbackTokenSources, callbackTokenUrlFor } from './callback-token.js';
import { deliveryQueueClaim } from './queue-claims.js';
import type { QueueRunStub, WorkerEnv } from './router.js';
import { configuredDeploymentUrl, parseDeploymentUrls } from '../deployment-routing.js';
import { parse } from '../vendor/shared/index.js';

export type QueueDeliveryResult =
  | { kind: 'complete' }
  | {
      kind: 'suspend';
      timeoutSeconds: number;
      /** A spec 9 run's message: `0` is a handoff, any other delay an attempt. */
      singleOrchestrator?: true;
      /** The message was held back before its handler ran: not a delivery. */
      held?: true;
    }
  | { kind: 'retry' };

export type QueueDeliveryEnv = Pick<
  WorkerEnv,
  | 'WORKFLOW_DB'
  | 'WORKFLOW_QUEUE_PAYLOADS'
  | 'WORLD_SECRET'
  | 'QUEUE_DELIVERY_SECRET'
  | 'WORLD_OIDC_AUDIENCE'
  | 'WORKFLOW_CALLBACK_SECRET'
  | 'WORKFLOW_CALLBACK_TOKEN_URL'
  | 'WORKFLOW_CALLBACK_TOKEN_URLS'
  | 'WORKFLOW_DEPLOYMENT_URLS'
>;

const MAX_QUEUE_DELIVERY_RESPONSE_BYTES = 64 * 1024;
const QUEUE_ORPHAN_GRACE_MS = 5 * 24 * 60 * 60 * 1000;
const PERMANENT_QUEUE_STATUSES = new Set([404, 409, 410, 422]);
const QUEUE_CALLBACK_TIMEOUT_MS = 300_000;
/**
 * How long one orchestrator delivery holds its run's gate: past the callback
 * timeout, renewed on every re-run. A delivery that outlives it can overlap
 * the next one, which the in-band fence makes safe.
 */
export const ORCHESTRATOR_GATE_LEASE_MS = QUEUE_CALLBACK_TIMEOUT_MS + 60_000;
/** Coalesced re-runs within one delivery; past it the message is handed off. */
export const MAX_ORCHESTRATOR_RERUNS = 32;
/** Longest wait before a message held behind its run's orchestrator asks again. */
const MAX_GATE_HOLD_SECONDS = 5;

async function readResponseText(response: Response): Promise<string> {
  if (!response.body) return '';
  const reader = response.body.getReader();
  const decoder = new TextDecoder();
  let total = 0;
  let text = '';
  try {
    for (;;) {
      const { done, value } = await reader.read();
      if (done) break;
      total += value.byteLength;
      if (total > MAX_QUEUE_DELIVERY_RESPONSE_BYTES) {
        await reader.cancel('queue delivery response is too large').catch(() => undefined);
        throw new Error('workflow queue handler response exceeds configured limit');
      }
      text += decoder.decode(value, { stream: true });
    }
    return text + decoder.decode();
  } finally {
    reader.releaseLock();
  }
}

async function deliveryCredentialAccepted(secret: unknown, accepted: string[]): Promise<boolean> {
  if (typeof secret !== 'string' || !secret) return false;
  for (const value of accepted) {
    if (await timingSafeEqual(secret, value)) return true;
  }
  return false;
}

/** Validate at the service boundary; callers cannot bypass auth via RPC. */
export async function deliverQueueMessage(
  env: QueueDeliveryEnv,
  secret: unknown,
  input: unknown,
  attempt: unknown,
  deliveryCount?: unknown,
): Promise<QueueDeliveryResult> {
  // The consumer's credential for this internal hop: QUEUE_DELIVERY_SECRET
  // lets WORLD_SECRET stay empty when the RPC routes run on OIDC alone. Both
  // are accepted, so the two workers can be redeployed in either order while
  // QUEUE_DELIVERY_SECRET is introduced.
  const accepted = [env.QUEUE_DELIVERY_SECRET, env.WORLD_SECRET].filter(
    (value): value is string => typeof value === 'string' && value.length > 0,
  );
  if (accepted.length === 0) {
    throw new Error('QUEUE_DELIVERY_SECRET (or WORLD_SECRET) is not configured');
  }
  if (!(await deliveryCredentialAccepted(secret, accepted))) {
    throw new Error(UNAUTHORIZED_QUEUE_DELIVERY);
  }
  // A malformed token source is a configuration error: refuse before claiming.
  const tokenSources = callbackTokenSources(env);
  const envelope = validateNativeQueueEnvelope(input);
  if (!Number.isSafeInteger(attempt) || (attempt as number) < 1) {
    throw new TypeError('queue delivery attempt must be a positive safe integer');
  }
  // Optional: a consumer that predates it sends none, and the runtime then
  // treats every delivery as a possible redelivery.
  if (
    deliveryCount !== undefined &&
    (!Number.isSafeInteger(deliveryCount) || (deliveryCount as number) < 1)
  ) {
    throw new TypeError('queue delivery count must be a positive safe integer');
  }
  if (!env.WORKFLOW_DB) throw new Error('missing binding: WORKFLOW_DB');

  const namespace = env.WORKFLOW_DB;
  const payloadStore = env.WORKFLOW_QUEUE_PAYLOADS;
  const runStub = (name: string) => namespace.get(namespace.idFromName(name)) as QueueRunStub;
  const claim = deliveryQueueClaim(envelope, runStub);
  let claimed = false;
  /** The run whose orchestrator gate this delivery holds. */
  let gateRunId: string | undefined;

  async function releaseClaim(): Promise<void> {
    if (claimed) await claim!.release(envelope.messageId);
  }
  async function releaseGate(): Promise<void> {
    if (gateRunId === undefined) return;
    const runId = gateRunId;
    gateRunId = undefined;
    await runStub(runId).releaseOrchestratorGate({
      messageId: envelope.messageId,
      rerun: false,
    });
  }
  async function unregisterPayload(): Promise<void> {
    if (envelope.runId) {
      await runStub(envelope.runId).unregisterQueuePayload(envelope.messageId);
      await runStub(queueOrphanName(envelope.messageId)).cancelQueuePayloadOrphan(
        envelope.messageId,
      );
    }
  }
  /** Acknowledge: drop the offloaded body and the claim before the broker acks. */
  async function complete(): Promise<QueueDeliveryResult> {
    if (envelope.payloadKey) {
      await payloadStore!.delete(envelope.payloadKey);
      await unregisterPayload();
    }
    await claim?.complete(envelope.messageId);
    return { kind: 'complete' };
  }
  /** Keep the message, its body and its claim for a redelivery after `timeoutSeconds`. */
  async function suspend(
    timeoutSeconds: number,
    options: { singleOrchestrator?: true; held?: true } = {},
  ): Promise<QueueDeliveryResult> {
    const notBefore = queueDelayDeadline(Date.now(), timeoutSeconds, 0, QUEUE_CLAIM_STALE_MS);
    if (notBefore === null) throw new Error('workflow queue suspension deadline is invalid');
    if (envelope.payloadKey && envelope.runId) {
      await runStub(queueOrphanName(envelope.messageId)).scheduleQueuePayloadOrphan({
        messageId: envelope.messageId,
        runId: envelope.runId,
        key: envelope.payloadKey,
        expiresAt: notBefore + QUEUE_ORPHAN_GRACE_MS,
      });
    }
    if (claim && claimed) {
      await claim.hold({
        messageId: envelope.messageId,
        retryAt: notBefore,
        expiresAt: notBefore + QUEUE_CLAIM_STALE_MS,
        reservationExpiresAt: notBefore + QUEUE_ORPHAN_GRACE_MS,
      });
    }
    return { kind: 'suspend', timeoutSeconds, ...options };
  }

  try {
    // A run-bearing body carried inline has no payload object for retention
    // to delete, so the run cell answers whether the run has expired. The
    // read overlaps the claim and adds no round trip; a run-scoped claim
    // answers it in the same transaction.
    let admission: ReturnType<QueueRunStub['getQueueAdmission']> | undefined;
    if (envelope.runId && !envelope.payloadKey && envelope.claimScope !== 'run') {
      admission = runStub(envelope.runId).getQueueAdmission();
      admission.catch(() => undefined);
    }
    if (claim) {
      const result = await claim.claim(envelope.messageId, QUEUE_CLAIM_STALE_MS);
      // A run-scoped claim of an expired run: same outcome as a deleted body.
      if (result.expired) return { kind: 'complete' };
      if (!result.claimed) {
        const now = Date.now();
        if (result.retryAt !== undefined && result.retryAt > now) {
          return {
            kind: 'suspend',
            timeoutSeconds: Math.max(1, Math.ceil((result.retryAt - now) / 1000)),
            held: true,
          };
        }
        return { kind: 'complete' };
      }
      claimed = true;
    }

    if (admission && !(await admission).ok) {
      // Same outcome as an offloaded body that retention already deleted.
      await claim?.complete(envelope.messageId);
      return { kind: 'complete' };
    }

    let body = envelope.body;
    if (envelope.payloadKey) {
      if (!payloadStore) throw new Error('missing binding: WORKFLOW_QUEUE_PAYLOADS');
      body = (await payloadStore.read(envelope.payloadKey)) ?? undefined;
      if (body === undefined) {
        await unregisterPayload();
        await claim?.complete(envelope.messageId);
        return { kind: 'complete' };
      }
    }
    // One orchestrator delivery per spec 9 run at a time. A wake that finds
    // the run's orchestrator running is coalesced into it (the holder runs
    // its handler again before acknowledging); a message carrying what the
    // log does not hold waits for the gate instead. The producer marked
    // which is which, so the body is not parsed here.
    if (envelope.orchestratorGate !== undefined && envelope.runId !== undefined) {
      const gate = await runStub(envelope.runId).acquireOrchestratorGate({
        messageId: envelope.messageId,
        leaseMs: ORCHESTRATOR_GATE_LEASE_MS,
        coalescible: envelope.orchestratorGate === 'coalesce',
      });
      if (gate.status === 'coalesced') return await complete();
      if (gate.status === 'busy') {
        const waited = envelope.handoffCount ?? 0;
        return await suspend(Math.min(MAX_GATE_HOLD_SECONDS, 1 + Math.floor(waited / 8)), {
          held: true,
        });
      }
      gateRunId = envelope.runId;
    }

    const deploymentUrls = parseDeploymentUrls(env.WORKFLOW_DEPLOYMENT_URLS);
    let targetBaseUrl = envelope.targetBaseUrl;
    if (deploymentUrls && envelope.runId) {
      // The stored run is authoritative for existing deliveries. A resilient
      // initial message can precede run_created, so it carries its own pinned ID.
      const stored = await runStub(envelope.runId).getRun();
      if (!stored.ok) throw new Error('world-celld: cannot route an expired run');
      const parsedBody = parse<{ runInput?: { deploymentId?: unknown } }>(body!);
      const initialId = parsedBody.runInput?.deploymentId;
      const pinnedId = stored.value?.deploymentId ?? initialId;
      if (typeof pinnedId !== 'string' || pinnedId.length === 0) {
        throw new Error(`world-celld: no pinned deployment for run ${envelope.runId}`);
      }
      if (stored.value && initialId !== undefined && initialId !== pinnedId) {
        throw new Error(`world-celld: queue run deployment hints disagree for ${envelope.runId}`);
      }
      targetBaseUrl = configuredDeploymentUrl(deploymentUrls, pinnedId);
    }
    // Chosen by the resolved destination: each app accepts only a token for
    // its own audience, and a token sent to one app must not reach another.
    const tokenUrl = callbackTokenUrlFor(tokenSources, targetBaseUrl);

    const invocationStartedAt = Date.now();
    let count = deliveryCount as number | undefined;
    for (let rerun = 0; ; rerun++) {
      const headers: Record<string, string> = {
        'content-type': 'application/json',
        'x-vqs-queue-name': envelope.queueName,
        'x-vqs-message-id': envelope.messageId,
        'x-vqs-message-attempt': String(attempt),
        [INVOCATION_STARTED_AT_HEADER]: String(invocationStartedAt),
      };
      if (count !== undefined) headers[DELIVERY_COUNT_HEADER] = String(count);
      if (env.WORKFLOW_CALLBACK_SECRET) {
        headers[CALLBACK_SECRET_HEADER] = env.WORKFLOW_CALLBACK_SECRET;
      }
      if (tokenUrl) {
        // Read per attempt (it is cached): a long re-run chain outlives a token.
        // No token means no delivery: the error below leaves it for a retry.
        headers.authorization = `Bearer ${await callbackToken(tokenUrl, env.WORLD_OIDC_AUDIENCE)}`;
      }
      const callback = await fetch(
        `${targetBaseUrl.replace(/\/$/, '')}/.well-known/workflow/v1/flow`,
        {
          method: 'POST',
          headers,
          body,
          // A redirect would carry the credentials to another origin: treat it
          // as a failed delivery instead of following it.
          redirect: 'manual',
          signal: AbortSignal.timeout(QUEUE_CALLBACK_TIMEOUT_MS),
        },
      );
      if (
        callback.ok ||
        (!deploymentUrls && PERMANENT_QUEUE_STATUSES.has(callback.status)) ||
        (!envelope.runId && PERMANENT_QUEUE_STATUSES.has(callback.status))
      ) {
        await callback.body?.cancel().catch(() => undefined);
        if (gateRunId !== undefined) {
          // Wakes coalesced into this delivery while it ran: run the handler
          // again in it, as their redelivery would, before acknowledging.
          const released = await runStub(gateRunId).releaseOrchestratorGate({
            messageId: envelope.messageId,
            rerun: callback.ok && rerun < MAX_ORCHESTRATOR_RERUNS,
            leaseMs: ORCHESTRATOR_GATE_LEASE_MS,
          });
          if (released.rerun) {
            // A re-run is never a first delivery, even when the consumer sent
            // no count: a first count would let it take the fresh-start path.
            count = (count ?? 1) + 1;
            continue;
          }
          gateRunId = undefined;
          // Past the re-run budget, or after a status that allows no re-run,
          // the coalesced wakes still need a delivery: hand the message off,
          // which redelivers it at once without an attempt.
          if (released.coalesced) {
            return await suspend(0, { singleOrchestrator: true });
          }
        }
        // Do not acknowledge until cleanup and completion are durably accepted.
        return await complete();
      }

      if (callback.status === 503) {
        const suspension = parseQueueSuspension(JSON.parse(await readResponseText(callback)));
        if (!suspension) throw new Error('workflow queue suspension response is invalid');
        // A delivery waiting out a delay is not in flight: the run's next
        // orchestrator message may run meanwhile. Wakes coalesced into this
        // one are covered by its redelivery, which reads the log.
        await releaseGate();
        return await suspend(
          suspension.timeoutSeconds,
          suspension.singleOrchestrator ? { singleOrchestrator: true } : {},
        );
      }

      await callback.body?.cancel().catch(() => undefined);
      await releaseGate();
      await releaseClaim();
      claimed = false;
      return { kind: 'retry' };
    }
  } catch (error) {
    // A failed read, callback, or cleanup must not turn into an acknowledgement.
    // The message's redelivery takes the gate back and covers coalesced wakes.
    await releaseGate().catch(() => undefined);
    await releaseClaim();
    throw error;
  }
}
