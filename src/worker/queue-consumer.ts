/**
 * celld native Queue consumer.
 *
 * This companion script consumes the broker and calls the primary world
 * worker through a service binding, keeping the Queue attachment independent
 * of the public HTTP worker.
 */

import type { QueueDeliveryResult } from './queue-delivery.js';
import {
  MAX_QUEUE_HANDOFFS,
  MAX_QUEUE_SUSPENSIONS,
  QUEUE_CLAIM_STALE_MS,
  nativeQueueDelaySeconds,
  priorDeliveries,
  UNAUTHORIZED_QUEUE_DELIVERY,
  validateNativeQueueEnvelope,
  type NativeQueueEnvelope,
} from '../queue-protocol.js';
import { queueDelayDeadline } from '../validation.js';

interface NativeQueueMessage {
  readonly body: unknown;
  readonly attempts: number;
  ack(): void;
  retry(options?: { delaySeconds?: number }): void;
}

interface NativeQueueBatch {
  readonly messages: readonly NativeQueueMessage[];
}

interface QueueProducerBinding {
  send(body: string, options?: { contentType?: 'text'; delaySeconds?: number }): Promise<unknown>;
}

interface ServiceBinding {
  deliver(
    secret: string,
    envelope: NativeQueueEnvelope,
    attempt: number,
    deliveryCount?: number,
  ): Promise<QueueDeliveryResult>;
}

export interface QueueConsumerEnv {
  WORKFLOW_QUEUE: QueueProducerBinding;
  WORLD_SERVICE: ServiceBinding;
  WORLD_SECRET?: string;
  /** Credential for the delivery RPC to the primary worker. Default: WORLD_SECRET. */
  QUEUE_DELIVERY_SECRET?: string;
}

function isRefusal(error: unknown): boolean {
  return error instanceof Error && error.message.includes(UNAUTHORIZED_QUEUE_DELIVERY);
}

/** Warned once per isolate: the fallback works, but costs a second RPC per delivery. */
let warnedFallback = false;

async function deliverWithFallback(
  env: QueueConsumerEnv,
  credentials: string[],
  envelope: NativeQueueEnvelope,
  attempt: number,
  deliveryCount: number,
): ReturnType<ServiceBinding['deliver']> {
  for (let index = 0; ; index++) {
    try {
      return await env.WORLD_SERVICE.deliver(credentials[index], envelope, attempt, deliveryCount);
    } catch (error) {
      if (!isRefusal(error) || index + 1 >= credentials.length) throw error;
      if (!warnedFallback) {
        warnedFallback = true;
        console.warn(
          'world-celld Queue consumer: the world service refused QUEUE_DELIVERY_SECRET; ' +
            'delivering with WORLD_SECRET. Expected only while the workers are redeployed; ' +
            'otherwise check that both configs carry the same QUEUE_DELIVERY_SECRET.',
        );
      }
    }
  }
}

function backoffSeconds(attempt: number): number {
  return Math.min(60, 2 ** Math.min(attempt, 30));
}

async function republish(
  env: QueueConsumerEnv,
  envelope: NativeQueueEnvelope,
  now = Date.now(),
): Promise<void> {
  await env.WORKFLOW_QUEUE.send(JSON.stringify(envelope), {
    contentType: 'text',
    delaySeconds: nativeQueueDelaySeconds(envelope.notBefore, now),
  });
}

async function consume(message: NativeQueueMessage, env: QueueConsumerEnv): Promise<void> {
  let envelope: NativeQueueEnvelope;
  try {
    if (typeof message.body !== 'string') {
      throw new TypeError('native Queue message body must be text');
    }
    envelope = validateNativeQueueEnvelope(JSON.parse(message.body));
  } catch (error) {
    console.error('world-celld native Queue rejected malformed broker message', error);
    message.retry({ delaySeconds: backoffSeconds(message.attempts) });
    return;
  }

  const now = Date.now();
  if (envelope.notBefore !== undefined && envelope.notBefore > now) {
    try {
      await republish(env, envelope, now);
      message.ack();
    } catch (error) {
      console.error('world-celld native Queue failed to continue a long delay', error);
      message.retry({ delaySeconds: backoffSeconds(message.attempts) });
    }
    return;
  }

  const attempt = (envelope.deliveryFailures ?? 0) + message.attempts;
  const deliveryCount = priorDeliveries(envelope) + message.attempts;
  // QUEUE_DELIVERY_SECRET first, then WORLD_SECRET: a primary worker from
  // before QUEUE_DELIVERY_SECRET (or not yet redeployed with it) accepts only
  // WORLD_SECRET. A refused credential is refused before anything is claimed,
  // so trying the next one is safe.
  const credentials = [
    ...new Set(
      [env.QUEUE_DELIVERY_SECRET, env.WORLD_SECRET].filter(
        (value): value is string => typeof value === 'string' && value.length > 0,
      ),
    ),
  ];
  if (credentials.length === 0) {
    console.error('world-celld Queue consumer missing QUEUE_DELIVERY_SECRET (or WORLD_SECRET)');
    message.retry({ delaySeconds: backoffSeconds(attempt) });
    return;
  }

  let response: Awaited<ReturnType<ServiceBinding['deliver']>>;
  try {
    response = await deliverWithFallback(env, credentials, envelope, attempt, deliveryCount);
  } catch (error) {
    if (isRefusal(error)) {
      console.error(
        'world-celld Queue consumer: the world service refused its credential ' +
          '(QUEUE_DELIVERY_SECRET / WORLD_SECRET must match the primary worker)',
      );
    } else {
      console.error('world-celld Queue consumer could not reach the world service', error);
    }
    message.retry({ delaySeconds: backoffSeconds(attempt) });
    return;
  }

  if (response?.kind === 'complete') {
    message.ack();
    return;
  }

  if (response?.kind === 'suspend') {
    try {
      // A spec 9 run's handoff (`0`) continues at once and is not an
      // attempt; any other delay on such a run is one. Earlier runs keep the
      // original rule: a suspension is not a failed attempt.
      const singleOrchestrator = response.singleOrchestrator === true;
      const notBefore = queueDelayDeadline(
        Date.now(),
        response.timeoutSeconds,
        0,
        QUEUE_CLAIM_STALE_MS,
      );
      // Handoffs and holds are not attempts, so they have their own budget
      // and never use up the suspension cap a run's ordinary delays share.
      const handoff =
        response.held === true || (singleOrchestrator && response.timeoutSeconds === 0);
      const suspensionCount = (envelope.suspensionCount ?? 0) + (handoff ? 0 : 1);
      const handoffCount = (envelope.handoffCount ?? 0) + (handoff ? 1 : 0);
      if (
        notBefore !== null &&
        suspensionCount <= MAX_QUEUE_SUSPENSIONS &&
        handoffCount <= MAX_QUEUE_HANDOFFS
      ) {
        const countsAsAttempt = singleOrchestrator && response.timeoutSeconds > 0;
        await republish(env, {
          ...envelope,
          notBefore,
          deliveryFailures: countsAsAttempt ? attempt : attempt - 1,
          suspensionCount,
          ...(handoffCount > 0 ? { handoffCount } : {}),
          // A message held back before its handler ran was not delivered.
          deliveryCount: response.held ? deliveryCount - 1 : deliveryCount,
        });
        message.ack();
        return;
      }
    } catch (error) {
      console.error('world-celld Queue consumer received an invalid suspension response', error);
    }
  }

  message.retry({ delaySeconds: backoffSeconds(attempt) });
}

export default {
  async queue(batch: NativeQueueBatch, env: QueueConsumerEnv): Promise<void> {
    await Promise.all(batch.messages.map((message) => consume(message, env)));
  },
};
