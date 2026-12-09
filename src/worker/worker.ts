/**
 * celld worker entry: exports the Durable Object (cell) classes and the
 * default fetch router. This module (and everything it imports) must stay
 * free of Node built-ins — it runs inside celld's workerd runtime.
 */

import { WorkerEntrypoint } from './do-base.js';
import { deliverQueueMessage, type QueueDeliveryResult } from './queue-delivery.js';
import { createRouter, type RouterContext, type WorkerEnv } from './router.js';
import { runRetentionSweep, type RetentionSweepEnv } from './retention-sweep.js';
import {
  createQueuePayloadStore,
  type QueuePayloadObjectStorageBinding,
} from './queue-payload-store.js';

export { HookIdDO } from './durable-objects/HookIdDO.js';
export { HookTokenDO } from './durable-objects/HookTokenDO.js';
export { RunCatalogDO } from './durable-objects/RunCatalogDO.js';
export { StreamDO } from './durable-objects/StreamDO.js';
export { WorkflowRunDO } from './durable-objects/WorkflowRunDO.js';
export { createRouter, type WorkerEnv } from './router.js';

interface ScheduledControllerLike {
  scheduledTime: number;
  cron: string;
}

type CelldWorkerEnv = Omit<WorkerEnv, 'WORKFLOW_QUEUE_PAYLOADS'> & {
  WORKFLOW_QUEUE_PAYLOADS?: QueuePayloadObjectStorageBinding;
};

async function scheduled(controller: ScheduledControllerLike, env: CelldWorkerEnv): Promise<void> {
  const result = await runRetentionSweep(
    controller.scheduledTime,
    env as unknown as RetentionSweepEnv,
  );
  if (result.scanned > 0) {
    console.info('world-celld retention sweep', {
      cron: controller.cron,
      ...result,
    });
  }
}

export default {
  async fetch(request: Request, env: CelldWorkerEnv, ctx?: RouterContext): Promise<Response> {
    return createRouter(
      {
        ...env,
        WORKFLOW_QUEUE_PAYLOADS: env.WORKFLOW_QUEUE_PAYLOADS
          ? createQueuePayloadStore(env.WORKFLOW_QUEUE_PAYLOADS)
          : undefined,
      },
      ctx,
    )(request);
  },
  scheduled,
};

/** Only the companion consumer binds this internal delivery entrypoint. */
export class QueueDeliveryRpc extends WorkerEntrypoint<CelldWorkerEnv> {
  deliver(
    secret: unknown,
    envelope: unknown,
    attempt: unknown,
    deliveryCount?: unknown,
  ): Promise<QueueDeliveryResult> {
    return deliverQueueMessage(
      {
        ...this.env,
        WORKFLOW_QUEUE_PAYLOADS: this.env.WORKFLOW_QUEUE_PAYLOADS
          ? createQueuePayloadStore(this.env.WORKFLOW_QUEUE_PAYLOADS)
          : undefined,
      },
      secret,
      envelope,
      attempt,
      deliveryCount,
    );
  }
}
