/**
 * Spec 9 (single-orchestrator) queue rules: the run cell's orchestrator
 * gate, coalesced re-runs and handoffs on the native delivery path, the
 * consumer's attempt and delivery counting, and the flow-route handler's
 * reading of `{ timeoutSeconds }`.
 */
import { SPEC_VERSION_CURRENT, SPEC_VERSION_SINGLE_ORCHESTRATOR } from '@workflow/world';
import { afterAll, afterEach, beforeAll, beforeEach, describe, expect, it, vi } from 'vitest';
import { createQueue } from '../src/queue.js';
import {
  isCoalescibleOrchestratorMessage,
  MAX_QUEUE_SUSPENSIONS,
  type NativeQueueEnvelope,
  orchestratorGateMode,
} from '../src/queue-protocol.js';
import { startHarness, type Harness } from '../src/testing/http-harness.js';
import { createMockEnv } from '../src/test-mocks.js';
import type { WorkflowRunDO } from '../src/worker/durable-objects/WorkflowRunDO.js';
import queueConsumer, { type QueueConsumerEnv } from '../src/worker/queue-consumer.js';
import {
  deliverQueueMessage,
  MAX_ORCHESTRATOR_RERUNS,
  ORCHESTRATOR_GATE_LEASE_MS,
  type QueueDeliveryEnv,
  type QueueDeliveryResult,
} from '../src/worker/queue-delivery.js';
import type { QueueRunStub } from '../src/worker/router.js';
import { stringify } from '../src/vendor/shared/index.js';

const RUN_ID = 'wrun_spec9_gate';
const wake = { runId: RUN_ID, runSpecVersion: SPEC_VERSION_SINGLE_ORCHESTRATOR };

describe('run cell orchestrator gate', () => {
  let harness: Harness;
  let gate: WorkflowRunDO;
  let clock: number;
  beforeAll(async () => {
    harness = await startHarness({ secret: 'gate', virtualClock: true });
    clock = harness.fleet.now;
    gate = harness.fleet.cell('runs', RUN_ID).instance as WorkflowRunDO;
  });
  afterAll(async () => {
    await harness.close();
  });

  const acquire = (messageId: string, coalescible = true) =>
    gate.acquireOrchestratorGate({ messageId, leaseMs: 1_000, coalescible });

  it('admits one delivery, coalesces wakes into it, and holds back what the log lacks', async () => {
    await expect(acquire('msg_holder')).resolves.toEqual({ status: 'acquired' });
    await expect(acquire('msg_wake_1')).resolves.toEqual({ status: 'coalesced' });
    await expect(acquire('msg_wake_2')).resolves.toEqual({ status: 'coalesced' });
    await expect(acquire('msg_start', false)).resolves.toEqual({ status: 'busy' });
    // A redelivery of the holder's own message takes the gate back.
    await expect(acquire('msg_holder')).resolves.toEqual({ status: 'acquired' });
    await expect(acquire('msg_wake_3')).resolves.toEqual({ status: 'coalesced' });

    // One re-run covers every wake coalesced so far, then the gate is free.
    await expect(
      gate.releaseOrchestratorGate({ messageId: 'msg_holder', rerun: true, leaseMs: 1_000 }),
    ).resolves.toEqual({ rerun: true, coalesced: true });
    await expect(
      gate.releaseOrchestratorGate({ messageId: 'msg_holder', rerun: true, leaseMs: 1_000 }),
    ).resolves.toEqual({ rerun: false, coalesced: false });
    await expect(acquire('msg_start', false)).resolves.toEqual({ status: 'acquired' });
    await gate.releaseOrchestratorGate({ messageId: 'msg_start', rerun: false });
  });

  it('reports wakes owed when the holder ends without a re-run', async () => {
    await acquire('msg_holder');
    await acquire('msg_wake');
    await expect(
      gate.releaseOrchestratorGate({ messageId: 'msg_holder', rerun: false }),
    ).resolves.toEqual({ rerun: false, coalesced: true });
    await expect(acquire('msg_next', false)).resolves.toEqual({ status: 'acquired' });
    await gate.releaseOrchestratorGate({ messageId: 'msg_next', rerun: false });
  });

  it('lets the next delivery take a lapsed lease, which the late holder then cannot end', async () => {
    await acquire('msg_stalled');
    harness.fleet.now = clock + 2_000;
    await expect(acquire('msg_next', false)).resolves.toEqual({ status: 'acquired' });
    await expect(
      gate.releaseOrchestratorGate({ messageId: 'msg_stalled', rerun: true, leaseMs: 1_000 }),
    ).resolves.toEqual({ rerun: false, coalesced: false });
    await expect(acquire('msg_wake')).resolves.toEqual({ status: 'coalesced' });
  });
});

describe('orchestratorGateMode (stamped by the producer)', () => {
  it.each([
    ['a spec 9 wake', wake, 'coalesce'],
    ['a spec 9 start', { ...wake, runInput: {} }, 'wait'],
    ['a spec 9 step message', { ...wake, stepId: 'step_1' }, undefined],
    ['a spec 8 wake', { runId: RUN_ID, runSpecVersion: SPEC_VERSION_CURRENT }, undefined],
    ['an unstamped wake', { runId: RUN_ID }, undefined],
  ])('%s -> %s', (_name, payload, expected) => {
    expect(orchestratorGateMode(payload, RUN_ID)).toBe(expected);
  });

  it("gates only on the envelope's own run", () => {
    expect(orchestratorGateMode(wake, 'wrun_other')).toBeUndefined();
    expect(orchestratorGateMode(wake, undefined)).toBeUndefined();
  });
});

describe('isCoalescibleOrchestratorMessage', () => {
  it.each([
    [{ runId: RUN_ID }, true],
    [{ runId: RUN_ID, waitContinuation: { correlationId: 'wait' } }, true],
    [{ runId: RUN_ID, runInput: {} }, false],
    [{ runId: RUN_ID, hookInput: {} }, false],
    [{ runId: RUN_ID, completeWaits: ['wait'] }, false],
    [{ runId: RUN_ID, recovery: true }, false],
    [{ runId: RUN_ID, invoke: true }, false],
  ])('%j -> %s', (payload, expected) => {
    expect(isCoalescibleOrchestratorMessage(payload)).toBe(expected);
  });
});

const envelope: NativeQueueEnvelope = {
  version: 1,
  messageId: 'msg_orchestrator',
  queueName: '__wkf_workflow_spec9',
  targetBaseUrl: 'https://app.internal/',
  runId: RUN_ID,
  body: stringify(wake),
  orchestratorGate: 'coalesce',
};

function deliverySetup() {
  const run = {
    getQueueAdmission: vi
      .fn<QueueRunStub['getQueueAdmission']>()
      .mockResolvedValue({ ok: true } as const),
    acquireOrchestratorGate: vi
      .fn<QueueRunStub['acquireOrchestratorGate']>()
      .mockResolvedValue({ status: 'acquired' }),
    releaseOrchestratorGate: vi
      .fn<QueueRunStub['releaseOrchestratorGate']>()
      .mockResolvedValue({ rerun: false, coalesced: false }),
  };
  const env: QueueDeliveryEnv = {
    WORLD_SECRET: 'secret',
    WORKFLOW_DB: {
      idFromName: (name) => ({ toString: () => name }),
      get: vi.fn<QueueDeliveryEnv['WORKFLOW_DB']['get']>(() => run),
    },
  };
  const callback = vi.fn<typeof fetch>().mockResolvedValue(new Response(null, { status: 204 }));
  vi.stubGlobal('fetch', callback);
  const header = (call: number, name: string) =>
    new Headers(callback.mock.calls[call]?.[1]?.headers).get(name);
  return { env, run, callback, header };
}

describe('native delivery of a spec 9 run', () => {
  beforeEach(() => vi.useFakeTimers({ now: 1_000_000 }));
  afterEach(() => {
    vi.useRealTimers();
    vi.unstubAllGlobals();
  });

  it('acknowledges a wake coalesced into the running delivery without calling the app', async () => {
    const { env, run, callback } = deliverySetup();
    run.acquireOrchestratorGate.mockResolvedValue({ status: 'coalesced' });
    await expect(deliverQueueMessage(env, 'secret', envelope, 1, 1)).resolves.toEqual({
      kind: 'complete',
    });
    expect(run.acquireOrchestratorGate).toHaveBeenCalledWith({
      messageId: envelope.messageId,
      leaseMs: ORCHESTRATOR_GATE_LEASE_MS,
      coalescible: true,
    });
    expect(callback).not.toHaveBeenCalled();
  });

  it('holds back a start while another delivery holds the gate, without counting a delivery', async () => {
    const { env, run, callback } = deliverySetup();
    run.acquireOrchestratorGate.mockResolvedValue({ status: 'busy' });
    const start = {
      ...envelope,
      body: stringify({ ...wake, runInput: { specVersion: SPEC_VERSION_SINGLE_ORCHESTRATOR } }),
      orchestratorGate: 'wait' as const,
    };
    await expect(deliverQueueMessage(env, 'secret', start, 1, 1)).resolves.toEqual({
      kind: 'suspend',
      timeoutSeconds: 1,
      held: true,
    });
    expect(run.acquireOrchestratorGate).toHaveBeenCalledWith(
      expect.objectContaining({ coalescible: false }),
    );
    expect(callback).not.toHaveBeenCalled();
  });

  it('re-runs the handler for coalesced wakes with the next delivery count and the same attempt', async () => {
    const { env, run, callback, header } = deliverySetup();
    run.releaseOrchestratorGate
      .mockResolvedValueOnce({ rerun: true, coalesced: true })
      .mockResolvedValueOnce({ rerun: false, coalesced: false });
    await expect(deliverQueueMessage(env, 'secret', envelope, 2, 3)).resolves.toEqual({
      kind: 'complete',
    });
    expect(callback).toHaveBeenCalledTimes(2);
    expect([header(0, 'x-vqs-delivery-count'), header(1, 'x-vqs-delivery-count')]).toEqual([
      '3',
      '4',
    ]);
    expect([header(0, 'x-vqs-message-attempt'), header(1, 'x-vqs-message-attempt')]).toEqual([
      '2',
      '2',
    ]);
    expect(header(1, 'x-vqs-invocation-started-at')).toBe(header(0, 'x-vqs-invocation-started-at'));
    expect(run.releaseOrchestratorGate).toHaveBeenLastCalledWith({
      messageId: envelope.messageId,
      rerun: true,
      leaseMs: ORCHESTRATOR_GATE_LEASE_MS,
    });
  });

  it('hands the message off once the re-run budget is spent', async () => {
    const { env, run, callback } = deliverySetup();
    // Wakes keep arriving: every release that may re-run does, until the
    // delivery stops asking.
    run.releaseOrchestratorGate.mockImplementation(async ({ rerun }) => ({
      rerun,
      coalesced: true,
    }));
    await expect(deliverQueueMessage(env, 'secret', envelope, 1, 1)).resolves.toEqual({
      kind: 'suspend',
      timeoutSeconds: 0,
      singleOrchestrator: true,
    });
    expect(callback).toHaveBeenCalledTimes(MAX_ORCHESTRATOR_RERUNS + 1);
    expect(run.releaseOrchestratorGate).toHaveBeenLastCalledWith(
      expect.objectContaining({ rerun: false }),
    );
  });

  it('releases the gate and hands off when the handler asks for a handoff', async () => {
    const { env, run, callback } = deliverySetup();
    callback.mockResolvedValue(
      Response.json({ timeoutSeconds: 0, singleOrchestrator: true }, { status: 503 }),
    );
    await expect(deliverQueueMessage(env, 'secret', envelope, 1, 1)).resolves.toEqual({
      kind: 'suspend',
      timeoutSeconds: 0,
      singleOrchestrator: true,
    });
    expect(run.releaseOrchestratorGate).toHaveBeenCalledWith({
      messageId: envelope.messageId,
      rerun: false,
    });
  });

  it('reports a re-run as a redelivery even when the consumer sent no delivery count', async () => {
    const { env, run, callback, header } = deliverySetup();
    run.releaseOrchestratorGate
      .mockResolvedValueOnce({ rerun: true, coalesced: true })
      .mockResolvedValueOnce({ rerun: false, coalesced: false });
    await deliverQueueMessage(env, 'secret', envelope, 1);
    expect(callback).toHaveBeenCalledTimes(2);
    expect([header(0, 'x-vqs-delivery-count'), header(1, 'x-vqs-delivery-count')]).toEqual([
      null,
      '2',
    ]);
  });

  it('hands off coalesced wakes when the holder ends with a permanent status', async () => {
    const { env, run, callback } = deliverySetup();
    callback.mockResolvedValue(new Response('conflict', { status: 409 }));
    run.releaseOrchestratorGate.mockResolvedValue({ rerun: false, coalesced: true });
    await expect(deliverQueueMessage(env, 'secret', envelope, 1, 1)).resolves.toEqual({
      kind: 'suspend',
      timeoutSeconds: 0,
      singleOrchestrator: true,
    });
    expect(run.releaseOrchestratorGate).toHaveBeenCalledWith(
      expect.objectContaining({ rerun: false }),
    );
  });

  it('leaves a spec 8 run ungated', async () => {
    const { env, run, callback } = deliverySetup();
    const { orchestratorGate: _gate, ...ungated } = envelope;
    const spec8 = { ...ungated, body: stringify({ runId: RUN_ID }) };
    await expect(deliverQueueMessage(env, 'secret', spec8, 1, 1)).resolves.toEqual({
      kind: 'complete',
    });
    expect(run.acquireOrchestratorGate).not.toHaveBeenCalled();
    expect(callback).toHaveBeenCalledOnce();
  });
});

describe('native consumer counting', () => {
  beforeEach(() => {
    vi.useFakeTimers({ now: 1_000_000 });
    vi.spyOn(console, 'error').mockImplementation(() => undefined);
  });
  afterEach(() => {
    vi.useRealTimers();
    vi.restoreAllMocks();
  });

  async function consume(result: QueueDeliveryResult, input: Partial<NativeQueueEnvelope> = {}) {
    const message = {
      body: JSON.stringify({ ...envelope, ...input }),
      attempts: 1,
      ack: vi.fn<() => void>(),
      retry: vi.fn<(options?: { delaySeconds?: number }) => void>(),
    };
    const env = {
      WORKFLOW_QUEUE: {
        send: vi.fn<QueueConsumerEnv['WORKFLOW_QUEUE']['send']>().mockResolvedValue(undefined),
      },
      WORLD_SERVICE: {
        deliver: vi.fn<QueueConsumerEnv['WORLD_SERVICE']['deliver']>().mockResolvedValue(result),
      },
      WORLD_SECRET: 'queue-secret',
    };
    await queueConsumer.queue({ messages: [message] }, env);
    expect(message.ack).toHaveBeenCalledOnce();
    const [body, options] = env.WORKFLOW_QUEUE.send.mock.calls[0] ?? [''];
    return {
      deliver: env.WORLD_SERVICE.deliver.mock.calls[0] ?? [],
      next: JSON.parse(body) as NativeQueueEnvelope,
      options,
    };
  }

  it('redelivers a handoff at once without counting an attempt', async () => {
    const { deliver, next, options } = await consume(
      { kind: 'suspend', timeoutSeconds: 0, singleOrchestrator: true },
      { deliveryFailures: 2, deliveryCount: 4 },
    );
    expect(deliver.slice(2)).toEqual([3, 5]);
    expect(next).toMatchObject({ deliveryFailures: 2, deliveryCount: 5, handoffCount: 1 });
    expect(next.suspensionCount ?? 0).toBe(0);
    expect(options).toEqual({ contentType: 'text', delaySeconds: 0 });
  });

  it("counts a spec 9 run's delayed redelivery as an attempt", async () => {
    const { next, options } = await consume(
      { kind: 'suspend', timeoutSeconds: 1, singleOrchestrator: true },
      { deliveryFailures: 2, deliveryCount: 4 },
    );
    expect(next).toMatchObject({ deliveryFailures: 3, deliveryCount: 5 });
    expect(options).toEqual({ contentType: 'text', delaySeconds: 1 });
  });

  it("keeps an earlier run's suspension out of the attempt count", async () => {
    const { next } = await consume({ kind: 'suspend', timeoutSeconds: 5 }, { deliveryFailures: 2 });
    expect(next).toMatchObject({ deliveryFailures: 2, deliveryCount: 3 });
  });

  it('does not count a message held back before its handler ran as a delivery', async () => {
    const { deliver, next } = await consume({ kind: 'suspend', timeoutSeconds: 1, held: true });
    expect(deliver[3]).toBe(1);
    expect(next).toMatchObject({ deliveryCount: 0 });
  });

  it('keeps handoffs and holds out of the suspension cap', async () => {
    const { next } = await consume(
      { kind: 'suspend', timeoutSeconds: 0, singleOrchestrator: true },
      { suspensionCount: MAX_QUEUE_SUSPENSIONS, handoffCount: 7 },
    );
    expect(next).toMatchObject({ suspensionCount: MAX_QUEUE_SUSPENSIONS, handoffCount: 8 });
    const held = await consume({ kind: 'suspend', timeoutSeconds: 1, held: true });
    expect(held.next).toMatchObject({ suspensionCount: 0, handoffCount: 1 });
  });

  it('counts deliveries of an envelope from before delivery counts', async () => {
    const { deliver } = await consume(
      { kind: 'suspend', timeoutSeconds: 1, held: true },
      { deliveryFailures: 1, suspensionCount: 2 },
    );
    expect(deliver[3]).toBe(4);
  });
});

const handlerQueue = () =>
  createQueue({ env: { WORKFLOW_QUEUE: createMockEnv().WORKFLOW_QUEUE }, deploymentId: 'dpl' });
const handlerRequest = (message: unknown, headers: Record<string, string> = {}) =>
  new Request('http://localhost', {
    method: 'POST',
    headers: {
      'content-type': 'application/json',
      'x-vqs-queue-name': '__wkf_workflow_spec9',
      'x-vqs-message-id': 'msg_handler',
      'x-vqs-message-attempt': '2',
      ...headers,
    },
    body: stringify(message),
  });

type FlowHandler = Parameters<ReturnType<typeof createQueue>['createQueueHandler']>[1];

describe('flow-route handler on a spec 9 run', () => {
  it('passes the delivery count and invocation start, and reports a handoff', async () => {
    const handler = vi.fn<FlowHandler>(async () => ({ timeoutSeconds: 0 }));
    const response = await handlerQueue().createQueueHandler(
      '__wkf_workflow_',
      handler,
    )(handlerRequest(wake, { 'x-vqs-delivery-count': '5', 'x-vqs-invocation-started-at': '1234' }));
    expect(handler).toHaveBeenCalledWith(wake, {
      attempt: 2,
      queueName: '__wkf_workflow_spec9',
      messageId: 'msg_handler',
      deliveryCount: 5,
      invocationStartedAt: 1234,
    });
    expect(response.status).toBe(503);
    await expect(response.json()).resolves.toEqual({ timeoutSeconds: 0, singleOrchestrator: true });
  });

  it("reads a zero delay on an earlier or unstamped run's message as 'continue at once'", async () => {
    const handler = vi.fn<FlowHandler>(async () => ({ timeoutSeconds: 0 }));
    for (const message of [
      { runId: RUN_ID, runSpecVersion: SPEC_VERSION_CURRENT },
      { runId: RUN_ID },
    ]) {
      const response = await handlerQueue().createQueueHandler(
        '__wkf_workflow_',
        handler,
      )(handlerRequest(message));
      expect(response.status).toBe(503);
      await expect(response.json()).resolves.toEqual({ timeoutSeconds: 0 });
    }
  });

  it('rejects a malformed delivery count', async () => {
    const handler = vi.fn<FlowHandler>(async () => undefined);
    const response = await handlerQueue().createQueueHandler(
      '__wkf_workflow_',
      handler,
    )(handlerRequest(wake, { 'x-vqs-delivery-count': '0' }));
    expect(response.status).toBe(400);
    expect(handler).not.toHaveBeenCalled();
  });
});
