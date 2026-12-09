/**
 * `Queue.queueBatch`: the client (test pump, native producer with and without
 * the batched route) and the worker's `/v1/queue/send-batch` route over the
 * real router and run cells.
 */
import type { ValidQueueName } from '@workflow/world';
import { afterAll, afterEach, beforeAll, beforeEach, describe, expect, it, vi } from 'vitest';
import { rpcParse, rpcStringify } from '../src/codec.js';
import { createWorld } from '../src/index.js';
import { createQueue, type CelldQueueProducer } from '../src/queue.js';
import {
  MAX_QUEUE_BATCH_MESSAGES,
  queueClaimName,
  type NativeQueueBatchEntry,
  type NativeQueueBatchSendResult,
  type NativeQueueEnvelope,
} from '../src/queue-protocol.js';
import { createRemoteEnv } from '../src/remote/namespaces.js';
import { CLEANUP_RECORD_KEY, type CleanupRecord } from '../src/retention.js';
import { createStorage } from '../src/storage.js';
import { startHarness, type Harness } from '../src/testing/http-harness.js';
import { parse } from '../src/vendor/shared/index.js';
import type { WorkflowRunDO } from '../src/worker/durable-objects/WorkflowRunDO.js';
import { createRouter, type DONamespaceLike, type WorkerEnv } from '../src/worker/router.js';

const SECRET = 'queue-batch-secret';
const QUEUE = '__wkf_workflow_batch' as ValidQueueName;

const originalVitest = process.env.VITEST;
const originalQueueMode = process.env.CELLD_QUEUE_MODE;

function useNativeQueue(): void {
  process.env.CELLD_QUEUE_MODE = 'native';
}

afterEach(() => {
  process.env.VITEST = originalVitest;
  if (originalQueueMode === undefined) delete process.env.CELLD_QUEUE_MODE;
  else process.env.CELLD_QUEUE_MODE = originalQueueMode;
  vi.restoreAllMocks();
  vi.unstubAllGlobals();
});

function requestPath(input: RequestInfo | URL): string {
  return new URL(input instanceof Request ? input.url : input).pathname;
}

/** A step message that carries its input, so the worker offloads it. */
function stepMessage(runId: string, stepId: string) {
  return {
    runId,
    stepId,
    stepName: 'step//./workflows/batch//add',
    stepInput: { input: new Uint8Array([1, 2, 3]) },
  };
}

function producer(overrides: Partial<CelldQueueProducer> = {}) {
  const sent: Array<{ envelope: NativeQueueEnvelope; options?: unknown }> = [];
  const batches: NativeQueueBatchEntry[][] = [];
  const send = vi.fn<CelldQueueProducer['send']>(async (envelope, options) => {
    sent.push({ envelope, options });
    return { messageId: envelope.messageId };
  });
  const queueProducer: CelldQueueProducer = {
    send,
    sendBatch: vi.fn<NonNullable<CelldQueueProducer['sendBatch']>>(async (entries) => {
      batches.push(entries);
      return entries.map(({ envelope }) => ({ messageId: envelope.messageId }));
    }),
    ...overrides,
  };
  return { queueProducer, send, sent, batches };
}

describe('queueBatch on the native producer (client)', () => {
  beforeEach(useNativeQueue);

  it('splits a wide batch into requests of at most the route ceiling, answering in input order', async () => {
    const { queueProducer, send, batches } = producer();
    const queue = createQueue({
      env: { WORKFLOW_QUEUE: queueProducer },
      deploymentId: 'd',
      baseUrl: 'http://app.internal',
    });
    const count = MAX_QUEUE_BATCH_MESSAGES * 2 + 5;
    const messages = Array.from({ length: count }, (_, index) => ({
      message: stepMessage('wrun_wide', `step_${index}`),
      opts: { idempotencyKey: `key_${index}` },
    }));

    const results = await queue.queueBatch!(QUEUE, messages);

    expect(batches.map((batch) => batch.length)).toEqual([
      MAX_QUEUE_BATCH_MESSAGES,
      MAX_QUEUE_BATCH_MESSAGES,
      5,
    ]);
    const envelopes = batches.flat().map((entry) => entry.envelope);
    expect(results).toEqual(envelopes.map((envelope) => ({ messageId: envelope.messageId })));
    expect(envelopes.map((envelope) => parse<{ stepId: string }>(envelope.body!).stepId)).toEqual(
      messages.map(({ message }) => message.stepId),
    );
    expect(envelopes.map((envelope) => envelope.idempotencyKey)).toEqual(
      messages.map(({ opts }) => opts.idempotencyKey),
    );
    // Monotonic IDs follow input order.
    expect(envelopes.map((e) => e.messageId).toSorted()).toEqual(envelopes.map((e) => e.messageId));
    expect(send).not.toHaveBeenCalled();
  });

  it('marks orchestrator messages and routes hintless ones as queue() does', async () => {
    const { queueProducer, send, batches } = producer();
    const resolveRunDeploymentId = vi
      .fn<(runId: string) => Promise<string | undefined>>()
      .mockResolvedValue('beta');
    const queue = createQueue({
      env: { WORKFLOW_QUEUE: queueProducer },
      deploymentId: 'stable',
      deploymentUrls: { stable: 'https://stable.internal', beta: 'https://beta.internal' },
      resolveRunDeploymentId,
    });
    const wake = { runId: 'wrun_gate', runSpecVersion: 9 };

    const batch = await queue.queueBatch!('__wkf_workflow_gate', [
      { message: wake },
      { message: wake, opts: { delaySeconds: 30 } },
    ]);
    await queue.queue('__wkf_workflow_gate', wake);

    expect(batch.every((result) => result.error === undefined)).toBe(true);
    const single = send.mock.calls[0][0];
    for (const { envelope } of batches[0]) {
      expect(envelope).toMatchObject({
        runId: 'wrun_gate',
        targetBaseUrl: 'https://beta.internal',
        orchestratorGate: single.orchestratorGate,
      });
    }
    expect(single.orchestratorGate).toBe('coalesce');
    expect(batches[0][1].envelope.notBefore).toBeGreaterThan(Date.now());
    expect(batches[0][1].options).toEqual({ delaySeconds: 30 });
    expect(resolveRunDeploymentId).toHaveBeenCalledOnce();
  });

  it('reports per-message failures, retryable or not, without throwing', async () => {
    const { queueProducer } = producer({
      sendBatch: async (entries) =>
        entries.map(({ envelope }, index): NativeQueueBatchSendResult => {
          if (index === 1) {
            return { error: { status: 410, name: 'RunExpiredError', message: 'expired' } };
          }
          if (index === 2) {
            return {
              error: { status: 503, name: 'QueuePublicationPending', message: 'pending' },
            };
          }
          return { messageId: envelope.messageId };
        }),
    });
    const resolveRunDeploymentId = vi
      .fn<(runId: string) => Promise<string | undefined>>()
      .mockRejectedValue(new Error('fleet unavailable'));
    const queue = createQueue({
      env: { WORKFLOW_QUEUE: queueProducer },
      deploymentId: 'stable',
      deploymentUrls: { stable: 'https://stable.internal' },
      resolveRunDeploymentId,
    });

    const results = await queue.queueBatch!(QUEUE, [
      { message: stepMessage('wrun_a', 'ok'), opts: { deploymentId: 'stable' } },
      { message: stepMessage('wrun_a', 'expired'), opts: { deploymentId: 'stable' } },
      { message: stepMessage('wrun_a', 'pending'), opts: { deploymentId: 'stable' } },
      // Invalid payload: never sent, never worth a retry.
      { message: { nope: true } as never },
      // Its run's deployment could not be looked up: worth a retry.
      { message: { runId: 'wrun_lookup', runSpecVersion: 9 } },
      { message: stepMessage('wrun_a', 'ok-2'), opts: { deploymentId: 'stable' } },
    ]);

    expect(results).toHaveLength(6);
    expect(results[0]).toEqual({ messageId: expect.stringMatching(/^msg_/) });
    expect(results[1]).toEqual({
      messageId: null,
      error: 'RunExpiredError: expired',
      retryable: false,
    });
    expect(results[2]).toMatchObject({ messageId: null, retryable: true });
    expect(results[3]).toMatchObject({ messageId: null, retryable: false });
    expect(results[4]).toMatchObject({
      messageId: null,
      error: 'Error: fleet unavailable',
      retryable: true,
    });
    expect(results[5]).toEqual({ messageId: expect.stringMatching(/^msg_/) });
  });

  it('answers every message of a failed request, and treats a short answer as a failure', async () => {
    const failing = createQueue({
      env: {
        WORKFLOW_QUEUE: producer({
          sendBatch: async () => {
            throw Object.assign(new Error('socket hang up'), { status: 502 });
          },
        }).queueProducer,
      },
      deploymentId: 'd',
    });
    expect(
      await failing.queueBatch!(QUEUE, [
        { message: stepMessage('wrun_f', 'a') },
        { message: stepMessage('wrun_f', 'b') },
      ]),
    ).toEqual([
      { messageId: null, error: 'Error: socket hang up', retryable: true },
      { messageId: null, error: 'Error: socket hang up', retryable: true },
    ]);

    const short = createQueue({
      env: {
        WORKFLOW_QUEUE: producer({
          sendBatch: async (entries) => [{ messageId: entries[0].envelope.messageId }],
        }).queueProducer,
      },
      deploymentId: 'd',
    });
    const results = await short.queueBatch!(QUEUE, [
      { message: stepMessage('wrun_s', 'a') },
      { message: stepMessage('wrun_s', 'b') },
    ]);
    expect(results[0].error).toBeUndefined();
    expect(results[1]).toMatchObject({ messageId: null, retryable: true });
  });

  it('sends one message per request without the batched route, or when the worker lost it', async () => {
    const { queueProducer, sent } = producer({ sendBatch: undefined });
    const queue = createQueue({ env: { WORKFLOW_QUEUE: queueProducer }, deploymentId: 'd' });
    const results = await queue.queueBatch!(QUEUE, [
      { message: stepMessage('wrun_old', 'a') },
      { message: stepMessage('wrun_old', 'b') },
    ]);
    expect(sent.map(({ envelope }) => envelope.messageId)).toEqual(
      results.map((result) => result.messageId),
    );

    const downgraded = producer({
      sendBatch: async () => {
        throw Object.assign(new Error('unknown queue operation'), { status: 404 });
      },
    });
    const fallback = createQueue({
      env: { WORKFLOW_QUEUE: downgraded.queueProducer },
      deploymentId: 'd',
    });
    const fellBack = await fallback.queueBatch!(QUEUE, [{ message: stepMessage('wrun_old', 'c') }]);
    expect(fellBack[0].error).toBeUndefined();
    expect(downgraded.sent).toHaveLength(1);
  });
});

describe('queueBatch on the test pump', () => {
  it('dedupes keys inside one batch and against an earlier send, in input order', async () => {
    process.env.VITEST = 'true';
    const send = vi.fn<CelldQueueProducer['send']>();
    const queue = createQueue({ env: { WORKFLOW_QUEUE: { send } }, deploymentId: 'd' });
    const earlier = await queue.queue(QUEUE, stepMessage('wrun_pump', 'a'), {
      idempotencyKey: 'a',
    });

    const results = await queue.queueBatch!(QUEUE, [
      { message: stepMessage('wrun_pump', 'a'), opts: { idempotencyKey: 'a' } },
      { message: stepMessage('wrun_pump', 'b'), opts: { idempotencyKey: 'b' } },
      { message: { invalid: true } as never },
      { message: stepMessage('wrun_pump', 'b'), opts: { idempotencyKey: 'b' } },
      { message: stepMessage('wrun_pump', 'c') },
    ]);

    expect(results[0]).toEqual({ messageId: earlier.messageId });
    expect(results[1].messageId).toMatch(/^msg_/);
    expect(results[1].messageId).not.toBe(earlier.messageId);
    expect(results[2]).toMatchObject({ messageId: null, retryable: false });
    expect(results[3]).toEqual(results[1]);
    expect(results[4].messageId).toMatch(/^msg_/);
    expect(send).not.toHaveBeenCalled();
  });

  it('delivers every message it accepted', async () => {
    process.env.VITEST = 'true';
    const delivered: string[] = [];
    vi.stubGlobal(
      'fetch',
      vi.fn<typeof fetch>(async (_url, init) => {
        delivered.push(new Headers(init?.headers).get('x-vqs-message-id')!);
        return new Response(null, { status: 204 });
      }),
    );
    const queue = createQueue({
      env: { WORKFLOW_QUEUE: { send: vi.fn<CelldQueueProducer['send']>() } },
      deploymentId: 'd',
      baseUrl: 'http://app.internal',
    });
    await queue.start();
    const results = await queue.queueBatch!(QUEUE, [
      { message: stepMessage('wrun_deliver', 'a'), opts: { idempotencyKey: 'deliver-a' } },
      { message: stepMessage('wrun_deliver', 'b'), opts: { idempotencyKey: 'deliver-b' } },
    ]);
    await vi.waitFor(() => expect(delivered).toHaveLength(2));
    expect(delivered).toEqual(results.map((result) => result.messageId));
  });
});

describe('/v1/queue/send-batch over the wire', () => {
  let harness: Harness;
  const requests: string[] = [];
  const transport = () => ({
    fleetUrl: harness.url,
    secret: SECRET,
    fetchImpl: async (input: RequestInfo | URL, init?: RequestInit) => {
      requests.push(requestPath(input));
      return fetch(input, init);
    },
  });

  beforeAll(async () => {
    harness = await startHarness({ secret: SECRET });
  });
  afterAll(async () => {
    await harness.close();
  });
  beforeEach(() => {
    useNativeQueue();
    requests.length = 0;
  });

  async function createRun(workflowName: string): Promise<string> {
    const remote = createRemoteEnv({ fleetUrl: harness.url, secret: SECRET });
    const storage = createStorage({
      env: { WORKFLOW_DB: remote.WORKFLOW_DB, WORKFLOW_INDEX: remote.WORKFLOW_INDEX },
      deploymentId: 'queue-batch',
    });
    const created = await storage.events.create(null, {
      eventType: 'run_created',
      eventData: { deploymentId: 'queue-batch', workflowName, input: [] },
    });
    return created.run.runId;
  }

  function batchQueue() {
    const remote = createRemoteEnv(transport(), false, { queueBatch: true });
    return createQueue({
      env: { WORKFLOW_QUEUE: remote.WORKFLOW_QUEUE },
      deploymentId: 'queue-batch',
      baseUrl: 'http://app.internal',
    });
  }

  it('advertises the route in the capability probe, and the World uses it', async () => {
    const response = await fetch(`${harness.url}/v1/index/hooks/start-capability`, {
      method: 'POST',
      headers: { authorization: `Bearer ${SECRET}`, 'content-type': 'application/json' },
      body: rpcStringify([]),
    });
    expect(rpcParse(await response.text())).toMatchObject({ queueBatch: true });

    const world = await createWorld({ fleetUrl: harness.url, secret: SECRET });
    const runId = await createRun('probe');
    const before = harness.queuePublications.length;
    const send = vi.spyOn(globalThis, 'fetch');
    const results = await world.queueBatch!(QUEUE, [
      { message: stepMessage(runId, 'a') },
      { message: stepMessage(runId, 'b') },
    ]);
    expect(results.every((result) => result.error === undefined)).toBe(true);
    expect(harness.queuePublications.length - before).toBe(2);
    const paths = send.mock.calls.map(([input]) => requestPath(input));
    expect(paths.filter((path) => path.startsWith('/v1/queue/'))).toEqual(['/v1/queue/send-batch']);
  });

  it('keeps one message per request against a worker that does not advertise the route', async () => {
    const runId = await createRun('older-worker');
    const queue = createQueue({
      env: { WORKFLOW_QUEUE: createRemoteEnv(transport()).WORKFLOW_QUEUE },
      deploymentId: 'queue-batch',
    });
    const results = await queue.queueBatch!(QUEUE, [
      { message: stepMessage(runId, 'a') },
      { message: stepMessage(runId, 'b') },
    ]);
    expect(results.every((result) => result.error === undefined)).toBe(true);
    expect(requests).toEqual(['/v1/queue/send', '/v1/queue/send']);
  });

  it('offloads a fan-out in one request with one run-cell call per stage', async () => {
    const runId = await createRun('fan-out');
    const cell = harness.fleet.cell('runs', runId);
    const run = cell.instance as WorkflowRunDO;
    const spies = {
      reserve: vi.spyOn(run, 'reserveRunQueueMessage'),
      reserveMany: vi.spyOn(run, 'reserveRunQueueMessages'),
      register: vi.spyOn(run, 'registerQueuePayload'),
      registerMany: vi.spyOn(run, 'registerQueuePayloads'),
      finalize: vi.spyOn(run, 'finalizeQueuePayload'),
      finalizeMany: vi.spyOn(run, 'finalizeQueuePayloads'),
      confirm: vi.spyOn(run, 'confirmRunQueueMessagePublication'),
      confirmMany: vi.spyOn(run, 'confirmRunQueueMessagePublications'),
    };
    const before = harness.queuePublications.length;
    const messages = Array.from({ length: 16 }, (_, index) => ({
      message: stepMessage(runId, `step_${index}`),
      opts: { idempotencyKey: `fan-out-${index}` },
    }));

    const results = await batchQueue().queueBatch!(QUEUE, messages);

    expect(requests).toEqual(['/v1/queue/send-batch']);
    const published = harness.queuePublications
      .slice(before)
      .map(({ body }) => JSON.parse(body) as NativeQueueEnvelope);
    expect(published).toHaveLength(16);
    // celld's Queue ordering is not the contract, input order of results is.
    const byId = new Map(published.map((envelope) => [envelope.messageId, envelope]));
    for (const [index, result] of results.entries()) {
      const envelope = byId.get(result.messageId!)!;
      expect(envelope).toMatchObject({
        runId,
        claimScope: 'run',
        idempotencyKey: `fan-out-${index}`,
        payloadKey: `workflow-queue/${runId}/${result.messageId}`,
      });
      expect(envelope).not.toHaveProperty('body');
      expect(
        parse<{ stepId: string }>(harness.queuePayloads.get(envelope.payloadKey!)!).stepId,
      ).toBe(`step_${index}`);
    }
    for (const name of ['reserveMany', 'registerMany', 'finalizeMany', 'confirmMany'] as const) {
      expect(spies[name]).toHaveBeenCalledOnce();
      expect(spies[name].mock.calls[0][0]).toHaveLength(16);
    }
    for (const name of ['reserve', 'register', 'finalize', 'confirm'] as const) {
      expect(spies[name]).not.toHaveBeenCalled();
    }
    // Reservations are confirmed: a resend is answered from them.
    const resent = await batchQueue().queueBatch!(QUEUE, messages);
    expect(resent).toEqual(results);
    expect(harness.queuePublications.length - before).toBe(16);
  });

  it('dedupes an idempotency key inside one batch and against an earlier send', async () => {
    const runId = await createRun('dedupe');
    const queue = batchQueue();
    const earlier = await queue.queue(QUEUE, stepMessage(runId, 'a'), { idempotencyKey: 'a' });
    const before = harness.queuePublications.length;

    const results = await queue.queueBatch!(QUEUE, [
      { message: stepMessage(runId, 'a'), opts: { idempotencyKey: 'a' } },
      { message: stepMessage(runId, 'b'), opts: { idempotencyKey: 'b' } },
      { message: stepMessage(runId, 'b'), opts: { idempotencyKey: 'b' } },
      // Same key on another queue is another claim.
      {
        message: stepMessage(runId, 'a'),
        opts: { idempotencyKey: 'a' },
      },
    ]);

    expect(results[0]).toEqual({ messageId: earlier.messageId });
    expect(results[1].error).toBeUndefined();
    expect(results[2]).toEqual(results[1]);
    expect(results[3]).toEqual({ messageId: earlier.messageId });
    expect(harness.queuePublications.length - before).toBe(1);
    expect(
      Array.from(harness.fleet.cell('runs', runId).storage.data.keys()).filter((key) =>
        key.includes(queueClaimName(QUEUE, 'b')),
      ),
    ).toHaveLength(1);
  });

  it("fails only an expired run's messages, and publishes the rest", async () => {
    const live = await createRun('live');
    const expired = await createRun('expired');
    const now = Date.now();
    harness.fleet.cell('runs', expired).storage.data.set(CLEANUP_RECORD_KEY, {
      version: 1,
      runId: expired,
      workflowName: 'expired',
      createdAt: new Date(now - 2_000),
      completedAt: new Date(now - 1_000),
      terminalStatus: 'completed',
      dueAt: new Date(now - 500),
      phase: 'payload',
      generation: 0,
      attempts: 0,
      deletedPayloadKeys: 0,
      deletedStreams: 0,
      deletedQueuePayloads: 0,
    } satisfies CleanupRecord);
    const before = harness.queuePublications.length;

    const results = await batchQueue().queueBatch!(QUEUE, [
      { message: stepMessage(live, 'a'), opts: { idempotencyKey: 'live-a' } },
      { message: stepMessage(expired, 'a'), opts: { idempotencyKey: 'expired-a' } },
      // Unkeyed and offloaded: refused by payload registration.
      { message: stepMessage(expired, 'b') },
      // Unkeyed and inline: refused by the run's admission check.
      { message: { runId: expired, stepId: 'c' } },
      { message: stepMessage(live, 'b') },
    ]);

    expect(results.map((result) => result.error === undefined)).toEqual([
      true,
      false,
      false,
      false,
      true,
    ]);
    for (const index of [1, 2, 3]) {
      expect(results[index]).toMatchObject({
        error: expect.stringMatching(/^RunExpiredError: /),
        retryable: false,
      });
    }
    expect(harness.queuePublications.length - before).toBe(2);
    expect(Array.from(harness.queuePayloads.keys()).filter((key) => key.includes(expired))).toEqual(
      [],
    );
  });
});

function routeEnvelope(messageId: string, extra: Partial<NativeQueueEnvelope> = {}) {
  return {
    version: 1 as const,
    messageId,
    queueName: '__wkf_step_route',
    targetBaseUrl: 'https://app.internal',
    body: rpcStringify({ stepId: messageId }),
    ...extra,
  };
}

describe('/v1/queue/send-batch route', () => {
  function route(env: Partial<WorkerEnv>) {
    const router = createRouter({ WORLD_SECRET: SECRET, ...env } as WorkerEnv);
    return async (args: unknown[]) => {
      const response = await router(
        new Request('https://world.internal/v1/queue/send-batch', {
          method: 'POST',
          headers: { authorization: `Bearer ${SECRET}`, 'content-type': 'application/json' },
          body: rpcStringify(args),
        }),
      );
      return { status: response.status, body: rpcParse<unknown>(await response.text()) };
    };
  }

  const claimCells: DONamespaceLike = {
    idFromName: (name) => ({ toString: () => name }),
    get: () => ({
      reserveQueueMessage: async ({ messageId }: { messageId: string }) => ({
        admitted: true,
        messageId,
      }),
      confirmQueueMessagePublication: async () => undefined,
      abandonQueueMessageReservation: vi.fn<(messageId: string) => Promise<void>>(),
    }),
  };

  it('refuses an empty, oversized or misshapen request as a whole', async () => {
    const send = route({
      WORKFLOW_QUEUE: { send: vi.fn<WorkerEnv['WORKFLOW_QUEUE']['send']>() },
      WORKFLOW_DB: claimCells,
    });
    expect((await send([[]])).status).toBe(400);
    expect((await send([{}])).status).toBe(400);
    expect((await send([[], []])).status).toBe(400);
    const tooMany = Array.from({ length: MAX_QUEUE_BATCH_MESSAGES + 1 }, (_, index) => ({
      envelope: routeEnvelope(`msg_${index}`),
    }));
    expect((await send([tooMany])).status).toBe(400);
  });

  it('answers a malformed entry and a failed publication per message', async () => {
    const brokerSend = vi.fn<WorkerEnv['WORKFLOW_QUEUE']['send']>(async (body) => {
      if (JSON.parse(body).messageId === 'msg_broker_down') throw new Error('broker down');
    });
    const send = route({ WORKFLOW_QUEUE: { send: brokerSend }, WORKFLOW_DB: claimCells });

    const { status, body } = await send([
      [
        { envelope: routeEnvelope('msg_ok', { idempotencyKey: 'k1' }) },
        { envelope: { version: 2 } },
        null,
        { envelope: routeEnvelope('msg_broker_down', { idempotencyKey: 'k2' }) },
        {
          envelope: routeEnvelope('msg_late', { idempotencyKey: 'k3' }),
          options: { delaySeconds: 4 },
        },
      ],
    ]);

    expect(status).toBe(200);
    expect(body).toEqual([
      { messageId: 'msg_ok' },
      { error: { status: 400, name: 'BadRequest', message: expect.any(String) } },
      { error: { status: 400, name: 'BadRequest', message: expect.any(String) } },
      { error: { status: 500, name: 'Error', message: 'broker down' } },
      { messageId: 'msg_late' },
    ]);
    expect(brokerSend).toHaveBeenCalledWith(expect.stringContaining('msg_late'), {
      contentType: 'text',
      delaySeconds: 4,
    });
  });
});

describe('grouped run-cell queue methods', () => {
  let harness: Harness;
  beforeAll(async () => {
    harness = await startHarness({ secret: SECRET });
  });
  afterAll(async () => {
    await harness.close();
  });

  it('reserves claims in order, each seeing the ones before it', async () => {
    const remote = createRemoteEnv({ fleetUrl: harness.url, secret: SECRET });
    const storage = createStorage({
      env: { WORKFLOW_DB: remote.WORKFLOW_DB, WORKFLOW_INDEX: remote.WORKFLOW_INDEX },
      deploymentId: 'grouped',
    });
    const { run } = await storage.events.create(null, {
      eventType: 'run_created',
      eventData: { deploymentId: 'grouped', workflowName: 'grouped', input: [] },
    });
    const cell = harness.fleet.cell('runs', run.runId).instance as WorkflowRunDO;
    const claimName = queueClaimName(QUEUE, 'same');
    const expiresAt = Date.now() + 60_000;

    expect(
      await cell.reserveRunQueueMessages([
        { claimName, messageId: 'msg_1', expiresAt, publicationPending: true },
        { claimName, messageId: 'msg_2', expiresAt, publicationPending: true },
        {
          claimName: queueClaimName(QUEUE, 'other'),
          messageId: 'msg_3',
          expiresAt,
          publicationPending: true,
        },
      ]),
    ).toEqual([
      { ok: true, scope: 'run', admitted: true, messageId: 'msg_1' },
      {
        ok: true,
        scope: 'run',
        admitted: false,
        messageId: 'msg_1',
        publicationPending: true,
      },
      { ok: true, scope: 'run', admitted: true, messageId: 'msg_3' },
    ]);
    await cell.confirmRunQueueMessagePublications([
      { claimName, messageId: 'msg_1', expiresAt: expiresAt + 1 },
      { claimName, messageId: 'msg_unknown', expiresAt: expiresAt + 2 },
    ]);
    expect(await cell.reserveRunQueueMessage({ claimName, messageId: 'msg_4', expiresAt })).toEqual(
      { ok: true, scope: 'run', admitted: false, messageId: 'msg_1' },
    );
    await expect(
      cell.reserveRunQueueMessages([{ claimName: 'nope', messageId: 'm', expiresAt }]),
    ).rejects.toThrow(TypeError);
    expect(await cell.finalizeQueuePayloads(['msg_missing'])).toEqual([
      { ok: false, message: expect.stringMatching(/removed before publication/) },
    ]);
  });
});
