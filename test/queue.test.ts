/**
 * Queue tests, derived from world-cloudflare's queue.test.ts (Apache-2.0,
 * see NOTICE) and adapted for the celld design: the producer publishes into
 * celld's native Queue binding, and the handler speaks the
 * single x-vqs dialect with permanent-error statuses.
 */
import { SPEC_VERSION_CURRENT, type ValidQueueName } from '@workflow/world';
import { WorkflowWorldError } from '@workflow/errors';
import { afterEach, beforeEach, describe, expect, it, vi } from 'vitest';
import { createQueue } from '../src/queue.js';
import type { CallbackTokenVerifier } from '../src/callback-oidc.js';
import { parse, stringify } from '../src/vendor/shared/index.js';
import { clearMockData, createMockEnv, recordedEnqueues } from '../src/test-mocks.js';
import { MAX_QUEUE_SCHEDULE_TIMESTAMP_MS } from '../src/lifecycle.js';
import { isInlineRunBody, MAX_INLINE_RUN_BODY_BYTES } from '../src/queue-protocol.js';
import { MAX_QUEUE_DELAY_SECONDS } from '../src/validation.js';

const WORKFLOW_PAYLOAD = { runId: 'wrun_queue_test' };

function vqsRequest(
  message: unknown,
  headers: Record<string, string> = {
    'x-vqs-queue-name': 'workflow:test-queue',
    'x-vqs-message-id': 'msg_test',
    'x-vqs-message-attempt': '1',
  },
): Request {
  return new Request('http://localhost', {
    method: 'POST',
    headers: { 'content-type': 'application/json', ...headers },
    body: stringify(message),
  });
}

function deliveryHeaders(extra: Record<string, string> = {}): Record<string, string> {
  return {
    'x-vqs-queue-name': 'workflow:test-queue',
    'x-vqs-message-id': 'msg_test',
    'x-vqs-message-attempt': '1',
    ...extra,
  };
}

type QueueMessageHandler = Parameters<ReturnType<typeof createQueue>['createQueueHandler']>[1];

describe('Queue (celld native Queue integration)', () => {
  let mockEnv: ReturnType<typeof createMockEnv>;
  let queue: ReturnType<typeof createQueue>;

  const originalVitest = process.env.VITEST;
  const originalNodeEnv = process.env.NODE_ENV;

  beforeEach(() => {
    clearMockData();
    mockEnv = createMockEnv();
  });

  afterEach(() => {
    vi.useRealTimers();
    process.env.VITEST = originalVitest;
    process.env.NODE_ENV = originalNodeEnv;
    vi.unstubAllGlobals();
    vi.clearAllMocks();
  });

  it.each([
    ['httpTimeoutMs', 0],
    ['httpTimeoutMs', 300_001],
    ['maxAttempts', 0],
    ['backoffDelayMs', -1],
    ['backoffDelayMs', 1.5],
    ['backoffDelayMs', 60_001],
  ] as const)('rejects invalid queue option %s=%s', (name, value) => {
    expect(() =>
      createQueue({
        env: { WORKFLOW_QUEUE: mockEnv.WORKFLOW_QUEUE },
        deploymentId: 'test-deployment',
        [name]: value,
      }),
    ).toThrow(name);
  });

  it('requires the queue binding before constructing the queue', () => {
    expect(() =>
      createQueue({
        env: {} as { WORKFLOW_QUEUE: typeof mockEnv.WORKFLOW_QUEUE },
        deploymentId: 'test-deployment',
      }),
    ).toThrow(/missing WORKFLOW_QUEUE/);
  });

  describe('queue() - Production Mode', () => {
    beforeEach(() => {
      delete process.env.VITEST;
      process.env.NODE_ENV = 'production';

      queue = createQueue({
        env: { WORKFLOW_QUEUE: mockEnv.WORKFLOW_QUEUE },
        deploymentId: 'test-deployment',
        baseUrl: 'http://app.internal:3000',
      });
    });

    it('publishes a native queue envelope with a tagged-JSON body', async () => {
      const queueName = '__wkf_workflow_test' as ValidQueueName;
      const message = { runId: 'wrun_test_message', stepId: 'step_test' };

      const result = await queue.queue(queueName, message);

      expect(recordedEnqueues).toHaveLength(1);
      const enq = recordedEnqueues[0].envelope;
      expect(enq.version).toBe(1);
      expect(enq.queueName).toBe(queueName);
      expect(enq.messageId).toMatch(/^msg_/);
      expect(parse(enq.body!)).toEqual(message);
      expect(enq.targetBaseUrl).toBe('http://app.internal:3000');
      expect(enq.runId).toBe(message.runId);
      expect(result.messageId).toBe(enq.messageId);
    });

    it('refuses a foreign deployment without a trusted route', async () => {
      await expect(
        queue.queue('__wkf_workflow_test', WORKFLOW_PAYLOAD, { deploymentId: 'beta' }),
      ).rejects.toThrow(/no callback URL configured/);
      expect(recordedEnqueues).toHaveLength(0);
    });

    it('snapshots a configured immutable destination for a cross-deployment hook wake', async () => {
      const routed = createQueue({
        env: { WORKFLOW_QUEUE: mockEnv.WORKFLOW_QUEUE },
        deploymentId: 'stable',
        baseUrl: 'https://current.internal',
        deploymentUrls: {
          stable: 'https://stable.internal/',
          'celld-default': 'https://beta.internal/',
        },
      });
      const message = {
        runId: 'wrun_old',
        hookInput: {
          deploymentId: 'celld-default',
          resumeId: 'resume_old',
          hookId: 'hook_old',
          token: 'token_old',
          payload: true,
          payloadDigest: 'digest_old',
        },
      };
      await routed.queue('__wkf_workflow_test', message, {
        deploymentId: 'celld-default',
        idempotencyKey: 'old-hook',
        delaySeconds: 12,
      });
      expect(recordedEnqueues[0].envelope.targetBaseUrl).toBe('https://beta.internal');
      expect(recordedEnqueues[0].envelope.idempotencyKey).toBe('old-hook');
      expect(recordedEnqueues[0].envelope.notBefore).toBeDefined();
    });

    it("routes a run's hintless message to the deployment its stored run is pinned to", async () => {
      const resolveRunDeploymentId = vi
        .fn<(runId: string) => Promise<string | undefined>>()
        .mockImplementation(async (runId) => (runId === 'wrun_old' ? 'celld-default' : undefined));
      const routed = createQueue({
        env: { WORKFLOW_QUEUE: mockEnv.WORKFLOW_QUEUE },
        deploymentId: 'stable',
        deploymentUrls: {
          stable: 'https://stable.internal/',
          'celld-default': 'https://beta.internal/',
        },
        resolveRunDeploymentId,
      });
      // A spec 9 wake names only its run.
      const wake = { runId: 'wrun_old', runSpecVersion: 9 };
      await routed.queue('__wkf_workflow_test', wake);
      await routed.queue('__wkf_workflow_test', wake);
      expect(recordedEnqueues.map((entry) => entry.envelope.targetBaseUrl)).toEqual([
        'https://beta.internal',
        'https://beta.internal',
      ]);
      // A run's deployment never changes, so one lookup serves its life.
      expect(resolveRunDeploymentId).toHaveBeenCalledOnce();
      await expect(
        routed.queue('__wkf_workflow_test', { runId: 'wrun_missing', runSpecVersion: 9 }),
      ).rejects.toThrow(/no deployment routing hint/);
      expect(recordedEnqueues).toHaveLength(2);
    });

    it('refuses unknown or conflicting mapped deployment IDs before publication', async () => {
      const routed = createQueue({
        env: { WORKFLOW_QUEUE: mockEnv.WORKFLOW_QUEUE },
        deploymentId: 'stable',
        deploymentUrls: { stable: 'https://stable.internal' },
      });
      await expect(
        routed.queue('__wkf_workflow_test', WORKFLOW_PAYLOAD, { deploymentId: 'unknown' }),
      ).rejects.toThrow(/no callback URL/);
      await expect(
        routed.queue(
          '__wkf_workflow_test',
          {
            runId: 'wrun_old',
            runInput: { deploymentId: 'stable', input: [], workflowName: 'old', specVersion: 8 },
          },
          { deploymentId: 'celld-default' },
        ),
      ).rejects.toThrow(/disagree/);
      expect(recordedEnqueues).toHaveLength(0);
    });

    it('preserves the workflow queue name', async () => {
      await queue.queue('__wkf_workflow_test', WORKFLOW_PAYLOAD);
      expect(recordedEnqueues[0].envelope.queueName).toBe('__wkf_workflow_test');
    });

    it('should include the idempotency key in the enqueue request', async () => {
      const idempotencyKey = 'unique-key-123';
      await queue.queue('__wkf_workflow_test', WORKFLOW_PAYLOAD, { idempotencyKey });
      expect(recordedEnqueues[0].envelope.idempotencyKey).toBe(idempotencyKey);
    });

    it('passes native delay and preserves the absolute delivery deadline', async () => {
      vi.useFakeTimers({ now: 1_000_000 });
      await queue.queue('__wkf_workflow_test', WORKFLOW_PAYLOAD, { delaySeconds: 42 });
      expect(recordedEnqueues[0].options).toEqual({ delaySeconds: 42 });
      expect(recordedEnqueues[0].envelope.notBefore).toBe(1_042_000);
    });

    it.each([-1, 1.5, Number.NaN, Number.POSITIVE_INFINITY, MAX_QUEUE_DELAY_SECONDS + 1])(
      'rejects invalid delaySeconds %s before enqueue',
      async (delaySeconds) => {
        await expect(
          queue.queue('__wkf_workflow_test', WORKFLOW_PAYLOAD, { delaySeconds }),
        ).rejects.toThrow(/delaySeconds/);
        expect(recordedEnqueues).toHaveLength(0);
      },
    );

    it('rejects a malformed queue payload before resolving a cell', async () => {
      await expect(queue.queue('__wkf_workflow_test', {} as never)).rejects.toMatchObject({
        status: 422,
      });
      expect(recordedEnqueues).toHaveLength(0);
    });

    it('should generate unique monotonic message IDs', async () => {
      const first = await queue.queue('__wkf_workflow_test', WORKFLOW_PAYLOAD);
      const second = await queue.queue('__wkf_workflow_test', WORKFLOW_PAYLOAD);

      expect(first.messageId).toMatch(/^msg_/);
      expect(second.messageId).toMatch(/^msg_/);
      expect(first.messageId).not.toBe(second.messageId);
    });

    it('deduplicates production messages on idempotencyKey while inflight', async () => {
      const first = await queue.queue(
        '__wkf_workflow_a',
        { ...WORKFLOW_PAYLOAD, stepId: 'step_1' },
        { idempotencyKey: 'step-abc' },
      );
      const second = await queue.queue(
        '__wkf_workflow_a',
        { ...WORKFLOW_PAYLOAD, stepId: 'step_1' },
        { idempotencyKey: 'step-abc' },
      );

      expect(second.messageId).toBe(first.messageId);
      expect(recordedEnqueues).toHaveLength(1);
      expect(recordedEnqueues[0].envelope.idempotencyKey).toBe('step-abc');
    });

    it('should round-trip Uint8Array payloads (binary-safe transport)', async () => {
      const input = new Uint8Array([0, 1, 2, 250, 251, 252]);
      await queue.queue('__wkf_workflow_test', {
        runId: 'wrun_1',
        runInput: {
          input,
          deploymentId: 'd',
          workflowName: 'w',
          specVersion: SPEC_VERSION_CURRENT,
        },
      });

      const body = parse<{ runInput: { input: Uint8Array } }>(recordedEnqueues[0].envelope.body!);
      expect(body.runInput.input).toBeInstanceOf(Uint8Array);
      expect(Array.from(body.runInput.input)).toEqual([0, 1, 2, 250, 251, 252]);
    });
  });

  describe('queue() - Test Mode', () => {
    beforeEach(() => {
      process.env.VITEST = 'true';
      queue = createQueue({
        env: { WORKFLOW_QUEUE: mockEnv.WORKFLOW_QUEUE },
        deploymentId: 'test-deployment',
      });
    });

    it('should not publish to the native Queue in test mode', async () => {
      await queue.queue('__wkf_workflow_q', WORKFLOW_PAYLOAD);
      expect(recordedEnqueues).toHaveLength(0);
    });

    it('should detect test mode from NODE_ENV', async () => {
      delete process.env.VITEST;
      process.env.NODE_ENV = 'test';

      queue = createQueue({
        env: { WORKFLOW_QUEUE: mockEnv.WORKFLOW_QUEUE },
        deploymentId: 'test-deployment',
      });

      await queue.queue('__wkf_workflow_q', WORKFLOW_PAYLOAD);
      expect(recordedEnqueues).toHaveLength(0);
    });

    it('should dedup messages on idempotencyKey while inflight', async () => {
      const first = await queue.queue(
        '__wkf_workflow_a',
        { ...WORKFLOW_PAYLOAD, stepId: 'step_1' },
        { idempotencyKey: 'step-abc' },
      );
      const second = await queue.queue(
        '__wkf_workflow_a',
        { ...WORKFLOW_PAYLOAD, stepId: 'step_1' },
        { idempotencyKey: 'step-abc' },
      );

      expect(second.messageId).toBe(first.messageId);

      const third = await queue.queue(
        '__wkf_workflow_a',
        { ...WORKFLOW_PAYLOAD, stepId: 'step_2' },
        { idempotencyKey: 'step-other' },
      );
      expect(third.messageId).not.toBe(first.messageId);
    });

    it('should cancel an unused successful callback response body', async () => {
      const cancel = vi.fn<(reason?: unknown) => void>();
      const fetchStub = vi.fn<typeof fetch>().mockResolvedValue(
        new Response(
          new ReadableStream({
            cancel,
          }),
          { status: 200 },
        ),
      );
      vi.stubGlobal('fetch', fetchStub);

      await queue.start();
      await queue.queue('__wkf_workflow_q', WORKFLOW_PAYLOAD);

      await vi.waitFor(() => expect(cancel).toHaveBeenCalledOnce());
    });

    it('chunks waits beyond the host timer ceiling without early delivery', async () => {
      vi.useFakeTimers({ now: Date.now() });
      const fetchStub = vi
        .fn<typeof fetch>()
        .mockResolvedValue(new Response(null, { status: 204 }));
      vi.stubGlobal('fetch', fetchStub);
      const delaySeconds = Math.floor(0x7fffffff / 1000) + 2;

      await queue.start();
      await queue.queue('__wkf_workflow_q', WORKFLOW_PAYLOAD, { delaySeconds });
      await vi.advanceTimersByTimeAsync(0x7fffffff);
      expect(fetchStub).not.toHaveBeenCalled();
      await vi.advanceTimersByTimeAsync(delaySeconds * 1000 - 0x7fffffff - 1);
      expect(fetchStub).not.toHaveBeenCalled();
      await vi.advanceTimersByTimeAsync(1);
      await vi.waitFor(() => expect(fetchStub).toHaveBeenCalledOnce());
    });

    it('delivers at the exact admissible queue boundary and rejects one second beyond it', async () => {
      const startTime = MAX_QUEUE_SCHEDULE_TIMESTAMP_MS - 1_000;
      vi.useFakeTimers({ now: startTime });
      const fetchStub = vi
        .fn<typeof fetch>()
        .mockResolvedValue(new Response(null, { status: 204 }));
      vi.stubGlobal('fetch', fetchStub);

      await queue.start();
      await queue.queue('__wkf_workflow_q', WORKFLOW_PAYLOAD, { delaySeconds: 1 });
      await expect(
        queue.queue('__wkf_workflow_q', WORKFLOW_PAYLOAD, { delaySeconds: 2 }),
      ).rejects.toThrow(/delaySeconds/);
      await vi.advanceTimersByTimeAsync(999);
      expect(fetchStub).not.toHaveBeenCalled();
      await vi.advanceTimersByTimeAsync(1);
      await vi.waitFor(() => expect(fetchStub).toHaveBeenCalledOnce());
    });
  });

  describe('createQueueHandler() (single x-vqs dialect)', () => {
    beforeEach(() => {
      queue = createQueue({
        env: { WORKFLOW_QUEUE: mockEnv.WORKFLOW_QUEUE },
        deploymentId: 'test-deployment',
      });
    });

    it('should invoke handler with the parsed message and metadata', async () => {
      const handler = vi.fn<QueueMessageHandler>().mockResolvedValue(undefined);
      const queueHandler = queue.createQueueHandler('workflow:', handler);

      const response = await queueHandler(
        vqsRequest({ runId: 'wrun_handler', stepId: 'step_handler' }),
      );

      expect(response.status).toBe(204);
      expect(response.body).toBeNull();
      await expect(response.text()).resolves.toBe('');
      expect(handler).toHaveBeenCalledOnce();
      expect(handler).toHaveBeenCalledWith(
        { runId: 'wrun_handler', stepId: 'step_handler' },
        expect.objectContaining({
          queueName: 'workflow:test-queue',
          attempt: 1,
          messageId: 'msg_test',
        }),
      );
    });

    it('should revive Uint8Array payloads before invoking the handler', async () => {
      const handler = vi.fn<QueueMessageHandler>().mockResolvedValue(undefined);
      const queueHandler = queue.createQueueHandler('workflow:', handler);

      const input = new Uint8Array([9, 8, 7]);
      const response = await queueHandler(
        vqsRequest({
          runId: 'wrun_binary',
          runInput: {
            input,
            deploymentId: 'deployment',
            workflowName: 'workflow',
            specVersion: SPEC_VERSION_CURRENT,
          },
        }),
      );

      expect(response.status).toBe(204);
      const message = handler.mock.calls[0]?.[0] as { runInput: { input: Uint8Array } };
      expect(message.runInput.input).toBeInstanceOf(Uint8Array);
      expect(Array.from(message.runInput.input)).toEqual([9, 8, 7]);
    });

    it('should pass the attempt from the x-vqs-message-attempt header', async () => {
      const handler = vi.fn<QueueMessageHandler>().mockResolvedValue(undefined);
      const queueHandler = queue.createQueueHandler('workflow:', handler);

      await queueHandler(
        vqsRequest(WORKFLOW_PAYLOAD, {
          'x-vqs-queue-name': 'workflow:test-queue',
          'x-vqs-message-id': 'msg_test',
          'x-vqs-message-attempt': '3',
        }),
      );

      expect(handler).toHaveBeenCalledWith(
        expect.anything(),
        expect.objectContaining({ attempt: 3 }),
      );
    });

    it.each(['0', '-1', '1.5', '5junk', 'Infinity', '9007199254740992'])(
      'rejects malformed attempt header %j without invoking the handler',
      async (attempt) => {
        const handler = vi.fn<QueueMessageHandler>();
        const queueHandler = queue.createQueueHandler('workflow:', handler);
        const response = await queueHandler(
          vqsRequest(WORKFLOW_PAYLOAD, {
            'x-vqs-queue-name': 'workflow:test-queue',
            'x-vqs-message-id': 'msg_test',
            'x-vqs-message-attempt': attempt,
          }),
        );
        expect(response.status).toBe(400);
        expect(handler).not.toHaveBeenCalled();
      },
    );

    it.each([
      '{',
      'null',
      '[]',
      '{}',
      '{"data":"not-a-queue-payload"}',
      '{"data":{"__type":"Uint8Array"}}',
      '{"data":{"__type":"Uint8Array","data":"not base64!"}}',
      '{"data":{"__uint8array":true,"data":[0,256]}}',
    ])('rejects malformed tagged JSON without invoking the handler', async (body) => {
      const handler = vi.fn<QueueMessageHandler>();
      const queueHandler = queue.createQueueHandler('workflow:', handler);
      const response = await queueHandler(
        new Request('http://localhost', {
          method: 'POST',
          headers: {
            'content-type': 'application/json',
            'x-vqs-queue-name': 'workflow:test-queue',
            'x-vqs-message-id': 'msg_test',
            'x-vqs-message-attempt': '1',
          },
          body,
        }),
      );
      expect(response.status).toBe(422);
      expect(handler).not.toHaveBeenCalled();
    });

    it('should signal redelivery when the handler returns timeoutSeconds', async () => {
      const handler = vi.fn<QueueMessageHandler>().mockResolvedValue({ timeoutSeconds: 30 });
      const queueHandler = queue.createQueueHandler('workflow:', handler);

      const response = await queueHandler(vqsRequest(WORKFLOW_PAYLOAD));

      expect(response.status).toBe(503);
      expect(response.headers.get('Retry-After')).toBe('30');
      const body = await response.json<{ timeoutSeconds: number }>();
      expect(body.timeoutSeconds).toBe(30);
    });

    // `0` is valid: a spec 9 handoff, or "continue at once" on an earlier run.
    it.each([-1, 1.5, Number.NaN, Number.POSITIVE_INFINITY, MAX_QUEUE_DELAY_SECONDS + 1])(
      'rejects invalid handler timeoutSeconds %s as a transient failure',
      async (timeoutSeconds) => {
        const handler = vi.fn<QueueMessageHandler>().mockResolvedValue({ timeoutSeconds });
        const queueHandler = queue.createQueueHandler('workflow:', handler);
        const response = await queueHandler(vqsRequest(WORKFLOW_PAYLOAD));
        expect(response.status).toBe(500);
        expect(response.headers.get('Retry-After')).toBe('2');
      },
    );

    it('rejects the wrong method and content type before invoking the handler', async () => {
      const handler = vi.fn<QueueMessageHandler>();
      const queueHandler = queue.createQueueHandler('workflow:', handler);
      const getResponse = await queueHandler(
        new Request('http://localhost', {
          method: 'GET',
          headers: { 'content-type': 'application/json' },
        }),
      );
      expect(getResponse.status).toBe(405);
      const contentTypeResponse = await queueHandler(
        new Request('http://localhost', {
          method: 'POST',
          headers: { 'content-type': 'text/plain' },
          body: '{}',
        }),
      );
      expect(contentTypeResponse.status).toBe(415);
      expect(handler).not.toHaveBeenCalled();
    });

    it('should surface permanent errors with their own status', async () => {
      const handler = vi
        .fn<QueueMessageHandler>()
        .mockRejectedValue(new WorkflowWorldError('run already terminal', { status: 410 }));
      const queueHandler = queue.createQueueHandler('workflow:', handler);

      const response = await queueHandler(vqsRequest(WORKFLOW_PAYLOAD));

      expect(response.status).toBe(410);
      const body = await response.json<{ permanent: boolean }>();
      expect(body.permanent).toBe(true);
    });

    it('should return 500 with Retry-After on transient errors', async () => {
      const handler = vi.fn<QueueMessageHandler>().mockRejectedValue(new Error('Handler error'));
      const queueHandler = queue.createQueueHandler('workflow:', handler);

      const response = await queueHandler(vqsRequest(WORKFLOW_PAYLOAD));

      expect(response.status).toBe(500);
      expect(response.headers.get('Retry-After')).toBeDefined();
      const errorBody = await response.json<{ error: string }>();
      expect(errorBody.error).toContain('Handler error');
    });

    it('should reject messages with invalid queue name prefix', async () => {
      const handler = vi.fn<QueueMessageHandler>();
      const queueHandler = queue.createQueueHandler('workflow:', handler);

      const response = await queueHandler(
        vqsRequest(WORKFLOW_PAYLOAD, {
          'x-vqs-queue-name': 'invalid:test-queue',
          'x-vqs-message-id': 'msg_test',
          'x-vqs-message-attempt': '1',
        }),
      );

      expect(response.status).toBe(400);
      expect(handler).not.toHaveBeenCalled();
    });

    it('should reject requests missing the x-vqs headers', async () => {
      const handler = vi.fn<QueueMessageHandler>();
      const queueHandler = queue.createQueueHandler('workflow:', handler);

      const response = await queueHandler(
        new Request('http://localhost', {
          method: 'POST',
          headers: { 'content-type': 'application/json' },
          body: stringify(WORKFLOW_PAYLOAD),
        }),
      );

      expect(response.status).toBe(400);
      expect(handler).not.toHaveBeenCalled();
    });
  });

  describe('callback secret (x-workflow-callback-secret)', () => {
    const CALLBACK_SECRET = 'callback-secret-test';

    function securedQueue() {
      return createQueue({
        env: { WORKFLOW_QUEUE: mockEnv.WORKFLOW_QUEUE },
        deploymentId: 'test-deployment',
        callbackSecret: CALLBACK_SECRET,
      });
    }

    it("declares queueAuthMode 'skip' only when the handler enforces a secret", () => {
      expect(securedQueue().queueAuthMode).toBe('skip');
      const open = createQueue({
        env: { WORKFLOW_QUEUE: mockEnv.WORKFLOW_QUEUE },
        deploymentId: 'test-deployment',
      });
      expect(open.queueAuthMode).toBeUndefined();
      expect('queueAuthMode' in open).toBe(false);
      const empty = createQueue({
        env: { WORKFLOW_QUEUE: mockEnv.WORKFLOW_QUEUE },
        deploymentId: 'test-deployment',
        callbackSecret: '',
      });
      expect(empty.queueAuthMode).toBeUndefined();
    });

    it('rejects a non-string callbackSecret', () => {
      expect(() =>
        createQueue({
          env: { WORKFLOW_QUEUE: mockEnv.WORKFLOW_QUEUE },
          deploymentId: 'test-deployment',
          callbackSecret: 42 as unknown as string,
        }),
      ).toThrow(/callbackSecret/);
    });

    it('accepts a delivery carrying the configured secret', async () => {
      const handler = vi.fn<QueueMessageHandler>().mockResolvedValue(undefined);
      const queueHandler = securedQueue().createQueueHandler('workflow:', handler);

      const response = await queueHandler(
        vqsRequest(
          WORKFLOW_PAYLOAD,
          deliveryHeaders({ 'x-workflow-callback-secret': CALLBACK_SECRET }),
        ),
      );

      expect(response.status).toBe(204);
      expect(handler).toHaveBeenCalledOnce();
    });

    it.each([
      ['a wrong secret', { 'x-workflow-callback-secret': 'not-the-secret' }],
      ['a secret with a matching prefix', { 'x-workflow-callback-secret': `${CALLBACK_SECRET}x` }],
      ['an empty secret', { 'x-workflow-callback-secret': '' }],
      ['no secret', {}],
    ])('refuses a delivery with %s (401, handler not called)', async (_label, extra) => {
      const handler = vi.fn<QueueMessageHandler>().mockResolvedValue(undefined);
      const queueHandler = securedQueue().createQueueHandler('workflow:', handler);

      const response = await queueHandler(vqsRequest(WORKFLOW_PAYLOAD, deliveryHeaders(extra)));

      expect(response.status).toBe(401);
      await expect(response.json()).resolves.toEqual({ error: 'Unauthorized queue delivery' });
      expect(handler).not.toHaveBeenCalled();
    });

    it('refuses before validating headers or parsing the body', async () => {
      const handler = vi.fn<QueueMessageHandler>();
      const queueHandler = securedQueue().createQueueHandler('workflow:', handler);

      // Malformed body and missing x-vqs headers would be 422/400 if parsed.
      const response = await queueHandler(
        new Request('http://localhost', {
          method: 'POST',
          headers: { 'content-type': 'application/json' },
          body: '{not json',
        }),
      );

      expect(response.status).toBe(401);
      expect(handler).not.toHaveBeenCalled();
    });

    it('leaves the handler unauthenticated when no secret is configured', async () => {
      const handler = vi.fn<QueueMessageHandler>().mockResolvedValue(undefined);
      const queueHandler = createQueue({
        env: { WORKFLOW_QUEUE: mockEnv.WORKFLOW_QUEUE },
        deploymentId: 'test-deployment',
      }).createQueueHandler('workflow:', handler);

      const without = await queueHandler(vqsRequest(WORKFLOW_PAYLOAD, deliveryHeaders()));
      const withAny = await queueHandler(
        vqsRequest(WORKFLOW_PAYLOAD, deliveryHeaders({ 'x-workflow-callback-secret': 'anything' })),
      );

      expect(without.status).toBe(204);
      expect(withAny.status).toBe(204);
      expect(handler).toHaveBeenCalledTimes(2);
    });

    it('the test pump sends the secret, and its deliveries pass the handler', async () => {
      process.env.VITEST = 'true';
      const secured = securedQueue();
      const handler = vi.fn<QueueMessageHandler>().mockResolvedValue(undefined);
      const queueHandler = secured.createQueueHandler('__wkf_workflow_', handler);
      const fetchStub = vi.fn<typeof fetch>(async (input, init) =>
        queueHandler(new Request(input, init)),
      );
      vi.stubGlobal('fetch', fetchStub);

      await secured.start();
      await secured.queue('__wkf_workflow_q', WORKFLOW_PAYLOAD);

      await vi.waitFor(() => expect(handler).toHaveBeenCalledOnce());
      const headers = new Headers(fetchStub.mock.calls[0][1]?.headers);
      expect(headers.get('x-workflow-callback-secret')).toBe(CALLBACK_SECRET);
      await expect(fetchStub.mock.results[0].value).resolves.toHaveProperty('status', 204);
    });

    it('the test pump sends no secret header when none is configured', async () => {
      process.env.VITEST = 'true';
      const open = createQueue({
        env: { WORKFLOW_QUEUE: mockEnv.WORKFLOW_QUEUE },
        deploymentId: 'test-deployment',
      });
      const fetchStub = vi
        .fn<typeof fetch>()
        .mockResolvedValue(new Response(null, { status: 204 }));
      vi.stubGlobal('fetch', fetchStub);

      await open.start();
      await open.queue('__wkf_workflow_q', WORKFLOW_PAYLOAD);

      await vi.waitFor(() => expect(fetchStub).toHaveBeenCalledOnce());
      const headers = new Headers(fetchStub.mock.calls[0][1]?.headers);
      expect(headers.has('x-workflow-callback-secret')).toBe(false);
    });
  });

  describe('callback OIDC token (Authorization: Bearer)', () => {
    const GOOD_TOKEN = 'good.token.value';
    const CALLBACK_SECRET = 'callback-secret-test';
    const OIDC = {
      issuer: 'https://oidc.eks.us-east-1.amazonaws.com/id/EXAMPLE',
      audience: 'world-celld-callback',
      subjects: ['system:serviceaccount:celld:world-celld'],
    };

    function oidcQueue(extra: { callbackSecret?: string } = {}) {
      const verifier = vi.fn<CallbackTokenVerifier>(async (token) => token === GOOD_TOKEN);
      const oidc = createQueue({
        env: { WORKFLOW_QUEUE: mockEnv.WORKFLOW_QUEUE },
        deploymentId: 'test-deployment',
        callbackOidc: OIDC,
        callbackTokenVerifier: verifier,
        ...extra,
      });
      return { oidc, verifier };
    }

    it("declares queueAuthMode 'skip' with OIDC alone", () => {
      expect(oidcQueue().oidc.queueAuthMode).toBe('skip');
    });

    it('rejects an invalid callbackOidc configuration', () => {
      expect(() =>
        createQueue({
          env: { WORKFLOW_QUEUE: mockEnv.WORKFLOW_QUEUE },
          deploymentId: 'test-deployment',
          callbackOidc: { ...OIDC, subjects: [] },
        }),
      ).toThrow(/subjects/);
    });

    it('accepts a delivery whose bearer token verifies', async () => {
      const handler = vi.fn<QueueMessageHandler>().mockResolvedValue(undefined);
      const { oidc, verifier } = oidcQueue();
      const queueHandler = oidc.createQueueHandler('workflow:', handler);

      const response = await queueHandler(
        vqsRequest(WORKFLOW_PAYLOAD, deliveryHeaders({ authorization: `Bearer ${GOOD_TOKEN}` })),
      );

      expect(response.status).toBe(204);
      expect(handler).toHaveBeenCalledOnce();
      expect(verifier).toHaveBeenCalledWith(GOOD_TOKEN);
    });

    it.each([
      ['a token that does not verify', { authorization: 'Bearer bad.token.value' }],
      ['a non-bearer scheme', { authorization: `Basic ${GOOD_TOKEN}` }],
      ['no token', {}],
      ['a callback secret OIDC alone does not accept', { 'x-workflow-callback-secret': 'guess' }],
    ])('refuses a delivery with %s (401, handler not called)', async (_label, extra) => {
      const handler = vi.fn<QueueMessageHandler>().mockResolvedValue(undefined);
      const queueHandler = oidcQueue().oidc.createQueueHandler('workflow:', handler);

      const response = await queueHandler(vqsRequest(WORKFLOW_PAYLOAD, deliveryHeaders(extra)));

      expect(response.status).toBe(401);
      expect(handler).not.toHaveBeenCalled();
    });

    it('refuses before validating headers or parsing the body', async () => {
      const handler = vi.fn<QueueMessageHandler>();
      const queueHandler = oidcQueue().oidc.createQueueHandler('workflow:', handler);

      const response = await queueHandler(
        new Request('http://localhost', {
          method: 'POST',
          headers: { 'content-type': 'application/json', authorization: 'Bearer bad' },
          body: '{not json',
        }),
      );

      expect(response.status).toBe(401);
      expect(handler).not.toHaveBeenCalled();
    });

    it('accepts either the secret or a token when both are configured', async () => {
      const handler = vi.fn<QueueMessageHandler>().mockResolvedValue(undefined);
      const queueHandler = oidcQueue({ callbackSecret: CALLBACK_SECRET }).oidc.createQueueHandler(
        'workflow:',
        handler,
      );

      const bySecret = await queueHandler(
        vqsRequest(
          WORKFLOW_PAYLOAD,
          deliveryHeaders({ 'x-workflow-callback-secret': CALLBACK_SECRET }),
        ),
      );
      const byToken = await queueHandler(
        vqsRequest(WORKFLOW_PAYLOAD, deliveryHeaders({ authorization: `Bearer ${GOOD_TOKEN}` })),
      );
      const byNeither = await queueHandler(
        vqsRequest(
          WORKFLOW_PAYLOAD,
          deliveryHeaders({
            'x-workflow-callback-secret': 'wrong',
            authorization: 'Bearer bad.token.value',
          }),
        ),
      );

      expect([bySecret.status, byToken.status, byNeither.status]).toEqual([204, 204, 401]);
      expect(handler).toHaveBeenCalledTimes(2);
    });

    it('the test pump authenticates with a per-process secret under OIDC alone', async () => {
      process.env.VITEST = 'true';
      const { oidc } = oidcQueue();
      const handler = vi.fn<QueueMessageHandler>().mockResolvedValue(undefined);
      const queueHandler = oidc.createQueueHandler('__wkf_workflow_', handler);
      const fetchStub = vi.fn<typeof fetch>(async (input, init) =>
        queueHandler(new Request(input, init)),
      );
      vi.stubGlobal('fetch', fetchStub);

      await oidc.start();
      await oidc.queue('__wkf_workflow_q', WORKFLOW_PAYLOAD);

      await vi.waitFor(() => expect(handler).toHaveBeenCalledOnce());
      const sent = new Headers(fetchStub.mock.calls[0][1]?.headers).get(
        'x-workflow-callback-secret',
      );
      expect(sent).toMatch(/^[0-9a-f]{64}$/);
      // Outside test mode, the production route does not accept it.
      delete process.env.VITEST;
      process.env.NODE_ENV = 'production';
      expect(
        (
          await queueHandler(
            vqsRequest(WORKFLOW_PAYLOAD, deliveryHeaders({ 'x-workflow-callback-secret': sent! })),
          )
        ).status,
      ).toBe(401);
      process.env.VITEST = 'true';
      // Another queue's pump secret is not accepted here.
      const other = oidcQueue().oidc;
      expect(
        (
          await other.createQueueHandler(
            '__wkf_workflow_',
            handler,
          )(vqsRequest(WORKFLOW_PAYLOAD, deliveryHeaders({ 'x-workflow-callback-secret': sent! })))
        ).status,
      ).toBe(401);
    });
  });

  describe('getDeploymentId()', () => {
    it('should return configured deployment ID', async () => {
      queue = createQueue({
        env: { WORKFLOW_QUEUE: mockEnv.WORKFLOW_QUEUE },
        deploymentId: 'custom-deployment-123',
      });
      await expect(queue.getDeploymentId()).resolves.toBe('custom-deployment-123');
    });
  });

  describe('start()', () => {
    it('should exist and be callable repeatedly', async () => {
      queue = createQueue({
        env: { WORKFLOW_QUEUE: mockEnv.WORKFLOW_QUEUE },
        deploymentId: 'test-deployment',
      });
      await expect(queue.start()).resolves.toBeUndefined();
      await queue.start();
    });
  });
});

describe('isInlineRunBody', () => {
  it('keeps small bodies without user data inline', () => {
    expect(isInlineRunBody(JSON.stringify({ runId: 'wrun_x', stepId: 'step_x' }))).toBe(true);
    expect(
      isInlineRunBody(JSON.stringify({ __healthCheck: true, correlationId: 'c', runId: 'r' })),
    ).toBe(true);
  });

  it.each(['runInput', 'hookInput', 'stepInput'])('offloads a body carrying %s', (field) => {
    expect(isInlineRunBody(JSON.stringify({ runId: 'wrun_x', [field]: { input: [1] } }))).toBe(
      false,
    );
  });

  it('offloads bodies over the inline size limit, counted in bytes', () => {
    expect(
      isInlineRunBody(
        JSON.stringify({ runId: 'r', padding: 'x'.repeat(MAX_INLINE_RUN_BODY_BYTES) }),
      ),
    ).toBe(false);
    const multiByte = 'é'.repeat(Math.floor(MAX_INLINE_RUN_BODY_BYTES / 2) - 20);
    expect(multiByte.length).toBeLessThan(MAX_INLINE_RUN_BODY_BYTES);
    expect(
      isInlineRunBody(JSON.stringify({ runId: 'r', note: multiByte + 'éééééééééééééééééééé' })),
    ).toBe(false);
  });

  it('offloads bodies it cannot parse as an object', () => {
    expect(isInlineRunBody('not json')).toBe(false);
    expect(isInlineRunBody('[1,2]')).toBe(false);
  });
});
