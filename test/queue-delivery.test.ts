import { UNAUTHORIZED_QUEUE_DELIVERY } from '../src/queue-protocol.js';
import type { QueueRunStub } from '../src/worker/router.js';
import type { QueuePayloadStore } from '../src/worker/queue-payload-store.js';
import { afterEach, beforeEach, describe, expect, it, vi } from 'vitest';
import { deliverQueueMessage, type QueueDeliveryEnv } from '../src/worker/queue-delivery.js';
import type { NativeQueueEnvelope } from '../src/queue-protocol.js';
import { resetCallbackTokenCache } from '../src/worker/callback-token.js';

const envelope: NativeQueueEnvelope = {
  version: 1,
  messageId: 'msg_delivery',
  queueName: '__wkf_workflow_delivery',
  targetBaseUrl: 'https://app.internal/',
  runId: 'wrun_delivery',
  idempotencyKey: 'delivery-key',
  payloadKey: 'workflow-queue/wrun_delivery/msg_delivery',
};

function tokenWithAudience(audience: string): string {
  const claims = btoa(`{"exp":10000,"aud":"${audience}"}`);
  return `${btoa('{"alg":"RS256"}')}.${claims}.sig`.replace(/=/g, '');
}

function urlOf(input: string | URL | Request): string {
  return typeof input === 'string' ? input : input instanceof URL ? input.href : input.url;
}

function setup() {
  const claim = {
    claimInflight: vi.fn<QueueRunStub['claimInflight']>().mockResolvedValue({ claimed: true }),
    releaseInflight: vi.fn<QueueRunStub['releaseInflight']>().mockResolvedValue(undefined),
    completeQueueMessage: vi
      .fn<QueueRunStub['completeQueueMessage']>()
      .mockResolvedValue(undefined),
    holdInflight: vi.fn<QueueRunStub['holdInflight']>().mockResolvedValue({ held: true }),
  };
  const run = {
    claimRunQueueMessage: vi
      .fn<QueueRunStub['claimRunQueueMessage']>()
      .mockResolvedValue({ expired: false, claimed: true }),
    holdRunQueueMessage: vi
      .fn<QueueRunStub['holdRunQueueMessage']>()
      .mockResolvedValue({ held: true }),
    releaseRunQueueMessage: vi
      .fn<QueueRunStub['releaseRunQueueMessage']>()
      .mockResolvedValue(undefined),
    completeRunQueueMessage: vi
      .fn<QueueRunStub['completeRunQueueMessage']>()
      .mockResolvedValue(undefined),
    getQueueAdmission: vi
      .fn<QueueRunStub['getQueueAdmission']>()
      .mockResolvedValue({ ok: true } as const),
    getRun: vi
      .fn<QueueRunStub['getRun']>()
      .mockResolvedValue({ ok: true, value: { deploymentId: 'celld-default' } }),
    unregisterQueuePayload: vi
      .fn<QueueRunStub['unregisterQueuePayload']>()
      .mockResolvedValue(undefined),
  };
  const orphan = {
    cancelQueuePayloadOrphan: vi
      .fn<QueueRunStub['cancelQueuePayloadOrphan']>()
      .mockResolvedValue(undefined),
    scheduleQueuePayloadOrphan: vi
      .fn<QueueRunStub['scheduleQueuePayloadOrphan']>()
      .mockResolvedValue(undefined),
  };
  const store = {
    read: vi.fn<QueuePayloadStore['read']>().mockResolvedValue('{"payload":true}'),
    write: vi.fn<QueuePayloadStore['write']>().mockResolvedValue(undefined),
    delete: vi.fn<QueuePayloadStore['delete']>().mockResolvedValue(undefined),
  };
  const get = vi.fn<QueueDeliveryEnv['WORKFLOW_DB']['get']>((id: { toString(): string }) => {
    const name = id.toString();
    return name.startsWith('claim:') ? claim : name.startsWith('queue-orphan:') ? orphan : run;
  });
  const env: QueueDeliveryEnv = {
    WORLD_SECRET: 'secret',
    WORKFLOW_CALLBACK_SECRET: 'callback-secret',
    WORKFLOW_DB: { idFromName: (name) => ({ toString: () => name }), get },
    WORKFLOW_QUEUE_PAYLOADS: store,
  };
  const callback = vi.fn<typeof fetch>().mockResolvedValue(new Response(null, { status: 204 }));
  vi.stubGlobal('fetch', callback);
  return { env, claim, run, orphan, store, get, callback };
}

describe('internal Queue delivery', () => {
  beforeEach(() => vi.useFakeTimers({ now: 1_000_000 }));
  afterEach(() => {
    vi.useRealTimers();
    vi.unstubAllGlobals();
  });

  it.each(['', 'wrong', undefined, 42])(
    'rejects invalid caller secret %s before touching storage',
    async (secret) => {
      const { env, get, callback } = setup();
      await expect(deliverQueueMessage(env, secret, envelope, 1)).rejects.toThrow(/Unauthorized/);
      expect(get).not.toHaveBeenCalled();
      expect(callback).not.toHaveBeenCalled();
    },
  );

  it('accepts QUEUE_DELIVERY_SECRET or WORLD_SECRET, so either worker can deploy first', async () => {
    const { env } = setup();
    env.QUEUE_DELIVERY_SECRET = 'delivery-secret';
    expect(await deliverQueueMessage(env, 'secret', envelope, 1)).toEqual({ kind: 'complete' });
    expect(await deliverQueueMessage(env, 'delivery-secret', envelope, 1)).toEqual({
      kind: 'complete',
    });
    await expect(deliverQueueMessage(env, 'neither', envelope, 1)).rejects.toThrow(
      new RegExp(`^${UNAUTHORIZED_QUEUE_DELIVERY}$`),
    );
    delete env.WORLD_SECRET;
    await expect(deliverQueueMessage(env, 'secret', envelope, 1)).rejects.toThrow(/Unauthorized/);
    expect(await deliverQueueMessage(env, 'delivery-secret', envelope, 1)).toEqual({
      kind: 'complete',
    });
  });

  it('does not follow a redirect from the flow route', async () => {
    const { env, callback } = setup();
    await deliverQueueMessage(env, 'secret', envelope, 1);
    expect(callback.mock.calls[0][1]?.redirect).toBe('manual');
  });

  it('fails closed if the server secret is missing', async () => {
    const { env, get } = setup();
    delete env.WORLD_SECRET;
    await expect(deliverQueueMessage(env, 'secret', envelope, 1)).rejects.toThrow(/configured/);
    expect(get).not.toHaveBeenCalled();
  });

  it.each([0, -1, 1.5, NaN, Number.MAX_SAFE_INTEGER + 1, '1'])(
    'rejects invalid attempt %s',
    async (attempt) => {
      const { env, get } = setup();
      await expect(deliverQueueMessage(env, 'secret', envelope, attempt)).rejects.toThrow(
        /attempt/,
      );
      expect(get).not.toHaveBeenCalled();
    },
  );

  it('rejects an invalid envelope before touching storage', async () => {
    const { env, get } = setup();
    await expect(deliverQueueMessage(env, 'secret', {}, 1)).rejects.toThrow(/version/);
    expect(get).not.toHaveBeenCalled();
  });

  it.each([200, 204, 404, 409, 410, 422])(
    'completes and cleans up callback status %s',
    async (status) => {
      const { env, claim, run, orphan, store, callback } = setup();
      callback.mockResolvedValue(
        new Response(status === 204 ? null : 'x'.repeat(100_000), { status }),
      );
      expect(await deliverQueueMessage(env, 'secret', envelope, 2)).toEqual({ kind: 'complete' });
      expect(store.delete).toHaveBeenCalledWith(envelope.payloadKey);
      expect(run.unregisterQueuePayload).toHaveBeenCalledWith(envelope.messageId);
      expect(orphan.cancelQueuePayloadOrphan).toHaveBeenCalledWith(envelope.messageId);
      expect(claim.completeQueueMessage).toHaveBeenCalledWith(envelope.messageId);
      expect(claim.releaseInflight).not.toHaveBeenCalled();
      const [url, options] = callback.mock.calls[0];
      expect(url).toBe('https://app.internal/.well-known/workflow/v1/flow');
      expect(options?.body).toBe('{"payload":true}');
      expect(new Headers(options?.headers).get('x-vqs-message-attempt')).toBe('2');
      expect(new Headers(options?.headers).get('x-workflow-callback-secret')).toBe(
        'callback-secret',
      );
    },
  );

  describe('workload identity token', () => {
    const TOKEN_URL = 'http://127.0.0.1:8099/token';
    // Fake time is 1_000_000 ms, so exp 10_000 s is hours away.
    const TOKEN = `${btoa('{"alg":"RS256"}')}.${btoa('{"exp":10000}')}.sig`.replace(/=/g, '');

    beforeEach(() => resetCallbackTokenCache());
    afterEach(() => resetCallbackTokenCache());

    it('sends the token from WORKFLOW_CALLBACK_TOKEN_URL as a bearer header', async () => {
      const { env, callback } = setup();
      env.WORKFLOW_CALLBACK_TOKEN_URL = TOKEN_URL;
      callback.mockImplementation(async (input) =>
        urlOf(input) === TOKEN_URL
          ? new Response(`${TOKEN}\n`)
          : new Response(null, { status: 204 }),
      );

      expect(await deliverQueueMessage(env, 'secret', envelope, 1)).toEqual({ kind: 'complete' });

      const delivery = callback.mock.calls.find(([input]) => urlOf(input) !== TOKEN_URL);
      const headers = new Headers(delivery?.[1]?.headers);
      expect(headers.get('authorization')).toBe(`Bearer ${TOKEN}`);
      // The secret still travels alongside, for an app that checks either.
      expect(headers.get('x-workflow-callback-secret')).toBe('callback-secret');
    });

    it('refuses a malformed token URL before claiming the message', async () => {
      const { env, get, callback } = setup();
      env.WORKFLOW_CALLBACK_TOKEN_URL = 'http://tokens.example/token';
      await expect(deliverQueueMessage(env, 'secret', envelope, 1)).rejects.toThrow(
        /WORKFLOW_CALLBACK_TOKEN_URL must use https/,
      );
      expect(get).not.toHaveBeenCalled();
      expect(callback).not.toHaveBeenCalled();
    });

    it('sends no bearer header without a token URL', async () => {
      const { env, callback } = setup();
      await deliverQueueMessage(env, 'secret', envelope, 1);
      expect(new Headers(callback.mock.calls[0][1]?.headers).has('authorization')).toBe(false);
    });

    it('does not deliver, and releases the claim, when no token can be read', async () => {
      const { env, claim, store, callback } = setup();
      env.WORKFLOW_CALLBACK_TOKEN_URL = TOKEN_URL;
      callback.mockImplementation(async (input) =>
        urlOf(input) === TOKEN_URL
          ? new Response('unavailable', { status: 503 })
          : new Response(null, { status: 204 }),
      );

      await expect(deliverQueueMessage(env, 'secret', envelope, 1)).rejects.toThrow(
        /callback token source returned 503/,
      );
      expect(callback.mock.calls.map(([input]) => urlOf(input))).toEqual([TOKEN_URL]);
      expect(claim.releaseInflight).toHaveBeenCalled();
      expect(claim.completeQueueMessage).not.toHaveBeenCalled();
      expect(store.delete).not.toHaveBeenCalled();
    });

    describe('per delivery origin (WORKFLOW_CALLBACK_TOKEN_URLS)', () => {
      const TOKEN_URL_A = 'http://127.0.0.1:9095/tokens/a';
      const TOKEN_URL_B = 'http://127.0.0.1:9095/tokens/b';
      const TOKENS: Record<string, string> = {
        [TOKEN_URL_A]: tokenWithAudience('a'),
        [TOKEN_URL_B]: tokenWithAudience('b'),
      };
      const urls = JSON.stringify({
        'https://a.internal': TOKEN_URL_A,
        'https://b.internal:8443': TOKEN_URL_B,
      });

      function to(targetBaseUrl: string): NativeQueueEnvelope {
        return { ...envelope, targetBaseUrl };
      }

      function deliveryHeaders(callback: ReturnType<typeof setup>['callback']): Headers {
        const delivery = callback.mock.calls.find(([input]) => !(urlOf(input) in TOKENS));
        return new Headers(delivery?.[1]?.headers);
      }

      function serveTokens(callback: ReturnType<typeof setup>['callback']) {
        callback.mockImplementation(async (input) => {
          const token = TOKENS[urlOf(input)];
          return token ? new Response(token) : new Response(null, { status: 204 });
        });
      }

      it.each([
        ['https://a.internal/', TOKEN_URL_A],
        ['https://a.internal/base/path', TOKEN_URL_A],
        ['https://b.internal:8443', TOKEN_URL_B],
      ])('sends a delivery to %s the token from %s', async (target, tokenUrl) => {
        const { env, callback } = setup();
        env.WORKFLOW_CALLBACK_TOKEN_URLS = urls;
        serveTokens(callback);

        expect(await deliverQueueMessage(env, 'secret', to(target), 1)).toEqual({
          kind: 'complete',
        });
        expect(deliveryHeaders(callback).get('authorization')).toBe(`Bearer ${TOKENS[tokenUrl]}`);
        expect(callback.mock.calls.map(([input]) => urlOf(input))).not.toContain(
          tokenUrl === TOKEN_URL_A ? TOKEN_URL_B : TOKEN_URL_A,
        );
      });

      it.each(['https://c.internal', 'http://a.internal', 'https://b.internal'])(
        'sends no bearer to the unlisted origin %s, only the callback secret',
        async (target) => {
          const { env, callback } = setup();
          env.WORKFLOW_CALLBACK_TOKEN_URLS = urls;
          serveTokens(callback);

          expect(await deliverQueueMessage(env, 'secret', to(target), 1)).toEqual({
            kind: 'complete',
          });
          expect(callback).toHaveBeenCalledTimes(1);
          const headers = deliveryHeaders(callback);
          expect(headers.has('authorization')).toBe(false);
          expect(headers.get('x-workflow-callback-secret')).toBe('callback-secret');
        },
      );

      it('chooses the token by the origin WORKFLOW_DEPLOYMENT_URLS routes to', async () => {
        const { env, callback } = setup();
        env.WORKFLOW_CALLBACK_TOKEN_URLS = urls;
        env.WORKFLOW_DEPLOYMENT_URLS = JSON.stringify({
          'celld-default': 'https://b.internal:8443',
        });
        serveTokens(callback);

        await deliverQueueMessage(env, 'secret', to('https://a.internal'), 1);
        expect(deliveryHeaders(callback).get('authorization')).toBe(
          `Bearer ${TOKENS[TOKEN_URL_B]}`,
        );
      });

      it('fails only the destination whose token source fails', async () => {
        const { env, callback } = setup();
        env.WORKFLOW_CALLBACK_TOKEN_URLS = urls;
        callback.mockImplementation(async (input) => {
          const url = urlOf(input);
          if (url === TOKEN_URL_A) return new Response('down', { status: 503 });
          if (url === TOKEN_URL_B) return new Response(TOKENS[TOKEN_URL_B]);
          return new Response(null, { status: 204 });
        });

        await expect(
          deliverQueueMessage(env, 'secret', to('https://a.internal'), 1),
        ).rejects.toThrow(/callback token source returned 503/);
        expect(await deliverQueueMessage(env, 'secret', to('https://b.internal:8443'), 1)).toEqual({
          kind: 'complete',
        });
        expect(deliveryHeaders(callback).get('authorization')).toBe(
          `Bearer ${TOKENS[TOKEN_URL_B]}`,
        );
      });

      it.each([
        ['invalid JSON', { WORKFLOW_CALLBACK_TOKEN_URLS: '{' }, /must be a JSON object/],
        ['an array', { WORKFLOW_CALLBACK_TOKEN_URLS: '[]' }, /must be a JSON object/],
        [
          'a key with a path',
          { WORKFLOW_CALLBACK_TOKEN_URLS: JSON.stringify({ 'https://a.internal/x': TOKEN_URL_A }) },
          /must be an origin/,
        ],
        [
          'an insecure token URL',
          {
            WORKFLOW_CALLBACK_TOKEN_URLS: JSON.stringify({
              'https://a.internal': 'http://tokens.example/a',
            }),
          },
          /must use https/,
        ],
        [
          'both vars set',
          { WORKFLOW_CALLBACK_TOKEN_URLS: urls, WORKFLOW_CALLBACK_TOKEN_URL: TOKEN_URL_A },
          /not both/,
        ],
      ])('refuses %s before claiming the message', async (_name, vars, error) => {
        const { env, get, callback } = setup();
        Object.assign(env, vars);
        await expect(deliverQueueMessage(env, 'secret', envelope, 1)).rejects.toThrow(error);
        expect(get).not.toHaveBeenCalled();
        expect(callback).not.toHaveBeenCalled();
      });
    });
  });

  it('does not invoke the callback for a completed claim', async () => {
    const { env, claim, store, callback } = setup();
    claim.claimInflight.mockResolvedValue({ claimed: false });
    expect(await deliverQueueMessage(env, 'secret', envelope, 1)).toEqual({ kind: 'complete' });
    expect(store.read).not.toHaveBeenCalled();
    expect(callback).not.toHaveBeenCalled();
  });

  it('suspends an active claim until its deadline', async () => {
    const { env, claim, callback } = setup();
    claim.claimInflight.mockResolvedValue({ claimed: false, retryAt: 1_030_000 });
    expect(await deliverQueueMessage(env, 'secret', envelope, 1)).toEqual({
      kind: 'suspend',
      timeoutSeconds: 30,
      held: true,
    });
    expect(callback).not.toHaveBeenCalled();
  });

  it('completes a missing retained payload without a callback', async () => {
    const { env, store, claim, callback } = setup();
    store.read.mockResolvedValue(null);
    expect(await deliverQueueMessage(env, 'secret', envelope, 1)).toEqual({ kind: 'complete' });
    expect(claim.completeQueueMessage).toHaveBeenCalled();
    expect(callback).not.toHaveBeenCalled();
  });

  it('retries a transient callback failure without deleting its payload', async () => {
    const { env, store, claim, callback } = setup();
    callback.mockResolvedValue(new Response('retry', { status: 500 }));
    expect(await deliverQueueMessage(env, 'secret', envelope, 1)).toEqual({ kind: 'retry' });
    expect(claim.releaseInflight).toHaveBeenCalledWith(envelope.messageId);
    expect(store.delete).not.toHaveBeenCalled();
    expect(claim.completeQueueMessage).not.toHaveBeenCalled();
  });

  it('holds the claim and extends payload protection before suspending', async () => {
    const { env, store, claim, orphan, callback } = setup();
    callback.mockResolvedValue(Response.json({ timeoutSeconds: 30 }, { status: 503 }));
    expect(await deliverQueueMessage(env, 'secret', envelope, 1)).toEqual({
      kind: 'suspend',
      timeoutSeconds: 30,
    });
    expect(claim.holdInflight).toHaveBeenCalledWith(
      expect.objectContaining({ messageId: envelope.messageId, retryAt: 1_030_000 }),
    );
    expect(orphan.scheduleQueuePayloadOrphan).toHaveBeenCalledWith(
      expect.objectContaining({ key: envelope.payloadKey }),
    );
    expect(store.delete).not.toHaveBeenCalled();
    expect(claim.releaseInflight).not.toHaveBeenCalled();
  });

  it.each(['invalid JSON', '{"timeoutSeconds":-1}', 'x'.repeat(65_537)])(
    'rejects malformed or oversized suspension response %#',
    async (body) => {
      const { env, store, claim, callback } = setup();
      callback.mockResolvedValue(new Response(body, { status: 503 }));
      await expect(deliverQueueMessage(env, 'secret', envelope, 1)).rejects.toThrow(
        /JSON|Unexpected|suspension|configured limit/,
      );
      expect(claim.releaseInflight).toHaveBeenCalledWith(envelope.messageId);
      expect(store.delete).not.toHaveBeenCalled();
      expect(claim.completeQueueMessage).not.toHaveBeenCalled();
    },
  );

  it.each(['read', 'delete'])(
    'releases the claim and rejects on payload %s failure',
    async (operation) => {
      const { env, store, claim } = setup();
      store[operation as 'read' | 'delete'].mockRejectedValue(new Error('storage unavailable'));
      await expect(deliverQueueMessage(env, 'secret', envelope, 1)).rejects.toThrow(
        'storage unavailable',
      );
      expect(claim.releaseInflight).toHaveBeenCalledWith(envelope.messageId);
      expect(claim.completeQueueMessage).not.toHaveBeenCalled();
    },
  );

  it('does not complete if final claim persistence fails', async () => {
    const { env, claim } = setup();
    claim.completeQueueMessage.mockRejectedValue(new Error('claim unavailable'));
    await expect(deliverQueueMessage(env, 'secret', envelope, 1)).rejects.toThrow(
      'claim unavailable',
    );
    expect(claim.releaseInflight).toHaveBeenCalledWith(envelope.messageId);
  });

  it('releases the claim if the callback connection fails', async () => {
    const { env, claim, callback } = setup();
    callback.mockRejectedValue(new Error('connection reset'));
    await expect(deliverQueueMessage(env, 'secret', envelope, 1)).rejects.toThrow(
      'connection reset',
    );
    expect(claim.releaseInflight).toHaveBeenCalledWith(envelope.messageId);
  });

  describe('trusted deployment routing', () => {
    const routes = JSON.stringify({
      'celld-default': 'https://beta.internal',
      stable: 'https://stable.internal',
    });

    it('overrides an already queued, offloaded callback with the stored run deployment', async () => {
      const { env, run, callback, store } = setup();
      env.WORKFLOW_DEPLOYMENT_URLS = routes;
      expect(await deliverQueueMessage(env, 'secret', envelope, 1)).toEqual({ kind: 'complete' });
      expect(run.getRun).toHaveBeenCalledOnce();
      expect(callback.mock.calls[0][0]).toBe('https://beta.internal/.well-known/workflow/v1/flow');
      expect(store.delete).toHaveBeenCalledWith(envelope.payloadKey);
    });

    it('routes a resilient first message before the run row exists', async () => {
      const { env, run, callback } = setup();
      env.WORKFLOW_DEPLOYMENT_URLS = routes;
      run.getRun.mockResolvedValue({ ok: true, value: null });
      const first = {
        ...envelope,
        idempotencyKey: undefined,
        payloadKey: undefined,
        body: JSON.stringify({ runId: envelope.runId, runInput: { deploymentId: 'stable' } }),
      };
      expect(await deliverQueueMessage(env, 'secret', first, 1)).toEqual({ kind: 'complete' });
      expect(callback.mock.calls[0][0]).toBe(
        'https://stable.internal/.well-known/workflow/v1/flow',
      );
    });

    it('retains an offloaded payload and releases its claim when the old route is missing', async () => {
      const { env, claim, callback, store } = setup();
      env.WORKFLOW_DEPLOYMENT_URLS = JSON.stringify({ stable: 'https://stable.internal' });
      await expect(deliverQueueMessage(env, 'secret', envelope, 1)).rejects.toThrow(
        /no callback URL/,
      );
      expect(callback).not.toHaveBeenCalled();
      expect(store.delete).not.toHaveBeenCalled();
      expect(claim.releaseInflight).toHaveBeenCalledWith(envelope.messageId);
    });

    it('retries a mapped callback 404 without acknowledging or deleting the payload', async () => {
      const { env, claim, callback, store } = setup();
      env.WORKFLOW_DEPLOYMENT_URLS = routes;
      callback.mockResolvedValue(new Response('missing app route', { status: 404 }));
      expect(await deliverQueueMessage(env, 'secret', envelope, 1)).toEqual({ kind: 'retry' });
      expect(store.delete).not.toHaveBeenCalled();
      expect(claim.completeQueueMessage).not.toHaveBeenCalled();
      expect(claim.releaseInflight).toHaveBeenCalledWith(envelope.messageId);
    });

    it('refuses a resilient payload that disagrees with the stored run', async () => {
      const { env, callback, claim, store } = setup();
      env.WORKFLOW_DEPLOYMENT_URLS = routes;
      store.read.mockResolvedValue(JSON.stringify({ runInput: { deploymentId: 'stable' } }));
      await expect(deliverQueueMessage(env, 'secret', envelope, 1)).rejects.toThrow(/disagree/);
      expect(callback).not.toHaveBeenCalled();
      expect(claim.releaseInflight).toHaveBeenCalled();
    });
  });

  describe('inline run-bearing bodies', () => {
    const inline: NativeQueueEnvelope = {
      version: 1,
      messageId: 'msg_inline',
      queueName: '__wkf_workflow_delivery',
      targetBaseUrl: 'https://app.internal/',
      runId: 'wrun_delivery',
      idempotencyKey: 'inline-key',
      body: '{"runId":"wrun_delivery"}',
    };

    it('delivers the inline body after checking the run, with no payload object work', async () => {
      const { env, claim, run, orphan, store, callback } = setup();
      expect(await deliverQueueMessage(env, 'secret', inline, 1)).toEqual({ kind: 'complete' });
      expect(run.getQueueAdmission).toHaveBeenCalledTimes(1);
      expect(callback.mock.calls[0][1]?.body).toBe(inline.body);
      expect(store.read).not.toHaveBeenCalled();
      expect(store.delete).not.toHaveBeenCalled();
      expect(run.unregisterQueuePayload).not.toHaveBeenCalled();
      expect(orphan.cancelQueuePayloadOrphan).not.toHaveBeenCalled();
      expect(claim.completeQueueMessage).toHaveBeenCalledWith(inline.messageId);
    });

    it('completes without a callback when the run has expired', async () => {
      const { env, claim, run, callback } = setup();
      run.getQueueAdmission.mockResolvedValue({ ok: false, message: 'expired' });
      expect(await deliverQueueMessage(env, 'secret', inline, 1)).toEqual({ kind: 'complete' });
      expect(callback).not.toHaveBeenCalled();
      expect(claim.completeQueueMessage).toHaveBeenCalledWith(inline.messageId);
      expect(claim.releaseInflight).not.toHaveBeenCalled();
    });

    it('releases the claim when the run check fails', async () => {
      const { env, claim, run, callback } = setup();
      run.getQueueAdmission.mockRejectedValue(new Error('run cell unavailable'));
      await expect(deliverQueueMessage(env, 'secret', inline, 1)).rejects.toThrow(
        /run cell unavailable/,
      );
      expect(callback).not.toHaveBeenCalled();
      expect(claim.releaseInflight).toHaveBeenCalledWith(inline.messageId);
    });

    it('does not deliver an inline body whose claim is held elsewhere', async () => {
      const { env, claim, callback } = setup();
      claim.claimInflight.mockResolvedValue({ claimed: false });
      expect(await deliverQueueMessage(env, 'secret', inline, 1)).toEqual({ kind: 'complete' });
      expect(callback).not.toHaveBeenCalled();
    });

    it('never checks the run for offloaded bodies or run-less health checks', async () => {
      const { env, run } = setup();
      await deliverQueueMessage(env, 'secret', envelope, 1);
      await deliverQueueMessage(
        env,
        'secret',
        { ...inline, runId: undefined, idempotencyKey: undefined },
        1,
      );
      expect(run.getQueueAdmission).not.toHaveBeenCalled();
    });
  });

  describe('run-scoped claims', () => {
    const scoped: NativeQueueEnvelope = {
      version: 1,
      messageId: 'msg_scoped',
      queueName: '__wkf_workflow_delivery',
      targetBaseUrl: 'https://app.internal/',
      runId: 'wrun_delivery',
      idempotencyKey: 'scoped-key',
      claimScope: 'run',
      body: '{"runId":"wrun_delivery"}',
    };
    const claimName = 'claim:23:__wkf_workflow_delivery:scoped-key';

    it('claims and completes in the run cell, with the expiry check in the same call', async () => {
      const { env, claim, run, get, callback } = setup();
      expect(await deliverQueueMessage(env, 'secret', scoped, 1)).toEqual({ kind: 'complete' });
      expect(run.claimRunQueueMessage).toHaveBeenCalledWith({
        claimName,
        messageId: scoped.messageId,
        staleMs: expect.any(Number),
      });
      expect(run.getQueueAdmission).not.toHaveBeenCalled();
      expect(callback).toHaveBeenCalledOnce();
      expect(run.completeRunQueueMessage).toHaveBeenCalledWith({
        claimName,
        messageId: scoped.messageId,
      });
      expect(claim.claimInflight).not.toHaveBeenCalled();
      expect(get.mock.calls.map(([id]) => id.toString())).not.toContain(claimName);
    });

    it('completes without a callback when the run has expired', async () => {
      const { env, run, callback } = setup();
      run.claimRunQueueMessage.mockResolvedValue({ expired: true });
      expect(await deliverQueueMessage(env, 'secret', scoped, 1)).toEqual({ kind: 'complete' });
      expect(callback).not.toHaveBeenCalled();
      expect(run.releaseRunQueueMessage).not.toHaveBeenCalled();
    });

    it('holds the run-scoped claim on suspension and releases it on a transient failure', async () => {
      const { env, run, callback } = setup();
      callback.mockResolvedValueOnce(Response.json({ timeoutSeconds: 30 }, { status: 503 }));
      expect(await deliverQueueMessage(env, 'secret', scoped, 1)).toEqual({
        kind: 'suspend',
        timeoutSeconds: 30,
      });
      expect(run.holdRunQueueMessage).toHaveBeenCalledWith(
        expect.objectContaining({ claimName, messageId: scoped.messageId }),
      );

      callback.mockResolvedValueOnce(new Response('retry', { status: 500 }));
      expect(await deliverQueueMessage(env, 'secret', scoped, 2)).toEqual({ kind: 'retry' });
      expect(run.releaseRunQueueMessage).toHaveBeenCalledWith({
        claimName,
        messageId: scoped.messageId,
      });
    });

    it('rejects a run scope without a runId', async () => {
      const { env, get } = setup();
      await expect(
        deliverQueueMessage(env, 'secret', { ...scoped, runId: undefined }, 1),
      ).rejects.toThrow(/claimScope/);
      expect(get).not.toHaveBeenCalled();
    });
  });
});
