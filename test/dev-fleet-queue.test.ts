import http from 'node:http';
import type { AddressInfo } from 'node:net';
import { exportJWK, generateKeyPair, SignJWT } from 'jose';
import { afterEach, expect, test } from 'vitest';
import { createCelldWorld } from '../src/index.js';
import { startDevFleet } from '../src/testing/index.js';

const previousQueueMode = process.env.CELLD_QUEUE_MODE;

afterEach(() => {
  if (previousQueueMode === undefined) delete process.env.CELLD_QUEUE_MODE;
  else process.env.CELLD_QUEUE_MODE = previousQueueMode;
});

test('development fleet delivers native Queue publications to the app', async () => {
  process.env.CELLD_QUEUE_MODE = 'native';
  const secret = 'dev-fleet-queue-test';
  const fleet = await startDevFleet({ secret });
  let resolveDelivery!: (value: { path: string; messageId: string }) => void;
  const delivered = new Promise<{ path: string; messageId: string }>((resolve) => {
    resolveDelivery = resolve;
  });
  const app = http.createServer((request, response) => {
    resolveDelivery({
      path: request.url ?? '',
      messageId: request.headers['x-vqs-message-id'] as string,
    });
    response.writeHead(204);
    response.end();
  });

  try {
    await new Promise<void>((resolve) => app.listen(0, '127.0.0.1', resolve));
    const address = app.address();
    if (!address || typeof address === 'string') throw new Error('missing app port');
    const world = createCelldWorld({
      fleetUrl: fleet.url,
      secret,
      baseUrl: `http://127.0.0.1:${address.port}`,
    });
    const queued = await world.queue('__wkf_workflow_test', {
      __healthCheck: true,
      correlationId: 'dev-fleet-delivery',
    });

    await expect(delivered).resolves.toEqual({
      path: '/.well-known/workflow/v1/flow',
      messageId: queued.messageId,
    });
    expect(fleet.queueMessages).toHaveLength(1);
  } finally {
    await new Promise<void>((resolve) => app.close(() => resolve()));
    await fleet.stop();
  }
}, 10_000);

test('development fleet sends the callback secret the app handler requires', async () => {
  process.env.CELLD_QUEUE_MODE = 'native';
  const secret = 'dev-fleet-queue-test';
  const callbackSecret = 'dev-fleet-callback-secret';
  const fleet = await startDevFleet({ secret, callbackSecret });
  let resolveDelivery!: (value: { status: number; header: string | undefined }) => void;
  const delivered = new Promise<{ status: number; header: string | undefined }>((resolve) => {
    resolveDelivery = resolve;
  });
  let world!: ReturnType<typeof createCelldWorld>;
  const app = http.createServer(async (request, response) => {
    const chunks: Buffer[] = [];
    for await (const chunk of request) chunks.push(chunk as Buffer);
    const handler = world.createQueueHandler('__wkf_workflow_', async () => undefined);
    const result = await handler(
      new Request(`http://127.0.0.1${request.url ?? ''}`, {
        method: request.method,
        headers: request.headers as Record<string, string>,
        body: Buffer.concat(chunks),
      }),
    );
    resolveDelivery({
      status: result.status,
      header: request.headers['x-workflow-callback-secret'] as string | undefined,
    });
    response.writeHead(result.status);
    response.end();
  });

  try {
    await new Promise<void>((resolve) => app.listen(0, '127.0.0.1', resolve));
    const address = app.address();
    if (!address || typeof address === 'string') throw new Error('missing app port');
    world = createCelldWorld({
      fleetUrl: fleet.url,
      secret,
      callbackSecret,
      baseUrl: `http://127.0.0.1:${address.port}`,
    });
    expect(world.queueAuthMode).toBe('skip');
    await world.queue('__wkf_workflow_test', {
      __healthCheck: true,
      correlationId: 'dev-fleet-callback-secret',
    });

    await expect(delivered).resolves.toEqual({ status: 204, header: callbackSecret });
  } finally {
    await new Promise<void>((resolve) => app.close(() => resolve()));
    await fleet.stop();
  }
}, 10_000);

test('development fleet presents a workload identity token the app verifies', async () => {
  process.env.CELLD_QUEUE_MODE = 'native';
  const secret = 'dev-fleet-queue-test';
  const subject = 'system:serviceaccount:celld:world-celld';
  const audience = 'world-celld-callback';
  const { privateKey, publicKey } = await generateKeyPair('ES256');
  const jwk = { ...(await exportJWK(publicKey)), kid: 'k1', alg: 'ES256' };

  // Stands in for both the EKS OIDC issuer and the token sidecar.
  let issuer = '';
  const identity = http.createServer(async (request, response) => {
    if (request.url === '/.well-known/openid-configuration') {
      response.writeHead(200, { 'content-type': 'application/json' });
      response.end(JSON.stringify({ issuer, jwks_uri: `${issuer}/keys` }));
    } else if (request.url === '/keys') {
      response.writeHead(200, { 'content-type': 'application/json' });
      response.end(JSON.stringify({ keys: [jwk] }));
    } else if (request.url === '/token') {
      const token = await new SignJWT({})
        .setProtectedHeader({ alg: 'ES256', kid: 'k1' })
        .setIssuer(issuer)
        .setAudience(audience)
        .setSubject(subject)
        .setExpirationTime('1h')
        .sign(privateKey);
      response.writeHead(200, { 'content-type': 'text/plain' });
      response.end(token);
    } else {
      response.writeHead(404);
      response.end();
    }
  });
  await new Promise<void>((resolve) => identity.listen(0, '127.0.0.1', resolve));
  issuer = `http://127.0.0.1:${(identity.address() as AddressInfo).port}`;

  const fleet = await startDevFleet({ secret, callbackTokenUrl: `${issuer}/token` });
  let resolveDelivery!: (value: { status: number; scheme: string | undefined }) => void;
  const delivered = new Promise<{ status: number; scheme: string | undefined }>((resolve) => {
    resolveDelivery = resolve;
  });
  let world!: ReturnType<typeof createCelldWorld>;
  const app = http.createServer(async (request, response) => {
    const chunks: Buffer[] = [];
    for await (const chunk of request) chunks.push(chunk as Buffer);
    const handler = world.createQueueHandler('__wkf_workflow_', async () => undefined);
    const result = await handler(
      new Request(`http://127.0.0.1${request.url ?? ''}`, {
        method: request.method,
        headers: request.headers as Record<string, string>,
        body: Buffer.concat(chunks),
      }),
    );
    resolveDelivery({
      status: result.status,
      scheme: request.headers.authorization?.split(' ', 1)[0],
    });
    response.writeHead(result.status);
    response.end();
  });

  try {
    await new Promise<void>((resolve) => app.listen(0, '127.0.0.1', resolve));
    world = createCelldWorld({
      fleetUrl: fleet.url,
      secret,
      callbackOidc: { issuer, audience, subjects: [subject] },
      baseUrl: `http://127.0.0.1:${(app.address() as AddressInfo).port}`,
    });
    expect(world.queueAuthMode).toBe('skip');
    await world.queue('__wkf_workflow_test', {
      __healthCheck: true,
      correlationId: 'dev-fleet-callback-oidc',
    });

    await expect(delivered).resolves.toEqual({ status: 204, scheme: 'Bearer' });
  } finally {
    await new Promise<void>((resolve) => app.close(() => resolve()));
    await new Promise<void>((resolve) => identity.close(() => resolve()));
    await fleet.stop();
  }
}, 10_000);
