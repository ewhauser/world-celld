import { exportJWK, generateKeyPair, SignJWT, type JWK } from 'jose';
import { beforeAll, describe, expect, it } from 'vitest';
import { authenticate, type WorldAuthEnv } from '../src/worker/auth.js';

const ISSUER = 'https://oidc.eks.us-east-1.amazonaws.com/id/RPC';
const AUDIENCE = 'world-celld-rpc';
const SUBJECT = 'system:serviceaccount:apps:workflow-app';

let privateKey: CryptoKey;
let jwk: JWK;

beforeAll(async () => {
  const pair = await generateKeyPair('ES256');
  privateKey = pair.privateKey;
  jwk = { ...(await exportJWK(pair.publicKey)), kid: 'k1', alg: 'ES256' };
});

async function token(subject = SUBJECT, audience = AUDIENCE): Promise<string> {
  return new SignJWT({})
    .setProtectedHeader({ alg: 'ES256', kid: 'k1' })
    .setIssuer(ISSUER)
    .setAudience(audience)
    .setSubject(subject)
    .setExpirationTime('1h')
    .sign(privateKey);
}

function oidcEnv(extra: WorldAuthEnv = {}): WorldAuthEnv {
  return {
    WORLD_OIDC_ISSUER: ISSUER,
    WORLD_OIDC_AUDIENCE: AUDIENCE,
    WORLD_OIDC_SUBJECTS: SUBJECT,
    // Inline keys: no network in this test.
    WORLD_OIDC_JWKS: JSON.stringify({ keys: [jwk] }),
    ...extra,
  };
}

function request(authorization?: string): Request {
  return new Request('http://fleet/v1/queue/send', {
    method: 'POST',
    headers: authorization ? { authorization } : {},
  });
}

async function refusal(result: Awaited<ReturnType<typeof authenticate>>): Promise<Response> {
  if (result.ok) throw new Error('expected the request to be refused');
  return result.response;
}

async function status(env: WorldAuthEnv, authorization?: string): Promise<number> {
  const result = await authenticate(request(authorization), env);
  return result.ok ? 200 : result.response.status;
}

describe('worker RPC authentication', () => {
  it('fails closed with neither WORLD_SECRET nor WORLD_OIDC_*', async () => {
    const response = await refusal(await authenticate(request('Bearer anything'), {}));
    expect(response.status).toBe(503);
    await expect(response.json()).resolves.toMatchObject({
      error: { name: 'WorldNotConfigured' },
    });
  });

  it('fails closed on a half-configured WORLD_OIDC_*', async () => {
    const response = await refusal(
      await authenticate(request(`Bearer ${await token()}`), {
        WORLD_SECRET: 'secret',
        WORLD_OIDC_ISSUER: ISSUER,
      }),
    );
    expect(response.status).toBe(503);
    await expect(response.json()).resolves.toMatchObject({
      error: { name: 'WorldMisconfigured', message: expect.stringMatching(/must all be set/) },
    });
  });

  it('accepts the secret alone, as before', async () => {
    expect(await status({ WORLD_SECRET: 'secret' }, 'Bearer secret')).toBe(200);
    expect(await status({ WORLD_SECRET: 'secret' }, 'Bearer wrong')).toBe(401);
    expect(await status({ WORLD_SECRET: 'secret' }, `Bearer ${await token()}`)).toBe(401);
  });

  it('accepts a verified token with WORLD_OIDC_* alone', async () => {
    expect(await status(oidcEnv(), `Bearer ${await token()}`)).toBe(200);
    expect(await status(oidcEnv(), `Bearer ${await token('system:serviceaccount:x:y')}`)).toBe(401);
    expect(await status(oidcEnv(), `Bearer ${await token(SUBJECT, 'world-celld-callback')}`)).toBe(
      401,
    );
    expect(await status(oidcEnv(), 'Bearer secret')).toBe(401);
    expect(await status(oidcEnv())).toBe(401);
  });

  it('accepts either credential while migrating', async () => {
    const env = oidcEnv({ WORLD_SECRET: 'secret' });
    expect(await status(env, 'Bearer secret')).toBe(200);
    expect(await status(env, `Bearer ${await token()}`)).toBe(200);
    expect(await status(env, 'Bearer neither')).toBe(401);
  });
});
