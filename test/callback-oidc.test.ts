import { exportJWK, generateKeyPair, SignJWT, UnsecuredJWT, type JWK } from 'jose';
import { beforeAll, describe, expect, it, vi } from 'vitest';
import {
  bearerToken,
  callbackOidcFromEnv,
  type CallbackOidcConfig,
  createCallbackTokenVerifier,
  MAX_CALLBACK_TOKEN_BYTES,
  validateCallbackOidcConfig,
} from '../src/callback-oidc.js';

const ISSUER = 'https://oidc.eks.us-east-1.amazonaws.com/id/EXAMPLE';
const JWKS_URL = `${ISSUER}/keys`;
const AUDIENCE = 'world-celld-callback';
const SUBJECT = 'system:serviceaccount:celld:world-celld';
const CONFIG: CallbackOidcConfig = { issuer: ISSUER, audience: AUDIENCE, subjects: [SUBJECT] };

type KeyPair = Awaited<ReturnType<typeof generateKeyPair>>;
let issuerKey: KeyPair;
let otherKey: KeyPair;
let issuerJwk: JWK;

function urlOf(input: string | URL | Request): string {
  return typeof input === 'string' ? input : input instanceof URL ? input.href : input.url;
}

beforeAll(async () => {
  issuerKey = await generateKeyPair('RS256');
  otherKey = await generateKeyPair('RS256');
  issuerJwk = { ...(await exportJWK(issuerKey.publicKey)), kid: 'issuer-key', alg: 'RS256' };
});

function jsonResponse(body: unknown, status = 200): Response {
  return new Response(JSON.stringify(body), {
    status,
    headers: { 'content-type': 'application/json' },
  });
}

/** Serves discovery and the issuer's JWKS; records every URL read. */
function issuerFetch(discoveryIssuer = ISSUER) {
  return vi.fn<typeof fetch>(async (input) => {
    const url = urlOf(input);
    if (url === `${ISSUER}/.well-known/openid-configuration`) {
      return jsonResponse({ issuer: discoveryIssuer, jwks_uri: JWKS_URL });
    }
    if (url === JWKS_URL) return jsonResponse({ keys: [issuerJwk] });
    return new Response(null, { status: 404 });
  });
}

interface TokenOptions {
  key?: KeyPair['privateKey'];
  kid?: string;
  issuer?: string;
  audience?: string | string[];
  subject?: string | null;
  expiresAt?: number | null;
}

async function token(options: TokenOptions = {}): Promise<string> {
  const now = Math.floor(Date.now() / 1000);
  const jwt = new SignJWT({})
    .setProtectedHeader({ alg: 'RS256', kid: options.kid ?? 'issuer-key' })
    .setIssuer(options.issuer ?? ISSUER)
    .setAudience(options.audience ?? AUDIENCE)
    .setIssuedAt(now);
  if (options.subject !== null) jwt.setSubject(options.subject ?? SUBJECT);
  if (options.expiresAt !== null) jwt.setExpirationTime(options.expiresAt ?? now + 3600);
  return jwt.sign(options.key ?? issuerKey.privateKey);
}

describe('callback token verifier', () => {
  it('accepts a token from the issuer for the audience and an allowed subject', async () => {
    const fetchStub = issuerFetch();
    const verify = createCallbackTokenVerifier(
      { ...CONFIG, jwksUrl: JWKS_URL },
      {
        fetch: fetchStub,
      },
    );

    await expect(verify(await token())).resolves.toBe(true);
    await expect(verify(await token({ audience: ['other', AUDIENCE] }))).resolves.toBe(true);
    // The JWKS is cached across deliveries.
    await expect(verify(await token())).resolves.toBe(true);
    expect(fetchStub).toHaveBeenCalledTimes(1);
  });

  it('discovers the JWKS from the issuer when no jwksUrl is configured', async () => {
    const fetchStub = issuerFetch();
    const verify = createCallbackTokenVerifier(CONFIG, { fetch: fetchStub });

    await expect(verify(await token())).resolves.toBe(true);
    const urls = fetchStub.mock.calls.map(([input]) => urlOf(input));
    expect(urls).toEqual([`${ISSUER}/.well-known/openid-configuration`, JWKS_URL]);
  });

  it('refuses every token when discovery names a different issuer', async () => {
    const verify = createCallbackTokenVerifier(CONFIG, {
      fetch: issuerFetch('https://attacker.example'),
    });
    await expect(verify(await token())).resolves.toBe(false);
  });

  it('retries a failed discovery on the next delivery', async () => {
    const healthy = issuerFetch();
    const fetchStub = vi
      .fn<typeof fetch>()
      .mockRejectedValueOnce(new Error('issuer unreachable'))
      .mockImplementation(healthy);
    const verify = createCallbackTokenVerifier(CONFIG, { fetch: fetchStub });

    await expect(verify(await token())).resolves.toBe(false);
    await expect(verify(await token())).resolves.toBe(true);
  });

  it.each<[string, () => Promise<string>]>([
    [
      'another issuer',
      () => token({ issuer: 'https://oidc.eks.us-east-1.amazonaws.com/id/OTHER' }),
    ],
    ['another audience', () => token({ audience: 'sts.amazonaws.com' })],
    [
      'a subject not on the allow-list',
      () => token({ subject: 'system:serviceaccount:default:default' }),
    ],
    ['no subject', () => token({ subject: null })],
    ['no expiry', () => token({ expiresAt: null })],
    ['an expired token', () => token({ expiresAt: Math.floor(Date.now() / 1000) - 120 })],
    ['a signature from an unknown key', () => token({ key: otherKey.privateKey })],
    [
      'an unknown key that reuses the issuer kid',
      () => token({ key: otherKey.privateKey, kid: 'issuer-key' }),
    ],
    [
      'an unsigned (alg none) token',
      async () =>
        new UnsecuredJWT({ sub: SUBJECT })
          .setIssuer(ISSUER)
          .setAudience(AUDIENCE)
          .setExpirationTime('1h')
          .encode(),
    ],
    [
      'an HS256 token keyed with the public JWK',
      async () =>
        new SignJWT({ sub: SUBJECT })
          .setProtectedHeader({ alg: 'HS256', kid: 'issuer-key' })
          .setIssuer(ISSUER)
          .setAudience(AUDIENCE)
          .setExpirationTime('1h')
          .sign(new TextEncoder().encode(JSON.stringify(issuerJwk))),
    ],
    ['garbage', async () => 'not.a.jwt'],
    ['an oversized token', async () => 'a'.repeat(MAX_CALLBACK_TOKEN_BYTES + 1)],
  ])('refuses %s', async (_label, make) => {
    const verify = createCallbackTokenVerifier(
      { ...CONFIG, jwksUrl: JWKS_URL },
      {
        fetch: issuerFetch(),
      },
    );
    await expect(verify(await make())).resolves.toBe(false);
  });
});

describe('callback OIDC configuration', () => {
  it('validates and normalizes a configuration', () => {
    expect(
      validateCallbackOidcConfig({
        issuer: ` ${ISSUER} `,
        audience: AUDIENCE,
        subjects: [` ${SUBJECT}`],
        jwksUrl: JWKS_URL,
      }),
    ).toEqual({ ...CONFIG, jwksUrl: JWKS_URL });
    expect(
      validateCallbackOidcConfig({
        issuer: 'http://localhost:9000',
        audience: AUDIENCE,
        subjects: [SUBJECT],
      }).issuer,
    ).toBe('http://localhost:9000');
  });

  it.each<[string, unknown, RegExp]>([
    ['a non-object', 'issuer', /must be an object/],
    ['no issuer', { audience: AUDIENCE, subjects: [SUBJECT] }, /issuer/],
    ['a plain-HTTP issuer', { ...CONFIG, issuer: 'http://oidc.example' }, /https/],
    ['a relative issuer', { ...CONFIG, issuer: 'oidc.example' }, /absolute URL/],
    ['no audience', { issuer: ISSUER, subjects: [SUBJECT] }, /audience/],
    ['no subjects', { issuer: ISSUER, audience: AUDIENCE }, /subjects/],
    ['an empty subject list', { ...CONFIG, subjects: [] }, /subjects/],
    ['a blank subject', { ...CONFIG, subjects: [' '] }, /subjects\[0\]/],
    ['a plain-HTTP jwksUrl', { ...CONFIG, jwksUrl: 'http://oidc.example/keys' }, /https/],
    [
      'credentials in the jwksUrl',
      { ...CONFIG, jwksUrl: 'https://u:p@oidc.example/keys' },
      /credentials/,
    ],
  ])('rejects %s', (_label, value, message) => {
    expect(() => validateCallbackOidcConfig(value)).toThrow(message);
  });

  it('reads CELLD_CALLBACK_OIDC_* and requires issuer, audience, and subjects together', () => {
    expect(callbackOidcFromEnv({})).toBeUndefined();
    expect(
      callbackOidcFromEnv({
        CELLD_CALLBACK_OIDC_ISSUER: ISSUER,
        CELLD_CALLBACK_OIDC_AUDIENCE: AUDIENCE,
        CELLD_CALLBACK_OIDC_SUBJECTS: `${SUBJECT}, system:serviceaccount:celld:other ,`,
        CELLD_CALLBACK_OIDC_JWKS_URL: JWKS_URL,
      }),
    ).toEqual({
      ...CONFIG,
      subjects: [SUBJECT, 'system:serviceaccount:celld:other'],
      jwksUrl: JWKS_URL,
    });
    expect(() =>
      callbackOidcFromEnv({
        CELLD_CALLBACK_OIDC_ISSUER: ISSUER,
        CELLD_CALLBACK_OIDC_AUDIENCE: AUDIENCE,
      }),
    ).toThrow(/must all be set/);
    expect(() => callbackOidcFromEnv({ CELLD_CALLBACK_OIDC_JWKS_URL: JWKS_URL })).toThrow(
      /must all be set/,
    );
  });

  it.each<[string | null, string | undefined]>([
    ['Bearer abc.def.ghi', 'abc.def.ghi'],
    ['bearer abc.def.ghi', 'abc.def.ghi'],
    ['Bearer   abc ', 'abc'],
    ['Basic abc', undefined],
    ['Bearer', undefined],
    ['Bearer a b', undefined],
    [null, undefined],
  ])('reads the bearer token of %j', (header, expected) => {
    expect(bearerToken(header)).toBe(expected);
  });
});
