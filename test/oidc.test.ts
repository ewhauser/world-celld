import { mkdtempSync, rmSync, writeFileSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { exportJWK, generateKeyPair, SignJWT, UnsecuredJWT, type JWK } from 'jose';
import { afterAll, beforeAll, describe, expect, it, vi } from 'vitest';
import {
  callbackOidcFromEnv,
  createCallbackTokenVerifier,
  validateCallbackOidcConfig,
} from '../src/callback-oidc.js';
import {
  bearerToken,
  createOidcVerifier,
  KEY_FAILURE_BACKOFF_MS,
  KEY_REFRESH_MS,
  KEY_UNKNOWN_KID_COOLDOWN_MS,
  MAX_OIDC_TOKEN_BYTES,
  type OidcConfig,
  parseOidcSettings,
  unverifiedAudiences,
  validateOidcConfig,
} from '../src/oidc.js';

const ISSUER = 'https://oidc.eks.us-east-1.amazonaws.com/id/EXAMPLE';
const JWKS_URL = `${ISSUER}/keys`;
const AUDIENCE = 'world-celld-callback';
const SUBJECT = 'system:serviceaccount:celld:world-celld';
const CONFIG: OidcConfig = { issuer: ISSUER, audience: AUDIENCE, subjects: [SUBJECT] };
const NAMES = {
  issuer: 'X_ISSUER',
  audience: 'X_AUDIENCE',
  subjects: 'X_SUBJECTS',
  jwksUrl: 'X_JWKS_URL',
  jwks: 'X_JWKS',
};

type KeyPair = Awaited<ReturnType<typeof generateKeyPair>>;
let issuerKey: KeyPair;
let rotatedKey: KeyPair;
let otherKey: KeyPair;
let issuerJwk: JWK;
let rotatedJwk: JWK;

beforeAll(async () => {
  issuerKey = await generateKeyPair('RS256');
  rotatedKey = await generateKeyPair('RS256');
  otherKey = await generateKeyPair('RS256');
  issuerJwk = { ...(await exportJWK(issuerKey.publicKey)), kid: 'issuer-key', alg: 'RS256' };
  rotatedJwk = { ...(await exportJWK(rotatedKey.publicKey)), kid: 'rotated-key', alg: 'RS256' };
});

function urlOf(input: string | URL | Request): string {
  return typeof input === 'string' ? input : input instanceof URL ? input.href : input.url;
}

function jsonResponse(body: unknown, status = 200): Response {
  return new Response(JSON.stringify(body), {
    status,
    headers: { 'content-type': 'application/json' },
  });
}

/** Serves discovery and the issuer's JWKS; `keys` can change between calls. */
function issuerFetch(options: { discoveryIssuer?: string; keys?: () => JWK[] } = {}) {
  return vi.fn<typeof fetch>(async (input) => {
    const url = urlOf(input);
    if (url === `${ISSUER}/.well-known/openid-configuration`) {
      return jsonResponse({ issuer: options.discoveryIssuer ?? ISSUER, jwks_uri: JWKS_URL });
    }
    if (url === JWKS_URL) return jsonResponse({ keys: options.keys?.() ?? [issuerJwk] });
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

/** A settable clock that starts at real time, so freshly signed tokens are valid. */
function clock() {
  let now = Date.now();
  return {
    now: () => now,
    advance(ms: number) {
      now += ms;
    },
  };
}

describe('OIDC verifier', () => {
  it('accepts a token from the issuer for the audience and an allowed subject', async () => {
    const fetchStub = issuerFetch();
    const verify = createOidcVerifier({ ...CONFIG, jwksUrl: JWKS_URL }, { fetch: fetchStub });

    await expect(verify(await token())).resolves.toBe(true);
    await expect(verify(await token({ audience: ['other', AUDIENCE] }))).resolves.toBe(true);
    await expect(verify(await token())).resolves.toBe(true);
    expect(fetchStub).toHaveBeenCalledTimes(1);
  });

  it('discovers the JWKS from the issuer when no jwksUrl is configured', async () => {
    const fetchStub = issuerFetch();
    const verify = createOidcVerifier(CONFIG, { fetch: fetchStub });

    await expect(verify(await token())).resolves.toBe(true);
    expect(fetchStub.mock.calls.map(([input]) => urlOf(input))).toEqual([
      `${ISSUER}/.well-known/openid-configuration`,
      JWKS_URL,
    ]);
  });

  it('ignores a trailing slash on the configured, discovered, or token issuer', async () => {
    const verify = createOidcVerifier(
      { ...CONFIG, issuer: `${ISSUER}/` },
      { fetch: issuerFetch({ discoveryIssuer: ISSUER }) },
    );
    await expect(verify(await token())).resolves.toBe(true);
    await expect(verify(await token({ issuer: `${ISSUER}/` }))).resolves.toBe(true);
  });

  it('refuses every token when discovery names a different issuer', async () => {
    const verify = createOidcVerifier(CONFIG, {
      fetch: issuerFetch({ discoveryIssuer: 'https://attacker.example' }),
    });
    await expect(verify(await token())).resolves.toBe(false);
  });

  it('backs off after a failed key read instead of fetching on every request', async () => {
    const time = clock();
    const healthy = issuerFetch();
    const fetchStub = vi
      .fn<typeof fetch>()
      .mockRejectedValueOnce(new Error('issuer unreachable'))
      .mockImplementation(healthy);
    const verify = createOidcVerifier(CONFIG, { fetch: fetchStub, now: time.now });

    await expect(verify(await token())).resolves.toBe(false);
    // Within the backoff: refused without another fetch.
    await expect(verify(await token())).resolves.toBe(false);
    await expect(verify(await token())).resolves.toBe(false);
    expect(fetchStub).toHaveBeenCalledTimes(1);

    time.advance(KEY_FAILURE_BACKOFF_MS);
    await expect(verify(await token())).resolves.toBe(true);
  });

  it('keeps verifying with cached keys when a refresh fails (issuer outage)', async () => {
    const time = clock();
    let down = false;
    const healthy = issuerFetch();
    const fetchStub = vi.fn<typeof fetch>(async (input, init) => {
      if (down) throw new Error('issuer unreachable');
      return healthy(input, init);
    });
    const verify = createOidcVerifier(
      { ...CONFIG, jwksUrl: JWKS_URL },
      {
        fetch: fetchStub,
        now: time.now,
      },
    );

    await expect(verify(await token())).resolves.toBe(true);
    down = true;
    time.advance(KEY_REFRESH_MS);
    await expect(verify(await token())).resolves.toBe(true);
    expect(fetchStub).toHaveBeenCalledTimes(2);
    // The failed refresh backs off: the next request does not refetch.
    await expect(verify(await token())).resolves.toBe(true);
    expect(fetchStub).toHaveBeenCalledTimes(2);
  });

  it('refreshes stale keys in the background, never delaying a request on a hung issuer', async () => {
    const time = clock();
    let hang = false;
    const healthy = issuerFetch();
    const fetchStub = vi.fn<typeof fetch>(async (input, init) =>
      hang ? await new Promise<Response>(() => undefined) : await healthy(input, init),
    );
    const verify = createOidcVerifier(
      { ...CONFIG, jwksUrl: JWKS_URL },
      {
        fetch: fetchStub,
        now: time.now,
      },
    );
    await expect(verify(await token())).resolves.toBe(true);

    hang = true;
    time.advance(KEY_REFRESH_MS);
    const waitUntil = vi.fn<(promise: Promise<unknown>) => void>();
    const started = Date.now();
    await expect(verify(await token(), { waitUntil })).resolves.toBe(true);
    expect(Date.now() - started).toBeLessThan(1_000);
    expect(fetchStub).toHaveBeenCalledTimes(2);
    expect(waitUntil).toHaveBeenCalledOnce();
    // Later requests leave the refresh in flight alone: no new fetch, and
    // only the request that started it keeps it alive.
    const laterWaitUntil = vi.fn<(promise: Promise<unknown>) => void>();
    await expect(verify(await token(), { waitUntil: laterWaitUntil })).resolves.toBe(true);
    expect(fetchStub).toHaveBeenCalledTimes(2);
    expect(laterWaitUntil).not.toHaveBeenCalled();
  });

  it('picks up a rotated key, refetching for unknown kids at most once per cooldown', async () => {
    const time = clock();
    let keys = [issuerJwk];
    const fetchStub = issuerFetch({ keys: () => keys });
    const verify = createOidcVerifier(
      { ...CONFIG, jwksUrl: JWKS_URL },
      {
        fetch: fetchStub,
        now: time.now,
      },
    );
    const rotated = await token({ key: rotatedKey.privateKey, kid: 'rotated-key' });

    await expect(verify(await token())).resolves.toBe(true);
    keys = [issuerJwk, rotatedJwk];
    // Just after a read: no refetch yet.
    await expect(verify(rotated)).resolves.toBe(false);
    expect(fetchStub).toHaveBeenCalledTimes(1);

    time.advance(KEY_UNKNOWN_KID_COOLDOWN_MS);
    await expect(verify(rotated)).resolves.toBe(true);
    expect(fetchStub).toHaveBeenCalledTimes(2);
  });

  it('verifies with an inline key set without fetching anything', async () => {
    const fetchStub = vi.fn<typeof fetch>();
    const verify = createOidcVerifier(
      { ...CONFIG, jwks: { keys: [issuerJwk] } },
      {
        fetch: fetchStub,
      },
    );
    await expect(verify(await token())).resolves.toBe(true);
    await expect(verify(await token({ key: otherKey.privateKey, kid: 'x' }))).resolves.toBe(false);
    expect(fetchStub).not.toHaveBeenCalled();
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
    ['an oversized token', async () => 'a'.repeat(MAX_OIDC_TOKEN_BYTES + 1)],
  ])('refuses %s', async (_label, make) => {
    const verify = createOidcVerifier({ ...CONFIG, jwksUrl: JWKS_URL }, { fetch: issuerFetch() });
    await expect(verify(await make())).resolves.toBe(false);
  });
});

describe('OIDC configuration', () => {
  it('validates and normalizes a configuration', () => {
    expect(
      validateOidcConfig('cfg', {
        issuer: ` ${ISSUER} `,
        audience: AUDIENCE,
        subjects: [` ${SUBJECT}`],
        jwksUrl: JWKS_URL,
      }),
    ).toEqual({ ...CONFIG, jwksUrl: JWKS_URL });
    expect(
      validateOidcConfig('cfg', { issuer: 'http://localhost:9000', audience: 'a', subjects: ['s'] })
        .issuer,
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
    ['an empty key set', { ...CONFIG, jwks: { keys: [] } }, /non-empty keys/],
    [
      'a private key in the key set',
      { ...CONFIG, jwks: { keys: [{ kty: 'RSA', d: 'secret' }] } },
      /public keys only/,
    ],
  ])('rejects %s', (_label, value, message) => {
    expect(() => validateOidcConfig('cfg', value)).toThrow(message);
  });

  it('parses string settings: comma or JSON subjects, inline JWKS, all-or-nothing', () => {
    expect(parseOidcSettings('x', {}, NAMES)).toBeUndefined();
    expect(
      parseOidcSettings(
        'x',
        { issuer: ISSUER, audience: AUDIENCE, subjects: `${SUBJECT}, b ,`, jwksUrl: JWKS_URL },
        NAMES,
      ),
    ).toEqual({ ...CONFIG, subjects: [SUBJECT, 'b'], jwksUrl: JWKS_URL });
    expect(
      parseOidcSettings(
        'x',
        {
          issuer: ISSUER,
          audience: AUDIENCE,
          subjects: JSON.stringify([SUBJECT, 'a,b']),
          jwks: JSON.stringify({ keys: [issuerJwk] }),
        },
        NAMES,
      ),
    ).toEqual({ ...CONFIG, subjects: [SUBJECT, 'a,b'], jwks: { keys: [issuerJwk] } });
    expect(() => parseOidcSettings('x', { issuer: ISSUER }, NAMES)).toThrow(
      /X_ISSUER, X_AUDIENCE, and X_SUBJECTS must all be set/,
    );
    expect(() => parseOidcSettings('x', { jwks: '{}' }, NAMES)).toThrow(/must all be set/);
    expect(() =>
      parseOidcSettings('x', { issuer: ISSUER, audience: 'a', subjects: '[nope' }, NAMES),
    ).toThrow(/X_SUBJECTS is not a valid JSON array/);
    expect(() =>
      parseOidcSettings('x', { issuer: ISSUER, audience: 'a', subjects: 's', jwks: '{' }, NAMES),
    ).toThrow(/X_JWKS is not valid JSON/);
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

  it('reads the audiences of a token without verifying it', async () => {
    expect(unverifiedAudiences(await token({ audience: ['a', 'b'] }))).toEqual(['a', 'b']);
    expect(unverifiedAudiences(await token())).toEqual([AUDIENCE]);
  });
});

describe('app callback OIDC settings', () => {
  let directory: string;
  beforeAll(() => {
    directory = mkdtempSync(join(tmpdir(), 'world-celld-oidc-'));
  });
  afterAll(() => rmSync(directory, { recursive: true, force: true }));

  it('reads CELLD_CALLBACK_OIDC_* and requires issuer, audience, and subjects together', () => {
    expect(callbackOidcFromEnv({})).toBeUndefined();
    expect(
      callbackOidcFromEnv({
        CELLD_CALLBACK_OIDC_ISSUER: ISSUER,
        CELLD_CALLBACK_OIDC_AUDIENCE: AUDIENCE,
        CELLD_CALLBACK_OIDC_SUBJECTS: `${SUBJECT}, system:serviceaccount:celld:other ,`,
        CELLD_CALLBACK_OIDC_JWKS_URL: JWKS_URL,
        CELLD_CALLBACK_OIDC_JWKS_FILE: '/etc/keys.json',
      }),
    ).toEqual({
      ...CONFIG,
      subjects: [SUBJECT, 'system:serviceaccount:celld:other'],
      jwksUrl: JWKS_URL,
      jwksFile: '/etc/keys.json',
    });
    expect(() =>
      callbackOidcFromEnv({
        CELLD_CALLBACK_OIDC_ISSUER: ISSUER,
        CELLD_CALLBACK_OIDC_AUDIENCE: AUDIENCE,
      }),
    ).toThrow(/must all be set/);
    expect(() => callbackOidcFromEnv({ CELLD_CALLBACK_OIDC_JWKS_FILE: '/k.json' })).toThrow(
      /must all be set/,
    );
  });

  it('verifies against a key file, without fetching', async () => {
    const path = join(directory, 'keys.json');
    writeFileSync(path, JSON.stringify({ keys: [issuerJwk] }));
    const fetchStub = vi.fn<typeof fetch>();
    const verify = createCallbackTokenVerifier(
      validateCallbackOidcConfig({ ...CONFIG, jwksFile: path }),
      { fetch: fetchStub },
    );
    await expect(verify(await token())).resolves.toBe(true);
    expect(fetchStub).not.toHaveBeenCalled();
  });
});
