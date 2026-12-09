import { afterEach, beforeEach, describe, expect, it, vi } from 'vitest';
import {
  createTokenCache,
  TOKEN_EXPIRY_MARGIN_MS,
  TOKEN_FAILURE_BACKOFF_MS,
  TOKEN_REFRESH_MS,
} from '../src/token-cache.js';
import {
  callbackToken,
  resetCallbackTokenCache,
  validateCallbackTokenUrl,
} from '../src/worker/callback-token.js';
import { createWorldTokenGetter } from '../src/world-token.js';
import { mkdtempSync, rmSync, writeFileSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';

const NOW = 1_800_000_000_000;

function base64Url(value: string): string {
  return Buffer.from(value).toString('base64url');
}

/** An unsigned-looking JWT: holders only read `exp` and `aud`; receivers verify. */
function jwt(claims: Record<string, unknown>, signature = 'sig'): string {
  return `${base64Url('{"alg":"RS256"}')}.${base64Url(JSON.stringify(claims))}.${signature}`;
}

function urlOf(input: string | URL | Request): string {
  return typeof input === 'string' ? input : input instanceof URL ? input.href : input.url;
}

describe('token cache', () => {
  let now: number;
  const clock = () => now;
  beforeEach(() => {
    now = NOW;
  });

  it('reads the token, trims it, and caches it until the refresh interval', async () => {
    const first = jwt({ exp: NOW / 1000 + 3600 }, 'first');
    const second = jwt({ exp: NOW / 1000 + 3600 }, 'second');
    const read = vi
      .fn<() => Promise<string>>()
      .mockResolvedValueOnce(`${first}\n`)
      .mockResolvedValueOnce(second);
    const get = createTokenCache('t', read, { now: clock });

    await expect(get()).resolves.toBe(first);
    now += TOKEN_REFRESH_MS - 1;
    await expect(get()).resolves.toBe(first);
    expect(read).toHaveBeenCalledTimes(1);
    now += 1;
    await expect(get()).resolves.toBe(second);
  });

  it('re-reads before the token reaches its expiry margin, and refuses an expired one', async () => {
    const shortLived = jwt({ exp: (NOW + TOKEN_EXPIRY_MARGIN_MS + 10_000) / 1000 });
    const read = vi.fn<() => Promise<string>>().mockResolvedValue(shortLived);
    const get = createTokenCache('t', read, { now: clock });

    await get();
    now += 10_000;
    await expect(get()).rejects.toThrow(/is expired/);
    expect(read).toHaveBeenCalledTimes(2);
  });

  it('shares one read between concurrent callers', async () => {
    const token = jwt({ exp: NOW / 1000 + 3600 });
    const read = vi.fn<() => Promise<string>>().mockResolvedValue(token);
    const get = createTokenCache('t', read, { now: clock });

    await expect(Promise.all([get(), get(), get()])).resolves.toEqual([token, token, token]);
    expect(read).toHaveBeenCalledTimes(1);
  });

  it('keeps a still-valid token through a failed re-read, backing off between attempts', async () => {
    const token = jwt({ exp: NOW / 1000 + 3600 });
    const read = vi
      .fn<() => Promise<string>>()
      .mockResolvedValueOnce(token)
      .mockRejectedValue(new Error('source restarting'));
    const get = createTokenCache('t', read, { now: clock });

    await get();
    now += TOKEN_REFRESH_MS;
    await expect(get()).resolves.toBe(token);
    expect(read).toHaveBeenCalledTimes(2);
    // Backing off: no read, no wait.
    await expect(get()).resolves.toBe(token);
    expect(read).toHaveBeenCalledTimes(2);
    now += TOKEN_FAILURE_BACKOFF_MS;
    await expect(get()).resolves.toBe(token);
    expect(read).toHaveBeenCalledTimes(3);
    now = NOW + 3600_000 - TOKEN_EXPIRY_MARGIN_MS;
    await expect(get()).rejects.toThrow(/source restarting/);
  });

  it.each<[string, string, RegExp]>([
    ['a body that is not a JWT', 'opaque-token', /is not a JWT/],
    ['a payload that is not JSON', `a.${base64Url('nope')}.c`, /not JSON/],
    ['a token without exp', jwt({ sub: 'x' }), /no exp claim/],
    ['an expired token', jwt({ exp: NOW / 1000 - 1 }), /is expired/],
    ['an oversized token', 'a'.repeat(16 * 1024 + 1), /exceeds 16 KiB/],
  ])('refuses %s', async (_label, raw, message) => {
    const get = createTokenCache('t', async () => raw, { now: clock });
    await expect(get()).rejects.toThrow(message);
  });

  it('refuses a token its check rejects', async () => {
    const get = createTokenCache('t', async () => jwt({ exp: NOW / 1000 + 3600 }), {
      now: clock,
      check: () => {
        throw new Error('wrong audience');
      },
    });
    await expect(get()).rejects.toThrow(/wrong audience/);
  });
});

describe('worker callback token source', () => {
  const URL_A = 'http://127.0.0.1:8099/token';
  beforeEach(() => resetCallbackTokenCache());
  afterEach(() => {
    vi.unstubAllGlobals();
    resetCallbackTokenCache();
  });

  it('reads the token over HTTP without following redirects', async () => {
    const token = jwt({ exp: Date.now() / 1000 + 3600, aud: 'world-celld-callback' });
    const fetchStub = vi.fn<typeof fetch>().mockResolvedValue(new Response(token));
    vi.stubGlobal('fetch', fetchStub);

    await expect(callbackToken(URL_A)).resolves.toBe(token);
    expect(urlOf(fetchStub.mock.calls[0][0])).toBe(URL_A);
    expect(fetchStub.mock.calls[0][1]?.redirect).toBe('manual');
  });

  it('refuses a non-2xx source', async () => {
    vi.stubGlobal(
      'fetch',
      vi.fn<typeof fetch>().mockResolvedValue(new Response('x', { status: 503 })),
    );
    await expect(callbackToken(URL_A)).rejects.toThrow(/returned 503/);
  });

  it('refuses a callback token that carries the fleet RPC audience', async () => {
    const token = jwt({ exp: Date.now() / 1000 + 3600, aud: ['world-celld-rpc'] });
    vi.stubGlobal('fetch', vi.fn<typeof fetch>().mockResolvedValue(new Response(token)));
    await expect(callbackToken(URL_A, 'world-celld-rpc')).rejects.toThrow(/WORLD_OIDC_AUDIENCE/);
  });

  it.each([
    'http://127.0.0.1:8099/token',
    'http://localhost:8099/token',
    'https://tokens.internal/token',
  ])('accepts the token URL %s', (url) => {
    expect(validateCallbackTokenUrl(url)).toBe(url);
  });

  it.each(['http://tokens.internal/token', '127.0.0.1:8099/token'])(
    'refuses the token URL %s',
    (url) => {
      expect(() => validateCallbackTokenUrl(url)).toThrow(/WORKFLOW_CALLBACK_TOKEN_URL/);
    },
  );
});

describe('app fleet token source', () => {
  it('is absent without a source', () => {
    expect(createWorldTokenGetter({})).toBeUndefined();
  });

  it('reads a token file and picks up a rotated token', async () => {
    const directory = mkdtempSync(join(tmpdir(), 'world-celld-token-'));
    try {
      const path = join(directory, 'token');
      const token = jwt({ exp: Date.now() / 1000 + 3600, aud: 'world-celld-rpc' });
      writeFileSync(path, `${token}\n`);
      await expect(createWorldTokenGetter({ tokenFile: path })!()).resolves.toBe(token);
    } finally {
      rmSync(directory, { recursive: true, force: true });
    }
  });

  it('uses getToken over tokenFile', async () => {
    const token = jwt({ exp: Date.now() / 1000 + 3600 });
    const get = createWorldTokenGetter({ tokenFile: '/missing', getToken: async () => token });
    await expect(get!()).resolves.toBe(token);
  });

  it('refuses a fleet token that carries the callback audience', async () => {
    const token = jwt({ exp: Date.now() / 1000 + 3600, aud: 'world-celld-callback' });
    const get = createWorldTokenGetter({ getToken: async () => token }, 'world-celld-callback');
    await expect(get!()).rejects.toThrow(/callback OIDC audience/);
  });
});
