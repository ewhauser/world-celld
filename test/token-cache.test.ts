import { afterEach, beforeEach, describe, expect, it, vi } from 'vitest';
import {
  createTokenCache,
  TOKEN_EXPIRY_MARGIN_MS,
  TOKEN_FAILURE_BACKOFF_MS,
  TOKEN_REFRESH_MS,
} from '../src/token-cache.js';
import {
  callbackToken,
  callbackTokenSources,
  callbackTokenUrlFor,
  parseCallbackTokenUrls,
  resetCallbackTokenCache,
  validateCallbackTokenUrl,
} from '../src/worker/callback-token.js';
import { createWorldTokenGetter } from '../src/world-token.js';
import { createSharedRead, readBoundedText } from '../src/shared-read.js';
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

  it('raises a check failure on re-read instead of falling back to the cached token', async () => {
    let audience = 'world-celld-rpc';
    const get = createTokenCache('t', async () => jwt({ exp: NOW / 1000 + 3600, aud: audience }), {
      now: clock,
      check: () => {
        if (audience !== 'world-celld-rpc') throw new Error('wrong audience');
      },
    });
    await get();
    audience = 'world-celld-callback';
    now += TOKEN_REFRESH_MS;
    await expect(get()).rejects.toThrow(/wrong audience/);
  });

  it('backs off after a rejected token instead of re-reading on every call', async () => {
    let audience = 'world-celld-callback';
    const read = vi.fn<() => Promise<string>>(async () =>
      jwt({ exp: NOW / 1000 + 3600, aud: audience }),
    );
    const get = createTokenCache('t', read, {
      now: clock,
      check: () => {
        if (audience !== 'world-celld-rpc') throw new Error('wrong audience');
      },
    });
    await expect(get()).rejects.toThrow(/wrong audience/);
    await expect(get()).rejects.toThrow(/wrong audience/);
    expect(read).toHaveBeenCalledTimes(1);
    audience = 'world-celld-rpc';
    now += TOKEN_FAILURE_BACKOFF_MS;
    await expect(get()).resolves.toContain('.');
    expect(read).toHaveBeenCalledTimes(2);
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

describe('shared reads', () => {
  it('shares one read between callers', async () => {
    const read = vi.fn<() => Promise<number>>().mockResolvedValue(7);
    const shared = createSharedRead(read, 1_000, 'r');
    await expect(Promise.all([shared(), shared()])).resolves.toEqual([7, 7]);
    expect(read).toHaveBeenCalledTimes(1);
  });

  it('gives each caller the full deadline from when it joins', async () => {
    vi.useFakeTimers();
    try {
      let finish!: (value: number) => void;
      const read = vi.fn<() => Promise<number>>(
        () =>
          new Promise<number>((resolve) => {
            finish = resolve;
          }),
      );
      const shared = createSharedRead(read, 1_000, 'slow read');
      const first = shared().then(
        () => 'settled',
        (error: unknown) => (error instanceof Error ? error.message : String(error)),
      );
      await vi.advanceTimersByTimeAsync(900);
      const late = shared();
      await vi.advanceTimersByTimeAsync(100);
      expect(await first).toMatch(/did not finish/);
      finish(5);
      await expect(late).resolves.toBe(5);
      expect(read).toHaveBeenCalledTimes(1);
    } finally {
      vi.useRealTimers();
    }
  });

  it('gives up on a read that never settles and starts a new one after the deadline', async () => {
    vi.useFakeTimers();
    try {
      const read = vi
        .fn<() => Promise<number>>()
        .mockReturnValueOnce(new Promise<number>(() => undefined))
        .mockResolvedValueOnce(9);
      const shared = createSharedRead(read, 1_000, 'key read');
      const first = shared().then(
        () => 'settled',
        (error: unknown) => (error instanceof Error ? error.message : String(error)),
      );
      await vi.advanceTimersByTimeAsync(1_000);
      expect(await first).toMatch(/key read did not finish in 1000 ms/);
      await expect(shared()).resolves.toBe(9);
      expect(read).toHaveBeenCalledTimes(2);
    } finally {
      vi.useRealTimers();
    }
  });

  it('refuses an oversized body while reading it, not after', async () => {
    let pulled = 0;
    const body = new ReadableStream<Uint8Array>({
      pull(controller) {
        pulled++;
        controller.enqueue(new Uint8Array(1024));
      },
    });
    await expect(readBoundedText(new Response(body), 4096, 'body')).rejects.toThrow(
      /body exceeds 4096 bytes/,
    );
    expect(pulled).toBeLessThan(10);
    await expect(
      readBoundedText(
        new Response('x', { headers: { 'content-length': '999999' } }),
        4096,
        'declared',
      ),
    ).rejects.toThrow(/declared exceeds/);
    await expect(readBoundedText(new Response('hello'), 4096, 'ok')).resolves.toBe('hello');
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

  it('reads its clock from resetCallbackTokenCache', async () => {
    let now = Date.now();
    resetCallbackTokenCache(() => now);
    const fetchStub = vi
      .fn<typeof fetch>()
      .mockImplementation(async () => new Response(jwt({ exp: Date.now() / 1000 + 3600 })));
    vi.stubGlobal('fetch', fetchStub);
    await callbackToken(URL_A);
    await callbackToken(URL_A);
    expect(fetchStub).toHaveBeenCalledTimes(1);
    now += TOKEN_REFRESH_MS;
    await callbackToken(URL_A);
    expect(fetchStub).toHaveBeenCalledTimes(2);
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

describe('worker callback token sources per delivery origin', () => {
  it('normalizes origin keys', () => {
    const urls = parseCallbackTokenUrls(
      JSON.stringify({
        'HTTP://App-A.svc.cluster.local/': 'http://127.0.0.1:9095/a',
        'https://app-b.internal:443': 'https://tokens.internal/b',
      }),
    );
    expect([...urls]).toEqual([
      ['http://app-a.svc.cluster.local', 'http://127.0.0.1:9095/a'],
      ['https://app-b.internal', 'https://tokens.internal/b'],
    ]);
  });

  it.each([
    ['https://a.internal/path', /must be an origin/],
    ['https://a.internal?', /must be an origin/],
    ['https://a.internal/?x=1', /must be an origin/],
    ['https://a.internal#', /must be an origin/],
    ['https://user:pw@a.internal', /must be an origin/],
    ['ftp://a.internal', /must be an origin/],
    ['a.internal', /must be an absolute origin/],
  ])('refuses the key %s', (key, error) => {
    expect(() =>
      parseCallbackTokenUrls(JSON.stringify({ [key]: 'http://127.0.0.1:9095/a' })),
    ).toThrow(error);
  });

  it('refuses two keys for one origin', () => {
    expect(() =>
      parseCallbackTokenUrls(
        JSON.stringify({
          'https://a.internal': 'https://t/a',
          'https://A.internal/': 'https://t/b',
        }),
      ),
    ).toThrow(/more than once/);
  });

  it.each([[42], [''], ['http://tokens.internal/a'], ['https://u:p@tokens.internal/a']])(
    'refuses the token URL %j',
    (url) => {
      expect(() => parseCallbackTokenUrls(JSON.stringify({ 'https://a.internal': url }))).toThrow(
        /WORKFLOW_CALLBACK_TOKEN_URLS\["https:\/\/a.internal"\]/,
      );
    },
  );

  it('picks a source by the target origin, and none for an unlisted one', () => {
    const sources = callbackTokenSources({
      WORKFLOW_CALLBACK_TOKEN_URLS: JSON.stringify({ 'https://a.internal': 'https://t/a' }),
    });
    expect(callbackTokenUrlFor(sources, 'https://a.internal/base/')).toBe('https://t/a');
    expect(callbackTokenUrlFor(sources, 'https://a.internal:8443')).toBeUndefined();
    expect(callbackTokenUrlFor(sources, 'https://b.internal')).toBeUndefined();
  });

  it('keeps WORKFLOW_CALLBACK_TOKEN_URL for every destination', () => {
    const sources = callbackTokenSources({ WORKFLOW_CALLBACK_TOKEN_URL: 'https://t/one' });
    expect(callbackTokenUrlFor(sources, 'https://a.internal')).toBe('https://t/one');
    expect(callbackTokenUrlFor(sources, 'https://b.internal')).toBe('https://t/one');
  });

  it('treats empty vars as unset, and refuses both set', () => {
    expect(
      callbackTokenSources({ WORKFLOW_CALLBACK_TOKEN_URL: '', WORKFLOW_CALLBACK_TOKEN_URLS: '' }),
    ).toBeUndefined();
    expect(() =>
      callbackTokenSources({
        WORKFLOW_CALLBACK_TOKEN_URL: 'https://t/one',
        WORKFLOW_CALLBACK_TOKEN_URLS: '{}',
      }),
    ).toThrow(/not both/);
  });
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
