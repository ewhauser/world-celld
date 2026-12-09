import { afterEach, beforeEach, describe, expect, it, vi } from 'vitest';
import {
  CALLBACK_TOKEN_EXPIRY_MARGIN_MS,
  CALLBACK_TOKEN_REFRESH_MS,
  callbackToken,
  resetCallbackTokenCache,
} from '../src/worker/callback-token.js';

const URL_A = 'http://127.0.0.1:8099/token';
const NOW = 1_800_000_000_000;

function urlOf(input: string | URL | Request): string {
  return typeof input === 'string' ? input : input instanceof URL ? input.href : input.url;
}

function base64Url(value: string): string {
  return Buffer.from(value).toString('base64url');
}

/** An unsigned-looking JWT: the worker only reads `exp`, the app verifies. */
function jwt(claims: Record<string, unknown>, signature = 'sig'): string {
  return `${base64Url('{"alg":"RS256"}')}.${base64Url(JSON.stringify(claims))}.${signature}`;
}

function tokenResponse(body: string, status = 200): Response {
  return new Response(body, { status, headers: { 'content-type': 'text/plain' } });
}

describe('worker callback token source', () => {
  let now: number;
  const clock = () => now;

  beforeEach(() => {
    now = NOW;
    resetCallbackTokenCache();
  });
  afterEach(() => {
    vi.unstubAllGlobals();
    resetCallbackTokenCache();
  });

  it('reads the token, trims it, and caches it until the refresh interval', async () => {
    const first = jwt({ exp: NOW / 1000 + 3600 }, 'first');
    const second = jwt({ exp: NOW / 1000 + 3600 }, 'second');
    const fetchStub = vi
      .fn<typeof fetch>()
      .mockResolvedValueOnce(tokenResponse(`${first}\n`))
      .mockResolvedValueOnce(tokenResponse(second));
    vi.stubGlobal('fetch', fetchStub);

    await expect(callbackToken(URL_A, clock)).resolves.toBe(first);
    now += CALLBACK_TOKEN_REFRESH_MS - 1;
    await expect(callbackToken(URL_A, clock)).resolves.toBe(first);
    expect(fetchStub).toHaveBeenCalledTimes(1);

    now += 1;
    await expect(callbackToken(URL_A, clock)).resolves.toBe(second);
    expect(fetchStub).toHaveBeenCalledTimes(2);
    expect(urlOf(fetchStub.mock.calls[0][0])).toBe(URL_A);
  });

  it('re-reads before the token reaches its expiry margin', async () => {
    const shortLived = jwt({ exp: (NOW + CALLBACK_TOKEN_EXPIRY_MARGIN_MS + 10_000) / 1000 }, 'a');
    const fetchStub = vi
      .fn<typeof fetch>()
      .mockImplementation(async () => tokenResponse(shortLived));
    vi.stubGlobal('fetch', fetchStub);

    await callbackToken(URL_A, clock);
    now += 10_000;
    await expect(callbackToken(URL_A, clock)).rejects.toThrow(/expired token/);
    expect(fetchStub).toHaveBeenCalledTimes(2);
  });

  it('shares one read between concurrent deliveries', async () => {
    const token = jwt({ exp: NOW / 1000 + 3600 });
    const fetchStub = vi.fn<typeof fetch>().mockResolvedValue(tokenResponse(token));
    vi.stubGlobal('fetch', fetchStub);

    const results = await Promise.all([
      callbackToken(URL_A, clock),
      callbackToken(URL_A, clock),
      callbackToken(URL_A, clock),
    ]);
    expect(results).toEqual([token, token, token]);
    expect(fetchStub).toHaveBeenCalledTimes(1);
  });

  it('keeps using a still-valid token when a re-read fails', async () => {
    const token = jwt({ exp: NOW / 1000 + 3600 });
    const fetchStub = vi
      .fn<typeof fetch>()
      .mockResolvedValueOnce(tokenResponse(token))
      .mockRejectedValue(new Error('sidecar restarting'));
    vi.stubGlobal('fetch', fetchStub);

    await callbackToken(URL_A, clock);
    now += CALLBACK_TOKEN_REFRESH_MS;
    await expect(callbackToken(URL_A, clock)).resolves.toBe(token);
    now = NOW + 3600_000 - CALLBACK_TOKEN_EXPIRY_MARGIN_MS;
    await expect(callbackToken(URL_A, clock)).rejects.toThrow(/sidecar restarting/);
  });

  it.each<[string, () => Response, RegExp]>([
    ['a non-2xx status', () => tokenResponse('nope', 503), /returned 503/],
    ['a body that is not a JWT', () => tokenResponse('opaque-token'), /did not return a JWT/],
    ['a payload that is not JSON', () => tokenResponse(`a.${base64Url('nope')}.c`), /not JSON/],
    ['a token without exp', () => tokenResponse(jwt({ sub: 'x' })), /no exp claim/],
    ['an expired token', () => tokenResponse(jwt({ exp: NOW / 1000 - 1 })), /expired token/],
    ['an oversized body', () => tokenResponse('a'.repeat(16 * 1024 + 1)), /exceeds 16 KiB/],
  ])('refuses %s', async (_label, respond, message) => {
    vi.stubGlobal(
      'fetch',
      vi.fn<typeof fetch>().mockImplementation(async () => respond()),
    );
    await expect(callbackToken(URL_A, clock)).rejects.toThrow(message);
  });
});
