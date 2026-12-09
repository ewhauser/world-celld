/**
 * The workload identity token the Queue consumer presents to the app's flow
 * route (`Authorization: Bearer`), read from WORKFLOW_CALLBACK_TOKEN_URL.
 *
 * celld gives Workers no filesystem or identity binding, so the token comes
 * from an HTTP source next to the fleet. On EKS that is a sidecar serving the
 * Pod's projected ServiceAccount token file; the kubelet rotates the file, so
 * the token is re-read often and never used past its own expiry.
 */
import { unverifiedAudiences, validateSecureUrl } from '../oidc.js';
import { readBoundedText } from '../shared-read.js';
import { createTokenCache } from '../token-cache.js';

const CALLBACK_TOKEN_FETCH_TIMEOUT_MS = 5_000;
const MAX_CALLBACK_TOKEN_BYTES = 16 * 1024;

/** HTTPS, or HTTP to a loopback host (a sidecar), like the issuer URLs. */
export function validateCallbackTokenUrl(url: string): string {
  return validateSecureUrl('WORKFLOW_CALLBACK_TOKEN_URL', url);
}

async function readTokenUrl(url: string): Promise<string> {
  const response = await fetch(url, {
    headers: { accept: 'application/jwt, text/plain' },
    redirect: 'manual',
    signal: AbortSignal.timeout(CALLBACK_TOKEN_FETCH_TIMEOUT_MS),
  });
  if (!response.ok) {
    await response.body?.cancel().catch(() => undefined);
    throw new Error(`world-celld: callback token source returned ${response.status}`);
  }
  return await readBoundedText(response, MAX_CALLBACK_TOKEN_BYTES, 'world-celld: callback token');
}

const caches = new Map<string, () => Promise<string>>();
let clock: () => number = Date.now;

/**
 * The current token from `url`. `rpcAudience` is the worker's own
 * WORLD_OIDC_AUDIENCE: a callback token carrying it could be replayed against
 * the fleet's RPC routes by any app it is sent to, so it is refused.
 */
export function callbackToken(url: string, rpcAudience?: string): Promise<string> {
  const key = `${url}\n${rpcAudience ?? ''}`;
  let cache = caches.get(key);
  if (!cache) {
    cache = createTokenCache('world-celld: callback token', () => readTokenUrl(url), {
      now: () => clock(),
      check: (token) => {
        if (rpcAudience && unverifiedAudiences(token).includes(rpcAudience)) {
          throw new Error(
            'world-celld: the callback token carries WORLD_OIDC_AUDIENCE; give the callback direction its own audience',
          );
        }
      },
    });
    caches.set(key, cache);
  }
  return cache();
}

/** Forget cached tokens, and set the clock every cache reads (tests). */
export function resetCallbackTokenCache(now: () => number = Date.now): void {
  caches.clear();
  clock = now;
}
