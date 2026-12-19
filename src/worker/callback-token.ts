/**
 * The workload identity token the Queue consumer presents to the app's flow
 * route (`Authorization: Bearer`), read from WORKFLOW_CALLBACK_TOKEN_URL, or
 * from WORKFLOW_CALLBACK_TOKEN_URLS when the fleet delivers to several apps
 * that each accept only a token for their own audience.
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

/**
 * Where a delivery's token comes from: one URL for every destination, or one
 * per delivery origin. `undefined` when no token source is configured.
 */
export type CallbackTokenSources =
  | { kind: 'single'; url: string }
  | { kind: 'per-origin'; urls: ReadonlyMap<string, string> };

const TOKEN_URLS_VAR = 'WORKFLOW_CALLBACK_TOKEN_URLS';

/** An http(s) origin, written without path, query, fragment or credentials. */
function validateOriginKey(key: string): string {
  let url: URL;
  try {
    url = new URL(key);
  } catch {
    throw new TypeError(`${TOKEN_URLS_VAR} key ${JSON.stringify(key)} must be an absolute origin`);
  }
  if (
    (url.protocol !== 'http:' && url.protocol !== 'https:') ||
    url.username ||
    url.password ||
    // `new URL` normalizes an empty path to `/`; anything longer is a path.
    url.pathname !== '/' ||
    // An empty `?` or `#` leaves search and hash empty, so check the text.
    key.includes('?') ||
    key.includes('#')
  ) {
    throw new TypeError(
      `${TOKEN_URLS_VAR} key ${JSON.stringify(key)} must be an origin (no path, query or credentials)`,
    );
  }
  return url.origin;
}

/** Parse WORKFLOW_CALLBACK_TOKEN_URLS: a JSON object of delivery origin → token URL. */
export function parseCallbackTokenUrls(value: string): ReadonlyMap<string, string> {
  let parsed: unknown;
  try {
    parsed = JSON.parse(value);
  } catch {
    throw new TypeError(`${TOKEN_URLS_VAR} must be a JSON object`);
  }
  if (parsed === null || typeof parsed !== 'object' || Array.isArray(parsed)) {
    throw new TypeError(`${TOKEN_URLS_VAR} must be a JSON object`);
  }
  const urls = new Map<string, string>();
  for (const [key, url] of Object.entries(parsed)) {
    const origin = validateOriginKey(key);
    if (urls.has(origin)) {
      throw new TypeError(`${TOKEN_URLS_VAR} lists the origin ${origin} more than once`);
    }
    if (typeof url !== 'string' || url.length === 0) {
      throw new TypeError(`${TOKEN_URLS_VAR}[${JSON.stringify(key)}] must be a non-empty string`);
    }
    urls.set(origin, validateSecureUrl(`${TOKEN_URLS_VAR}[${JSON.stringify(key)}]`, url));
  }
  return urls;
}

let parsedSources:
  | { single: string; perOrigin: string; sources?: CallbackTokenSources }
  | undefined;

/**
 * The configured token sources, validated. Throws on a malformed value, or
 * when both WORKFLOW_CALLBACK_TOKEN_URL and WORKFLOW_CALLBACK_TOKEN_URLS are set.
 */
export function callbackTokenSources(env: {
  WORKFLOW_CALLBACK_TOKEN_URL?: string;
  WORKFLOW_CALLBACK_TOKEN_URLS?: string;
}): CallbackTokenSources | undefined {
  const single = env.WORKFLOW_CALLBACK_TOKEN_URL ?? '';
  const perOrigin = env.WORKFLOW_CALLBACK_TOKEN_URLS ?? '';
  if (parsedSources && parsedSources.single === single && parsedSources.perOrigin === perOrigin) {
    return parsedSources.sources;
  }
  if (single && perOrigin) {
    throw new TypeError(
      'set WORKFLOW_CALLBACK_TOKEN_URL or WORKFLOW_CALLBACK_TOKEN_URLS, not both',
    );
  }
  let sources: CallbackTokenSources | undefined;
  if (single) sources = { kind: 'single', url: validateCallbackTokenUrl(single) };
  else if (perOrigin) sources = { kind: 'per-origin', urls: parseCallbackTokenUrls(perOrigin) };
  parsedSources = { single, perOrigin, sources };
  return sources;
}

/**
 * The token URL for a delivery to `targetBaseUrl`. An origin that
 * WORKFLOW_CALLBACK_TOKEN_URLS does not list gets none: never another
 * destination's token.
 */
export function callbackTokenUrlFor(
  sources: CallbackTokenSources | undefined,
  targetBaseUrl: string,
): string | undefined {
  if (!sources) return undefined;
  if (sources.kind === 'single') return sources.url;
  return sources.urls.get(new URL(targetBaseUrl).origin);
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
