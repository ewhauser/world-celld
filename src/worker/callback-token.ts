/**
 * The workload identity token the Queue consumer presents to the app's flow
 * route (`Authorization: Bearer`), read from WORKFLOW_CALLBACK_TOKEN_URL.
 *
 * celld gives Workers no filesystem or identity binding, so the token comes
 * from an HTTP source next to the fleet. On EKS that is a sidecar serving the
 * Pod's projected ServiceAccount token file; the kubelet rotates the file, so
 * the token is re-read often and never used past its own expiry.
 */

/** Re-read the source at least this often, so a rotated token is picked up. */
export const CALLBACK_TOKEN_REFRESH_MS = 60_000;
/** Stop presenting a token this long before its `exp`, for clock skew and transit. */
export const CALLBACK_TOKEN_EXPIRY_MARGIN_MS = 60_000;
const CALLBACK_TOKEN_FETCH_TIMEOUT_MS = 5_000;
const MAX_CALLBACK_TOKEN_BYTES = 16 * 1024;
const JWT_SHAPE = /^[A-Za-z0-9_-]+\.[A-Za-z0-9_-]+\.[A-Za-z0-9_-]+$/;

interface CachedToken {
  url: string;
  token: string;
  /** Re-read the source after this. */
  refreshAt: number;
  /** Never present the token after this. */
  usableUntil: number;
}

let cached: CachedToken | undefined;
let inflight: { url: string; promise: Promise<CachedToken> } | undefined;

function base64UrlDecode(segment: string): string {
  const base64 = segment.replace(/-/g, '+').replace(/_/g, '/');
  const padded = base64 + '='.repeat((4 - (base64.length % 4)) % 4);
  const binary = atob(padded);
  return new TextDecoder().decode(Uint8Array.from(binary, (char) => char.charCodeAt(0)));
}

/** The token's `exp` in epoch ms. Unverified: the app does the verifying. */
function tokenExpiry(token: string): number {
  let exp: unknown;
  try {
    exp = (JSON.parse(base64UrlDecode(token.split('.')[1])) as { exp?: unknown }).exp;
  } catch {
    throw new Error('world-celld: callback token payload is not JSON');
  }
  if (typeof exp !== 'number' || !Number.isFinite(exp)) {
    throw new Error('world-celld: callback token has no exp claim');
  }
  return exp * 1000;
}

async function readToken(url: string, now: () => number): Promise<CachedToken> {
  const response = await fetch(url, {
    headers: { accept: 'application/jwt, text/plain' },
    signal: AbortSignal.timeout(CALLBACK_TOKEN_FETCH_TIMEOUT_MS),
  });
  if (!response.ok) {
    await response.body?.cancel().catch(() => undefined);
    throw new Error(`world-celld: callback token source returned ${response.status}`);
  }
  const text = await response.text();
  if (text.length > MAX_CALLBACK_TOKEN_BYTES) {
    throw new Error('world-celld: callback token exceeds 16 KiB');
  }
  const token = text.trim();
  if (!JWT_SHAPE.test(token)) {
    throw new Error('world-celld: callback token source did not return a JWT');
  }
  const fetchedAt = now();
  const usableUntil = tokenExpiry(token) - CALLBACK_TOKEN_EXPIRY_MARGIN_MS;
  if (usableUntil <= fetchedAt) {
    throw new Error('world-celld: callback token source returned an expired token');
  }
  return {
    url,
    token,
    refreshAt: Math.min(fetchedAt + CALLBACK_TOKEN_REFRESH_MS, usableUntil),
    usableUntil,
  };
}

/**
 * The current token from `url`. Concurrent callers share one read. If a
 * re-read fails, a token that has not yet reached its expiry margin is still
 * used; otherwise the error propagates and the delivery is retried.
 */
export async function callbackToken(url: string, now: () => number = Date.now): Promise<string> {
  const at = now();
  if (cached?.url === url && at < cached.refreshAt) return cached.token;
  let entry = inflight;
  if (entry?.url !== url) {
    const read = { url, promise: readToken(url, now) };
    entry = read;
    inflight = read;
    void read.promise
      .then(
        (token) => {
          cached = token;
          return undefined;
        },
        () => undefined,
      )
      .finally(() => {
        if (inflight === read) inflight = undefined;
      });
  }
  try {
    return (await entry.promise).token;
  } catch (error) {
    if (cached?.url === url && now() < cached.usableUntil) return cached.token;
    throw error;
  }
}

/** Forget the cached token (tests). */
export function resetCallbackTokenCache(): void {
  cached = undefined;
  inflight = undefined;
}
