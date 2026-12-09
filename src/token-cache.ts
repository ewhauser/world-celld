/**
 * Caches a workload identity token (an OIDC JWT) that its holder presents as
 * `Authorization: Bearer`. Worker-safe: no Node built-ins.
 *
 * Sources rotate their tokens (the kubelet rewrites a projected
 * ServiceAccount token file before it expires), so the cache re-reads often
 * and never hands out a token within a margin of its own `exp`.
 */
import { MAX_OIDC_TOKEN_BYTES, unverifiedJwtClaims } from './oidc.js';
import { createSharedRead } from './shared-read.js';

/** Re-read the source at least this often, so a rotated token is picked up. */
export const TOKEN_REFRESH_MS = 60_000;
/** Stop presenting a token this long before its `exp`, for clock skew and transit. */
export const TOKEN_EXPIRY_MARGIN_MS = 60_000;
/**
 * After a failed re-read, keep using the cached token this long before
 * trying the source again, so a dead source does not delay every request.
 */
export const TOKEN_FAILURE_BACKOFF_MS = 10_000;
/** A shared token read is abandoned after this (see createSharedRead). */
export const TOKEN_READ_DEADLINE_MS = 10_000;
const JWT_SHAPE = /^[A-Za-z0-9_-]+\.[A-Za-z0-9_-]+\.[A-Za-z0-9_-]+$/;

export interface TokenCacheOptions {
  /** Clock (tests). Default: Date.now. */
  now?: () => number;
  /**
   * Throws if the fresh token must not be presented (e.g. a wrong audience).
   * That is a configuration error: it is raised at once, never papered over
   * with the previously cached token.
   */
  check?: (token: string) => void;
}

interface CachedToken {
  token: string;
  /** Re-read the source after this. */
  refreshAt: number;
  /** Never present the token after this. */
  usableUntil: number;
}

/**
 * Validates `raw` as a JWT and returns it trimmed with its `exp` in ms.
 * `label` names the source in errors.
 */
export function parseSourceToken(label: string, raw: string): { token: string; expiresAt: number } {
  if (raw.length > MAX_OIDC_TOKEN_BYTES) throw new Error(`${label} exceeds 16 KiB`);
  const token = raw.trim();
  if (!JWT_SHAPE.test(token)) throw new Error(`${label} is not a JWT`);
  let exp: unknown;
  try {
    exp = unverifiedJwtClaims(token).exp;
  } catch {
    throw new Error(`${label} payload is not JSON`);
  }
  if (typeof exp !== 'number' || !Number.isFinite(exp)) {
    throw new Error(`${label} has no exp claim`);
  }
  return { token, expiresAt: exp * 1000 };
}

/** The source returned a token that its holder must not present. */
class TokenRejectedError extends Error {}

/**
 * A getter for the current token from `read`. Concurrent callers share one
 * read. If a re-read fails, a token that has not reached its expiry margin is
 * still returned; otherwise the error propagates. A token the `check` refuses
 * always throws.
 */
export function createTokenCache(
  label: string,
  read: () => Promise<string>,
  options: TokenCacheOptions = {},
): () => Promise<string> {
  const now = options.now ?? Date.now;
  let cached: CachedToken | undefined;
  /** A refused token: rethrown without re-reading the source until `until`. */
  let rejection: { error: TokenRejectedError; until: number } | undefined;

  async function readFresh(): Promise<CachedToken> {
    const { token, expiresAt } = parseSourceToken(label, await read());
    const fetchedAt = now();
    const usableUntil = expiresAt - TOKEN_EXPIRY_MARGIN_MS;
    if (usableUntil <= fetchedAt) throw new Error(`${label} is expired`);
    try {
      options.check?.(token);
    } catch (error) {
      throw new TokenRejectedError(error instanceof Error ? error.message : String(error));
    }
    return { token, refreshAt: Math.min(fetchedAt + TOKEN_REFRESH_MS, usableUntil), usableUntil };
  }
  const sharedRead = createSharedRead(readFresh, TOKEN_READ_DEADLINE_MS, `${label} read`);

  return async () => {
    if (rejection && now() < rejection.until) throw rejection.error;
    if (cached && now() < cached.refreshAt) return cached.token;
    try {
      cached = await sharedRead();
      rejection = undefined;
      return cached.token;
    } catch (error) {
      const at = now();
      if (error instanceof TokenRejectedError) {
        // A configuration error: fail, but do not hit the source on every call.
        rejection = { error, until: at + TOKEN_FAILURE_BACKOFF_MS };
        throw error;
      }
      if (cached && at < cached.usableUntil) {
        cached.refreshAt = Math.min(at + TOKEN_FAILURE_BACKOFF_MS, cached.usableUntil);
        return cached.token;
      }
      throw error;
    }
  };
}
