/**
 * Bearer-token auth for the worker router.
 *
 * Fails closed: when the WORLD_SECRET var is not configured, every protected
 * route returns 503 instead of forwarding unauthenticated traffic (the
 * eve-ambient celld-worker pattern).
 */

import { timingSafeEqual } from '../timing-safe.js';

export { timingSafeEqual };

export type AuthResult = { ok: true } | { ok: false; response: Response };

export async function authenticate(
  request: Request,
  secret: string | undefined,
): Promise<AuthResult> {
  if (!secret) {
    return {
      ok: false,
      response: Response.json(
        { error: { name: 'WorldNotConfigured', message: 'WORLD_SECRET is not configured' } },
        { status: 503 },
      ),
    };
  }

  const header = request.headers.get('authorization') ?? '';
  const token = header.startsWith('Bearer ') ? header.slice('Bearer '.length) : '';
  if (!token || !(await timingSafeEqual(token, secret))) {
    return {
      ok: false,
      response: Response.json(
        { error: { name: 'Unauthorized', message: 'invalid or missing bearer token' } },
        { status: 401 },
      ),
    };
  }

  return { ok: true };
}
