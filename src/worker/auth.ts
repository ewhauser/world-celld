/**
 * Authentication for the worker router's RPC and stream routes.
 *
 * A request presents `Authorization: Bearer <credential>`, which is accepted
 * when it is WORLD_SECRET (constant-time compare) or a workload identity
 * token (OIDC JWT) that passes WORLD_OIDC_* verification. Either may be
 * configured, or both while a deployment moves from the secret to OIDC.
 *
 * Fails closed: with neither configured, or with a half-configured
 * WORLD_OIDC_*, every protected route returns 503 instead of forwarding
 * unauthenticated traffic (the eve-ambient celld-worker pattern).
 */

import {
  createOidcVerifier,
  type OidcConfig,
  type OidcVerifier,
  type OidcVerifyContext,
  parseOidcSettings,
} from '../oidc.js';
import { timingSafeEqual } from '../timing-safe.js';

export { timingSafeEqual };

export type AuthResult = { ok: true } | { ok: false; response: Response };

export interface WorldAuthEnv {
  WORLD_SECRET?: string;
  /** Expected `iss` of app tokens. */
  WORLD_OIDC_ISSUER?: string;
  /** A value the token's `aud` must contain; distinct from the callback audience. */
  WORLD_OIDC_AUDIENCE?: string;
  /** Accepted `sub` claims: comma-separated, or a JSON array. */
  WORLD_OIDC_SUBJECTS?: string;
  /** Optional; otherwise discovered from the issuer. */
  WORLD_OIDC_JWKS_URL?: string;
  /** Optional inline key set (JWKS JSON), for a fleet that cannot reach the issuer. */
  WORLD_OIDC_JWKS?: string;
}

const OIDC_VARS = {
  issuer: 'WORLD_OIDC_ISSUER',
  audience: 'WORLD_OIDC_AUDIENCE',
  subjects: 'WORLD_OIDC_SUBJECTS',
  jwksUrl: 'WORLD_OIDC_JWKS_URL',
  jwks: 'WORLD_OIDC_JWKS',
} as const;

/** The parsed WORLD_OIDC_* config, or undefined; throws when half-configured. */
export function worldOidcConfig(env: WorldAuthEnv): OidcConfig | undefined {
  return parseOidcSettings(
    'world-celld',
    {
      issuer: env.WORLD_OIDC_ISSUER,
      audience: env.WORLD_OIDC_AUDIENCE,
      subjects: env.WORLD_OIDC_SUBJECTS,
      jwksUrl: env.WORLD_OIDC_JWKS_URL,
      jwks: env.WORLD_OIDC_JWKS,
    },
    OIDC_VARS,
  );
}

/** One verifier per isolate per configuration, so its key cache is shared. */
const verifiers = new Map<string, OidcVerifier | undefined>();

function worldOidcVerifier(env: WorldAuthEnv): OidcVerifier | undefined {
  const key = JSON.stringify([
    env.WORLD_OIDC_ISSUER,
    env.WORLD_OIDC_AUDIENCE,
    env.WORLD_OIDC_SUBJECTS,
    env.WORLD_OIDC_JWKS_URL,
    env.WORLD_OIDC_JWKS,
  ]);
  if (!verifiers.has(key)) {
    const config = worldOidcConfig(env);
    verifiers.set(key, config ? createOidcVerifier(config) : undefined);
  }
  return verifiers.get(key);
}

function refuse(status: number, name: string, message: string): AuthResult {
  return { ok: false, response: Response.json({ error: { name, message } }, { status }) };
}

export async function authenticate(
  request: Request,
  env: WorldAuthEnv,
  context?: OidcVerifyContext,
): Promise<AuthResult> {
  let verifier: OidcVerifier | undefined;
  try {
    verifier = worldOidcVerifier(env);
  } catch (error) {
    return refuse(503, 'WorldMisconfigured', (error as Error).message);
  }
  if (!env.WORLD_SECRET && !verifier) {
    return refuse(503, 'WorldNotConfigured', 'neither WORLD_SECRET nor WORLD_OIDC_* is configured');
  }

  const header = request.headers.get('authorization') ?? '';
  const credential = header.startsWith('Bearer ') ? header.slice('Bearer '.length) : '';
  if (credential) {
    if (env.WORLD_SECRET && (await timingSafeEqual(credential, env.WORLD_SECRET))) {
      return { ok: true };
    }
    if (verifier && (await verifier(credential, context))) return { ok: true };
  }
  return refuse(401, 'Unauthorized', 'invalid or missing bearer credential');
}
