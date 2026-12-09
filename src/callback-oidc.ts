/**
 * Workload identity (OIDC) authentication for flow-route deliveries.
 *
 * The alternative to a shared callback secret: the fleet's Queue consumer
 * presents a short-lived OIDC token issued to its workload (on EKS, a
 * projected Kubernetes ServiceAccount token) as `Authorization: Bearer`, and
 * the app verifies it against the issuer's published keys.
 *
 * Audience alone does not identify the fleet: any workload the issuer serves
 * can ask for a token with any audience (a Pod picks its projected token's
 * audience itself). So the subject must also be on an allow-list.
 */
import { createRemoteJWKSet, customFetch, jwtVerify, type JWTVerifyGetKey } from 'jose';
import { debug } from './util.js';

export interface CallbackOidcConfig {
  /**
   * The token's exact `iss` claim, e.g. an EKS cluster's OIDC issuer
   * `https://oidc.eks.us-east-1.amazonaws.com/id/EXAMPLED539D4633E53DE1B71EXAMPLE`.
   */
  issuer: string;
  /** A value the token's `aud` claim must contain, e.g. `world-celld-callback`. */
  audience: string;
  /**
   * Accepted `sub` claims; at least one. On EKS:
   * `system:serviceaccount:<namespace>:<serviceaccount>` of the fleet's Pods.
   */
  subjects: string[];
  /**
   * The issuer's JWKS URL. Default: the `jwks_uri` of
   * `${issuer}/.well-known/openid-configuration`.
   */
  jwksUrl?: string;
}

export interface CallbackTokenVerifierOptions {
  /** Fetch used for discovery and JWKS reads (tests). Default: global fetch. */
  fetch?: typeof fetch;
}

/** Checks one presented bearer token; never throws. */
export type CallbackTokenVerifier = (token: string) => Promise<boolean>;

/** Asymmetric algorithms only: a shared-key (HS*) token proves nothing about the sender. */
const ACCEPTED_ALGORITHMS = [
  'RS256',
  'RS384',
  'RS512',
  'PS256',
  'PS384',
  'PS512',
  'ES256',
  'ES384',
  'ES512',
  'EdDSA',
  'Ed25519',
];
/** Largest bearer token checked; projected ServiceAccount tokens are ~1 KB. */
export const MAX_CALLBACK_TOKEN_BYTES = 16 * 1024;
const CLOCK_TOLERANCE_SECONDS = 30;
const JWKS_TIMEOUT_MS = 5_000;
/** Refetch an unknown `kid` at most this often, so forged tokens cannot hammer the issuer. */
const JWKS_COOLDOWN_MS = 30_000;
const JWKS_CACHE_MAX_AGE_MS = 10 * 60 * 1000;

const ENV_ISSUER = 'CELLD_CALLBACK_OIDC_ISSUER';
const ENV_AUDIENCE = 'CELLD_CALLBACK_OIDC_AUDIENCE';
const ENV_SUBJECTS = 'CELLD_CALLBACK_OIDC_SUBJECTS';
const ENV_JWKS_URL = 'CELLD_CALLBACK_OIDC_JWKS_URL';

function isLoopbackHost(hostname: string): boolean {
  return hostname === 'localhost' || hostname === '127.0.0.1' || hostname === '[::1]';
}

/** HTTPS, or HTTP to a loopback host for local development. */
function validateKeyUrl(label: string, value: string): string {
  let url: URL;
  try {
    url = new URL(value);
  } catch {
    throw new TypeError(`${label} must be an absolute URL`);
  }
  if (url.protocol !== 'https:' && !(url.protocol === 'http:' && isLoopbackHost(url.hostname))) {
    throw new TypeError(`${label} must use https (http is allowed only for localhost)`);
  }
  if (url.username || url.password) {
    throw new TypeError(`${label} must not contain credentials`);
  }
  return value;
}

function nonEmptyString(label: string, value: unknown): string {
  if (typeof value !== 'string' || value.trim().length === 0) {
    throw new TypeError(`${label} must be a non-empty string`);
  }
  return value.trim();
}

export function validateCallbackOidcConfig(value: unknown): CallbackOidcConfig {
  if (value === null || typeof value !== 'object' || Array.isArray(value)) {
    throw new TypeError('world-celld: callbackOidc must be an object');
  }
  const input = value as Record<string, unknown>;
  const issuer = validateKeyUrl(
    'world-celld: callbackOidc.issuer',
    nonEmptyString('world-celld: callbackOidc.issuer', input.issuer),
  );
  const audience = nonEmptyString('world-celld: callbackOidc.audience', input.audience);
  if (!Array.isArray(input.subjects) || input.subjects.length === 0) {
    throw new TypeError(
      'world-celld: callbackOidc.subjects must list at least one accepted subject',
    );
  }
  const subjects = input.subjects.map((subject, index) =>
    nonEmptyString(`world-celld: callbackOidc.subjects[${index}]`, subject),
  );
  const config: CallbackOidcConfig = { issuer, audience, subjects };
  if (input.jwksUrl !== undefined) {
    config.jwksUrl = validateKeyUrl(
      'world-celld: callbackOidc.jwksUrl',
      nonEmptyString('world-celld: callbackOidc.jwksUrl', input.jwksUrl),
    );
  }
  return config;
}

/**
 * Reads `CELLD_CALLBACK_OIDC_*`. None set: `undefined`. Some set: all of
 * issuer, audience, and subjects (comma-separated) are required, so a
 * half-configured deployment fails at startup instead of running open.
 */
export function callbackOidcFromEnv(
  env: Record<string, string | undefined> = process.env,
): CallbackOidcConfig | undefined {
  const issuer = env[ENV_ISSUER] || undefined;
  const audience = env[ENV_AUDIENCE] || undefined;
  const subjects = env[ENV_SUBJECTS] || undefined;
  const jwksUrl = env[ENV_JWKS_URL] || undefined;
  if (!issuer && !audience && !subjects && !jwksUrl) return undefined;
  if (!issuer || !audience || !subjects) {
    throw new TypeError(
      `world-celld: ${ENV_ISSUER}, ${ENV_AUDIENCE}, and ${ENV_SUBJECTS} must all be set to authenticate deliveries with OIDC`,
    );
  }
  return validateCallbackOidcConfig({
    issuer,
    audience,
    subjects: subjects
      .split(',')
      .map((subject) => subject.trim())
      .filter((subject) => subject.length > 0),
    ...(jwksUrl ? { jwksUrl } : {}),
  });
}

/** The token of an `Authorization: Bearer <token>` header, or `undefined`. */
export function bearerToken(header: string | null): string | undefined {
  if (!header) return undefined;
  const match = /^Bearer[ ]+([^ ]+)[ ]*$/i.exec(header);
  return match?.[1];
}

async function discoverJwksUrl(issuer: string, fetchImpl: typeof fetch): Promise<string> {
  const url = `${issuer.replace(/\/$/, '')}/.well-known/openid-configuration`;
  const response = await fetchImpl(url, {
    headers: { accept: 'application/json' },
    signal: AbortSignal.timeout(JWKS_TIMEOUT_MS),
  });
  if (!response.ok) {
    await response.body?.cancel().catch(() => undefined);
    throw new Error(`OIDC discovery at ${url} returned ${response.status}`);
  }
  const document = (await response.json()) as { issuer?: unknown; jwks_uri?: unknown };
  if (document.issuer !== issuer) {
    throw new Error(`OIDC discovery at ${url} names a different issuer`);
  }
  if (typeof document.jwks_uri !== 'string') {
    throw new Error(`OIDC discovery at ${url} has no jwks_uri`);
  }
  return validateKeyUrl('OIDC discovery jwks_uri', document.jwks_uri);
}

export function createCallbackTokenVerifier(
  config: CallbackOidcConfig,
  options: CallbackTokenVerifierOptions = {},
): CallbackTokenVerifier {
  const fetchImpl = options.fetch ?? ((input, init) => fetch(input, init));
  const subjects = new Set(config.subjects);
  let keySet: Promise<JWTVerifyGetKey> | undefined;

  function keys(): Promise<JWTVerifyGetKey> {
    if (!keySet) {
      const pending = (async () => {
        const jwksUrl = config.jwksUrl ?? (await discoverJwksUrl(config.issuer, fetchImpl));
        return createRemoteJWKSet(new URL(jwksUrl), {
          timeoutDuration: JWKS_TIMEOUT_MS,
          cooldownDuration: JWKS_COOLDOWN_MS,
          cacheMaxAge: JWKS_CACHE_MAX_AGE_MS,
          [customFetch]: fetchImpl,
        });
      })();
      keySet = pending;
      // A failed discovery is retried by the next delivery, not cached.
      pending.catch(() => {
        if (keySet === pending) keySet = undefined;
      });
    }
    return keySet;
  }

  const getKey: JWTVerifyGetKey = async (header, token) => (await keys())(header, token);

  return async (token) => {
    if (token.length === 0 || token.length > MAX_CALLBACK_TOKEN_BYTES) return false;
    try {
      const { payload } = await jwtVerify(token, getKey, {
        issuer: config.issuer,
        audience: config.audience,
        algorithms: ACCEPTED_ALGORITHMS,
        clockTolerance: CLOCK_TOLERANCE_SECONDS,
        requiredClaims: ['exp', 'sub'],
      });
      if (typeof payload.sub === 'string' && subjects.has(payload.sub)) return true;
      debug('refused callback token: subject %s is not accepted', payload.sub);
      return false;
    } catch (error) {
      debug('refused callback token: %s', error instanceof Error ? error.message : String(error));
      return false;
    }
  };
}
