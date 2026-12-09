/**
 * App-side settings for verifying the fleet's flow-route deliveries with
 * workload identity (OIDC). The verifier itself is shared with the worker,
 * which uses it for app → fleet RPC calls (see ./oidc.ts).
 */
import {
  bearerToken,
  createOidcVerifier,
  type OidcConfig,
  type OidcVerifier,
  parseOidcSettings,
  validateOidcConfig,
} from './oidc.js';

export { bearerToken };
export { MAX_OIDC_TOKEN_BYTES as MAX_CALLBACK_TOKEN_BYTES } from './oidc.js';

export interface CallbackOidcConfig extends OidcConfig {
  /**
   * A file holding the issuer's key set (JWKS JSON), re-read every 10
   * minutes, for an app that cannot reach the issuer. Ignored with `jwks`.
   */
  jwksFile?: string;
}

/** Checks one presented bearer token; never throws. */
export type CallbackTokenVerifier = OidcVerifier;

const LABEL = 'world-celld: callbackOidc';
const ENV = {
  issuer: 'CELLD_CALLBACK_OIDC_ISSUER',
  audience: 'CELLD_CALLBACK_OIDC_AUDIENCE',
  subjects: 'CELLD_CALLBACK_OIDC_SUBJECTS',
  jwksUrl: 'CELLD_CALLBACK_OIDC_JWKS_URL',
  jwks: 'CELLD_CALLBACK_OIDC_JWKS',
} as const;
const ENV_JWKS_FILE = 'CELLD_CALLBACK_OIDC_JWKS_FILE';

export function validateCallbackOidcConfig(value: unknown): CallbackOidcConfig {
  const config: CallbackOidcConfig = validateOidcConfig(LABEL, value);
  const jwksFile = (value as { jwksFile?: unknown }).jwksFile;
  if (jwksFile !== undefined) {
    if (typeof jwksFile !== 'string' || jwksFile.trim().length === 0) {
      throw new TypeError(`${LABEL}.jwksFile must be a non-empty string`);
    }
    config.jwksFile = jwksFile.trim();
  }
  return config;
}

/**
 * Reads `CELLD_CALLBACK_OIDC_*`. None set: `undefined`. Some set: issuer,
 * audience, and subjects (comma-separated or a JSON array) are all required,
 * so a half-configured deployment fails at startup instead of running open.
 */
export function callbackOidcFromEnv(
  env: Record<string, string | undefined> = process.env,
): CallbackOidcConfig | undefined {
  const jwksFile = env[ENV_JWKS_FILE] || undefined;
  const config = parseOidcSettings(
    'world-celld',
    {
      issuer: env[ENV.issuer],
      audience: env[ENV.audience],
      subjects: env[ENV.subjects],
      jwksUrl: env[ENV.jwksUrl],
      jwks: env[ENV.jwks],
    },
    ENV,
  );
  if (!config) {
    if (jwksFile) {
      throw new TypeError(
        `world-celld: ${ENV.issuer}, ${ENV.audience}, and ${ENV.subjects} must all be set`,
      );
    }
    return undefined;
  }
  return jwksFile ? validateCallbackOidcConfig({ ...config, jwksFile }) : config;
}

async function readKeyFile(path: string): Promise<unknown> {
  const { readFile } = await import('node:fs/promises');
  return JSON.parse(await readFile(path, 'utf8'));
}

export function createCallbackTokenVerifier(
  config: CallbackOidcConfig,
  options: { fetch?: typeof fetch; now?: () => number } = {},
): CallbackTokenVerifier {
  const { jwksFile } = config;
  return createOidcVerifier(config, {
    ...options,
    ...(jwksFile && !config.jwks ? { loadJwks: () => readKeyFile(jwksFile) } : {}),
  });
}
