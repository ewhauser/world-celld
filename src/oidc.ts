/**
 * Workload identity (OIDC) token verification, shared by both directions:
 *
 * - the app verifies the fleet's flow-route deliveries (`callbackOidc`);
 * - the fleet's worker verifies the app's RPC calls (`WORLD_OIDC_*`).
 *
 * Worker-safe: WebCrypto (through jose) and `fetch` only, no Node built-ins
 * and no `process.env`. Each side reads its own settings and passes them to
 * {@link parseOidcSettings}.
 *
 * Audience alone does not identify a caller: any workload an issuer serves
 * can ask for a token with any audience (a Kubernetes Pod picks its projected
 * token's audience itself). So the subject must also be on an allow-list.
 */
import {
  createLocalJWKSet,
  errors,
  jwtVerify,
  type JSONWebKeySet,
  type JWTVerifyGetKey,
} from 'jose';
import { createSharedRead, readBoundedText } from './shared-read.js';
import { debug } from './util.js';

export interface OidcConfig {
  /**
   * The token's `iss` claim, e.g. an EKS cluster's OIDC issuer
   * `https://oidc.eks.us-east-1.amazonaws.com/id/EXAMPLED539D4633E53DE1B71EXAMPLE`.
   * A trailing slash is ignored when comparing.
   */
  issuer: string;
  /** A value the token's `aud` claim must contain, e.g. `world-celld-callback`. */
  audience: string;
  /**
   * Accepted `sub` claims; at least one. On EKS:
   * `system:serviceaccount:<namespace>:<serviceaccount>`.
   */
  subjects: string[];
  /**
   * The issuer's JWKS URL. Default: the `jwks_uri` of
   * `${issuer}/.well-known/openid-configuration`. Ignored with `jwks`.
   */
  jwksUrl?: string;
  /**
   * The issuer's key set, inline, for deployments that cannot reach the
   * issuer. Never refetched: rotate by redeploying.
   */
  jwks?: JSONWebKeySet;
}

export interface OidcVerifierOptions {
  /** Fetch for discovery and key reads. Default: global fetch. */
  fetch?: typeof fetch;
  /** Reads the key set from somewhere other than HTTP (an app-side key file). */
  loadJwks?: () => Promise<unknown>;
  /** Clock (tests). Default: Date.now. */
  now?: () => number;
}

/** Per-request hooks for a verification. */
export interface OidcVerifyContext {
  /**
   * Keeps a background key refresh alive after the response is sent (a
   * Worker's `ctx.waitUntil`). Without it, a Workers runtime may cancel the
   * refresh when the request ends; the next stale request then tries again.
   */
  waitUntil?: (promise: Promise<unknown>) => void;
}

/** Checks one presented bearer token; never throws. */
export type OidcVerifier = (token: string, context?: OidcVerifyContext) => Promise<boolean>;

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
export const MAX_OIDC_TOKEN_BYTES = 16 * 1024;
const CLOCK_TOLERANCE_SECONDS = 30;
const KEY_FETCH_TIMEOUT_MS = 5_000;
/** Refresh fetched keys this often; the old keys stay in use if a refresh fails. */
export const KEY_REFRESH_MS = 10 * 60 * 1000;
/** Refetch for an unknown `kid` at most this often, so forged tokens cannot hammer the issuer. */
export const KEY_UNKNOWN_KID_COOLDOWN_MS = 30_000;
/** After a failed key read, wait this long before trying again. */
export const KEY_FAILURE_BACKOFF_MS = 5_000;
const MAX_KEY_SET_BYTES = 256 * 1024;
/** A shared key read (discovery plus JWKS) is abandoned after this. */
const KEY_READ_DEADLINE_MS = 2 * KEY_FETCH_TIMEOUT_MS + 1_000;

function isLoopbackHost(hostname: string): boolean {
  return hostname === 'localhost' || hostname === '127.0.0.1' || hostname === '[::1]';
}

/** HTTPS, or HTTP to a loopback host; no credentials. Returns the value. */
export function validateSecureUrl(label: string, value: string): string {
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

function validateKeySet(label: string, value: unknown): JSONWebKeySet {
  if (
    value === null ||
    typeof value !== 'object' ||
    !Array.isArray((value as { keys?: unknown }).keys) ||
    (value as { keys: unknown[] }).keys.length === 0
  ) {
    throw new TypeError(`${label} must be a JWKS object with a non-empty keys array`);
  }
  for (const key of (value as { keys: unknown[] }).keys) {
    if (
      key === null ||
      typeof key !== 'object' ||
      typeof (key as { kty?: unknown }).kty !== 'string'
    ) {
      throw new TypeError(`${label} keys must be JWK objects`);
    }
    if ((key as { d?: unknown }).d !== undefined) {
      throw new TypeError(`${label} must hold public keys only`);
    }
  }
  return value as JSONWebKeySet;
}

/** `label` prefixes errors, e.g. `world-celld: callbackOidc`. */
export function validateOidcConfig(label: string, value: unknown): OidcConfig {
  if (value === null || typeof value !== 'object' || Array.isArray(value)) {
    throw new TypeError(`${label} must be an object`);
  }
  const input = value as Record<string, unknown>;
  const issuer = validateSecureUrl(
    `${label}.issuer`,
    nonEmptyString(`${label}.issuer`, input.issuer),
  );
  const audience = nonEmptyString(`${label}.audience`, input.audience);
  if (!Array.isArray(input.subjects) || input.subjects.length === 0) {
    throw new TypeError(`${label}.subjects must list at least one accepted subject`);
  }
  const subjects = input.subjects.map((subject, index) =>
    nonEmptyString(`${label}.subjects[${index}]`, subject),
  );
  const config: OidcConfig = { issuer, audience, subjects };
  if (input.jwksUrl !== undefined) {
    config.jwksUrl = validateSecureUrl(
      `${label}.jwksUrl`,
      nonEmptyString(`${label}.jwksUrl`, input.jwksUrl),
    );
  }
  if (input.jwks !== undefined) config.jwks = validateKeySet(`${label}.jwks`, input.jwks);
  return config;
}

/** Raw string settings, as environment variables or worker vars carry them. */
export interface OidcSettings {
  issuer?: string;
  audience?: string;
  /** Comma-separated, or a JSON array. */
  subjects?: string;
  jwksUrl?: string;
  /** A JWKS as JSON. */
  jwks?: string;
}

/**
 * Parses string settings. None set: `undefined`. Some set: issuer, audience,
 * and subjects are all required, so a half-configured deployment fails
 * instead of running open. `names` spells each setting in errors.
 */
export function parseOidcSettings(
  label: string,
  settings: OidcSettings,
  names: Record<keyof OidcSettings, string>,
): OidcConfig | undefined {
  const issuer = settings.issuer || undefined;
  const audience = settings.audience || undefined;
  const subjects = settings.subjects || undefined;
  const jwksUrl = settings.jwksUrl || undefined;
  const jwks = settings.jwks || undefined;
  if (!issuer && !audience && !subjects && !jwksUrl && !jwks) return undefined;
  if (!issuer || !audience || !subjects) {
    throw new TypeError(
      `${label}: ${names.issuer}, ${names.audience}, and ${names.subjects} must all be set`,
    );
  }
  let subjectList: unknown;
  if (subjects.trim().startsWith('[')) {
    try {
      subjectList = JSON.parse(subjects);
    } catch {
      throw new TypeError(`${label}: ${names.subjects} is not a valid JSON array`);
    }
  } else {
    subjectList = subjects
      .split(',')
      .map((subject) => subject.trim())
      .filter((subject) => subject.length > 0);
  }
  let keySet: unknown;
  if (jwks) {
    try {
      keySet = JSON.parse(jwks);
    } catch {
      throw new TypeError(`${label}: ${names.jwks} is not valid JSON`);
    }
  }
  return validateOidcConfig(label, {
    issuer,
    audience,
    subjects: subjectList,
    ...(jwksUrl ? { jwksUrl } : {}),
    ...(keySet !== undefined ? { jwks: keySet } : {}),
  });
}

/** The token of an `Authorization: Bearer <token>` header, or `undefined`. */
export function bearerToken(header: string | null): string | undefined {
  if (!header) return undefined;
  const match = /^Bearer[ ]+([^ ]+)[ ]*$/i.exec(header);
  return match?.[1];
}

function base64UrlDecode(segment: string): string {
  const base64 = segment.replace(/-/g, '+').replace(/_/g, '/');
  const padded = base64 + '='.repeat((4 - (base64.length % 4)) % 4);
  const binary = atob(padded);
  return new TextDecoder().decode(Uint8Array.from(binary, (char) => char.charCodeAt(0)));
}

/**
 * The claims of a JWT, decoded but NOT verified: for a sender checking the
 * token it is about to present (expiry, audience), never for trusting one.
 */
export function unverifiedJwtClaims(token: string): Record<string, unknown> {
  const payload = token.split('.')[1];
  if (payload === undefined) throw new Error('token is not a JWT');
  const claims: unknown = JSON.parse(base64UrlDecode(payload));
  if (claims === null || typeof claims !== 'object' || Array.isArray(claims)) {
    throw new Error('token payload is not a JSON object');
  }
  return claims as Record<string, unknown>;
}

/** The `aud` values of a JWT, unverified (see {@link unverifiedJwtClaims}). */
export function unverifiedAudiences(token: string): string[] {
  const aud = unverifiedJwtClaims(token).aud;
  if (typeof aud === 'string') return [aud];
  return Array.isArray(aud)
    ? aud.filter((value): value is string => typeof value === 'string')
    : [];
}

function withoutTrailingSlash(value: string): string {
  return value.replace(/\/+$/, '');
}

async function readJson(url: string, fetchImpl: typeof fetch): Promise<unknown> {
  const response = await fetchImpl(url, {
    headers: { accept: 'application/json' },
    redirect: 'manual',
    signal: AbortSignal.timeout(KEY_FETCH_TIMEOUT_MS),
  });
  if (!response.ok) {
    await response.body?.cancel().catch(() => undefined);
    throw new Error(`${url} returned ${response.status}`);
  }
  return JSON.parse(await readBoundedText(response, MAX_KEY_SET_BYTES, `${url} response`));
}

/**
 * The issuer's keys. Keeps the last good set when a refresh fails, so a
 * short issuer outage never refuses a token those keys verify, and refreshes
 * stale keys in the background, so a slow issuer never delays a request the
 * cached keys can serve. Every read that fails is followed by a backoff, so
 * requests (forged ones included) cannot turn into a stream of fetches to
 * the issuer.
 */
class IssuerKeys {
  readonly #config: OidcConfig;
  readonly #fetch: typeof fetch;
  readonly #loadJwks: (() => Promise<unknown>) | undefined;
  readonly #now: () => number;
  #keys: JWTVerifyGetKey | undefined;
  #jwksUrl: string | undefined;
  #loadedAt = -Infinity;
  #attemptedAt = -Infinity;
  #failedAt = -Infinity;
  /** A background refresh is running: later stale requests leave it alone. */
  #refreshing = false;
  /** One read at a time; callers (possibly other requests) share it. */
  readonly #load: () => Promise<void>;

  constructor(config: OidcConfig, options: OidcVerifierOptions) {
    this.#config = config;
    this.#fetch = options.fetch ?? ((input, init) => fetch(input, init));
    this.#loadJwks = options.loadJwks;
    this.#now = options.now ?? Date.now;
    this.#jwksUrl = config.jwksUrl;
    if (config.jwks) this.#keys = createLocalJWKSet(config.jwks);
    this.#load = createSharedRead(() => this.#read(), KEY_READ_DEADLINE_MS, 'issuer key read');
  }

  get #static(): boolean {
    return this.#config.jwks !== undefined;
  }

  async #discoverJwksUrl(): Promise<string> {
    const base = withoutTrailingSlash(this.#config.issuer);
    const url = `${base}/.well-known/openid-configuration`;
    const document = (await readJson(url, this.#fetch)) as { issuer?: unknown; jwks_uri?: unknown };
    if (typeof document.issuer !== 'string' || withoutTrailingSlash(document.issuer) !== base) {
      throw new Error(`OIDC discovery at ${url} names a different issuer`);
    }
    if (typeof document.jwks_uri !== 'string') {
      throw new Error(`OIDC discovery at ${url} has no jwks_uri`);
    }
    return validateSecureUrl('OIDC discovery jwks_uri', document.jwks_uri);
  }

  async #read(): Promise<void> {
    this.#attemptedAt = this.#now();
    try {
      let raw: unknown;
      if (this.#loadJwks) {
        raw = await this.#loadJwks();
      } else {
        this.#jwksUrl ??= await this.#discoverJwksUrl();
        raw = await readJson(this.#jwksUrl, this.#fetch);
      }
      this.#keys = createLocalJWKSet(validateKeySet('issuer key set', raw));
      this.#loadedAt = this.#now();
    } catch (error) {
      this.#failedAt = this.#now();
      throw error;
    }
  }

  #mayRead(cooldownMs: number): boolean {
    const now = this.#now();
    return (
      !this.#static &&
      now - this.#failedAt >= KEY_FAILURE_BACKOFF_MS &&
      now - this.#attemptedAt >= cooldownMs
    );
  }

  /** The key lookup for one verification. */
  getKey(context: OidcVerifyContext | undefined): JWTVerifyGetKey {
    return async (header, token) => await this.#getKey(header, token, context);
  }

  async #getKey(
    header: Parameters<JWTVerifyGetKey>[0],
    token: Parameters<JWTVerifyGetKey>[1],
    context: OidcVerifyContext | undefined,
  ): Promise<Awaited<ReturnType<JWTVerifyGetKey>>> {
    if (!this.#keys) {
      if (!this.#mayRead(0)) throw new Error('issuer keys are unavailable (backing off)');
      await this.#load();
    } else if (
      !this.#refreshing &&
      this.#now() - this.#loadedAt >= KEY_REFRESH_MS &&
      this.#mayRead(0)
    ) {
      // Stale but usable: verify with these keys now, refresh in the
      // background, and keep them if the refresh fails. Only the request
      // that starts the refresh keeps it alive (waitUntil); the rest skip it.
      this.#refreshing = true;
      const refresh = this.#load()
        .catch((error: unknown) => {
          debug(`issuer key refresh failed, keeping cached keys: ${String(error)}`);
        })
        .finally(() => {
          this.#refreshing = false;
        });
      context?.waitUntil?.(refresh);
    }
    try {
      return await this.#keys!(header, token);
    } catch (error) {
      // A rotated key: refetch, at most once per cooldown.
      if (error instanceof errors.JWKSNoMatchingKey && this.#mayRead(KEY_UNKNOWN_KID_COOLDOWN_MS)) {
        await this.#load();
        return await this.#keys!(header, token);
      }
      throw error;
    }
  }
}

export function createOidcVerifier(
  config: OidcConfig,
  options: OidcVerifierOptions = {},
): OidcVerifier {
  const keys = new IssuerKeys(config, options);
  const subjects = new Set(config.subjects);
  const base = withoutTrailingSlash(config.issuer);
  const issuers = [base, `${base}/`];

  return async (token, context) => {
    if (token.length === 0 || token.length > MAX_OIDC_TOKEN_BYTES) return false;
    try {
      const { payload } = await jwtVerify(token, keys.getKey(context), {
        issuer: issuers,
        audience: config.audience,
        algorithms: ACCEPTED_ALGORITHMS,
        clockTolerance: CLOCK_TOLERANCE_SECONDS,
        requiredClaims: ['exp', 'sub'],
        currentDate: options.now ? new Date(options.now()) : undefined,
      });
      if (typeof payload.sub === 'string' && subjects.has(payload.sub)) return true;
      debug(`refused OIDC token: subject ${String(payload.sub)} is not accepted`);
      return false;
    } catch (error) {
      debug(`refused OIDC token: ${error instanceof Error ? error.message : String(error)}`);
      return false;
    }
  };
}
