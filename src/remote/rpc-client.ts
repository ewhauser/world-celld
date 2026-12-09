import { rpcParse, rpcStringify } from '../codec.js';
import { FleetTransportError, reconstructError, type WireError } from './errors.js';
import { FLEET_IDEMPOTENT_ATTEMPTS, MAX_FLEET_RPC_TIMEOUT_MS } from '../lifecycle.js';

export interface RpcTransport {
  fleetUrl: string;
  /** Bearer secret (the worker's WORLD_SECRET). Unused with `getToken`. */
  secret?: string;
  /** A current workload identity token (OIDC JWT) for the worker's WORLD_OIDC_* check. */
  getToken?: () => Promise<string>;
  /** Per-attempt request deadline. Default: 30 seconds. */
  timeoutMs?: number;
  /** Injectable for tests. Default: globalThis.fetch */
  fetchImpl?: typeof fetch;
}

export interface FleetCallOptions {
  /** Retry transport failures (read-only calls only). */
  idempotent?: boolean;
  /** Abandons the request with the caller. */
  signal?: AbortSignal;
}

/** Statuses that mean "the fleet couldn't take the request" (safe to retry reads). */
const RETRYABLE_STATUSES = new Set([502, 503, 504]);
const DEFAULT_TIMEOUT_MS = 30_000;

function delayMs(ms: number): Promise<void> {
  return new Promise((resolve) => setTimeout(resolve, ms));
}

/**
 * The Authorization header for a fleet call. A secret resolves synchronously,
 * so secret-authenticated calls start their request in the same tick as
 * before; only a token source makes the caller wait.
 */
export function fleetAuthorization(transport: RpcTransport): string | Promise<string> {
  if (transport.getToken) {
    const getToken = transport.getToken;
    return (async () => `Bearer ${await getToken()}`)();
  }
  if (transport.secret) return `Bearer ${transport.secret}`;
  throw new Error('world-celld: no fleet credential (secret or token source) is configured');
}

export function resolveFleetTimeoutMs(transport: RpcTransport): number {
  const timeoutMs = transport.timeoutMs ?? DEFAULT_TIMEOUT_MS;
  if (!Number.isSafeInteger(timeoutMs) || timeoutMs < 1 || timeoutMs > MAX_FLEET_RPC_TIMEOUT_MS) {
    throw new Error(
      `world-celld: fleet RPC timeout must be between 1 and ${MAX_FLEET_RPC_TIMEOUT_MS}`,
    );
  }
  return timeoutMs;
}

/**
 * Invoke one DO method through the worker router.
 *
 * Mutating calls run exactly once from the client's perspective: a blind
 * retry of e.g. applyEvent would turn commit-then-network-fail into a
 * spurious ENTITY_CONFLICT. The workflow runtime already gets at-least-once
 * via queue redelivery. Read-only calls retry on transport failures.
 */
export async function callDO<T>(
  transport: RpcTransport,
  binding: string,
  name: string,
  method: string,
  args: unknown[],
  opts?: FleetCallOptions,
): Promise<T> {
  return await callFleetRoute(
    transport,
    `/v1/rpc/${binding}/${encodeURIComponent(name)}/${method}`,
    args,
    opts,
  );
}

/** Invoke a fixed authenticated worker route using the generic RPC codec. */
export async function callFleetRoute<T>(
  transport: RpcTransport,
  path: string,
  args: unknown[],
  opts?: FleetCallOptions,
): Promise<T> {
  const doFetch = transport.fetchImpl ?? fetch;
  const url = `${transport.fleetUrl.replace(/\/$/, '')}${path}`;
  const attempts = opts?.idempotent ? FLEET_IDEMPOTENT_ATTEMPTS : 1;
  const timeoutMs = resolveFleetTimeoutMs(transport);
  let lastError: unknown;
  for (let attempt = 1; attempt <= attempts; attempt++) {
    if (attempt > 1) {
      await delayMs(100 * attempt + Math.random() * 200);
    }
    // Per attempt: retries can outlast a token read before the first one.
    const authorization = await fleetAuthorization(transport);
    let response: Response;
    try {
      response = await doFetch(url, {
        method: 'POST',
        headers: {
          'content-type': 'application/json',
          authorization,
        },
        body: rpcStringify(args),
        signal: opts?.signal
          ? AbortSignal.any([opts.signal, AbortSignal.timeout(timeoutMs)])
          : AbortSignal.timeout(timeoutMs),
      });
    } catch (error) {
      // Abandoned by the caller: not a transport failure, and not retried.
      if (opts?.signal?.aborted) throw opts.signal.reason ?? error;
      lastError = new FleetTransportError(`world-celld: fleet unreachable at ${url}`, error);
      continue;
    }

    if (response.ok) {
      try {
        return rpcParse<T>(await response.text());
      } catch (error) {
        lastError = new FleetTransportError(
          `world-celld: malformed successful response from ${url}`,
          error,
        );
        if (attempt < attempts) continue;
        throw lastError;
      }
    }

    let text: string;
    try {
      text = await response.text();
    } catch (error) {
      lastError = new FleetTransportError(
        `world-celld: interrupted error response from ${url}`,
        error,
      );
      // Headers can arrive before the connection fails. Reading the body is
      // part of the transport attempt, with the same bounded retry policy.
      continue;
    }
    let wire: WireError | undefined;
    try {
      wire = (JSON.parse(text) as { error?: WireError }).error;
    } catch {
      wire = { message: text || `HTTP ${response.status}` };
    }

    if (RETRYABLE_STATUSES.has(response.status) && attempt < attempts) {
      lastError = reconstructError(wire, response.status);
      continue;
    }

    throw reconstructError(wire, response.status);
  }

  throw lastError instanceof Error
    ? lastError
    : new FleetTransportError('world-celld: rpc failed', lastError);
}
