import type { WorkflowRunDONamespace } from './storage.js';
import type { StreamDONamespace } from './streamer.js';
import type { CelldQueueProducer } from './queue.js';
import { MAX_STREAM_LONG_POLL_MS } from './stream-protocol.js';
import { MAX_EVENT_FEED_WAIT_MS } from './event-feed-protocol.js';
import { MAX_RUN_STATUS_WAIT_MS } from './run-status-wait-protocol.js';
import type { WorkflowIndex } from './indexes.js';
import { MAX_FLEET_RPC_TIMEOUT_MS } from './lifecycle.js';
import { boundedIntegerOption, strictIntegerSetting } from './validation.js';
import {
  type CallbackOidcConfig,
  callbackOidcFromEnv,
  validateCallbackOidcConfig,
} from './callback-oidc.js';
import {
  type DeploymentUrls,
  parseDeploymentUrls,
  validateDeploymentUrls,
} from './deployment-routing.js';

const DEFAULT_MAX_EVENT_FEEDS = 32;

/** Public alias retained for custom in-process environments. */
export type IndexNamespace = WorkflowIndex;

export interface HookTokenOwner {
  runId: string;
  hookId: string;
}

export interface CelldWorldEnv {
  WORKFLOW_DB: WorkflowRunDONamespace;
  WORKFLOW_INDEX: IndexNamespace;
  WORKFLOW_QUEUE: CelldQueueProducer;
  WORKFLOW_STREAMS: StreamDONamespace;
}

export interface CelldWorldConfig {
  /**
   * Base URL of any celld fleet node's public listener (e.g.
   * `http://fleet.internal:8080`). Requests are routed to the deployed
   * world-celld worker, which forwards them to the owning cells.
   * Default: process.env.CELLD_FLEET_URL
   */
  fleetUrl?: string;
  /**
   * Bearer secret shared with the worker (its WORLD_SECRET var). Not needed,
   * and not sent, with `tokenFile` or `getToken`.
   * Default: process.env.CELLD_WORLD_SECRET
   */
  secret?: string;
  /**
   * Workload identity for app → fleet calls, instead of `secret`: a file
   * holding an OIDC token, such as a Kubernetes projected ServiceAccount
   * token, sent as `Authorization: Bearer` and checked by the worker's
   * WORLD_OIDC_* vars. Re-read as it rotates; never sent within a minute of
   * its `exp`. Give it an audience of its own, not `callbackOidc.audience`.
   * Default: process.env.CELLD_WORLD_TOKEN_FILE
   */
  tokenFile?: string;
  /**
   * Like `tokenFile`, for any other platform's workload identity (a
   * metadata server, SPIFFE, CI OIDC): returns a current OIDC JWT. The
   * result is cached until a minute before its `exp`, re-read every minute.
   * Must settle within 10 seconds, or the read counts as failed. Takes
   * precedence over `tokenFile`.
   */
  getToken?: () => Promise<string>;
  /**
   * Shared secret the fleet's Queue consumer sends with every flow-route
   * delivery as `x-workflow-callback-secret` (the worker's
   * WORKFLOW_CALLBACK_SECRET var). When set, the flow route refuses
   * deliveries without it (401) and the World declares
   * `queueAuthMode: 'skip'`. When unset, the route is unauthenticated and no
   * `queueAuthMode` is declared. An empty string counts as unset.
   * Default: process.env.CELLD_CALLBACK_SECRET
   */
  callbackSecret?: string;
  /**
   * Workload identity (OIDC) for flow-route deliveries, instead of or
   * alongside `callbackSecret`. The fleet's Queue consumer sends the token it
   * reads from the worker's WORKFLOW_CALLBACK_TOKEN_URL as
   * `Authorization: Bearer`; the flow route refuses (401) a delivery whose
   * token is not signed by `issuer`'s keys, lacks `audience`, is expired, or
   * names a subject outside `subjects`. When both are configured, either one
   * is accepted. Either one makes the World declare `queueAuthMode: 'skip'`.
   * Default: CELLD_CALLBACK_OIDC_ISSUER, CELLD_CALLBACK_OIDC_AUDIENCE,
   * CELLD_CALLBACK_OIDC_SUBJECTS (comma-separated or a JSON array), and
   * optional CELLD_CALLBACK_OIDC_JWKS_URL, CELLD_CALLBACK_OIDC_JWKS (inline
   * JWKS JSON) or CELLD_CALLBACK_OIDC_JWKS_FILE.
   */
  callbackOidc?: CallbackOidcConfig;
  /**
   * Pre-built namespaces (used by tests and the in-process harness). When
   * provided, fleetUrl/secret are not used.
   */
  env?: CelldWorldEnv;
  /** Default: process.env.CELLD_DEPLOYMENT_ID || 'celld-default' */
  deploymentId?: string;
  /**
   * Base URL the app's workflow endpoints are mounted on; the native Queue
   * consumer delivers to `${baseUrl}/.well-known/workflow/v1/flow`.
   * Default: process.env.WORKFLOW_BASE_URL || `http://localhost:${PORT ?? 3000}`
   */
  baseUrl?: string;
  /** Immutable callback URLs for explicitly targeted deployments. Optional. */
  deploymentUrls?: DeploymentUrls;
  /**
   * Keep terminal run payloads for this many milliseconds before replacing
   * them with metadata-only tombstones. Zero disables automatic cleanup.
   * Default: process.env.CELLD_RUN_RETENTION_MS || 0
   */
  runRetentionMs?: number;
  /** Duration of one bounded idle stream read. Default: 20000 */
  streamLongPollMs?: number;
  /** Runtime stream batching delay. Default: 0 */
  streamFlushIntervalMs?: number;
  /** Per-attempt fleet RPC deadline in milliseconds. Default: 30000 */
  rpcTimeoutMs?: number;
  /**
   * Most live event feeds (`events.subscribe`) this World holds open at
   * once, each one long-poll read on a run cell. While its feed is live, a
   * spec 9 orchestrator with nothing left to run lingers on it
   * (`WORKFLOW_ORCHESTRATOR_LINGER_MS`), holding its Queue delivery; past the
   * cap a delivery polls and does not linger. `0` turns the feed off.
   * Default: process.env.CELLD_MAX_EVENT_FEEDS || 32
   */
  maxEventFeeds?: number;
}

export interface ResolvedCelldConfig {
  fleetUrl?: string;
  secret?: string;
  tokenFile?: string;
  getToken?: () => Promise<string>;
  callbackSecret?: string;
  callbackOidc?: CallbackOidcConfig;
  env?: CelldWorldEnv;
  deploymentId: string;
  baseUrl?: string;
  deploymentUrls?: DeploymentUrls;
  runRetentionMs: number;
  streamLongPollMs: number;
  streamFlushIntervalMs: number;
  rpcTimeoutMs: number;
  maxEventFeeds: number;
  /** Duration of one idle live event feed read, below rpcTimeoutMs. */
  eventFeedWaitMs: number;
  /** Longest one run status wait holds the run cell, below rpcTimeoutMs. */
  runStatusWaitMs: number;
}

export function resolveConfig(config?: CelldWorldConfig): ResolvedCelldConfig {
  const runRetentionMs =
    config?.runRetentionMs !== undefined
      ? boundedIntegerOption('world-celld: runRetentionMs', config.runRetentionMs, 0, 0)
      : strictIntegerSetting(
          'world-celld: runRetentionMs',
          process.env.CELLD_RUN_RETENTION_MS,
          0,
          0,
        );

  const rpcTimeoutMs = config?.rpcTimeoutMs ?? 30_000;
  if (
    !Number.isSafeInteger(rpcTimeoutMs) ||
    rpcTimeoutMs < 1 ||
    rpcTimeoutMs > MAX_FLEET_RPC_TIMEOUT_MS
  ) {
    throw new Error(`world-celld: rpcTimeoutMs must be between 1 and ${MAX_FLEET_RPC_TIMEOUT_MS}`);
  }
  const streamLongPollMs =
    config?.streamLongPollMs ??
    Math.min(MAX_STREAM_LONG_POLL_MS, Math.max(1, rpcTimeoutMs - 1_000));
  if (
    !Number.isSafeInteger(streamLongPollMs) ||
    streamLongPollMs < 1 ||
    streamLongPollMs > MAX_STREAM_LONG_POLL_MS
  ) {
    throw new Error(
      `world-celld: streamLongPollMs must be between 1 and ${MAX_STREAM_LONG_POLL_MS}`,
    );
  }
  if (streamLongPollMs >= rpcTimeoutMs) {
    throw new Error('world-celld: streamLongPollMs must be less than rpcTimeoutMs');
  }
  const streamFlushIntervalMs = config?.streamFlushIntervalMs ?? 0;
  if (!Number.isSafeInteger(streamFlushIntervalMs) || streamFlushIntervalMs < 0) {
    throw new Error('world-celld: streamFlushIntervalMs must be a non-negative safe integer');
  }

  const maxEventFeeds =
    config?.maxEventFeeds !== undefined
      ? boundedIntegerOption(
          'world-celld: maxEventFeeds',
          config.maxEventFeeds,
          DEFAULT_MAX_EVENT_FEEDS,
          0,
        )
      : strictIntegerSetting(
          'world-celld: maxEventFeeds',
          process.env.CELLD_MAX_EVENT_FEEDS,
          DEFAULT_MAX_EVENT_FEEDS,
          0,
        );

  return {
    fleetUrl: config?.fleetUrl ?? process.env.CELLD_FLEET_URL,
    secret: config?.secret ?? process.env.CELLD_WORLD_SECRET,
    tokenFile: (config?.tokenFile ?? process.env.CELLD_WORLD_TOKEN_FILE) || undefined,
    getToken: config?.getToken,
    callbackSecret: (config?.callbackSecret ?? process.env.CELLD_CALLBACK_SECRET) || undefined,
    callbackOidc:
      config?.callbackOidc !== undefined
        ? validateCallbackOidcConfig(config.callbackOidc)
        : callbackOidcFromEnv(),
    env: config?.env,
    deploymentId: config?.deploymentId ?? process.env.CELLD_DEPLOYMENT_ID ?? 'celld-default',
    baseUrl: config?.baseUrl,
    deploymentUrls:
      config?.deploymentUrls === undefined
        ? parseDeploymentUrls(process.env.WORKFLOW_DEPLOYMENT_URLS)
        : validateDeploymentUrls(config.deploymentUrls),
    runRetentionMs,
    streamLongPollMs,
    streamFlushIntervalMs,
    rpcTimeoutMs,
    maxEventFeeds,
    eventFeedWaitMs: Math.min(MAX_EVENT_FEED_WAIT_MS, Math.max(1, rpcTimeoutMs - 1_000)),
    runStatusWaitMs: Math.min(MAX_RUN_STATUS_WAIT_MS, Math.max(1, rpcTimeoutMs - 1_000)),
  };
}
